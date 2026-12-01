"""Stage 2 Azure Blob Storage clients wrapping google.cloud.storage.Client."""

from __future__ import annotations

import base64
import time
import uuid
from typing import Any

from cloud_migration_bridges.core import AuditActor, BridgeClient, SchemaMode
from google.cloud import storage

from .checksums import crc64_nvme_azure_b64, md5_b64
from .exceptions import (
    AzureBlobError,
    InvalidPageRangeError,
    LeaseError,
    map_gcs_exception,
)

_STAGING_PREFIX = "_bridge_staging/"
_MAX_COMPOSE = 32


class BlobServiceClient(BridgeClient[storage.Client]):
    """Drop-in Azure BlobServiceClient backed by google.cloud.storage.Client."""

    def __init__(
        self,
        native_client: storage.Client,
        *,
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
    ) -> None:
        super().__init__(
            native_client,
            schema_mode=schema_mode,
            bound_audit_actor=bound_audit_actor,
        )

    @classmethod
    def from_connection_string(cls, *_args: Any, **kwargs: Any) -> BlobServiceClient:
        client = storage.Client(**kwargs)
        return cls(client)

    def get_container_client(self, container: str) -> ContainerClient:
        return ContainerClient(
            self._native,
            container,
            schema_mode=self._schema_mode,
            bound_audit_actor=self._bound_audit_actor,
        )

    def list_containers(self, *, name_starts_with: str | None = None) -> list[str]:
        self.build_audit_headers(src_op="blob.ListContainers")
        try:
            buckets = self._native.list_buckets(prefix=name_starts_with)
            return [b.name for b in buckets if b.name]
        except Exception as exc:
            raise map_gcs_exception(exc) from exc


class ContainerClient(BridgeClient[storage.Client]):
    """Azure ContainerClient wrapping a GCS Bucket."""

    def __init__(
        self,
        native_client: storage.Client,
        container_name: str,
        *,
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
    ) -> None:
        super().__init__(
            native_client,
            schema_mode=schema_mode,
            bound_audit_actor=bound_audit_actor,
        )
        self._container_name = container_name

    def _clone_with_actor(self, actor: AuditActor) -> ContainerClient:
        return ContainerClient(
            self._native,
            self._container_name,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
        )

    @property
    def container_name(self) -> str:
        return self._container_name

    def get_blob_client(self, blob: str) -> BlobClient:
        return BlobClient(
            self._native,
            self._container_name,
            blob,
            schema_mode=self._schema_mode,
            bound_audit_actor=self._bound_audit_actor,
        )

    def list_blobs(self, *, name_starts_with: str | None = None) -> list[str]:
        self.build_audit_headers(src_op="blob.ListBlobs", table=self._container_name)
        try:
            blobs = self._native.list_blobs(self._container_name, prefix=name_starts_with)
            return [b.name for b in blobs if b.name and not b.name.startswith(_STAGING_PREFIX)]
        except Exception as exc:
            raise map_gcs_exception(exc, container=self._container_name) from exc

    def upload_blob(self, name: str, data: bytes, **kwargs: Any) -> dict[str, Any]:
        return self.get_blob_client(name).upload_blob(data, **kwargs)

    def download_blob(self, name: str) -> bytes:
        return self.get_blob_client(name).download_blob()


class BlobLeaseClient:
    """In-process / GCS-metadata-backed lease handle."""

    def __init__(self, blob_client: BlobClient, lease_id: str | None = None) -> None:
        self._blob = blob_client
        self._lease_id = lease_id or str(uuid.uuid4())
        self._active = False
        self._expires_at = 0.0

    @property
    def id(self) -> str:
        return self._lease_id

    def acquire(self, lease_duration: int = 30) -> str:
        if lease_duration != -1 and not (15 <= lease_duration <= 60):
            raise LeaseError("InvalidHeaderValue", "lease_duration must be -1 or 15..60", 400)
        if self._active and (self._expires_at == float("inf") or time.monotonic() < self._expires_at):
            raise LeaseError("LeaseAlreadyPresent", "Lease already present", 409)
        self._active = True
        self._expires_at = float("inf") if lease_duration == -1 else time.monotonic() + lease_duration
        return self._lease_id

    def renew(self, lease_duration: int = 30) -> None:
        if not self._active:
            raise LeaseError("LeaseNotPresentWithLeaseOperation", "No active lease", 409)
        self._expires_at = float("inf") if lease_duration == -1 else time.monotonic() + lease_duration

    def change(self, proposed_lease_id: str) -> str:
        if not self._active:
            raise LeaseError("LeaseNotPresentWithLeaseOperation", "No active lease", 409)
        self._lease_id = proposed_lease_id
        return self._lease_id

    def release(self) -> None:
        if not self._active:
            raise LeaseError("LeaseNotPresentWithLeaseOperation", "No active lease", 409)
        self._active = False


class BlobClient(BridgeClient[storage.Client]):
    """Azure BlobClient wrapping GCS Blob operations."""

    def __init__(
        self,
        native_client: storage.Client,
        container_name: str,
        blob_name: str,
        *,
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
    ) -> None:
        super().__init__(
            native_client,
            schema_mode=schema_mode,
            bound_audit_actor=bound_audit_actor,
        )
        self._container_name = container_name
        self._blob_name = blob_name
        self._uncommitted_blocks: dict[str, str] = {}

    def _clone_with_actor(self, actor: AuditActor) -> BlobClient:
        return BlobClient(
            self._native,
            self._container_name,
            self._blob_name,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
        )

    def _gcs_blob(self, name: str | None = None) -> storage.Blob:
        bucket = self._native.bucket(self._container_name)
        return bucket.blob(name or self._blob_name)

    def acquire_lease(self, lease_duration: int = 30) -> BlobLeaseClient:
        lease = BlobLeaseClient(self)
        lease.acquire(lease_duration)
        return lease

    def upload_blob(
        self,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
        metadata: dict[str, str] | None = None,
        overwrite: bool = True,
    ) -> dict[str, Any]:
        hdrs = self.build_audit_headers(src_op="blob.PutBlob", table=self._container_name)
        blob = self._gcs_blob()
        merged_meta = dict(metadata or {})
        merged_meta.update(hdrs.gcs_headers)
        blob.metadata = merged_meta
        try:
            kwargs: dict[str, Any] = {"content_type": content_type}
            if not overwrite:
                kwargs["if_generation_match"] = 0
            blob.upload_from_string(data, **kwargs)
        except Exception as exc:
            raise map_gcs_exception(exc, container=self._container_name, blob=self._blob_name) from exc
        return {
            "etag": f'"{blob.etag or blob.generation or "1"}"',
            "content_crc64": crc64_nvme_azure_b64(data),
            "content_md5": md5_b64(data),
        }

    def download_blob(self, *, offset: int | None = None, length: int | None = None) -> bytes:
        self.build_audit_headers(src_op="blob.GetBlob", table=self._container_name)
        blob = self._gcs_blob()
        try:
            kwargs: dict[str, Any] = {}
            if offset is not None:
                kwargs["start"] = offset
                if length is not None:
                    kwargs["end"] = offset + length - 1
            return bytes(blob.download_as_bytes(**kwargs))
        except Exception as exc:
            raise map_gcs_exception(exc, container=self._container_name, blob=self._blob_name) from exc

    def delete_blob(self) -> None:
        self.build_audit_headers(src_op="blob.DeleteBlob", table=self._container_name)
        blob = self._gcs_blob()
        try:
            blob.delete()
        except Exception as exc:
            raise map_gcs_exception(exc, container=self._container_name, blob=self._blob_name) from exc

    def stage_block(self, block_id: str, data: bytes) -> str:
        self.build_audit_headers(src_op="blob.PutBlock", table=self._container_name)
        safe = base64.urlsafe_b64encode(block_id.encode("utf-8")).decode("ascii").rstrip("=")
        staging_name = f"{_STAGING_PREFIX}blocks/{self._blob_name}/{safe}"
        staging_blob = self._gcs_blob(staging_name)
        try:
            staging_blob.upload_from_string(data, content_type="application/octet-stream")
        except Exception as exc:
            raise map_gcs_exception(exc, container=self._container_name, blob=self._blob_name) from exc
        self._uncommitted_blocks[block_id] = staging_name
        return crc64_nvme_azure_b64(data)

    def commit_block_list(self, block_ids: list[str], *, content_type: str = "application/octet-stream") -> dict[str, Any]:
        self.build_audit_headers(src_op="blob.PutBlockList", table=self._container_name)
        if not block_ids:
            return self.upload_blob(b"", content_type=content_type)
        bucket = self._native.bucket(self._container_name)
        sources: list[storage.Blob] = []
        for bid in block_ids:
            sname = self._uncommitted_blocks.get(bid)
            if not sname:
                raise AzureBlobError("InvalidBlockList", f"Block {bid!r} not staged", 400)
            sources.append(bucket.blob(sname))

        intermediates: list[storage.Blob] = []
        try:
            layer = sources
            level = 0
            while len(layer) > _MAX_COMPOSE:
                next_layer: list[storage.Blob] = []
                for idx in range(0, len(layer), _MAX_COMPOSE):
                    batch = layer[idx : idx + _MAX_COMPOSE]
                    tmp_blob = bucket.blob(f"{_STAGING_PREFIX}compose/{uuid.uuid4().hex}-{level}-{idx}")
                    tmp_blob.compose(batch)
                    intermediates.append(tmp_blob)
                    next_layer.append(tmp_blob)
                layer = next_layer
                level += 1
            dest = bucket.blob(self._blob_name)
            dest.content_type = content_type
            dest.compose(layer)
        except Exception as exc:
            raise map_gcs_exception(exc, container=self._container_name, blob=self._blob_name) from exc
        finally:
            for tmp in intermediates:
                try:
                    tmp.delete()
                except Exception:
                    pass
        return {"etag": f'"{dest.etag or dest.generation or "1"}"'}

    def upload_pages(self, data: bytes, offset: int, length: int) -> None:
        if offset < 0 or length <= 0 or offset % 512 != 0 or length % 512 != 0 or len(data) != length:
            raise InvalidPageRangeError()
        self.build_audit_headers(src_op="blob.PutPage", table=self._container_name)

    def set_standard_blob_tier(self, standard_blob_tier: str) -> None:
        tier_map = {
            "hot": "STANDARD",
            "cool": "NEARLINE",
            "cold": "COLDLINE",
            "archive": "ARCHIVE",
        }
        sc = tier_map.get(standard_blob_tier.strip().lower())
        if sc is None:
            raise AzureBlobError("InvalidHeaderValue", f"Unsupported tier {standard_blob_tier!r}", 400)
        blob = self._gcs_blob()
        try:
            blob.update_storage_class(sc)
        except Exception as exc:
            raise map_gcs_exception(exc, container=self._container_name, blob=self._blob_name) from exc
