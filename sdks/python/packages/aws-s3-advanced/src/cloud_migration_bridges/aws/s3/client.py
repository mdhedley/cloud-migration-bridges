"""Stage 2 source-compatible AWS S3Client wrapping google.cloud.storage.Client."""

from __future__ import annotations

import hashlib
import re
import uuid
from typing import Any

from cloud_migration_bridges.core import AuditActor, BridgeClient, SchemaMode
from google.cloud import storage

from .checksums import crc32_b64, crc32c_b64, crc64_nvme_s3_b64, sha256_b64
from .exceptions import S3ClientError, map_gcs_exception

_STAGING_PREFIX = "_bridge_staging/"
_MAX_COMPOSE = 32
_MIN_MPU_PART = 5 * 1024 * 1024
_DIGITS_RE = re.compile(r"^[0-9]+$")


def _parse_byte_range(range_header: str) -> dict[str, int]:
    if not isinstance(range_header, str):
        raise S3ClientError("InvalidRange", "Range header must be a string", 416)
    trimmed = range_header.strip()
    if not trimmed.lower().startswith("bytes="):
        raise S3ClientError("InvalidRange", f"Unsupported Range header: {range_header!r}", 416)
    spec = trimmed[6:].strip()
    if "-" not in spec:
        raise S3ClientError("InvalidRange", f"Malformed Range header: {range_header!r}", 416)
    start_s, end_s = spec.split("-", 1)
    start_s = start_s.strip()
    end_s = end_s.strip()
    if not start_s and not end_s:
        raise S3ClientError("InvalidRange", f"Empty byte range: {range_header!r}", 416)
    kwargs: dict[str, int] = {}
    if start_s:
        if not _DIGITS_RE.match(start_s):
            raise S3ClientError("InvalidRange", f"Invalid Range start: {range_header!r}", 416)
        kwargs["start"] = int(start_s)
    if end_s:
        if not _DIGITS_RE.match(end_s):
            raise S3ClientError("InvalidRange", f"Invalid Range end: {range_header!r}", 416)
        end_val = int(end_s)
        if not start_s and end_val == 0:
            raise S3ClientError("InvalidRange", f"Invalid suffix Range length 0: {range_header!r}", 416)
        kwargs["end"] = end_val
    if "start" in kwargs and "end" in kwargs and kwargs["start"] > kwargs["end"]:
        raise S3ClientError("InvalidRange", f"Range start exceeds end: {range_header!r}", 416)
    return kwargs


class S3Client(BridgeClient[storage.Client]):
    """Drop-in boto3-style S3 client backed by Cloud Storage."""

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
        self._uploads: dict[str, dict[str, Any]] = {}

    def put_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Body: bytes,
        ContentType: str = "binary/octet-stream",
        Metadata: dict[str, str] | None = None,
        ChecksumAlgorithm: str = "CRC32",
    ) -> dict[str, Any]:
        hdrs = self.build_audit_headers(src_op="s3.PutObject", table=Bucket)
        blob = self._native.bucket(Bucket).blob(Key)
        meta = dict(Metadata or {})
        meta.update(hdrs.gcs_headers)
        blob.metadata = meta
        try:
            blob.upload_from_string(Body, content_type=ContentType)
        except Exception as exc:
            raise map_gcs_exception(exc, bucket=Bucket, key=Key) from exc
        resp: dict[str, Any] = {
            "ETag": f'"{hashlib.md5(Body).hexdigest()}"',
            "ServerSideEncryption": "AES256",
            "ChecksumType": "FULL_OBJECT",
        }
        alg = ChecksumAlgorithm.upper()
        if alg == "CRC32":
            resp["ChecksumCRC32"] = crc32_b64(Body)
        elif alg == "CRC32C":
            resp["ChecksumCRC32C"] = crc32c_b64(Body)
        elif alg == "CRC64NVME":
            resp["ChecksumCRC64NVME"] = crc64_nvme_s3_b64(Body)
        elif alg == "SHA256":
            resp["ChecksumSHA256"] = sha256_b64(Body)
        return resp

    def get_object(self, *, Bucket: str, Key: str, Range: str | None = None) -> dict[str, Any]:
        self.build_audit_headers(src_op="s3.GetObject", table=Bucket)
        kwargs: dict[str, Any] = _parse_byte_range(Range) if Range is not None else {}
        blob = self._native.bucket(Bucket).blob(Key)
        try:
            data = bytes(blob.download_as_bytes(**kwargs))
        except Exception as exc:
            raise map_gcs_exception(exc, bucket=Bucket, key=Key) from exc
        return {
            "Body": data,
            "ContentLength": len(data),
            "ETag": f'"{hashlib.md5(data).hexdigest()}"',
            "ChecksumCRC32": crc32_b64(data),
            "ServerSideEncryption": "AES256",
        }

    def delete_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        self.build_audit_headers(src_op="s3.DeleteObject", table=Bucket)
        blob = self._native.bucket(Bucket).blob(Key)
        try:
            blob.delete()
        except Exception as exc:
            raise map_gcs_exception(exc, bucket=Bucket, key=Key) from exc
        return {"ResponseMetadata": {"HTTPStatusCode": 204}}

    def delete_objects(self, *, Bucket: str, Delete: dict[str, Any]) -> dict[str, Any]:
        self.build_audit_headers(src_op="s3.DeleteObjects", table=Bucket)
        objs = Delete.get("Objects", [])
        quiet = bool(Delete.get("Quiet", False))
        deleted: list[dict[str, str]] = []
        errors: list[dict[str, str]] = []
        bucket = self._native.bucket(Bucket)
        for obj in objs:
            key = str(obj["Key"])
            try:
                bucket.blob(key).delete()
                if not quiet:
                    deleted.append({"Key": key})
            except Exception as exc:
                mapped = map_gcs_exception(exc, bucket=Bucket, key=key)
                if isinstance(mapped, S3ClientError) and mapped.code == "NoSuchKey":
                    if not quiet:
                        deleted.append({"Key": key})
                else:
                    errors.append({"Key": key, "Code": "AccessDenied", "Message": str(exc)})
        return {"Deleted": deleted, "Errors": errors}

    def list_objects_v2(
        self,
        *,
        Bucket: str,
        Prefix: str = "",
        Delimiter: str = "",
        MaxKeys: int = 1000,
    ) -> dict[str, Any]:
        self.build_audit_headers(src_op="s3.ListObjectsV2", table=Bucket)
        try:
            blobs = list(
                self._native.list_blobs(
                    Bucket,
                    prefix=Prefix or None,
                    delimiter=Delimiter or None,
                    max_results=MaxKeys,
                )
            )
        except Exception as exc:
            raise map_gcs_exception(exc, bucket=Bucket) from exc
        contents = [
            {"Key": b.name, "Size": b.size or 0, "ETag": f'"{b.etag or "1"}"'}
            for b in blobs
            if b.name and not b.name.startswith(_STAGING_PREFIX)
        ]
        return {"Name": Bucket, "KeyCount": len(contents), "Contents": contents, "IsTruncated": False}

    def get_bucket_tagging(self, *, Bucket: str) -> dict[str, Any]:
        self.build_audit_headers(src_op="s3.GetBucketTagging", table=Bucket)
        try:
            b = self._native.get_bucket(Bucket)
        except Exception as exc:
            raise map_gcs_exception(exc, bucket=Bucket) from exc
        labels = b.labels or {}
        return {"TagSet": [{"Key": k, "Value": v} for k, v in sorted(labels.items())]}

    def create_multipart_upload(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        self.build_audit_headers(src_op="s3.CreateMultipartUpload", table=Bucket)
        uid = uuid.uuid4().hex
        self._uploads[uid] = {"bucket": Bucket, "key": Key, "parts": {}}
        return {"Bucket": Bucket, "Key": Key, "UploadId": uid}

    def upload_part(self, *, Bucket: str, Key: str, UploadId: str, PartNumber: int, Body: bytes) -> dict[str, Any]:
        up = self._uploads.get(UploadId)
        if not up or up["bucket"] != Bucket or up["key"] != Key:
            raise S3ClientError("NoSuchUpload", "Multipart upload not found", 404)
        staging_name = f"{_STAGING_PREFIX}mpu/{UploadId}/part-{PartNumber:05d}"
        blob = self._native.bucket(Bucket).blob(staging_name)
        try:
            blob.upload_from_string(Body, content_type="application/octet-stream")
        except Exception as exc:
            raise map_gcs_exception(exc, bucket=Bucket, key=Key) from exc
        etag = f'"{hashlib.md5(Body).hexdigest()}"'
        up["parts"][PartNumber] = {"name": staging_name, "etag": etag, "size": len(Body)}
        return {"ETag": etag}

    def complete_multipart_upload(
        self,
        *,
        Bucket: str,
        Key: str,
        UploadId: str,
        MultipartUpload: dict[str, list[dict[str, Any]]],
    ) -> dict[str, Any]:
        up = self._uploads.get(UploadId)
        if not up or up["bucket"] != Bucket or up["key"] != Key:
            raise S3ClientError("NoSuchUpload", "Multipart upload not found", 404)
        parts_in = MultipartUpload.get("Parts", [])
        if not parts_in:
            raise S3ClientError("MalformedXML", "Parts required", 400)
        prev = 0
        ordered: list[dict[str, Any]] = []
        for p in parts_in:
            pn = int(p["PartNumber"])
            if pn <= prev:
                raise S3ClientError("InvalidPartOrder", "Parts must be strictly ascending", 400)
            prev = pn
            staged = up["parts"].get(pn)
            if not staged or staged["etag"].strip('"') != str(p["ETag"]).strip('"'):
                raise S3ClientError("InvalidPart", "Part missing or ETag mismatch", 400)
            ordered.append(staged)
        for idx, staged in enumerate(ordered):
            if idx < len(ordered) - 1 and staged["size"] < _MIN_MPU_PART:
                raise S3ClientError("EntityTooSmall", "Non-final part smaller than 5 MiB", 400)

        bucket = self._native.bucket(Bucket)
        layer = [bucket.blob(p["name"]) for p in ordered]
        intermediates: list[storage.Blob] = []
        try:
            level = 0
            while len(layer) > _MAX_COMPOSE:
                nxt: list[storage.Blob] = []
                for i in range(0, len(layer), _MAX_COMPOSE):
                    tmp = bucket.blob(f"{_STAGING_PREFIX}compose/{uuid.uuid4().hex}-{level}-{i}")
                    tmp.compose(layer[i : i + _MAX_COMPOSE])
                    intermediates.append(tmp)
                    nxt.append(tmp)
                layer = nxt
                level += 1
            dest = bucket.blob(Key)
            dest.compose(layer)
        except Exception as exc:
            raise map_gcs_exception(exc, bucket=Bucket, key=Key) from exc
        finally:
            for tmp in intermediates:
                try:
                    tmp.delete()
                except Exception:
                    pass
        self._uploads.pop(UploadId, None)
        return {"Bucket": Bucket, "Key": Key, "ETag": f'"{uuid.uuid4().hex}-{len(ordered)}"'}
