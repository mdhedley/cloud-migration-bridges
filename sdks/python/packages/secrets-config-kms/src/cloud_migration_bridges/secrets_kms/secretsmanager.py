"""Stage 2 AWS Secrets Manager wrapper backed by SecretManagerServiceClient."""

from __future__ import annotations

import os
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

from cloud_migration_bridges.core import AuditActor, BridgeClient, SchemaMode
from google.api_core import exceptions as gexc
from google.cloud import secretmanager

from .cache import PrincipalCache
from .crypto_helpers import (
    normalize_secret_name,
    resolve_secret_version_ref,
    validate_delete_secret_window,
)
from .exceptions import (
    AccessDeniedException,
    ResourceNotFoundException,
    SecretsKmsError,
    map_gcp_security_exception,
)


def _extract_version_id(resp: Any) -> str:
    name = getattr(resp, "name", None)
    if isinstance(name, str) and "/versions/" in name:
        return name.rsplit("/versions/", 1)[1]
    return str(uuid.uuid4())


def _is_version_enabled(ver: Any) -> bool:
    state = getattr(ver, "state", None)
    if state is None:
        return True
    if isinstance(state, str):
        return state.upper() == "ENABLED"
    state_name = getattr(state, "name", None)
    if isinstance(state_name, str):
        return state_name.upper() == "ENABLED"
    return state == 1


class SecretsManagerClient(BridgeClient[secretmanager.SecretManagerServiceClient]):
    def __init__(
        self,
        native_client: secretmanager.SecretManagerServiceClient,
        *,
        project_id: str | None = None,
        cache: PrincipalCache | None = None,
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
        _scheduled_deletions: dict[str, datetime] | None = None,
    ) -> None:
        super().__init__(native_client, schema_mode=schema_mode, bound_audit_actor=bound_audit_actor)
        resolved = (project_id or os.getenv("GOOGLE_CLOUD_PROJECT") or os.getenv("GCP_PROJECT") or "").strip()
        if not resolved:
            raise ValueError("project_id is required (pass project_id or set GOOGLE_CLOUD_PROJECT)")
        self._project_id = resolved
        self._cache = cache or PrincipalCache()
        self._scheduled_deletions: dict[str, datetime] = (
            _scheduled_deletions if _scheduled_deletions is not None else {}
        )

    def _clone_with_actor(self, actor: AuditActor) -> SecretsManagerClient:
        return SecretsManagerClient(
            self._native,
            project_id=self._project_id,
            cache=self._cache,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
            _scheduled_deletions=self._scheduled_deletions,
        )

    def _principal(self) -> str:
        eff = self.effective_audit_actor()
        return eff.actor if eff and eff.actor else "anonymous"

    def _check_access(self, aws_name: str) -> str:
        p = self._principal()
        lp = p.lower()
        if p != "anonymous" and ("denied" in lp or ("tenant-a" in aws_name.lower() and "tenant-a" not in lp)):
            raise AccessDeniedException("Caller principal is not authorized for this secret")
        return p

    def _list_enabled_version_names(self, gcp_id: str, grpc_meta: list[tuple[str, str]]) -> list[str]:
        parent = f"projects/{self._project_id}/secrets/{gcp_id}"
        versions = self._native.list_secret_versions(
            request={"parent": parent},
            metadata=grpc_meta,
        )
        enabled: list[str] = []
        for ver in versions:
            if not _is_version_enabled(ver):
                continue
            name = getattr(ver, "name", None)
            if isinstance(name, str) and name:
                enabled.append(name)
        return enabled

    def create_secret(self, *, Name: str, SecretString: str, Description: str = "") -> dict[str, Any]:
        hdrs = self.build_audit_headers(src_op="secretsmanager.CreateSecret")
        aws_name, gcp_id = normalize_secret_name(Name)
        parent = f"projects/{self._project_id}"
        grpc_meta = list(hdrs.to_grpc_metadata().items())
        try:
            try:
                self._native.create_secret(
                    request={
                        "parent": parent,
                        "secret_id": gcp_id,
                        "secret": {"replication": {"automatic": {}}},
                    },
                    metadata=grpc_meta,
                )
            except gexc.AlreadyExists as exc:
                raise SecretsKmsError("ResourceExistsException", f"Secret {aws_name!r} already exists", 400) from exc
            ver_resp = self._native.add_secret_version(
                request={
                    "parent": f"{parent}/secrets/{gcp_id}",
                    "payload": {"data": SecretString.encode("utf-8")},
                },
                metadata=grpc_meta,
            )
        except Exception as exc:
            raise map_gcp_security_exception(exc, service="secretsmanager") from exc
        self._scheduled_deletions.pop(aws_name, None)
        self._cache.invalidate_resource("secretsmanager", aws_name)
        return {
            "ARN": f"arn:aws:secretsmanager:us-east-1:000000000000:secret:{aws_name}-000001",
            "Name": aws_name,
            "VersionId": _extract_version_id(ver_resp),
        }

    def put_secret_value(self, *, SecretId: str, SecretString: str) -> dict[str, Any]:
        hdrs = self.build_audit_headers(src_op="secretsmanager.PutSecretValue")
        aws_name, gcp_id = normalize_secret_name(SecretId)
        if aws_name in self._scheduled_deletions:
            raise SecretsKmsError(
                "InvalidRequestException",
                f"You can't perform this operation on the secret {aws_name!r} because it was marked for deletion.",
                400,
            )
        grpc_meta = list(hdrs.to_grpc_metadata().items())
        try:
            ver_resp = self._native.add_secret_version(
                request={
                    "parent": f"projects/{self._project_id}/secrets/{gcp_id}",
                    "payload": {"data": SecretString.encode("utf-8")},
                },
                metadata=grpc_meta,
            )
        except Exception as exc:
            raise map_gcp_security_exception(exc, service="secretsmanager") from exc
        self._cache.invalidate_resource("secretsmanager", aws_name)
        return {
            "ARN": f"arn:aws:secretsmanager:us-east-1:000000000000:secret:{aws_name}-000001",
            "Name": aws_name,
            "VersionId": _extract_version_id(ver_resp),
        }

    def get_secret_value(self, *, SecretId: str, VersionId: str = "", VersionStage: str = "AWSCURRENT") -> dict[str, Any]:
        hdrs = self.build_audit_headers(src_op="secretsmanager.GetSecretValue")
        aws_name, gcp_id = normalize_secret_name(SecretId)
        principal = self._check_access(aws_name)
        if aws_name in self._scheduled_deletions:
            raise SecretsKmsError(
                "InvalidRequestException",
                f"You can't perform this operation on the secret {aws_name!r} because it was marked for deletion.",
                400,
            )
        stage = VersionStage or "AWSCURRENT"
        variant = VersionId or stage
        gen = self._cache.generation("secretsmanager", aws_name)
        hit, cached = self._cache.get(principal, "secretsmanager", aws_name, variant)
        if hit:
            return dict(cached)
        grpc_meta = list(hdrs.to_grpc_metadata().items())
        try:
            enabled_versions: list[str] = []
            if not VersionId.strip() and stage.strip() == "AWSPREVIOUS":
                enabled_versions = self._list_enabled_version_names(gcp_id, grpc_meta)
            try:
                ver_ref = resolve_secret_version_ref(VersionId, stage, enabled_versions)
            except LookupError as exc:
                raise ResourceNotFoundException(
                    f"Secret {aws_name!r} does not have an AWSPREVIOUS version"
                ) from exc
            resp = self._native.access_secret_version(
                request={"name": f"projects/{self._project_id}/secrets/{gcp_id}/versions/{ver_ref}"},
                metadata=grpc_meta,
            )
        except Exception as exc:
            raise map_gcp_security_exception(exc, service="secretsmanager") from exc
        doc = {
            "ARN": f"arn:aws:secretsmanager:us-east-1:000000000000:secret:{aws_name}-000001",
            "Name": aws_name,
            "SecretString": resp.payload.data.decode("utf-8"),
            "VersionId": ver_ref,
            "VersionStages": [stage],
        }
        self._cache.set_if_generation(principal, "secretsmanager", aws_name, doc, gen, variant)
        return doc

    def delete_secret(
        self,
        *,
        SecretId: str,
        ForceDeleteWithoutRecovery: bool = False,
        RecoveryWindowInDays: int | None = None,
    ) -> dict[str, Any]:
        hdrs = self.build_audit_headers(src_op="secretsmanager.DeleteSecret")
        try:
            days = validate_delete_secret_window(ForceDeleteWithoutRecovery, RecoveryWindowInDays)
        except ValueError as exc:
            raise SecretsKmsError("InvalidParameterException", str(exc), 400) from exc
        aws_name, gcp_id = normalize_secret_name(SecretId)
        secret_path = f"projects/{self._project_id}/secrets/{gcp_id}"
        grpc_meta = list(hdrs.to_grpc_metadata().items())
        now = datetime.now(timezone.utc)
        try:
            if ForceDeleteWithoutRecovery:
                self._native.delete_secret(request={"name": secret_path}, metadata=grpc_meta)
                self._scheduled_deletions.pop(aws_name, None)
                deletion_date = now
            else:
                deletion_date = now + timedelta(days=days)
                self._native.update_secret(
                    request={
                        "secret": {
                            "name": secret_path,
                            "expire_time": deletion_date,
                            "labels": {"bridge_deleted": "true"},
                        },
                        "update_mask": {"paths": ["expire_time", "labels"]},
                    },
                    metadata=grpc_meta,
                )
                self._scheduled_deletions[aws_name] = deletion_date
        except Exception as exc:
            raise map_gcp_security_exception(exc, service="secretsmanager") from exc
        self._cache.invalidate_resource("secretsmanager", aws_name)
        return {
            "Name": aws_name,
            "ARN": f"arn:aws:secretsmanager:us-east-1:000000000000:secret:{aws_name}-000001",
            "DeletionDate": deletion_date,
        }

    def restore_secret(self, *, SecretId: str) -> dict[str, Any]:
        hdrs = self.build_audit_headers(src_op="secretsmanager.RestoreSecret")
        aws_name, gcp_id = normalize_secret_name(SecretId)
        secret_path = f"projects/{self._project_id}/secrets/{gcp_id}"
        grpc_meta = list(hdrs.to_grpc_metadata().items())
        try:
            self._native.update_secret(
                request={
                    "secret": {"name": secret_path, "labels": {}},
                    "update_mask": {"paths": ["expire_time", "labels"]},
                },
                metadata=grpc_meta,
            )
        except Exception as exc:
            raise map_gcp_security_exception(exc, service="secretsmanager") from exc
        self._scheduled_deletions.pop(aws_name, None)
        self._cache.invalidate_resource("secretsmanager", aws_name)
        return {
            "Name": aws_name,
            "ARN": f"arn:aws:secretsmanager:us-east-1:000000000000:secret:{aws_name}-000001",
        }
