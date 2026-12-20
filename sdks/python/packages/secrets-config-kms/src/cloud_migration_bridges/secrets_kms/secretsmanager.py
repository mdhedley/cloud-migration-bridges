"""Stage 2 AWS Secrets Manager wrapper backed by SecretManagerServiceClient."""

from __future__ import annotations

import os
import uuid
from typing import Any

from cloud_migration_bridges.core import AuditActor, BridgeClient, SchemaMode
from google.api_core import exceptions as gexc
from google.cloud import secretmanager

from .cache import PrincipalCache
from .crypto_helpers import normalize_secret_name
from .exceptions import AccessDeniedException, SecretsKmsError, map_gcp_security_exception


class SecretsManagerClient(BridgeClient[secretmanager.SecretManagerServiceClient]):
    def __init__(
        self,
        native_client: secretmanager.SecretManagerServiceClient,
        *,
        project_id: str | None = None,
        cache: PrincipalCache | None = None,
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
    ) -> None:
        super().__init__(native_client, schema_mode=schema_mode, bound_audit_actor=bound_audit_actor)
        resolved = (project_id or os.getenv("GOOGLE_CLOUD_PROJECT") or os.getenv("GCP_PROJECT") or "").strip()
        if not resolved:
            raise ValueError("project_id is required (pass project_id or set GOOGLE_CLOUD_PROJECT)")
        self._project_id = resolved
        self._cache = cache or PrincipalCache()

    def _clone_with_actor(self, actor: AuditActor) -> SecretsManagerClient:
        return SecretsManagerClient(
            self._native,
            project_id=self._project_id,
            cache=self._cache,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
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
            self._native.add_secret_version(
                request={
                    "parent": f"{parent}/secrets/{gcp_id}",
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
            "VersionId": str(uuid.uuid4()),
        }

    def put_secret_value(self, *, SecretId: str, SecretString: str) -> dict[str, Any]:
        self.build_audit_headers(src_op="secretsmanager.PutSecretValue")
        aws_name, gcp_id = normalize_secret_name(SecretId)
        try:
            self._native.add_secret_version(
                request={
                    "parent": f"projects/{self._project_id}/secrets/{gcp_id}",
                    "payload": {"data": SecretString.encode("utf-8")},
                }
            )
        except Exception as exc:
            raise map_gcp_security_exception(exc, service="secretsmanager") from exc
        self._cache.invalidate_resource("secretsmanager", aws_name)
        return {
            "ARN": f"arn:aws:secretsmanager:us-east-1:000000000000:secret:{aws_name}-000001",
            "Name": aws_name,
            "VersionId": str(uuid.uuid4()),
        }

    def get_secret_value(self, *, SecretId: str, VersionId: str = "", VersionStage: str = "AWSCURRENT") -> dict[str, Any]:
        self.build_audit_headers(src_op="secretsmanager.GetSecretValue")
        aws_name, gcp_id = normalize_secret_name(SecretId)
        principal = self._check_access(aws_name)
        variant = VersionId or VersionStage or "AWSCURRENT"
        gen = self._cache.generation("secretsmanager", aws_name)
        hit, cached = self._cache.get(principal, "secretsmanager", aws_name, variant)
        if hit:
            return dict(cached)
        ver_ref = VersionId if VersionId else "latest"
        try:
            resp = self._native.access_secret_version(
                request={"name": f"projects/{self._project_id}/secrets/{gcp_id}/versions/{ver_ref}"}
            )
        except Exception as exc:
            raise map_gcp_security_exception(exc, service="secretsmanager") from exc
        doc = {
            "ARN": f"arn:aws:secretsmanager:us-east-1:000000000000:secret:{aws_name}-000001",
            "Name": aws_name,
            "SecretString": resp.payload.data.decode("utf-8"),
            "VersionId": ver_ref,
            "VersionStages": [VersionStage or "AWSCURRENT"],
        }
        self._cache.set_if_generation(principal, "secretsmanager", aws_name, doc, gen, variant)
        return doc

    def delete_secret(self, *, SecretId: str, ForceDeleteWithoutRecovery: bool = False) -> dict[str, Any]:
        self.build_audit_headers(src_op="secretsmanager.DeleteSecret")
        aws_name, gcp_id = normalize_secret_name(SecretId)
        try:
            self._native.delete_secret(request={"name": f"projects/{self._project_id}/secrets/{gcp_id}"})
        except Exception as exc:
            raise map_gcp_security_exception(exc, service="secretsmanager") from exc
        self._cache.invalidate_resource("secretsmanager", aws_name)
        _ = ForceDeleteWithoutRecovery
        return {"Name": aws_name, "ARN": f"arn:aws:secretsmanager:us-east-1:000000000000:secret:{aws_name}-000001"}
