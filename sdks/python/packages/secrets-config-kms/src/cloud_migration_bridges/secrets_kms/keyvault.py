"""Stage 2 Azure Key Vault wrappers (SecretClient, KeyClient, CertificateClient)."""

from __future__ import annotations

import hashlib
import os
from typing import Any

from cloud_migration_bridges.core import AuditActor, BridgeClient, SchemaMode
from google.api_core import exceptions as gexc
from google.cloud import kms, secretmanager

from .crypto_helpers import normalize_secret_name
from .exceptions import SecretsKmsError


class KeyVaultError(SecretsKmsError):
    pass


class SecretClient(BridgeClient[secretmanager.SecretManagerServiceClient]):
    def __init__(
        self,
        native_client: secretmanager.SecretManagerServiceClient,
        *,
        project_id: str | None = None,
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
    ) -> None:
        super().__init__(native_client, schema_mode=schema_mode, bound_audit_actor=bound_audit_actor)
        resolved = (project_id or os.getenv("GOOGLE_CLOUD_PROJECT") or os.getenv("GCP_PROJECT") or "").strip()
        if not resolved:
            raise ValueError("project_id is required (pass project_id or set GOOGLE_CLOUD_PROJECT)")
        self._project_id = resolved

    def _clone_with_actor(self, actor: AuditActor) -> SecretClient:
        return SecretClient(
            self._native,
            project_id=self._project_id,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
        )

    def set_secret(self, name: str, value: str) -> dict[str, Any]:
        grpc_meta = list(self.build_audit_headers(src_op="keyvault.SetSecret").to_grpc_metadata().items())
        _, gcp_id = normalize_secret_name("kv/" + name)
        parent = f"projects/{self._project_id}"
        try:
            self._native.create_secret(
                request={"parent": parent, "secret_id": gcp_id, "secret": {"replication": {"automatic": {}}}},
                metadata=grpc_meta,
            )
        except gexc.AlreadyExists:
            pass
        self._native.add_secret_version(
            request={"parent": f"{parent}/secrets/{gcp_id}", "payload": {"data": value.encode("utf-8")}},
            metadata=grpc_meta,
        )
        return {"name": name, "value": value}

    def get_secret(self, name: str) -> dict[str, Any]:
        grpc_meta = list(self.build_audit_headers(src_op="keyvault.GetSecret").to_grpc_metadata().items())
        _, gcp_id = normalize_secret_name("kv/" + name)
        try:
            resp = self._native.access_secret_version(
                request={"name": f"projects/{self._project_id}/secrets/{gcp_id}/versions/latest"},
                metadata=grpc_meta,
            )
        except gexc.NotFound as exc:
            raise KeyVaultError("SecretNotFound", str(exc), 404) from exc
        return {"name": name, "value": resp.payload.data.decode("utf-8")}


class KeyClient(BridgeClient[kms.KeyManagementServiceClient]):
    def __init__(
        self,
        native_client: kms.KeyManagementServiceClient,
        *,
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
    ) -> None:
        super().__init__(native_client, schema_mode=schema_mode, bound_audit_actor=bound_audit_actor)

    def _clone_with_actor(self, actor: AuditActor) -> KeyClient:
        return KeyClient(
            self._native,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
        )

    def sign(self, key_name: str, digest: bytes) -> bytes:
        grpc_meta = list(self.build_audit_headers(src_op="keyvault.Sign").to_grpc_metadata().items())
        resp = self._native.asymmetric_sign(
            request={"name": key_name, "digest": {"sha256": digest}},
            metadata=grpc_meta,
        )
        return bytes(resp.signature)

    def get_key(self, key_name: str) -> dict[str, Any]:
        grpc_meta = list(self.build_audit_headers(src_op="keyvault.GetKey").to_grpc_metadata().items())
        pub = self._native.get_public_key(request={"name": key_name}, metadata=grpc_meta)
        return {"name": key_name, "pem": pub.pem}


class CertificateClient(BridgeClient[secretmanager.SecretManagerServiceClient]):
    def __init__(
        self,
        native_client: secretmanager.SecretManagerServiceClient,
        *,
        project_id: str | None = None,
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
    ) -> None:
        super().__init__(native_client, schema_mode=schema_mode, bound_audit_actor=bound_audit_actor)
        resolved = (project_id or os.getenv("GOOGLE_CLOUD_PROJECT") or os.getenv("GCP_PROJECT") or "").strip()
        if not resolved:
            raise ValueError("project_id is required (pass project_id or set GOOGLE_CLOUD_PROJECT)")
        self._project_id = resolved

    def _clone_with_actor(self, actor: AuditActor) -> CertificateClient:
        return CertificateClient(
            self._native,
            project_id=self._project_id,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
        )

    def get_certificate(self, name: str) -> dict[str, Any]:
        grpc_meta = list(self.build_audit_headers(src_op="keyvault.GetCertificate").to_grpc_metadata().items())
        _, gcp_id = normalize_secret_name("cert/" + name)
        try:
            resp = self._native.access_secret_version(
                request={"name": f"projects/{self._project_id}/secrets/{gcp_id}/versions/latest"},
                metadata=grpc_meta,
            )
        except gexc.NotFound as exc:
            raise KeyVaultError("CertificateNotFound", str(exc), 404) from exc
        cer = bytes(resp.payload.data)
        return {"name": name, "cer": cer, "x5t": hashlib.sha1(cer).digest()}
