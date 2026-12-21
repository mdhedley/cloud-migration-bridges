"""Stage 2 AWS KMS wrapper backed by Cloud KMS (google-cloud-kms) with RFC 8785 AAD & GKMS\\x01."""

from __future__ import annotations

import hashlib
import os
from typing import Any

from cloud_migration_bridges.core import AuditActor, BridgeClient, SchemaMode
from google.cloud import kms

from .crypto_helpers import canonical_aad, unwrap_gkms, wrap_gkms
from .exceptions import InvalidCiphertextException, map_gcp_security_exception


class KMSClient(BridgeClient[kms.KeyManagementServiceClient]):
    def __init__(
        self,
        native_client: kms.KeyManagementServiceClient,
        *,
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
    ) -> None:
        super().__init__(native_client, schema_mode=schema_mode, bound_audit_actor=bound_audit_actor)

    def _clone_with_actor(self, actor: AuditActor) -> KMSClient:
        return KMSClient(self._native, schema_mode=self._schema_mode, bound_audit_actor=actor)

    def _grpc_meta(self, src_op: str) -> list[tuple[str, str]]:
        return list(self.build_audit_headers(src_op=src_op).to_grpc_metadata().items())

    def encrypt(
        self,
        *,
        KeyId: str,
        Plaintext: bytes,
        EncryptionContext: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        grpc_meta = self._grpc_meta("kms.Encrypt")
        aad = canonical_aad(EncryptionContext)
        try:
            resp = self._native.encrypt(
                request={
                    "name": KeyId,
                    "plaintext": Plaintext,
                    "additional_authenticated_data": aad,
                },
                metadata=grpc_meta,
            )
        except Exception as exc:
            raise map_gcp_security_exception(exc, service="kms") from exc
        return {
            "CiphertextBlob": wrap_gkms(KeyId, bytes(resp.ciphertext)),
            "KeyId": KeyId,
            "EncryptionAlgorithm": "SYMMETRIC_DEFAULT",
        }

    def decrypt(
        self,
        *,
        CiphertextBlob: bytes,
        KeyId: str = "",
        EncryptionContext: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        grpc_meta = self._grpc_meta("kms.Decrypt")
        try:
            embedded_key, raw_ct = unwrap_gkms(CiphertextBlob)
        except ValueError as exc:
            raise InvalidCiphertextException(str(exc)) from exc
        resolved_key = KeyId or embedded_key
        aad = canonical_aad(EncryptionContext)
        try:
            resp = self._native.decrypt(
                request={
                    "name": resolved_key,
                    "ciphertext": raw_ct,
                    "additional_authenticated_data": aad,
                },
                metadata=grpc_meta,
            )
        except Exception as exc:
            raise map_gcp_security_exception(exc, service="kms") from exc
        return {
            "Plaintext": bytes(resp.plaintext),
            "KeyId": resolved_key,
            "KeyMaterialId": resolved_key.rsplit("/", 1)[-1],
            "EncryptionAlgorithm": "SYMMETRIC_DEFAULT",
        }

    def generate_data_key(
        self,
        *,
        KeyId: str,
        KeySpec: str = "AES_256",
        EncryptionContext: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        self.build_audit_headers(src_op="kms.GenerateDataKey")
        size = 16 if KeySpec.upper() == "AES_128" else 32
        dek = os.urandom(size)
        enc = self.encrypt(KeyId=KeyId, Plaintext=dek, EncryptionContext=EncryptionContext)
        return {"Plaintext": dek, "CiphertextBlob": enc["CiphertextBlob"], "KeyId": KeyId}

    def sign(
        self,
        *,
        KeyId: str,
        Message: bytes,
        MessageType: str = "RAW",
        SigningAlgorithm: str = "ECDSA_SHA_256",
    ) -> dict[str, Any]:
        grpc_meta = self._grpc_meta("kms.Sign")
        digest = Message if MessageType == "DIGEST" else hashlib.sha256(Message).digest()
        try:
            resp = self._native.asymmetric_sign(
                request={"name": KeyId, "digest": {"sha256": digest}},
                metadata=grpc_meta,
            )
        except Exception as exc:
            raise map_gcp_security_exception(exc, service="kms") from exc
        return {"KeyId": KeyId, "Signature": bytes(resp.signature), "SigningAlgorithm": SigningAlgorithm}
