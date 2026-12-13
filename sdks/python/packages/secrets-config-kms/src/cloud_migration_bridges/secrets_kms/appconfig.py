"""Stage 2 Azure App Configuration wrapper backed by Cloud Secret Manager."""

from __future__ import annotations

import hashlib
import json
import os
import uuid
from dataclasses import dataclass, field
from typing import Any

from cloud_migration_bridges.core import AuditActor, BridgeClient, SchemaMode
from google.api_core import exceptions as gexc
from google.cloud import secretmanager

from .exceptions import SecretsKmsError, map_gcp_security_exception


class AppConfigError(SecretsKmsError):
    pass


@dataclass
class ConfigurationSetting:
    key: str
    value: str
    label: str | None = None
    content_type: str = "text/plain"
    etag: str = ""
    read_only: bool = False
    tags: dict[str, str] = field(default_factory=dict)


def _appconfig_secret_id(key: str, label: str | None = None) -> str:
    def _encode(raw: str) -> str:
        parts: list[str] = []
        for ch in raw:
            if ch.isascii() and (ch.isalnum() or ch in "-_"):
                parts.append(ch)
            else:
                parts.append(f"_{ord(ch):02x}_")
        return "".join(parts)

    lbl_part = f"__lbl__{_encode(label)}" if label else "__nolbl__"
    sid = f"appconfig_--_{_encode(key)}{lbl_part}"
    if len(sid) <= 255:
        return sid
    digest = hashlib.sha256(f"{key}\0{label or ''}".encode("utf-8")).hexdigest()[:16]
    return f"{sid[:230]}__{digest}"


def _sanitize_label_value(label: str) -> str:
    cleaned = "".join(
        ch if (ch.isascii() and (ch.isalnum() or ch in "-_")) else "_"
        for ch in label.lower()
    )
    return cleaned[:63]


class ConfigurationClient(BridgeClient[secretmanager.SecretManagerServiceClient]):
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

    def _clone_with_actor(self, actor: AuditActor) -> ConfigurationClient:
        return ConfigurationClient(
            self._native,
            project_id=self._project_id,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
        )

    def _secret_parent(self) -> str:
        return f"projects/{self._project_id}"

    def _secret_name(self, key: str, label: str | None) -> str:
        return f"{self._secret_parent()}/secrets/{_appconfig_secret_id(key, label)}"

    def _fetch_latest(
        self,
        key: str,
        label: str | None,
        grpc_meta: list[tuple[str, str]],
    ) -> ConfigurationSetting | None:
        secret_name = self._secret_name(key, label)
        try:
            resp = self._native.access_secret_version(
                request={"name": f"{secret_name}/versions/latest"},
                metadata=grpc_meta,
            )
        except gexc.NotFound:
            return None
        except Exception as exc:
            raise map_gcp_security_exception(exc, service="appconfig") from exc
        doc = json.loads(bytes(resp.payload.data).decode("utf-8"))
        return ConfigurationSetting(
            key=str(doc["key"]),
            value=str(doc["value"]),
            label=doc.get("label"),
            content_type=str(doc.get("content_type", "text/plain")),
            etag=str(doc.get("etag", "")),
            read_only=bool(doc.get("read_only", False)),
            tags=dict(doc.get("tags") or {}),
        )

    def _create_secret_container(
        self,
        setting: ConfigurationSetting,
        grpc_meta: list[tuple[str, str]],
    ) -> None:
        parent = self._secret_parent()
        secret_id = _appconfig_secret_id(setting.key, setting.label)
        labels: dict[str, str] = {"bridge_locked": "true" if setting.read_only else "false"}
        if setting.label:
            labels["appconfig_label"] = _sanitize_label_value(setting.label)
        try:
            self._native.create_secret(
                request={
                    "parent": parent,
                    "secret_id": secret_id,
                    "secret": {
                        "replication": {"automatic": {}},
                        "labels": labels,
                    },
                },
                metadata=grpc_meta,
            )
        except gexc.AlreadyExists:
            pass
        except Exception as exc:
            raise map_gcp_security_exception(exc, service="appconfig") from exc

    def _persist_setting(
        self,
        setting: ConfigurationSetting,
        *,
        ensure_secret: bool,
        grpc_meta: list[tuple[str, str]],
    ) -> None:
        secret_name = self._secret_name(setting.key, setting.label)
        if ensure_secret:
            self._create_secret_container(setting, grpc_meta)
        payload_bytes = json.dumps(
            {
                "key": setting.key,
                "value": setting.value,
                "label": setting.label,
                "content_type": setting.content_type,
                "etag": setting.etag,
                "read_only": setting.read_only,
                "tags": dict(setting.tags),
            },
            separators=(",", ":"),
        ).encode("utf-8")
        try:
            self._native.add_secret_version(
                request={
                    "parent": secret_name,
                    "payload": {"data": payload_bytes},
                },
                metadata=grpc_meta,
            )
        except gexc.NotFound as exc:
            if ensure_secret:
                raise map_gcp_security_exception(exc, service="appconfig") from exc
            self._create_secret_container(setting, grpc_meta)
            try:
                self._native.add_secret_version(
                    request={
                        "parent": secret_name,
                        "payload": {"data": payload_bytes},
                    },
                    metadata=grpc_meta,
                )
            except Exception as retry_exc:
                raise map_gcp_security_exception(retry_exc, service="appconfig") from retry_exc
        except Exception as exc:
            raise map_gcp_security_exception(exc, service="appconfig") from exc

    def set_configuration_setting(
        self,
        setting: ConfigurationSetting,
        *,
        etag: str | None = None,
    ) -> ConfigurationSetting:
        hdrs = self.build_audit_headers(src_op="appconfig.SetConfigurationSetting")
        grpc_meta = list(hdrs.to_grpc_metadata().items())
        cur = self._fetch_latest(setting.key, setting.label, grpc_meta)
        if cur is not None:
            if cur.read_only:
                raise AppConfigError("Conflict", "Configuration setting is locked", 409)
            if etag is not None and cur.etag != etag:
                raise AppConfigError("PreconditionFailed", "ETag mismatch", 412)
        elif etag is not None:
            raise AppConfigError("PreconditionFailed", "ETag mismatch", 412)

        new_setting = ConfigurationSetting(
            key=setting.key,
            value=setting.value,
            label=setting.label,
            content_type=setting.content_type,
            etag=uuid.uuid4().hex,
            read_only=False,
            tags=dict(setting.tags),
        )
        self._persist_setting(new_setting, ensure_secret=(cur is None), grpc_meta=grpc_meta)
        return new_setting

    def get_configuration_setting(
        self,
        key: str,
        *,
        label: str | None = None,
        etag: str | None = None,
    ) -> ConfigurationSetting | None:
        hdrs = self.build_audit_headers(src_op="appconfig.GetConfigurationSetting")
        grpc_meta = list(hdrs.to_grpc_metadata().items())
        cur = self._fetch_latest(key, label, grpc_meta)
        if cur is None:
            raise AppConfigError("NotFound", f"Setting {key!r} not found", 404)
        if etag is not None and cur.etag == etag:
            return None  # 304 Not Modified
        return cur

    def set_read_only(self, setting: ConfigurationSetting, read_only: bool = True) -> ConfigurationSetting:
        hdrs = self.build_audit_headers(src_op="appconfig.SetReadOnly")
        grpc_meta = list(hdrs.to_grpc_metadata().items())
        cur = self._fetch_latest(setting.key, setting.label, grpc_meta)
        if cur is None:
            raise AppConfigError("NotFound", "Setting not found", 404)
        updated = ConfigurationSetting(
            key=cur.key,
            value=cur.value,
            label=cur.label,
            content_type=cur.content_type,
            etag=uuid.uuid4().hex,
            read_only=read_only,
            tags=dict(cur.tags),
        )
        self._persist_setting(updated, ensure_secret=False, grpc_meta=grpc_meta)
        return updated

    def delete_configuration_setting(self, key: str, *, label: str | None = None) -> dict[str, Any]:
        hdrs = self.build_audit_headers(src_op="appconfig.DeleteConfigurationSetting")
        grpc_meta = list(hdrs.to_grpc_metadata().items())
        cur = self._fetch_latest(key, label, grpc_meta)
        if cur is None:
            return {}
        if cur.read_only:
            raise AppConfigError("Conflict", "Setting is locked", 409)
        try:
            self._native.delete_secret(
                request={"name": self._secret_name(key, label)},
                metadata=grpc_meta,
            )
        except gexc.NotFound:
            return {}
        except Exception as exc:
            raise map_gcp_security_exception(exc, service="appconfig") from exc
        return {"key": key, "label": label}
