"""Generic Stage2SdkConfig and Stage2Envelope helpers for Stage 1 -> Stage 3 graduation."""

from __future__ import annotations

import json
import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Generic, Self, TypeVar

from .audit import AuditActor, AuditHeaders
from .client import BridgeClient
from .schema_mode import SchemaMode

TNative = TypeVar("TNative")
TResult = TypeVar("TResult")


def _as_bool(value: Any, default: bool = False) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "on"}
    if isinstance(value, (int, float)):
        return bool(value)
    return default


def _as_int(value: Any, default: int = 0) -> int:
    if isinstance(value, bool):
        return default
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.strip():
        return int(value.strip())
    return default


def _as_str_dict(value: Any) -> dict[str, str]:
    if not isinstance(value, Mapping):
        return {}
    return {str(k): str(v) for k, v in value.items()}


def _as_any_dict(value: Any) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        return {}
    return {str(k): v for k, v in value.items()}


@dataclass(frozen=True)
class Stage2SdkConfig:
    """Typed mirror of terraform/modules/_shared locals.stage2_sdk_config."""

    bridge_slug: str = ""
    project_id: str = ""
    region: str = "us-central1"
    name_prefix: str = ""
    backend_profile: str = ""
    schema_mode: str = "BILINGUAL_NATIVE"
    auth_mode: str = "FEDERATED_PRINCIPAL"
    audit_profile: str = "mutations_and_denials"
    audit_schema_version: str = "bridge.audit.v1"
    audit_log_raw_keys: bool = False
    auto_provision_dev: bool = False
    immutable_audit_retention_days: int = 365
    workload_sa_email: str = ""
    workforce_identity_pool_id: str = ""
    workload_identity_pool_id: str = ""
    workforce_principal_set: str = ""
    oidc_jwks_uri: str = ""
    oidc_issuer: str = ""
    sts_session_kms_key_id: str = ""
    direct_path_enabled: bool = False
    gcp_resource_ids: dict[str, str] = field(default_factory=dict)
    labels: dict[str, str] = field(default_factory=dict)
    extra: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Stage2SdkConfig:
        return cls(
            bridge_slug=str(data.get("bridge_slug", "")),
            project_id=str(data.get("project_id", "")),
            region=str(data.get("region", "us-central1")),
            name_prefix=str(data.get("name_prefix", "")),
            backend_profile=str(data.get("backend_profile", "")),
            schema_mode=str(data.get("schema_mode", "BILINGUAL_NATIVE")),
            auth_mode=str(data.get("auth_mode", "FEDERATED_PRINCIPAL")),
            audit_profile=str(data.get("audit_profile", "mutations_and_denials")),
            audit_schema_version=str(data.get("audit_schema_version", "bridge.audit.v1")),
            audit_log_raw_keys=_as_bool(data.get("audit_log_raw_keys"), False),
            auto_provision_dev=_as_bool(data.get("auto_provision_dev"), False),
            immutable_audit_retention_days=_as_int(data.get("immutable_audit_retention_days"), 365),
            workload_sa_email=str(data.get("workload_sa_email", "")),
            workforce_identity_pool_id=str(data.get("workforce_identity_pool_id", "")),
            workload_identity_pool_id=str(data.get("workload_identity_pool_id", "")),
            workforce_principal_set=str(data.get("workforce_principal_set", "")),
            oidc_jwks_uri=str(data.get("oidc_jwks_uri", "")),
            oidc_issuer=str(data.get("oidc_issuer", "")),
            sts_session_kms_key_id=str(data.get("sts_session_kms_key_id", "")),
            direct_path_enabled=_as_bool(data.get("direct_path_enabled"), False),
            gcp_resource_ids=_as_str_dict(data.get("gcp_resource_ids")),
            labels=_as_str_dict(data.get("labels")),
            extra=_as_any_dict(data.get("extra")),
        )

    @classmethod
    def from_json(cls, raw_json: str) -> Stage2SdkConfig:
        raw = json.loads(raw_json)
        if not isinstance(raw, Mapping):
            raise ValueError("stage2_sdk_config JSON root must be an object")
        return cls.from_dict(raw)

    @classmethod
    def from_json_file(cls, path: str | Path) -> Stage2SdkConfig:
        return cls.from_json(Path(path).read_text(encoding="utf-8"))

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> Stage2SdkConfig:
        env = os.environ if environ is None else environ
        if cfg_json := env.get("STAGE2_SDK_CONFIG_JSON", "").strip():
            raw = json.loads(cfg_json)
            if not isinstance(raw, Mapping):
                raise ValueError("STAGE2_SDK_CONFIG_JSON must decode to an object")
            return cls.from_dict(raw)
        return cls(
            bridge_slug=env.get("BRIDGE_SLUG", ""),
            project_id=env.get("GCP_PROJECT_ID", ""),
            region=env.get("GCP_REGION", "us-central1"),
            name_prefix=env.get("NAME_PREFIX", ""),
            backend_profile=env.get("BACKEND_PROFILE", ""),
            schema_mode=env.get("SCHEMA_MODE", "BILINGUAL_NATIVE"),
            auth_mode=env.get("AUTH_MODE", "FEDERATED_PRINCIPAL"),
            audit_profile=env.get("AUDIT_PROFILE", "mutations_and_denials"),
            audit_schema_version=env.get("AUDIT_SCHEMA_VERSION", "bridge.audit.v1"),
            audit_log_raw_keys=_as_bool(env.get("AUDIT_LOG_RAW_KEYS"), False),
            auto_provision_dev=_as_bool(env.get("AUTO_PROVISION_DEV"), False),
            immutable_audit_retention_days=_as_int(env.get("IMMUTABLE_AUDIT_RETENTION_DAYS"), 365),
            workload_sa_email=env.get("WORKLOAD_SA_EMAIL", ""),
            workforce_identity_pool_id=env.get("WORKFORCE_IDENTITY_POOL_ID", ""),
            workload_identity_pool_id=env.get("WORKLOAD_IDENTITY_POOL_ID", ""),
            workforce_principal_set=env.get("WORKFORCE_PRINCIPAL_SET", ""),
            oidc_jwks_uri=env.get("OIDC_JWKS_URI", ""),
            oidc_issuer=env.get("OIDC_ISSUER", ""),
            sts_session_kms_key_id=env.get("STS_SESSION_KMS_KEY_ID", ""),
            direct_path_enabled=_as_bool(env.get("DIRECT_PATH_ENABLED"), False),
        )


Stage2SDKConfig = Stage2SdkConfig


class Stage2Envelope(BridgeClient[TNative], Generic[TNative]):
    """Generic Stage 2 envelope combining BridgeClient (.native + audit) with Stage2SdkConfig."""

    def __init__(
        self,
        native_client: TNative,
        *,
        config: Stage2SdkConfig | None = None,
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
    ) -> None:
        resolved_cfg = config if config is not None else Stage2SdkConfig()
        resolved_mode = schema_mode if schema_mode is not None else resolved_cfg.schema_mode
        super().__init__(
            native_client,
            schema_mode=resolved_mode,
            bound_audit_actor=bound_audit_actor,
        )
        self._config = resolved_cfg

    @property
    def config(self) -> Stage2SdkConfig:
        return self._config

    def _clone_with_actor(self, actor: AuditActor) -> Self:
        return type(self)(
            self._native,
            config=self._config,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
        )

    def invoke(
        self,
        operation: str,
        handler: Callable[[TNative, AuditHeaders], TResult],
        *,
        trace_id: str = "",
    ) -> TResult:
        headers = self.build_audit_headers(src_op=operation, trace_id=trace_id)
        return handler(self.native, headers)
