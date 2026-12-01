"""Tests for Stage2SdkConfig and Stage2Envelope in cloud_migration_bridges.core."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from cloud_migration_bridges.core import (
    AuditActor,
    SchemaMode,
    Stage2Envelope,
    Stage2SDKConfig,
    Stage2SdkConfig,
)


class _StubNativeClient:
    def ping(self) -> str:
        return "ok"


def test_stage2_sdk_config_defaults_and_loaders(tmp_path: Path) -> None:
    assert Stage2SDKConfig is Stage2SdkConfig
    defaults = Stage2SdkConfig()
    assert defaults.bridge_slug == ""
    assert defaults.region == "us-central1"
    assert defaults.schema_mode == "BILINGUAL_NATIVE"
    assert defaults.auth_mode == "FEDERATED_PRINCIPAL"
    assert defaults.audit_profile == "mutations_and_denials"
    assert defaults.audit_schema_version == "bridge.audit.v1"
    assert defaults.immutable_audit_retention_days == 365

    cfg_path = tmp_path / "stage2_sdk_config.json"
    cfg_path.write_text(
        json.dumps(
            {
                "bridge_slug": "aws-eventbridge",
                "project_id": "file-proj",
                "region": "us-east1",
                "schema_mode": "STRICT_ENVELOPE",
                "audit_log_raw_keys": True,
                "auto_provision_dev": True,
                "immutable_audit_retention_days": 730,
                "direct_path_enabled": True,
                "gcp_resource_ids": {"bus": "events-bus"},
                "labels": {"env": "staging"},
                "extra": {"shards": 2},
            }
        ),
        encoding="utf-8",
    )
    loaded = Stage2SdkConfig.from_json_file(cfg_path)
    assert loaded.bridge_slug == "aws-eventbridge"
    assert loaded.project_id == "file-proj"
    assert loaded.region == "us-east1"
    assert loaded.schema_mode == "STRICT_ENVELOPE"
    assert loaded.audit_log_raw_keys is True
    assert loaded.auto_provision_dev is True
    assert loaded.immutable_audit_retention_days == 730
    assert loaded.direct_path_enabled is True
    assert loaded.gcp_resource_ids == {"bus": "events-bus"}
    assert loaded.labels == {"env": "staging"}
    assert loaded.extra == {"shards": 2}

    env_cfg = Stage2SdkConfig.from_env(
        {
            "BRIDGE_SLUG": "aws-kinesis",
            "GCP_PROJECT_ID": "env-proj",
            "GCP_REGION": "europe-west1",
            "NAME_PREFIX": "orders",
            "BACKEND_PROFILE": "pubsub",
            "AUDIT_LOG_RAW_KEYS": "yes",
            "AUTO_PROVISION_DEV": "1",
            "IMMUTABLE_AUDIT_RETENTION_DAYS": "90",
            "DIRECT_PATH_ENABLED": "true",
        }
    )
    assert env_cfg.bridge_slug == "aws-kinesis"
    assert env_cfg.project_id == "env-proj"
    assert env_cfg.region == "europe-west1"
    assert env_cfg.name_prefix == "orders"
    assert env_cfg.backend_profile == "pubsub"
    assert env_cfg.audit_log_raw_keys is True
    assert env_cfg.auto_provision_dev is True
    assert env_cfg.immutable_audit_retention_days == 90
    assert env_cfg.direct_path_enabled is True

    json_env_cfg = Stage2SdkConfig.from_env(
        {"STAGE2_SDK_CONFIG_JSON": json.dumps({"bridge_slug": "azure-eventgrid", "project_id": "json-env"})}
    )
    assert json_env_cfg.bridge_slug == "azure-eventgrid"
    assert json_env_cfg.project_id == "json-env"

    with pytest.raises(ValueError, match="object"):
        Stage2SdkConfig.from_json("[]")


def test_stage2_envelope_native_and_audit() -> None:
    native = _StubNativeClient()
    cfg = Stage2SdkConfig.from_dict(
        {
            "bridge_slug": "aws-eventbridge",
            "project_id": "demo-project",
            "schema_mode": "STRICT_ENVELOPE",
            "gcp_resource_ids": {"primary": "res-1"},
        }
    )
    env = Stage2Envelope(native, config=cfg)
    assert env.native is native
    assert env.native.ping() == "ok"
    assert env.schema_mode == SchemaMode.STRICT_ENVELOPE
    assert env.config.gcp_resource_ids == {"primary": "res-1"}

    with env.with_audit_actor(AuditActor(actor="user:alice@example.com", reason="unit-test")):
        seen = env.invoke("PutEvents", lambda n, h: (n.ping(), h.request_reason), trace_id="trace-1")
    assert seen[0] == "ok"
    assert "actor=user:alice@example.com" in seen[1]

    bound = env.for_audit_actor(AuditActor(actor="bound@example.com", reason="bound"))
    assert bound.native is native
    assert "actor=bound@example.com" in bound.build_audit_headers(src_op="Publish").request_reason
