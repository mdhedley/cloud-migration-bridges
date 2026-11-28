"""Tests for the gcp_migration_bridges_core flat compatibility alias."""

from __future__ import annotations

import gcp_migration_bridges_core as compat_core
from gcp_migration_bridges.core import AuditActor, BridgeClient, SchemaMode


def test_compat_alias_exports_core_symbols() -> None:
    assert compat_core.SchemaMode is SchemaMode
    assert compat_core.BridgeClient is BridgeClient
    assert compat_core.AuditActor is AuditActor
    assert compat_core.DEFAULT_SCHEMA_MODE == SchemaMode.BILINGUAL_NATIVE


def test_compat_with_audit_actor_sets_context_and_redacts_token() -> None:
    secret_tok = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJhbGljZSJ9.SecretCompatSig999"
    with compat_core.with_audit_actor(
        actor="alice@corp.com",
        oidc_token=secret_tok,
        reason="compat-test",
    ) as active:
        assert isinstance(active, AuditActor)
        assert active.actor == "alice@corp.com"
        assert compat_core.current_audit_actor() == active
        assert "SecretCompatSig999" not in repr(active)
        assert "SecretCompatSig999" not in str(active)
    assert compat_core.current_audit_actor() is None
