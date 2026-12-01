"""Flat-package compatibility alias for ``cloud_migration_bridges.core``."""

from __future__ import annotations

from cloud_migration_bridges.core import *  # noqa: F403
from cloud_migration_bridges.core import (
    AuditActor,
    AuditActorScope,
    AuthMode,
    SchemaMode,
    __all__ as _CORE_ALL,
    audit_actor_context,
)
from cloud_migration_bridges.core.client import _coerce_actor

DEFAULT_SCHEMA_MODE: SchemaMode = SchemaMode.BILINGUAL_NATIVE


def with_audit_actor(
    actor: AuditActor | str | None = None,
    *,
    oid: str = "",
    reason: str = "",
    oidc_token: str = "",
    tenant: str = "",
    src_op: str = "",
    trace_id: str = "",
    auth_mode: AuthMode | str = AuthMode.FEDERATED_PRINCIPAL,
    actor_verified: bool = False,
    cloud: str = "",
    arn: str = "",
    access_key_id: str = "",
) -> AuditActorScope[AuditActor]:
    """Open a standalone sync/async AuditActorScope from actor fields or an AuditActor."""
    resolved = _coerce_actor(
        actor,
        oid=oid,
        reason=reason,
        oidc_token=oidc_token,
        tenant=tenant,
        src_op=src_op,
        trace_id=trace_id,
        auth_mode=auth_mode,
        actor_verified=actor_verified,
        cloud=cloud,
        arn=arn,
        access_key_id=access_key_id,
    )
    return audit_actor_context(resolved)


__all__ = [*_CORE_ALL, "DEFAULT_SCHEMA_MODE", "with_audit_actor"]
