"""BridgeClient[TNative] with .native escape hatch and scoped audit actor propagation."""

from __future__ import annotations

from typing import Generic, Self, TypeVar

from .audit import (
    DEFAULT_MAX_REQUEST_REASON_LEN,
    AuditActor,
    AuditHeaders,
    AuthMode,
    build_audit_headers,
)
from .context import AuditActorScope, current_audit_actor
from .schema_mode import SchemaMode, parse_schema_mode

TNative = TypeVar("TNative")


def _coerce_actor(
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
) -> AuditActor:
    if isinstance(actor, AuditActor):
        return actor
    resolved_mode = AuthMode(auth_mode) if isinstance(auth_mode, str) else auth_mode
    return AuditActor(
        actor=actor or "",
        oid=oid,
        reason=reason,
        oidc_token=oidc_token,
        tenant=tenant,
        src_op=src_op,
        trace_id=trace_id,
        auth_mode=resolved_mode,
        actor_verified=actor_verified,
        cloud=cloud,
        arn=arn,
        access_key_id=access_key_id,
    )


class BridgeClient(Generic[TNative]):
    """Base Stage 2 wrapper exposing `.native`, `SchemaMode`, and audit actor scoping."""

    def __init__(
        self,
        native_client: TNative,
        *,
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
    ) -> None:
        self._native = native_client
        self._schema_mode = parse_schema_mode(schema_mode)
        self._bound_audit_actor = bound_audit_actor

    @property
    def native(self) -> TNative:
        """Stage 3 escape hatch returning the wrapped first-party GCP client."""
        return self._native

    @property
    def schema_mode(self) -> SchemaMode:
        return self._schema_mode

    @property
    def bound_audit_actor(self) -> AuditActor | None:
        return self._bound_audit_actor

    def effective_audit_actor(self) -> AuditActor | None:
        """Return active ambient actor if set, falling back to bound_audit_actor."""
        ambient = current_audit_actor()
        return ambient if ambient is not None else self._bound_audit_actor

    def with_audit_actor(
        self,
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
    ) -> AuditActorScope[Self]:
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
        return AuditActorScope(self, resolved)

    def _clone_with_actor(self, actor: AuditActor) -> Self:
        return type(self)(
            self._native,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
        )

    def for_audit_actor(
        self,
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
    ) -> Self:
        """Return an immutable view sharing `.native` with a pinned AuditActor."""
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
        return self._clone_with_actor(resolved)

    def build_audit_headers(
        self,
        *,
        src_op: str = "",
        gcs_src_op: str = "",
        trace_id: str = "",
        table: str = "",
        collection: str = "",
        max_reason_len: int = DEFAULT_MAX_REQUEST_REASON_LEN,
        actor: AuditActor | None = None,
    ) -> AuditHeaders:
        eff_actor = actor if actor is not None else self.effective_audit_actor()
        return build_audit_headers(
            actor=eff_actor,
            src_op=src_op,
            gcs_src_op=gcs_src_op,
            trace_id=trace_id,
            table=table,
            collection=collection,
            max_reason_len=max_reason_len,
        )
