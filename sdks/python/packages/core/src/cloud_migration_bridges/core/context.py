"""ContextVar-backed sync/async audit actor propagation for Python SDKs."""

from __future__ import annotations

from contextvars import ContextVar, Token
from typing import Generic, Literal, TypeVar

from .audit import AuditActor

TClient = TypeVar("TClient")

_CURRENT_AUDIT_ACTOR: ContextVar[AuditActor | None] = ContextVar(
    "cloud_migration_bridges_audit_actor", default=None
)


def current_audit_actor() -> AuditActor | None:
    """Return the active ambient AuditActor in the current async task or thread."""
    return _CURRENT_AUDIT_ACTOR.get()


class AuditActorScope(Generic[TClient]):
    """Dual sync/async context manager backed by contextvars.ContextVar.

    Supports nesting, asyncio task isolation, thread isolation, exception
    restoration, and idempotent __exit__/__aexit__.
    """

    def __init__(self, target: TClient, actor: AuditActor) -> None:
        self._target = target
        self._actor = actor
        self._tokens: list[Token[AuditActor | None]] = []

    def __enter__(self) -> TClient:
        self._tokens.append(_CURRENT_AUDIT_ACTOR.set(self._actor))
        return self._target

    def __exit__(self, exc_type: object, exc: object, tb: object) -> Literal[False]:
        if self._tokens:
            _CURRENT_AUDIT_ACTOR.reset(self._tokens.pop())
        return False

    async def __aenter__(self) -> TClient:
        return self.__enter__()

    async def __aexit__(self, exc_type: object, exc: object, tb: object) -> Literal[False]:
        return self.__exit__(exc_type, exc, tb)


def audit_actor_context(actor: AuditActor) -> AuditActorScope[AuditActor]:
    """Open a standalone sync/async audit actor scope without a BridgeClient."""
    return AuditActorScope(actor, actor)
