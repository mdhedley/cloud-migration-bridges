"""Stage 2 ServerlessShimClient and common adapter types."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, Generic, Literal, TypeVar

from gcp_migration_bridges.core import (
    AuditActor,
    BridgeClient,
    SchemaMode,
    parse_schema_mode,
    schema_mode_from_env,
)

TNative = TypeVar("TNative")


@dataclass(frozen=True)
class NativeInvocation:
    """Raw GCP HTTP / CloudEvent context exposed via `.native` escape hatches."""

    method: str = "POST"
    path: str = "/"
    query_string: str = ""
    headers: Mapping[str, str] = field(default_factory=dict)
    body: bytes = b""
    cloud_event: Mapping[str, Any] | None = None
    trace_context: str = ""


@dataclass(frozen=True)
class HttpShimResponse:
    """Normalized HTTP response returned by Stage 2 adapters."""

    status_code: int
    headers: dict[str, str]
    body: bytes
    cookies: tuple[str, ...] = ()
    multi_value_headers: dict[str, list[str]] = field(default_factory=dict)


class ServerlessShimClient(BridgeClient[TNative], Generic[TNative]):
    """Stage 2 serverless adapter client exposing `.native`, `SchemaMode`, and audit actor scoping."""

    def __init__(
        self,
        native_client: TNative,
        *,
        project_id: str = "gcp-migration-bridges",
        region: str = "us-central1",
        aws_region: str = "us-east-1",
        aws_account_id: str = "000000000000",
        function_name: str = "serverless-runtime-shims",
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
        on_close: Callable[[], None] | None = None,
        _owns_close: bool = True,
    ) -> None:
        resolved_mode = (
            schema_mode_from_env()
            if schema_mode is None
            else (parse_schema_mode(schema_mode) if isinstance(schema_mode, str) else schema_mode)
        )
        super().__init__(native_client, schema_mode=resolved_mode, bound_audit_actor=bound_audit_actor)
        self._project_id = project_id
        self._region = region
        self._aws_region = aws_region
        self._aws_account_id = aws_account_id
        self._function_name = function_name
        self._on_close = on_close
        self._owns_close = _owns_close
        self._closed = False

    def _clone_with_actor(self, actor: AuditActor) -> ServerlessShimClient[TNative]:
        return ServerlessShimClient(
            self._native,
            project_id=self._project_id,
            region=self._region,
            aws_region=self._aws_region,
            aws_account_id=self._aws_account_id,
            function_name=self._function_name,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
            on_close=None,
            _owns_close=False,
        )

    def close(self) -> None:
        """Idempotently close parent-owned resources (no-op on actor-scoped clones)."""
        if not self._owns_close or self._closed:
            return
        self._closed = True
        if self._on_close is not None:
            self._on_close()

    def __enter__(self) -> ServerlessShimClient[TNative]:
        return self

    def __exit__(self, *_: object) -> Literal[False]:
        self.close()
        return False

    @property
    def project_id(self) -> str:
        return self._project_id

    @property
    def function_name(self) -> str:
        return self._function_name
