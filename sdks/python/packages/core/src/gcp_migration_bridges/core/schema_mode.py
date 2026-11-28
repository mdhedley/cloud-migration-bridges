"""SchemaMode and bridge companion metadata helpers matching Stage 1 bridgecore/codec."""

from __future__ import annotations

import os
from collections.abc import Mapping
from enum import StrEnum
from typing import TypeVar

from ._whitespace import trim_go_space

V = TypeVar("V")

ENV_SCHEMA_MODE = "SCHEMA_MODE"
ENV_DATA_MODE = "DATA_MODE"
ENV_MESSAGE_MODE = "MESSAGE_MODE"

META_BRIDGE_META = "_bridge_meta"
META_BRIDGE_TYPES = "_bridge_types"
META_HEADER_PREFIX = "x-bridge-"
META_HEADER_SCHEMA_MODE = "x-bridge-schema-mode"
META_HEADER_ACTOR_TOKEN = "X-Bridge-Actor-Token"
META_HEADER_AUDIT_ACTOR = "x-bridge-audit-actor"
META_HEADER_SOURCE_OP = "x-bridge-source-op"
META_HEADER_ENCODING = "x-bridge-encoding"
META_HEADER_VERSION = "x-bridge-version"


class SchemaMode(StrEnum):
    """Controls native bilingual vs strict lossless wire envelope storage."""

    BILINGUAL_NATIVE = "BILINGUAL_NATIVE"
    STRICT_ENVELOPE = "STRICT_ENVELOPE"

    @property
    def is_bilingual_native(self) -> bool:
        return self == SchemaMode.BILINGUAL_NATIVE

    @property
    def is_strict_envelope(self) -> bool:
        return self == SchemaMode.STRICT_ENVELOPE


def parse_schema_mode(raw: str | SchemaMode | None) -> SchemaMode:
    """Parse a schema mode string case-insensitively.

    Empty/whitespace/None defaults to BILINGUAL_NATIVE. Any unknown value raises
    ValueError (fail-closed).
    """
    if isinstance(raw, SchemaMode):
        return raw
    if raw is None:
        return SchemaMode.BILINGUAL_NATIVE
    trimmed = trim_go_space(raw).upper()
    if trimmed == "":
        return SchemaMode.BILINGUAL_NATIVE
    if trimmed == SchemaMode.BILINGUAL_NATIVE.value:
        return SchemaMode.BILINGUAL_NATIVE
    if trimmed == SchemaMode.STRICT_ENVELOPE.value:
        return SchemaMode.STRICT_ENVELOPE
    raise ValueError(
        f"invalid schema mode {raw!r} "
        f"(expected {SchemaMode.BILINGUAL_NATIVE.value} or {SchemaMode.STRICT_ENVELOPE.value})"
    )


def schema_mode_from_env(environ: Mapping[str, str] | None = None) -> SchemaMode:
    """Resolve SchemaMode with strict precedence SCHEMA_MODE -> DATA_MODE -> MESSAGE_MODE.

    If the highest-precedence non-empty variable contains an invalid value, this
    raises ValueError immediately rather than falling through.
    """
    env = os.environ if environ is None else environ
    for key in (ENV_SCHEMA_MODE, ENV_DATA_MODE, ENV_MESSAGE_MODE):
        raw = env.get(key)
        if raw is not None and trim_go_space(raw) != "":
            try:
                return parse_schema_mode(raw)
            except ValueError as exc:
                raise ValueError(f"{key}: {exc}") from exc
    return SchemaMode.BILINGUAL_NATIVE


def is_bridge_metadata_key(key: str) -> bool:
    """Return True iff key is _bridge_meta, _bridge_types, or case-insensitive x-bridge-*."""
    if key == META_BRIDGE_META or key == META_BRIDGE_TYPES:
        return True
    return key.lower().startswith(META_HEADER_PREFIX)


def format_bridge_header(name: str) -> str:
    """Normalize header name to lowercase 'x-bridge-<suffix>' without duplicating prefix."""
    lower = trim_go_space(name).lower()
    if lower.startswith(META_HEADER_PREFIX):
        lower = lower[len(META_HEADER_PREFIX) :]
    return f"{META_HEADER_PREFIX}{lower}"


def strip_bridge_metadata(mapping: Mapping[str, V]) -> dict[str, V]:
    """Return a shallow copy of mapping with all internal bridge metadata keys removed."""
    return {k: v for k, v in mapping.items() if not is_bridge_metadata_key(k)}
