"""Mixed-endian .NET Guid (LE4+LE2+LE2+BE8) codec matching AMQP 1.0 delivery-tag."""

from __future__ import annotations

import uuid


def uuid_to_dotnet_guid_bytes(value: str | uuid.UUID) -> bytes:
    u = value if isinstance(value, uuid.UUID) else uuid.UUID(str(value))
    return u.bytes_le


def dotnet_guid_bytes_to_uuid(raw: bytes) -> uuid.UUID:
    if len(raw) != 16:
        raise ValueError(f".NET Guid must be exactly 16 bytes, got {len(raw)}")
    return uuid.UUID(bytes_le=raw)


def format_dotnet_guid(raw: bytes) -> str:
    return str(dotnet_guid_bytes_to_uuid(raw))


def parse_dotnet_guid(text: str) -> bytes:
    cleaned = text.strip()
    if cleaned.startswith("{") and cleaned.endswith("}"):
        cleaned = cleaned[1:-1]
    return uuid.UUID(cleaned).bytes_le
