"""AWS-compatible SQS MD5 digest computation and internal attribute exclusion."""

from __future__ import annotations

import hashlib
import struct
from collections.abc import Mapping
from typing import Any

SQS_INTERNAL_ATTR_PREFIXES: tuple[str, ...] = (
    "_bridge_",
    "googclient_",
    "x-bridge-",
    "_t.",
    "_sqs_",
    "_dedup_id",
    "_dlq_",
)
SQS_INTERNAL_ATTR_EXACT: frozenset[str] = frozenset({"ce-actorsubject"})


def is_internal_sqs_attribute(name: str) -> bool:
    """Return True if an attribute key is internal bridge/PubSub metadata excluded from AWS MD5."""
    lower = name.lower()
    if lower in SQS_INTERNAL_ATTR_EXACT:
        return True
    return any(lower.startswith(prefix) for prefix in SQS_INTERNAL_ATTR_PREFIXES)


def strip_internal_attributes(attrs: Mapping[str, Any]) -> dict[str, Any]:
    """Return a copy of attrs excluding all internal bridge/PubSub/audit attributes."""
    return {k: v for k, v in attrs.items() if not is_internal_sqs_attribute(k)}


def md5_of_message_body(body: str) -> str:
    """Compute lowercase hex MD5 of UTF-8 message body."""
    return hashlib.md5(body.encode("utf-8")).hexdigest()


def _encode_len_prefixed_utf8(buf: bytearray, text: str) -> None:
    encoded = text.encode("utf-8")
    buf.extend(struct.pack(">I", len(encoded)))
    buf.extend(encoded)


def _encode_len_prefixed_bytes(buf: bytearray, data: bytes) -> None:
    buf.extend(struct.pack(">I", len(data)))
    buf.extend(data)


def md5_of_message_attributes(attrs: Mapping[str, Mapping[str, Any]]) -> str:
    """Compute AWS SQS MD5OfMessageAttributes, excluding internal attributes.

    Returns '' when zero user attributes remain (callers MUST omit MD5OfMessageAttributes).
    """
    user_keys = sorted(k for k in attrs if not is_internal_sqs_attribute(k))
    if not user_keys:
        return ""

    buf = bytearray()
    for name in user_keys:
        val = attrs[name]
        data_type = str(val.get("DataType", "String"))
        _encode_len_prefixed_utf8(buf, name)
        _encode_len_prefixed_utf8(buf, data_type)
        if data_type.startswith("Binary"):
            buf.append(2)
            raw = val.get("BinaryValue", b"")
            if isinstance(raw, str):
                raw_bytes = raw.encode("utf-8")
            else:
                raw_bytes = bytes(raw)
            _encode_len_prefixed_bytes(buf, raw_bytes)
        else:
            buf.append(1)
            str_val = str(val.get("StringValue", ""))
            _encode_len_prefixed_utf8(buf, str_val)

    return hashlib.md5(buf).hexdigest()
