"""Stateless HMAC-signed SQS ReceiptHandle codec (AQEBv1.<b64url>.<16hex>)."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
from dataclasses import dataclass

from .exceptions import ReceiptHandleIsInvalidException

RECEIPT_PREFIX = "AQEBv1."


@dataclass(frozen=True, slots=True)
class ReceiptPayload:
    sub_short_id: str
    lease_uuid: str
    expires_epoch_ms: int
    ack_id: str


class ReceiptCodec:
    """Signs and validates SQS receipt handles without shared cluster memory."""

    def __init__(self, secret: bytes | str) -> None:
        raw = secret.encode("utf-8") if isinstance(secret, str) else bytes(secret)
        if not raw:
            raise ValueError("receipt HMAC secret must be non-empty")
        self._secret = raw

    def encode(self, payload: ReceiptPayload) -> str:
        raw = json.dumps(
            {
                "s": payload.sub_short_id,
                "l": payload.lease_uuid,
                "e": payload.expires_epoch_ms,
                "a": payload.ack_id,
            },
            separators=(",", ":"),
            sort_keys=True,
        ).encode("utf-8")
        b64 = base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")
        sig = hmac.new(self._secret, b64.encode("ascii"), hashlib.sha256).hexdigest()[:16]
        return f"{RECEIPT_PREFIX}{b64}.{sig}"

    def decode(self, handle: str, expected_sub_short_id: str = "") -> ReceiptPayload:
        if not handle or not handle.startswith(RECEIPT_PREFIX):
            raise ReceiptHandleIsInvalidException("ReceiptHandle must begin with AQEBv1.")
        rest = handle[len(RECEIPT_PREFIX) :]
        parts = rest.split(".", 1)
        if len(parts) != 2 or not parts[0] or len(parts[1]) != 16:
            raise ReceiptHandleIsInvalidException("Malformed ReceiptHandle.")
        b64, sig = parts
        expected_sig = hmac.new(self._secret, b64.encode("ascii"), hashlib.sha256).hexdigest()[:16]
        if not hmac.compare_digest(sig, expected_sig):
            raise ReceiptHandleIsInvalidException("ReceiptHandle signature mismatch.")
        padded = b64 + "=" * (-len(b64) % 4)
        try:
            doc = json.loads(base64.urlsafe_b64decode(padded).decode("utf-8"))
        except Exception as exc:
            raise ReceiptHandleIsInvalidException("Corrupt ReceiptHandle payload.") from exc

        sub = str(doc.get("s", ""))
        ack = str(doc.get("a", ""))
        if not sub or not ack:
            raise ReceiptHandleIsInvalidException("Incomplete ReceiptHandle payload.")
        if expected_sub_short_id and sub != expected_sub_short_id:
            raise ReceiptHandleIsInvalidException("ReceiptHandle does not belong to this queue.")
        return ReceiptPayload(
            sub_short_id=sub,
            lease_uuid=str(doc.get("l", "")),
            expires_epoch_ms=int(doc.get("e", 0)),
            ack_id=ack,
        )
