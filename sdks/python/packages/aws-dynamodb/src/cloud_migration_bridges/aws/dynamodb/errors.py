"""DynamoDB-shaped error hierarchy for Stage 2 Python aws-dynamodb SDK."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True, slots=True)
class CancellationReason:
    code: str
    message: str = ""
    item: dict[str, dict[str, Any]] | None = None


class DynamoDBBridgeError(Exception):
    """Base error matching AWS DynamoDB exception structure (`ClientError`-compatible)."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        http_status: int = 400,
        error_origin: str = "",
        item: dict[str, dict[str, Any]] | None = None,
        cancellation_reasons: list[CancellationReason] | None = None,
    ) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.http_status = http_status
        self.error_origin = error_origin
        self.item = item
        self.cancellation_reasons = cancellation_reasons or []
        self.response: dict[str, Any] = {
            "Error": {"Code": code, "Message": message},
            "ResponseMetadata": {"HTTPStatusCode": http_status},
        }
        if item is not None:
            self.response["Item"] = item
        if self.cancellation_reasons:
            self.response["CancellationReasons"] = [
                {
                    "Code": r.code,
                    **({"Message": r.message} if r.message else {}),
                    **({"Item": r.item} if r.item is not None else {}),
                }
                for r in self.cancellation_reasons
            ]


class ValidationException(DynamoDBBridgeError):
    def __init__(self, message: str, *, error_origin: str = "") -> None:
        super().__init__("ValidationException", message, http_status=400, error_origin=error_origin)


class ConditionalCheckFailedException(DynamoDBBridgeError):
    def __init__(
        self,
        message: str = "The conditional request failed",
        *,
        item: dict[str, dict[str, Any]] | None = None,
    ) -> None:
        super().__init__("ConditionalCheckFailedException", message, http_status=400, item=item)


class TransactionCanceledException(DynamoDBBridgeError):
    def __init__(
        self,
        message: str = "Transaction cancelled",
        *,
        cancellation_reasons: list[CancellationReason] | None = None,
    ) -> None:
        super().__init__(
            "TransactionCanceledException",
            message,
            http_status=400,
            cancellation_reasons=cancellation_reasons,
        )


class ResourceNotFoundException(DynamoDBBridgeError):
    def __init__(self, message: str = "Requested resource not found") -> None:
        super().__init__("ResourceNotFoundException", message, http_status=400)


class IdempotentParameterMismatchException(DynamoDBBridgeError):
    def __init__(self, message: str = "ClientRequestToken reused with different parameters") -> None:
        super().__init__("IdempotentParameterMismatchException", message, http_status=400)
