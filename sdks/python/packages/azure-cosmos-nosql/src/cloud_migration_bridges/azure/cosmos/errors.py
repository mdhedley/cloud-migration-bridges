"""Error types for Stage 2 Azure Cosmos DB NoSQL & Azure Table API bridge."""

from __future__ import annotations

from typing import Any


class CosmosBridgeError(Exception):
    """Base error matching CosmosHttpResponseError semantics."""

    def __init__(self, status_code: int, code: str, message: str, *, sub_status: int = 0) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.sub_status = sub_status
        self.message = message


class CosmosResourceNotFoundError(CosmosBridgeError):
    def __init__(self, message: str = "Resource not found", *, sub_status: int = 0) -> None:
        super().__init__(404, "NotFound", message, sub_status=sub_status)


class CosmosResourceExistsError(CosmosBridgeError):
    def __init__(self, message: str = "Entity with the specified id already exists") -> None:
        super().__init__(409, "Conflict", message, sub_status=0)


class CosmosPreconditionFailedError(CosmosBridgeError):
    def __init__(self, message: str = "One of the specified pre-conditions is not met") -> None:
        super().__init__(412, "PreconditionFailed", message, sub_status=0)


class CosmosBadRequestError(CosmosBridgeError):
    def __init__(self, message: str = "Bad request") -> None:
        super().__init__(400, "BadRequest", message, sub_status=0)


class CosmosRequestEntityTooLargeError(CosmosBridgeError):
    def __init__(self, message: str = "Request size is too large") -> None:
        super().__init__(413, "RequestEntityTooLarge", message, sub_status=0)


class CosmosBatchError(CosmosBridgeError):
    def __init__(self, message: str, results: list[dict[str, Any]], failed_status: int = 412) -> None:
        super().__init__(failed_status, "TransactionalBatchFailed", message)
        self.results = results


class TableBridgeError(Exception):
    """Error matching Azure Data Tables HttpResponseError / TableTransactionError."""

    def __init__(self, status_code: int, error_code: str, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.error_code = error_code
        self.message = message
