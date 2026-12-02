"""Error types for Stage 2 Azure Cosmos DB NoSQL & Azure Table API bridge."""

from __future__ import annotations

from typing import Any

from cloud_migration_bridges.core import WasmKernelError


class CosmosBridgeError(Exception):
    """Base error matching CosmosHttpResponseError semantics."""

    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        *,
        sub_status: int = 0,
        error_origin: str = "",
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.sub_status = sub_status
        self.error_origin = error_origin
        self.message = message


class CosmosResourceNotFoundError(CosmosBridgeError):
    def __init__(
        self,
        message: str = "Resource not found",
        *,
        sub_status: int = 0,
        error_origin: str = "",
    ) -> None:
        super().__init__(404, "NotFound", message, sub_status=sub_status, error_origin=error_origin)


class CosmosResourceExistsError(CosmosBridgeError):
    def __init__(
        self,
        message: str = "Entity with the specified id already exists",
        *,
        error_origin: str = "",
    ) -> None:
        super().__init__(409, "Conflict", message, sub_status=0, error_origin=error_origin)


class CosmosPreconditionFailedError(CosmosBridgeError):
    def __init__(
        self,
        message: str = "One of the specified pre-conditions is not met",
        *,
        error_origin: str = "",
    ) -> None:
        super().__init__(412, "PreconditionFailed", message, sub_status=0, error_origin=error_origin)


class CosmosBadRequestError(CosmosBridgeError):
    def __init__(
        self,
        message: str = "Bad request",
        *,
        sub_status: int = 0,
        error_origin: str = "",
    ) -> None:
        super().__init__(400, "BadRequest", message, sub_status=sub_status, error_origin=error_origin)


class CosmosRequestEntityTooLargeError(CosmosBridgeError):
    def __init__(
        self,
        message: str = "Request size is too large",
        *,
        error_origin: str = "",
    ) -> None:
        super().__init__(413, "RequestEntityTooLarge", message, sub_status=0, error_origin=error_origin)


class CosmosBatchError(CosmosBridgeError):
    def __init__(self, message: str, results: list[dict[str, Any]], failed_status: int = 412) -> None:
        super().__init__(failed_status, "TransactionalBatchFailed", message)
        self.results = results


class TableBridgeError(Exception):
    """Error matching Azure Data Tables HttpResponseError / TableTransactionError."""

    def __init__(
        self,
        status_code: int,
        error_code: str,
        message: str,
        *,
        error_origin: str = "",
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.error_code = error_code
        self.error_origin = error_origin
        self.message = message


def map_wasm_error_to_cosmos(exc: WasmKernelError) -> CosmosBridgeError:
    """Map WasmKernelError to the exact CosmosBridgeError subclass, substatus, and error_origin."""
    status = exc.http_status
    sub = exc.sub_status if exc.has_sub_status or exc.sub_status else 0
    origin = exc.error_origin
    msg = exc.message or exc.code
    if status == 404:
        return CosmosResourceNotFoundError(msg, sub_status=sub, error_origin=origin)
    if status == 409:
        return CosmosResourceExistsError(msg, error_origin=origin)
    if status == 412:
        return CosmosPreconditionFailedError(msg, error_origin=origin)
    if status == 413:
        return CosmosRequestEntityTooLargeError(msg, error_origin=origin)
    if status == 400:
        return CosmosBadRequestError(msg, sub_status=sub, error_origin=origin)
    return CosmosBridgeError(
        status,
        exc.code or "BadRequest",
        msg,
        sub_status=sub,
        error_origin=origin,
    )


def map_wasm_error_to_table(exc: WasmKernelError) -> TableBridgeError:
    """Map WasmKernelError to TableBridgeError preserving error_origin."""
    return TableBridgeError(
        exc.http_status,
        exc.code or "InvalidInput",
        exc.message or exc.code,
        error_origin=exc.error_origin,
    )
