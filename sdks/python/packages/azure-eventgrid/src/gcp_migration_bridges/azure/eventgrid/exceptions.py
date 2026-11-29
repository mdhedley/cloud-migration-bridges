"""Typed Event Grid exceptions mapped cleanly from gRPC / GCP errors."""

from __future__ import annotations

from google.api_core import exceptions as api_exceptions


class EventGridBridgeError(Exception):
    """Base error for Stage 2 Azure Event Grid wrapper operations."""

    def __init__(self, message: str, *, code: str = "InternalServerError", status_code: int = 500) -> None:
        super().__init__(message)
        self.code = code
        self.status_code = status_code


class ValidationError(EventGridBridgeError):
    def __init__(self, message: str, *, code: str = "BadRequest") -> None:
        super().__init__(message, code=code, status_code=400)


class PayloadTooLargeError(EventGridBridgeError):
    def __init__(self, message: str) -> None:
        super().__init__(message, code="PayloadTooLarge", status_code=413)


class ResourceNotFoundError(EventGridBridgeError):
    def __init__(self, message: str) -> None:
        super().__init__(message, code="ResourceNotFound", status_code=404)


class UnauthorizedError(EventGridBridgeError):
    def __init__(self, message: str) -> None:
        super().__init__(message, code="Unauthorized", status_code=401)


class ForbiddenError(EventGridBridgeError):
    def __init__(self, message: str) -> None:
        super().__init__(message, code="Forbidden", status_code=403)


class TokenLostError(EventGridBridgeError):
    def __init__(self, message: str = "Lock token has expired or is invalid.") -> None:
        super().__init__(message, code="TokenLost", status_code=404)


class TransientServiceError(EventGridBridgeError):
    def __init__(self, message: str, *, code: str = "ServiceUnavailable", status_code: int = 503) -> None:
        super().__init__(message, code=code, status_code=status_code)


def is_already_exists_error(exc: BaseException) -> bool:
    return isinstance(exc, api_exceptions.AlreadyExists) or getattr(exc, "code", None) == 6


def map_gcp_error(exc: BaseException) -> EventGridBridgeError:
    if isinstance(exc, EventGridBridgeError):
        return exc
    if isinstance(exc, api_exceptions.RetryError):
        cause = getattr(exc, "cause", None)
        if isinstance(cause, BaseException) and cause is not exc:
            return map_gcp_error(cause)
        return TransientServiceError(str(exc))
    if isinstance(exc, api_exceptions.NotFound):
        return ResourceNotFoundError(str(exc))
    if isinstance(exc, api_exceptions.InvalidArgument):
        return ValidationError(str(exc))
    if isinstance(exc, api_exceptions.Unauthenticated):
        return UnauthorizedError(str(exc))
    if isinstance(exc, api_exceptions.PermissionDenied):
        return ForbiddenError(str(exc))
    if isinstance(exc, api_exceptions.ResourceExhausted):
        return TransientServiceError(str(exc), code="TooManyRequests", status_code=429)
    if isinstance(exc, (api_exceptions.ServiceUnavailable, api_exceptions.DeadlineExceeded, api_exceptions.Aborted)):
        return TransientServiceError(str(exc))
    return EventGridBridgeError(str(exc))
