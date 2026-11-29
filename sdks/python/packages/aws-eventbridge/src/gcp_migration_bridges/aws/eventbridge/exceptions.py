"""AWS EventBridge domain exceptions for Stage 2 Python bridge client."""

from __future__ import annotations

from google.api_core import exceptions as gcp_exceptions


class EventBridgeError(Exception):
    """Base error raised by EventBridgeClient."""

    def __init__(self, code: str, message: str, *, status_code: int = 400) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.status_code = status_code


class ValidationException(EventBridgeError):
    def __init__(self, message: str) -> None:
        super().__init__("ValidationException", message, status_code=400)


class InvalidEventPatternException(EventBridgeError):
    def __init__(self, message: str) -> None:
        super().__init__("InvalidEventPatternException", message, status_code=400)


class ResourceNotFoundException(EventBridgeError):
    def __init__(self, message: str = "Event bus does not exist.") -> None:
        super().__init__("ResourceNotFoundException", message, status_code=400)


class AccessDeniedException(EventBridgeError):
    def __init__(self, message: str = "Access denied.") -> None:
        super().__init__("AccessDeniedException", message, status_code=403)


class TransientServiceException(EventBridgeError):
    def __init__(self, code: str, message: str, cause: BaseException | None = None) -> None:
        super().__init__(code, message, status_code=503)
        self.__cause__ = cause


def is_already_exists_error(exc: BaseException) -> bool:
    if isinstance(exc, gcp_exceptions.AlreadyExists):
        return True
    code = getattr(exc, "code", None)
    if callable(code):
        try:
            code = code()
        except Exception:
            code = None
    if code == 6:
        return True
    val = getattr(code, "value", None)
    if isinstance(val, tuple) and val and val[0] == 6:
        return True
    return str(code) == "StatusCode.ALREADY_EXISTS"


def map_pubsub_error(exc: BaseException) -> BaseException:
    if isinstance(exc, EventBridgeError):
        return exc
    if isinstance(exc, gcp_exceptions.NotFound):
        return ResourceNotFoundException(str(exc))
    if isinstance(exc, gcp_exceptions.PermissionDenied | gcp_exceptions.Unauthenticated):
        return AccessDeniedException(str(exc))
    if isinstance(exc, gcp_exceptions.InvalidArgument | gcp_exceptions.FailedPrecondition):
        return ValidationException(str(exc))
    if isinstance(
        exc,
        gcp_exceptions.ServiceUnavailable
        | gcp_exceptions.DeadlineExceeded
        | gcp_exceptions.InternalServerError
        | gcp_exceptions.TooManyRequests
        | gcp_exceptions.Aborted,
    ):
        return TransientServiceException("ServiceUnavailable", str(exc), cause=exc)
    if isinstance(exc, gcp_exceptions.GoogleAPIError):
        return TransientServiceException("InternalException", str(exc), cause=exc)
    return exc
