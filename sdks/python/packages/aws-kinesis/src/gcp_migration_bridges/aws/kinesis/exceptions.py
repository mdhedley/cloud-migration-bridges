"""Typed AWS Kinesis Data Streams exceptions mapped cleanly from Cloud Pub/Sub."""

from __future__ import annotations

from google.api_core import exceptions as gcp_exceptions
from google.cloud.pubsub_v1.publisher.exceptions import PublishToPausedOrderingKeyException


class KinesisBridgeError(Exception):
    """Base error raised by KinesisBridgeClient."""

    def __init__(self, code: str, message: str, *, status_code: int = 400) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.status_code = status_code


class ValidationException(KinesisBridgeError):
    def __init__(self, message: str) -> None:
        super().__init__("ValidationException", message, status_code=400)


class InvalidArgumentException(KinesisBridgeError):
    def __init__(self, message: str) -> None:
        super().__init__("InvalidArgumentException", message, status_code=400)


class ResourceNotFoundException(KinesisBridgeError):
    def __init__(self, message: str = "Stream or consumer was not found.") -> None:
        super().__init__("ResourceNotFoundException", message, status_code=400)


class ResourceInUseException(KinesisBridgeError):
    def __init__(self, message: str = "Resource is already in use.") -> None:
        super().__init__("ResourceInUseException", message, status_code=400)


class ExpiredIteratorException(KinesisBridgeError):
    def __init__(self, message: str = "ShardIterator has expired.") -> None:
        super().__init__("ExpiredIteratorException", message, status_code=400)


class ProvisionedThroughputExceededException(KinesisBridgeError):
    def __init__(self, message: str = "Rate exceeded for shard or ordering key.") -> None:
        super().__init__("ProvisionedThroughputExceededException", message, status_code=400)


class AccessDeniedException(KinesisBridgeError):
    def __init__(self, message: str = "Access denied.") -> None:
        super().__init__("AccessDeniedException", message, status_code=400)


class TransientServiceException(KinesisBridgeError):
    """Raised on transient Cloud Pub/Sub failures (Unavailable / DeadlineExceeded / RetryError)."""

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
    """Map GoogleAPIError cleanly, unwrapping RetryError to 503 ServiceUnavailable."""
    if isinstance(exc, KinesisBridgeError):
        return exc
    if isinstance(exc, PublishToPausedOrderingKeyException):
        ordering_key = getattr(exc, "ordering_key", "")
        return TransientServiceException(
            "ServiceUnavailable",
            f"Ordering key {ordering_key!r} is paused.",
            cause=exc,
        )
    if isinstance(exc, gcp_exceptions.RetryError):
        cause = getattr(exc, "cause", None)
        if isinstance(cause, BaseException) and cause is not exc:
            return map_pubsub_error(cause)
        return TransientServiceException("ServiceUnavailable", str(exc), cause=exc)
    if isinstance(exc, gcp_exceptions.NotFound):
        return ResourceNotFoundException(str(exc))
    if isinstance(exc, gcp_exceptions.AlreadyExists):
        return ResourceInUseException(str(exc))
    if isinstance(exc, gcp_exceptions.PermissionDenied | gcp_exceptions.Unauthenticated):
        return AccessDeniedException(str(exc))
    if isinstance(exc, gcp_exceptions.InvalidArgument | gcp_exceptions.FailedPrecondition):
        return InvalidArgumentException(str(exc))
    if isinstance(exc, gcp_exceptions.ResourceExhausted):
        return ProvisionedThroughputExceededException(str(exc))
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
        return TransientServiceException("InternalFailure", str(exc), cause=exc)
    return exc
