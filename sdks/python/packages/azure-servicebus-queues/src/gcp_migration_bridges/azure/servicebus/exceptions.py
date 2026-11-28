"""Azure Service Bus & Queue Storage exceptions for Stage 2 Pub/Sub bridge clients."""

from __future__ import annotations

from google.api_core import exceptions as gcp_exceptions


class ServiceBusError(Exception):
    """Base error raised by Stage 2 ServiceBusClient / QueueClient."""

    def __init__(self, code: str, message: str, *, status_code: int = 400) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.status_code = status_code


class MessagingEntityNotFoundError(ServiceBusError):
    def __init__(self, message: str = "Messaging entity not found.") -> None:
        super().__init__("com.microsoft:MessagingEntityNotFoundError", message, status_code=404)


class MessageLockLostError(ServiceBusError):
    def __init__(self, message: str = "Message lock lost or already settled.") -> None:
        super().__init__("com.microsoft:MessageLockLostError", message, status_code=410)


class SessionCannotBeLockedError(ServiceBusError):
    def __init__(self, message: str = "Session cannot be locked.") -> None:
        super().__init__("com.microsoft:SessionCannotBeLockedError", message, status_code=409)


class MessageSizeExceededError(ServiceBusError):
    def __init__(self, message: str = "Message exceeds maximum size limit.") -> None:
        super().__init__("amqp:link:message-size-exceeded", message, status_code=413)


class AccessDeniedError(ServiceBusError):
    def __init__(self, message: str = "Access denied.") -> None:
        super().__init__("Unauthorized", message, status_code=403)


class InvalidArgumentError(ServiceBusError):
    def __init__(self, message: str) -> None:
        super().__init__("InvalidArgument", message, status_code=400)


class PopReceiptMismatchError(ServiceBusError):
    def __init__(self, message: str = "The specified pop receipt did not match.") -> None:
        super().__init__("PopReceiptMismatch", message, status_code=404)


class TransientServiceError(ServiceBusError):
    """Raised on transient Cloud Pub/Sub errors (Unavailable / DeadlineExceeded / Internal)."""

    def __init__(self, code: str, message: str, cause: BaseException | None = None) -> None:
        super().__init__(code, message, status_code=503)
        self.__cause__ = cause


def is_already_exists_error(exc: BaseException) -> bool:
    """Return True if exc represents Pub/Sub AlreadyExists (HTTP 409 / gRPC code 6)."""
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
    """Map GoogleAPIError cleanly; ALWAYS propagate unmapped/transient errors."""
    if isinstance(exc, ServiceBusError):
        return exc
    if isinstance(exc, gcp_exceptions.NotFound):
        return MessagingEntityNotFoundError(str(exc))
    if isinstance(exc, gcp_exceptions.PermissionDenied | gcp_exceptions.Unauthenticated):
        return AccessDeniedError(str(exc))
    if isinstance(exc, gcp_exceptions.InvalidArgument | gcp_exceptions.FailedPrecondition):
        return InvalidArgumentError(str(exc))
    if isinstance(
        exc,
        gcp_exceptions.ServiceUnavailable
        | gcp_exceptions.DeadlineExceeded
        | gcp_exceptions.InternalServerError
        | gcp_exceptions.TooManyRequests
        | gcp_exceptions.Aborted,
    ):
        return TransientServiceError("ServiceUnavailable", str(exc), cause=exc)
    if isinstance(exc, gcp_exceptions.GoogleAPIError):
        return TransientServiceError("InternalError", str(exc), cause=exc)
    return exc
