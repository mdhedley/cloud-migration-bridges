"""Typed Azure Event Hubs exceptions mapped cleanly from Cloud Pub/Sub."""

from __future__ import annotations

from google.api_core import exceptions as gcp_exceptions
from google.cloud.pubsub_v1.publisher.exceptions import PublishToPausedOrderingKeyException


class EventHubError(Exception):
    """Base error raised by Stage 2 Event Hubs clients."""

    def __init__(self, code: str, message: str, *, status_code: int = 400) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.status_code = status_code


class MessageSizeExceededError(EventHubError):
    def __init__(self, message: str = "Event batch exceeds maximum size.") -> None:
        super().__init__("MessageSizeExceeded", message, status_code=413)


class EntityNotFoundError(EventHubError):
    def __init__(self, message: str = "Event Hub or consumer group not found.") -> None:
        super().__init__("MessagingEntityNotFound", message, status_code=404)


class EntityAlreadyExistsError(EventHubError):
    def __init__(self, message: str = "Event Hub or subscription already exists.") -> None:
        super().__init__("MessagingEntityAlreadyExists", message, status_code=409)


class InvalidArgumentError(EventHubError):
    def __init__(self, message: str) -> None:
        super().__init__("InvalidArgument", message, status_code=400)


class AccessDeniedError(EventHubError):
    def __init__(self, message: str = "Unauthorized access.") -> None:
        super().__init__("UnauthorizedAccess", message, status_code=403)


class ServiceBusyError(EventHubError):
    def __init__(self, message: str = "Rate exceeded or service busy.") -> None:
        super().__init__("ServiceBusy", message, status_code=429)


class ServiceCommunicationError(EventHubError):
    """Raised on transient Cloud Pub/Sub failures (503)."""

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
    """Map GoogleAPIError cleanly, unwrapping PublishToPausedOrderingKeyException and RetryError to 503."""
    if isinstance(exc, EventHubError):
        return exc
    if isinstance(exc, PublishToPausedOrderingKeyException):
        ordering_key = getattr(exc, "ordering_key", "")
        return ServiceCommunicationError(
            "ServiceUnavailable",
            f"Ordering key {ordering_key!r} is paused.",
            cause=exc,
        )
    if isinstance(exc, gcp_exceptions.RetryError):
        cause = getattr(exc, "cause", None)
        if isinstance(cause, BaseException) and cause is not exc:
            return map_pubsub_error(cause)
        return ServiceCommunicationError("ServiceUnavailable", str(exc), cause=exc)
    if isinstance(exc, gcp_exceptions.NotFound):
        return EntityNotFoundError(str(exc))
    if isinstance(exc, gcp_exceptions.AlreadyExists):
        return EntityAlreadyExistsError(str(exc))
    if isinstance(exc, gcp_exceptions.PermissionDenied | gcp_exceptions.Unauthenticated):
        return AccessDeniedError(str(exc))
    if isinstance(exc, gcp_exceptions.InvalidArgument | gcp_exceptions.FailedPrecondition):
        return InvalidArgumentError(str(exc))
    if isinstance(exc, gcp_exceptions.ResourceExhausted):
        return ServiceBusyError(str(exc))
    if isinstance(
        exc,
        gcp_exceptions.ServiceUnavailable
        | gcp_exceptions.DeadlineExceeded
        | gcp_exceptions.InternalServerError
        | gcp_exceptions.TooManyRequests
        | gcp_exceptions.Aborted,
    ):
        return ServiceCommunicationError("ServiceUnavailable", str(exc), cause=exc)
    if isinstance(exc, gcp_exceptions.GoogleAPIError):
        return ServiceCommunicationError("ServiceCommunicationProblem", str(exc), cause=exc)
    return exc
