"""AWS SQS / SNS domain exceptions for Stage 2 Pub/Sub bridge clients."""

from __future__ import annotations

from google.api_core import exceptions as gcp_exceptions


class SqsSnsBridgeError(Exception):
    """Base error raised by SQSBridgeClient / SNSBridgeClient."""

    def __init__(self, code: str, message: str, *, status_code: int = 400) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.status_code = status_code


class InvalidParameterValueException(SqsSnsBridgeError):
    def __init__(self, message: str) -> None:
        super().__init__("InvalidParameterValue", message, status_code=400)


class BatchEntryIdsNotDistinctException(SqsSnsBridgeError):
    def __init__(self, message: str = "Batch entry Ids must be distinct.") -> None:
        super().__init__("BatchEntryIdsNotDistinct", message, status_code=400)


class BatchRequestTooLongException(SqsSnsBridgeError):
    def __init__(self, message: str = "Batch request exceeds 262144 bytes.") -> None:
        super().__init__("BatchRequestTooLong", message, status_code=400)


class EmptyBatchRequestException(SqsSnsBridgeError):
    def __init__(self, message: str = "Batch request must contain at least one entry.") -> None:
        super().__init__("EmptyBatchRequest", message, status_code=400)


class TooManyEntriesInBatchRequestException(SqsSnsBridgeError):
    def __init__(self, message: str = "Batch request must not exceed 10 entries.") -> None:
        super().__init__("TooManyEntriesInBatchRequest", message, status_code=400)


class QueueDoesNotExistException(SqsSnsBridgeError):
    def __init__(self, message: str = "The specified queue does not exist.") -> None:
        super().__init__("AWS.SimpleQueueService.NonExistentQueue", message, status_code=400)


class TopicNotFoundException(SqsSnsBridgeError):
    def __init__(self, message: str = "Topic does not exist.") -> None:
        super().__init__("NotFound", message, status_code=404)


class ReceiptHandleIsInvalidException(SqsSnsBridgeError):
    def __init__(self, message: str = "The input receipt handle is invalid.") -> None:
        super().__init__("ReceiptHandleIsInvalid", message, status_code=400)


class PurgeQueueInProgressException(SqsSnsBridgeError):
    def __init__(self, message: str = "Only one PurgeQueue operation is allowed every 60 seconds.") -> None:
        super().__init__("AWS.SimpleQueueService.PurgeQueueInProgress", message, status_code=403)


class AccessDeniedException(SqsSnsBridgeError):
    def __init__(self, message: str = "Access denied.") -> None:
        super().__init__("AccessDenied", message, status_code=403)


class TransientServiceException(SqsSnsBridgeError):
    """Raised when Cloud Pub/Sub fails transiently (Unavailable / DeadlineExceeded / Internal)."""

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


def map_pubsub_error(exc: BaseException, *, is_sns: bool = False) -> BaseException:
    """Map GoogleAPIError cleanly, ALWAYS propagating transient errors rather than swallowing as NotFound."""
    if isinstance(exc, SqsSnsBridgeError):
        return exc
    if isinstance(exc, gcp_exceptions.NotFound):
        return TopicNotFoundException(str(exc)) if is_sns else QueueDoesNotExistException(str(exc))
    if isinstance(exc, gcp_exceptions.PermissionDenied | gcp_exceptions.Unauthenticated):
        return AccessDeniedException(str(exc))
    if isinstance(exc, gcp_exceptions.InvalidArgument | gcp_exceptions.FailedPrecondition):
        return InvalidParameterValueException(str(exc))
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
        return TransientServiceException("InternalError", str(exc), cause=exc)
    return exc
