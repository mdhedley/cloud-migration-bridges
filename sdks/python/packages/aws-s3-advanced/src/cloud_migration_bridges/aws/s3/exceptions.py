"""Typed S3 exceptions mapped from GCP Cloud Storage exceptions."""

from __future__ import annotations

from google.api_core import exceptions as gexc


class S3ClientError(Exception):
    def __init__(self, code: str, message: str, status_code: int = 400) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.status_code = status_code


class NoSuchBucketError(S3ClientError):
    def __init__(self, bucket: str) -> None:
        super().__init__("NoSuchBucket", f"The specified bucket {bucket!r} does not exist.", 404)


class NoSuchKeyError(S3ClientError):
    def __init__(self, key: str) -> None:
        super().__init__("NoSuchKey", f"The specified key {key!r} does not exist.", 404)


class PreconditionFailedError(S3ClientError):
    def __init__(self, message: str = "Precondition failed") -> None:
        super().__init__("PreconditionFailed", message, 412)


class SlowDownError(S3ClientError):
    def __init__(self, message: str = "Please reduce your request rate.") -> None:
        super().__init__("SlowDown", message, 503)


def map_gcs_exception(exc: Exception, *, bucket: str = "", key: str = "") -> Exception:
    if isinstance(exc, S3ClientError):
        return exc
    if isinstance(exc, gexc.NotFound):
        if key:
            return NoSuchKeyError(key)
        return NoSuchBucketError(bucket)
    if isinstance(exc, gexc.PreconditionFailed):
        return PreconditionFailedError(str(exc))
    if isinstance(exc, gexc.PermissionDenied):
        return S3ClientError("AccessDenied", str(exc), 403)
    if isinstance(exc, gexc.ResourceExhausted | gexc.ServiceUnavailable | gexc.TooManyRequests):
        return SlowDownError(str(exc))
    return exc
