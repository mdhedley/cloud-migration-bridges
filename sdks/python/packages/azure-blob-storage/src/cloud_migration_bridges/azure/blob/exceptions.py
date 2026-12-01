"""Typed Azure Blob Storage exceptions mapped from GCP Cloud Storage exceptions."""

from __future__ import annotations

from google.api_core import exceptions as gexc


class AzureBlobError(Exception):
    def __init__(self, code: str, message: str, status_code: int = 500) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.status_code = status_code


class ContainerNotFoundError(AzureBlobError):
    def __init__(self, container: str) -> None:
        super().__init__("ContainerNotFound", f"Container {container!r} not found.", 404)


class BlobNotFoundError(AzureBlobError):
    def __init__(self, blob: str) -> None:
        super().__init__("BlobNotFound", f"Blob {blob!r} not found.", 404)


class ConditionNotMetError(AzureBlobError):
    def __init__(self, message: str = "Precondition failed") -> None:
        super().__init__("ConditionNotMet", message, 412)


class LeaseError(AzureBlobError):
    pass


class InvalidPageRangeError(AzureBlobError):
    def __init__(self, message: str = "Page range must be 512-byte aligned") -> None:
        super().__init__("InvalidPageRange", message, 400)


def map_gcs_exception(exc: Exception, *, container: str = "", blob: str = "") -> Exception:
    if isinstance(exc, AzureBlobError):
        return exc
    if isinstance(exc, gexc.NotFound):
        if blob:
            return BlobNotFoundError(blob)
        return ContainerNotFoundError(container)
    if isinstance(exc, gexc.PreconditionFailed):
        return ConditionNotMetError(str(exc))
    if isinstance(exc, gexc.PermissionDenied):
        return AzureBlobError("AuthorizationFailure", str(exc), 403)
    if isinstance(exc, gexc.ResourceExhausted | gexc.ServiceUnavailable | gexc.TooManyRequests):
        return AzureBlobError("ServerBusy", str(exc), 503)
    if isinstance(exc, gexc.Conflict):
        return AzureBlobError("BlobAlreadyExists" if blob else "ContainerAlreadyExists", str(exc), 409)
    return exc
