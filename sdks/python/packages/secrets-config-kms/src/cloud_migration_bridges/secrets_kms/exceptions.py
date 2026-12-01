"""Typed exceptions for AWS Secrets Manager, SSM, KMS, Key Vault, and App Config."""

from __future__ import annotations

from google.api_core import exceptions as gexc


class SecretsKmsError(Exception):
    def __init__(self, code: str, message: str, status_code: int = 400) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.status_code = status_code


class ResourceNotFoundException(SecretsKmsError):
    def __init__(self, message: str = "Resource not found") -> None:
        super().__init__("ResourceNotFoundException", message, 400)


class ParameterNotFoundError(SecretsKmsError):
    def __init__(self, message: str = "Parameter not found") -> None:
        super().__init__("ParameterNotFound", message, 400)


class ParameterAlreadyExistsError(SecretsKmsError):
    def __init__(self, message: str = "Parameter already exists") -> None:
        super().__init__("ParameterAlreadyExists", message, 400)


class InvalidCiphertextException(SecretsKmsError):
    def __init__(self, message: str = "Invalid ciphertext or AAD mismatch") -> None:
        super().__init__("InvalidCiphertextException", message, 400)


class KMSInvalidSignatureException(SecretsKmsError):
    def __init__(self, message: str = "Signature verification failed") -> None:
        super().__init__("KMSInvalidSignatureException", message, 400)


class AccessDeniedException(SecretsKmsError):
    def __init__(self, message: str = "Access denied") -> None:
        super().__init__("AccessDeniedException", message, 403)


def map_gcp_security_exception(exc: Exception, *, service: str = "secretsmanager") -> Exception:
    if isinstance(exc, SecretsKmsError):
        return exc
    if isinstance(exc, gexc.NotFound):
        if service == "ssm":
            return ParameterNotFoundError(str(exc))
        return ResourceNotFoundException(str(exc))
    if isinstance(exc, gexc.AlreadyExists):
        if service == "ssm":
            return ParameterAlreadyExistsError(str(exc))
        return SecretsKmsError("ResourceExistsException", str(exc), 400)
    if isinstance(exc, gexc.PermissionDenied):
        return AccessDeniedException(str(exc))
    if isinstance(exc, gexc.InvalidArgument) and service == "kms":
        return InvalidCiphertextException(str(exc))
    return exc
