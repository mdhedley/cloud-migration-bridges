"""Typed exceptions matching AWS Cognito IDP, Entra OIDC & GCP Identity Platform semantics."""

from __future__ import annotations


class IdentityBridgeError(Exception):
    """Base error for Stage 2 identity-cognito-entra operations."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        status_code: int = 400,
        error_origin: str = "bridge-identity",
    ) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.status_code = status_code
        self.error_origin = error_origin


class NotAuthorizedException(IdentityBridgeError):
    def __init__(self, message: str = "Not authorized") -> None:
        super().__init__(
            "NotAuthorizedException",
            message,
            status_code=400,
            error_origin="gcp-identityplatform",
        )


class UserNotFoundException(IdentityBridgeError):
    def __init__(self, message: str = "User does not exist.") -> None:
        super().__init__(
            "UserNotFoundException",
            message,
            status_code=400,
            error_origin="gcp-identityplatform",
        )


class UsernameExistsException(IdentityBridgeError):
    def __init__(self, message: str = "An account with the given email already exists.") -> None:
        super().__init__(
            "UsernameExistsException",
            message,
            status_code=400,
            error_origin="gcp-identityplatform",
        )


class UserNotConfirmedException(IdentityBridgeError):
    def __init__(self, message: str = "User is not confirmed.") -> None:
        super().__init__(
            "UserNotConfirmedException",
            message,
            status_code=400,
            error_origin="gcp-identityplatform",
        )


class InvalidParameterException(IdentityBridgeError):
    def __init__(self, message: str = "Invalid parameter") -> None:
        super().__init__(
            "InvalidParameterException",
            message,
            status_code=400,
            error_origin="bridge-validation",
        )


class CodeMismatchException(IdentityBridgeError):
    def __init__(self, message: str = "Invalid verification code provided.") -> None:
        super().__init__(
            "CodeMismatchException",
            message,
            status_code=400,
            error_origin="gcp-identityplatform",
        )


class ExpiredCodeException(IdentityBridgeError):
    def __init__(self, message: str = "Verification code expired.") -> None:
        super().__init__(
            "ExpiredCodeException",
            message,
            status_code=400,
            error_origin="gcp-identityplatform",
        )


class ResourceNotFoundException(IdentityBridgeError):
    def __init__(self, message: str = "Resource not found.") -> None:
        super().__init__(
            "ResourceNotFoundException",
            message,
            status_code=400,
            error_origin="gcp-identityplatform",
        )


class AccessDeniedException(IdentityBridgeError):
    def __init__(
        self,
        message: str = "Control-plane DDL is disabled when AUTO_PROVISION_DEV=false; provision via //terraform/modules/identity-cognito-entra",
        *,
        error_origin: str = "bridge-cpguard",
    ) -> None:
        super().__init__("AccessDeniedException", message, status_code=400, error_origin=error_origin)


class UnauthorizedException(IdentityBridgeError):
    def __init__(self, message: str = "Invalid Bearer token") -> None:
        super().__init__("UnauthorizedException", message, status_code=401, error_origin="bridge-oauth2")


class ValidationException(IdentityBridgeError):
    def __init__(self, message: str) -> None:
        super().__init__("ValidationException", message, status_code=400, error_origin="bridge-validation")
