"""Stage 2 identity-cognito-entra SDK package."""

from .claims_overflow import (
    CLAIMS_OVERFLOW_COLLECTION,
    CLAIMS_OVERFLOW_MAX_BYTES,
    HARD_CLAIMS_CEILING_BYTES,
    compact_json_byte_len,
    enforce_claims_budget,
)
from .client import CognitoIdpBridgeClient, EntraOidcBridgeClient
from .exceptions import (
    AccessDeniedException,
    CodeMismatchException,
    ExpiredCodeException,
    IdentityBridgeError,
    InvalidParameterException,
    NotAuthorizedException,
    ResourceNotFoundException,
    UnauthorizedException,
    UsernameExistsException,
    UserNotConfirmedException,
    UserNotFoundException,
    ValidationException,
)
from .transport import IdentityTransport, InMemoryIdentityTransport

__all__ = [
    "AccessDeniedException",
    "CLAIMS_OVERFLOW_COLLECTION",
    "CLAIMS_OVERFLOW_MAX_BYTES",
    "CodeMismatchException",
    "CognitoIdpBridgeClient",
    "EntraOidcBridgeClient",
    "ExpiredCodeException",
    "HARD_CLAIMS_CEILING_BYTES",
    "IdentityBridgeError",
    "IdentityTransport",
    "InMemoryIdentityTransport",
    "InvalidParameterException",
    "NotAuthorizedException",
    "ResourceNotFoundException",
    "UnauthorizedException",
    "UserNotConfirmedException",
    "UserNotFoundException",
    "UsernameExistsException",
    "ValidationException",
    "compact_json_byte_len",
    "enforce_claims_budget",
]
