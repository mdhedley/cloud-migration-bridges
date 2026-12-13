"""Stage 2 Secrets, Parameter Store, KMS, Key Vault, and App Configuration SDK."""

from .appconfig import AppConfigError, ConfigurationClient, ConfigurationSetting
from .cache import PrincipalCache
from .crypto_helpers import (
    DEFAULT_RECOVERY_WINDOW_DAYS,
    MAX_RECOVERY_WINDOW_DAYS,
    MIN_RECOVERY_WINDOW_DAYS,
    canonical_aad,
    normalize_secret_name,
    parse_json_object_payload,
    resolve_secret_version_ref,
    unwrap_gkms,
    validate_delete_secret_window,
    wrap_gkms,
)
from .exceptions import (
    AccessDeniedException,
    InvalidCiphertextException,
    KMSInvalidSignatureException,
    ParameterAlreadyExistsError,
    ParameterNotFoundError,
    ResourceNotFoundException,
    SecretsKmsError,
)
from .keyvault import CertificateClient, KeyClient, KeyVaultError, SecretClient
from .kms import KMSClient
from .secretsmanager import SecretsManagerClient
from .ssm import SSMClient

__all__ = [
    "AccessDeniedException",
    "AppConfigError",
    "CertificateClient",
    "ConfigurationClient",
    "ConfigurationSetting",
    "DEFAULT_RECOVERY_WINDOW_DAYS",
    "InvalidCiphertextException",
    "KMSClient",
    "KMSInvalidSignatureException",
    "KeyClient",
    "KeyVaultError",
    "MAX_RECOVERY_WINDOW_DAYS",
    "MIN_RECOVERY_WINDOW_DAYS",
    "ParameterAlreadyExistsError",
    "ParameterNotFoundError",
    "PrincipalCache",
    "ResourceNotFoundException",
    "SSMClient",
    "SecretClient",
    "SecretsKmsError",
    "SecretsManagerClient",
    "canonical_aad",
    "normalize_secret_name",
    "parse_json_object_payload",
    "resolve_secret_version_ref",
    "unwrap_gkms",
    "validate_delete_secret_window",
    "wrap_gkms",
]
