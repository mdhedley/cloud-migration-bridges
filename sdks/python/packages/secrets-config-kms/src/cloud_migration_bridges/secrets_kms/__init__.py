"""Stage 2 Secrets, Parameter Store, KMS, Key Vault, and App Configuration SDK."""

from .appconfig import AppConfigError, ConfigurationClient, ConfigurationSetting
from .cache import PrincipalCache
from .crypto_helpers import (
    canonical_aad,
    normalize_secret_name,
    parse_json_object_payload,
    unwrap_gkms,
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
    "InvalidCiphertextException",
    "KMSClient",
    "KMSInvalidSignatureException",
    "KeyClient",
    "KeyVaultError",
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
    "unwrap_gkms",
    "wrap_gkms",
]
