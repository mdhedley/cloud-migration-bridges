"""Namespace re-export for Azure Key Vault."""

from gcp_migration_bridges.secrets_kms.keyvault import CertificateClient, KeyClient, SecretClient

__all__ = ["CertificateClient", "KeyClient", "SecretClient"]
