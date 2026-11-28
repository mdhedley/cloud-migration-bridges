"""Namespace re-export for AWS Secrets Manager."""

from gcp_migration_bridges.secrets_kms.secretsmanager import SecretsManagerClient

__all__ = ["SecretsManagerClient"]
