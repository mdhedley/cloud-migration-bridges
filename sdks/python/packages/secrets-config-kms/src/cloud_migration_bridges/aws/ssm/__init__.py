"""Namespace re-export for AWS SSM Parameter Store."""

from cloud_migration_bridges.secrets_kms.ssm import SSMClient

__all__ = ["SSMClient"]
