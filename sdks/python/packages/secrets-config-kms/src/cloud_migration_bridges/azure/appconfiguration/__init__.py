"""Namespace re-export for Azure App Configuration."""

from cloud_migration_bridges.secrets_kms.appconfig import ConfigurationClient, ConfigurationSetting

__all__ = ["ConfigurationClient", "ConfigurationSetting"]
