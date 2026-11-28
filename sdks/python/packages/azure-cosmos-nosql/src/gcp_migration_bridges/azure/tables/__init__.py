"""Convenience namespace re-exporting Stage 2 Azure Table API clients."""

from ..cosmos.errors import TableBridgeError
from ..cosmos.tables import TableClient, TableServiceClient

__all__ = ["TableBridgeError", "TableClient", "TableServiceClient"]
