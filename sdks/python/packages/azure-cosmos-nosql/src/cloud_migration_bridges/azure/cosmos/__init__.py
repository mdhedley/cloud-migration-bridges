"""Stage 2 Azure Cosmos DB NoSQL & Azure Table API Python SDK."""

from .client import GcpCosmosClient, GcpContainerProxy, GcpDatabaseProxy, current_request_reason
from .codec import (
    OVERFLOW_COLLECTION,
    apply_cosmos_patch,
    cosmos_doc_id,
    cosmos_item_to_document_fields,
    document_fields_to_cosmos_item,
    encode_cosmos_document_with_overflow,
    encode_doc_key_component,
    encode_ordered_string_key,
    format_azure_table_etag,
    format_cosmos_etag,
    is_plain_safe_key,
    table_doc_id,
)
from .errors import (
    CosmosBadRequestError,
    CosmosBatchError,
    CosmosBridgeError,
    CosmosPreconditionFailedError,
    CosmosRequestEntityTooLargeError,
    CosmosResourceExistsError,
    CosmosResourceNotFoundError,
    TableBridgeError,
)
from .tables import TableClient, TableServiceClient

CosmosClient = GcpCosmosClient

__all__ = [
    "CosmosBadRequestError",
    "CosmosBatchError",
    "CosmosBridgeError",
    "CosmosClient",
    "CosmosPreconditionFailedError",
    "CosmosRequestEntityTooLargeError",
    "CosmosResourceExistsError",
    "CosmosResourceNotFoundError",
    "GcpContainerProxy",
    "GcpCosmosClient",
    "GcpDatabaseProxy",
    "OVERFLOW_COLLECTION",
    "TableBridgeError",
    "TableClient",
    "TableServiceClient",
    "apply_cosmos_patch",
    "cosmos_doc_id",
    "cosmos_item_to_document_fields",
    "current_request_reason",
    "document_fields_to_cosmos_item",
    "encode_cosmos_document_with_overflow",
    "encode_doc_key_component",
    "encode_ordered_string_key",
    "format_azure_table_etag",
    "format_cosmos_etag",
    "is_plain_safe_key",
    "table_doc_id",
]