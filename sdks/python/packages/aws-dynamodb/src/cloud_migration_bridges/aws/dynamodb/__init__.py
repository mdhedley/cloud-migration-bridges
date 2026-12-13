"""Stage 2 AWS DynamoDB source-compatible Python SDK."""

from .client import DynamoDBBridgeClient, DynamoDBBridgeResource, DynamoDBBridgeTable
from .codec import (
    MAX_DYNAMODB_ITEM_BYTES,
    document_fields_to_item,
    encode_doc_key_component,
    encode_elen,
    encode_ordered_string_key,
    format_float_go_g,
    item_to_document_fields,
    marshal_plain_value,
    unmarshal_typed_item,
    validate_typed_item,
)
from .errors import (
    CancellationReason,
    ConditionalCheckFailedException,
    DynamoDBBridgeError,
    IdempotentParameterMismatchException,
    ResourceNotFoundException,
    TransactionCanceledException,
    ValidationException,
)

__all__ = [
    "CancellationReason",
    "ConditionalCheckFailedException",
    "DynamoDBBridgeClient",
    "DynamoDBBridgeError",
    "DynamoDBBridgeResource",
    "DynamoDBBridgeTable",
    "IdempotentParameterMismatchException",
    "MAX_DYNAMODB_ITEM_BYTES",
    "ResourceNotFoundException",
    "TransactionCanceledException",
    "ValidationException",
    "document_fields_to_item",
    "encode_doc_key_component",
    "encode_elen",
    "encode_ordered_string_key",
    "format_float_go_g",
    "item_to_document_fields",
    "marshal_plain_value",
    "unmarshal_typed_item",
    "validate_typed_item",
]
