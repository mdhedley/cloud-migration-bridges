"""Stage 2 AWS Kinesis Data Streams wrapper backed by Cloud Pub/Sub."""

from .client import (
    DEFAULT_MAX_RECORD_BYTES,
    DEFAULT_VIRTUAL_SHARD_COUNT,
    MAX_BATCH_BYTES,
    MAX_BATCH_RECORDS,
    KinesisBridgeClient,
    KinesisClient,
)
from .exceptions import (
    AccessDeniedException,
    ExpiredIteratorException,
    InvalidArgumentException,
    KinesisBridgeError,
    ProvisionedThroughputExceededException,
    ResourceInUseException,
    ResourceNotFoundException,
    TransientServiceException,
    ValidationException,
    map_pubsub_error,
)
from .kpl import KPLInnerRecord, deaggregate_kpl, encode_kpl_aggregated, is_kpl_aggregated
from .shard import ShardRing, format_sequence_number, parse_sequence_number, parse_shard_index, shard_id

__all__ = [
    "AccessDeniedException",
    "DEFAULT_MAX_RECORD_BYTES",
    "DEFAULT_VIRTUAL_SHARD_COUNT",
    "ExpiredIteratorException",
    "InvalidArgumentException",
    "KPLInnerRecord",
    "KinesisBridgeClient",
    "KinesisBridgeError",
    "KinesisClient",
    "MAX_BATCH_BYTES",
    "MAX_BATCH_RECORDS",
    "ProvisionedThroughputExceededException",
    "ResourceInUseException",
    "ResourceNotFoundException",
    "ShardRing",
    "TransientServiceException",
    "ValidationException",
    "deaggregate_kpl",
    "encode_kpl_aggregated",
    "format_sequence_number",
    "is_kpl_aggregated",
    "map_pubsub_error",
    "parse_sequence_number",
    "parse_shard_index",
    "shard_id",
]
