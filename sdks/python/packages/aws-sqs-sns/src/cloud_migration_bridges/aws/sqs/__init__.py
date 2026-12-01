"""Convenience namespace cloud_migration_bridges.aws.sqs."""

from __future__ import annotations

from ..sqs_sns import (
    MAX_BATCH_ENTRIES,
    MAX_MESSAGE_BYTES,
    MAX_VISIBILITY_TIMEOUT_SECONDS,
    MAX_WAIT_TIME_SECONDS,
    SQSBridgeClient,
    is_internal_sqs_attribute,
    md5_of_message_attributes,
    md5_of_message_body,
)

__all__ = [
    "MAX_BATCH_ENTRIES",
    "MAX_MESSAGE_BYTES",
    "MAX_VISIBILITY_TIMEOUT_SECONDS",
    "MAX_WAIT_TIME_SECONDS",
    "SQSBridgeClient",
    "is_internal_sqs_attribute",
    "md5_of_message_attributes",
    "md5_of_message_body",
]
