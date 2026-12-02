"""Stage 2 AWS SQS & SNS wrappers backed by Cloud Pub/Sub."""

from __future__ import annotations

from .exceptions import (
    AccessDeniedException,
    BatchEntryIdsNotDistinctException,
    BatchRequestTooLongException,
    EmptyBatchRequestException,
    InvalidParameterValueException,
    PurgeQueueInProgressException,
    QueueDoesNotExistException,
    ReceiptHandleIsInvalidException,
    SqsSnsBridgeError,
    TooManyEntriesInBatchRequestException,
    TopicNotFoundException,
    TransientServiceException,
    map_pubsub_error,
)
from .filter import (
    MAX_PUBSUB_FILTER_BYTES,
    compile_pubsub_filter,
    matches_filter_policy,
    matches_filter_policy_batch,
)
from .md5 import (
    SQS_INTERNAL_ATTR_EXACT,
    SQS_INTERNAL_ATTR_PREFIXES,
    is_internal_sqs_attribute,
    md5_of_message_attributes,
    md5_of_message_body,
    strip_internal_attributes,
)
from .receipt import RECEIPT_PREFIX, ReceiptCodec, ReceiptPayload
from .sns_client import SNSBridgeClient
from .sqs_client import (
    MAX_BATCH_ENTRIES,
    MAX_MESSAGE_BYTES,
    MAX_VISIBILITY_TIMEOUT_SECONDS,
    MAX_WAIT_TIME_SECONDS,
    SQSBridgeClient,
)

__all__ = [
    "AccessDeniedException",
    "BatchEntryIdsNotDistinctException",
    "BatchRequestTooLongException",
    "EmptyBatchRequestException",
    "InvalidParameterValueException",
    "MAX_BATCH_ENTRIES",
    "MAX_MESSAGE_BYTES",
    "MAX_PUBSUB_FILTER_BYTES",
    "MAX_VISIBILITY_TIMEOUT_SECONDS",
    "MAX_WAIT_TIME_SECONDS",
    "PurgeQueueInProgressException",
    "QueueDoesNotExistException",
    "RECEIPT_PREFIX",
    "ReceiptCodec",
    "ReceiptHandleIsInvalidException",
    "ReceiptPayload",
    "SNSBridgeClient",
    "SQSBridgeClient",
    "SQS_INTERNAL_ATTR_EXACT",
    "SQS_INTERNAL_ATTR_PREFIXES",
    "SqsSnsBridgeError",
    "TooManyEntriesInBatchRequestException",
    "TopicNotFoundException",
    "TransientServiceException",
    "compile_pubsub_filter",
    "is_internal_sqs_attribute",
    "map_pubsub_error",
    "matches_filter_policy",
    "matches_filter_policy_batch",
    "md5_of_message_attributes",
    "md5_of_message_body",
    "strip_internal_attributes",
]
