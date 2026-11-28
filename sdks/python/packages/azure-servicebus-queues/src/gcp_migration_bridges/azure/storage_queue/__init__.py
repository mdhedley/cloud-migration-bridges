"""Stage 2 Azure Queue Storage namespace alias."""

from gcp_migration_bridges.azure.servicebus import (
    MAX_QUEUE_MESSAGE_BYTES,
    PopReceiptMismatchError,
    QueueClient,
    QueueMessage,
)

__all__ = [
    "MAX_QUEUE_MESSAGE_BYTES",
    "PopReceiptMismatchError",
    "QueueClient",
    "QueueMessage",
]
