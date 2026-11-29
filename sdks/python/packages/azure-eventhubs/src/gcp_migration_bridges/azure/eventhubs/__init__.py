"""Stage 2 source-compatible Azure Event Hubs SDK backed by Google Cloud Pub/Sub."""

from .client import (
    DEFAULT_PARTITION_COUNT,
    MAX_EVENT_SIZE_BYTES,
    EventData,
    EventDataBatch,
    EventHubConsumerClient,
    EventHubProducerClient,
    EventPosition,
    EventProcessorClient,
    PartitionContext,
    ReceivedEventData,
)
from .exceptions import (
    AccessDeniedError,
    EntityAlreadyExistsError,
    EntityNotFoundError,
    EventHubError,
    InvalidArgumentError,
    MessageSizeExceededError,
    ServiceBusyError,
    ServiceCommunicationError,
    map_pubsub_error,
)

__all__ = [
    "AccessDeniedError",
    "DEFAULT_PARTITION_COUNT",
    "EntityAlreadyExistsError",
    "EntityNotFoundError",
    "EventData",
    "EventDataBatch",
    "EventHubConsumerClient",
    "EventHubError",
    "EventHubProducerClient",
    "EventPosition",
    "EventProcessorClient",
    "InvalidArgumentError",
    "MAX_EVENT_SIZE_BYTES",
    "MessageSizeExceededError",
    "PartitionContext",
    "ReceivedEventData",
    "ServiceBusyError",
    "ServiceCommunicationError",
    "map_pubsub_error",
]
