"""Stage 2 AWS EventBridge wrapper package."""

from .client import MAX_PUT_EVENTS_BYTES, MAX_PUT_EVENTS_ENTRIES, EventBridgeClient, entry_byte_size
from .exceptions import (
    AccessDeniedException,
    EventBridgeError,
    InvalidEventPatternException,
    ResourceNotFoundException,
    TransientServiceException,
    ValidationException,
    is_already_exists_error,
)
from .pattern import match_event_pattern, validate_event_pattern

__all__ = [
    "AccessDeniedException",
    "EventBridgeClient",
    "EventBridgeError",
    "InvalidEventPatternException",
    "MAX_PUT_EVENTS_BYTES",
    "MAX_PUT_EVENTS_ENTRIES",
    "ResourceNotFoundException",
    "TransientServiceException",
    "ValidationException",
    "entry_byte_size",
    "is_already_exists_error",
    "match_event_pattern",
    "validate_event_pattern",
]
