"""Alias namespace re-exporting aws.eventbridge under aws.events (matching boto3 service name)."""

from gcp_migration_bridges.aws.eventbridge import (
    AccessDeniedException,
    EventBridgeClient,
    EventBridgeError,
    InvalidEventPatternException,
    ResourceNotFoundException,
    TransientServiceException,
    ValidationException,
    entry_byte_size,
    match_event_pattern,
    validate_event_pattern,
)

__all__ = [
    "AccessDeniedException",
    "EventBridgeClient",
    "EventBridgeError",
    "InvalidEventPatternException",
    "ResourceNotFoundException",
    "TransientServiceException",
    "ValidationException",
    "entry_byte_size",
    "match_event_pattern",
    "validate_event_pattern",
]
