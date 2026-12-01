"""Convenience namespace cloud_migration_bridges.aws.sns."""

from __future__ import annotations

from ..sqs_sns import SNSBridgeClient, compile_pubsub_filter, matches_filter_policy

__all__ = [
    "SNSBridgeClient",
    "compile_pubsub_filter",
    "matches_filter_policy",
]
