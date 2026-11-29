"""Stage 2 AWS Bedrock Runtime & Azure OpenAI SDK backed by Vertex AI & Model Armor."""

from .aoai import AzureOpenAIBridgeClient
from .bedrock import BedrockRuntimeBridgeClient
from .exceptions import (
    AccessDeniedException,
    ContentFilterError,
    GenAiBridgeError,
    RateLimitError,
    ThrottlingException,
    ValidationException,
)
from .model_armor import (
    DEFAULT_INJECTION_SIGNATURES,
    GenAiTransport,
    InMemoryGenAiTransport,
    SanitizationResult,
    resolve_model_armor_template,
    validate_guardrail_identifier,
)
from .routing import (
    ModelTarget,
    deterministic_tool_use_id,
    normalize_tool_schema,
    parse_model_routing_map,
    resolve_embedding_dimensions,
    resolve_model_target,
    rewrite_anthropic_version,
)

__all__ = [
    "AccessDeniedException",
    "AzureOpenAIBridgeClient",
    "BedrockRuntimeBridgeClient",
    "ContentFilterError",
    "DEFAULT_INJECTION_SIGNATURES",
    "GenAiBridgeError",
    "GenAiTransport",
    "InMemoryGenAiTransport",
    "ModelTarget",
    "RateLimitError",
    "SanitizationResult",
    "ThrottlingException",
    "ValidationException",
    "deterministic_tool_use_id",
    "normalize_tool_schema",
    "parse_model_routing_map",
    "resolve_embedding_dimensions",
    "resolve_model_armor_template",
    "resolve_model_target",
    "rewrite_anthropic_version",
    "validate_guardrail_identifier",
]
