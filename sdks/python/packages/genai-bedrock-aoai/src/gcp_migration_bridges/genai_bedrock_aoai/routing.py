"""Model routing, JSON Schema sanitization, deterministic toolUseId, and embeddings helpers."""

from __future__ import annotations

import copy
import hashlib
import json
import re
from dataclasses import dataclass
from typing import Any
from urllib.parse import unquote

from .exceptions import ValidationException

_CLAUDE_RE = re.compile(r"^(?:(?:us|eu|apac)\.)?anthropic\.claude-.*$")
_EMBED_RE = re.compile(r"^(?:amazon\.titan-embed-|cohere\.embed-|text-embedding-).*$")
_FLASH_RE = re.compile(r"^(?:gpt-4o-mini|gpt-4\.1-mini|amazon\.nova-lite|amazon\.nova-micro).*$")

_STRIPPED_SCHEMA_KEYS = frozenset({
    "$schema",
    "$id",
    "$defs",
    "$comment",
    "additionalProperties",
    "strict",
})


@dataclass(frozen=True)
class ModelTarget:
    source_model: str
    publisher: str
    model_id: str
    endpoint_mode: str
    resource_path: str


def parse_model_routing_map(raw: str | dict[str, str] | None) -> dict[str, str]:
    if raw is None or raw == "":
        return {}
    if isinstance(raw, dict):
        return {str(k): str(v) for k, v in raw.items()}
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ValidationException(f"Invalid MODEL_ROUTING_MAP JSON: {exc}") from exc
    if not isinstance(parsed, dict) or not all(
        isinstance(k, str) and isinstance(v, str) for k, v in parsed.items()
    ):
        raise ValidationException("MODEL_ROUTING_MAP must be a JSON object mapping strings to strings")
    return parsed


def resolve_model_target(
    raw_model_id: str,
    *,
    project_id: str = "e2e-project",
    region: str = "us-central1",
    routing_map: dict[str, str] | None = None,
    force_gemini_translation: bool = False,
) -> ModelTarget:
    model = unquote(raw_model_id).strip()
    if not model:
        raise ValidationException("modelId / deployment must not be empty")

    if routing_map and model in routing_map:
        mapped = routing_map[model].strip()
        if mapped.startswith("projects/"):
            endpoint_mode = mapped.rsplit(":", 1)[-1] if ":" in mapped else "generateContent"
            publisher = "anthropic" if "/publishers/anthropic/" in mapped else "google"
            tail = mapped.split("/models/")[-1].split(":", 1)[0]
            return ModelTarget(
                source_model=model,
                publisher=publisher,
                model_id=tail,
                endpoint_mode=endpoint_mode,
                resource_path=mapped,
            )
        model_name = mapped
        resource = f"projects/{project_id}/locations/{region}/publishers/google/models/{model_name}:generateContent"
        return ModelTarget(
            source_model=model,
            publisher="google",
            model_id=model_name,
            endpoint_mode="generateContent",
            resource_path=resource,
        )

    if _CLAUDE_RE.match(model):
        if force_gemini_translation:
            target_model = "gemini-2.5-pro"
            return ModelTarget(
                source_model=model,
                publisher="google",
                model_id=target_model,
                endpoint_mode="generateContent",
                resource_path=(
                    f"projects/{project_id}/locations/{region}"
                    f"/publishers/google/models/{target_model}:generateContent"
                ),
            )
        bare = re.sub(r"^(?:(?:us|eu|apac)\.)?(?:anthropic\.)?", "", model)
        return ModelTarget(
            source_model=model,
            publisher="anthropic",
            model_id=bare,
            endpoint_mode="rawPredict",
            resource_path=(
                f"projects/{project_id}/locations/{region}"
                f"/publishers/anthropic/models/{bare}:rawPredict"
            ),
        )

    if _EMBED_RE.match(model):
        target_model = "gemini-embedding-001"
        return ModelTarget(
            source_model=model,
            publisher="google",
            model_id=target_model,
            endpoint_mode="predict",
            resource_path=(
                f"projects/{project_id}/locations/{region}"
                f"/publishers/google/models/{target_model}:predict"
            ),
        )

    if _FLASH_RE.match(model):
        target_model = "gemini-2.5-flash"
    else:
        target_model = "gemini-2.5-pro"

    return ModelTarget(
        source_model=model,
        publisher="google",
        model_id=target_model,
        endpoint_mode="generateContent",
        resource_path=(
            f"projects/{project_id}/locations/{region}"
            f"/publishers/google/models/{target_model}:generateContent"
        ),
    )


def normalize_tool_schema(schema: Any) -> Any:
    """Strip unsupported JSON Schema draft keys and normalize nullable type unions."""
    if isinstance(schema, list):
        return [normalize_tool_schema(item) for item in schema]
    if not isinstance(schema, dict):
        return schema

    out: dict[str, Any] = {}
    for key, val in schema.items():
        if key in _STRIPPED_SCHEMA_KEYS:
            continue
        if key == "type" and isinstance(val, list):
            non_null = [t for t in val if t != "null"]
            if "null" in val:
                out["nullable"] = True
            if len(non_null) == 1:
                out["type"] = non_null[0]
            elif non_null:
                out["type"] = non_null[0]
            continue
        out[key] = normalize_tool_schema(val)
    return out


def deterministic_tool_use_id(turn: int, index: int, fn_name: str, existing_id: str = "") -> str:
    if existing_id.strip():
        return existing_id.strip()
    digest = hashlib.sha256(f"{turn}:{index}:{fn_name}".encode("utf-8")).hexdigest()[:12]
    return f"call_{digest}"


def resolve_embedding_dimensions(model_or_deployment: str, dimensions: int | None = None) -> int:
    if dimensions is not None:
        if not isinstance(dimensions, int) or isinstance(dimensions, bool) or dimensions <= 0 or dimensions > 4096:
            raise ValidationException("dimensions must be an integer between 1 and 4096")
        return dimensions
    lower = unquote(model_or_deployment).strip().lower()
    if "text-embedding-3-large" in lower:
        return 3072
    if "text-embedding-3-small" in lower or "text-embedding-ada-002" in lower:
        return 1536
    return 768


def rewrite_anthropic_version(payload: dict[str, Any]) -> dict[str, Any]:
    cloned = copy.deepcopy(payload)
    if "anthropic_version" in cloned or cloned.get("messages") is not None:
        cloned["anthropic_version"] = "vertex-2023-10-16"
    return cloned
