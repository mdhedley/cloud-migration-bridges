"""Stage 2 Azure OpenAI client backed by Google GenAI, Vertex AI & Model Armor."""

from __future__ import annotations

import json
import time
from collections.abc import Iterator
from typing import Any

from gcp_migration_bridges.core import AuditActor, BridgeClient, SchemaMode
from google import genai

from .exceptions import ContentFilterError, GenAiBridgeError, RateLimitError, ValidationException
from .model_armor import GenAiTransport, InMemoryGenAiTransport, resolve_model_armor_template
from .routing import (
    deterministic_tool_use_id,
    normalize_tool_schema,
    parse_model_routing_map,
    resolve_embedding_dimensions,
    resolve_model_target,
)


def _extract_aoai_prompt_text(messages: list[dict[str, Any]]) -> str:
    parts: list[str] = []
    for msg in messages:
        if not isinstance(msg, dict):
            continue
        content = msg.get("content")
        if isinstance(content, str):
            parts.append(content)
        elif isinstance(content, list):
            for item in content:
                if isinstance(item, dict) and isinstance(item.get("text"), str):
                    parts.append(item["text"])
    return "\n".join(parts)


def _sanitize_aoai_tools(tools: list[dict[str, Any]] | None) -> list[dict[str, Any]] | None:
    if not tools:
        return None
    cleaned: list[dict[str, Any]] = []
    for t in tools:
        if not isinstance(t, dict):
            continue
        fn = t.get("function")
        if isinstance(fn, dict) and "parameters" in fn:
            cleaned_fn = {**fn, "parameters": normalize_tool_schema(fn["parameters"])}
            cleaned.append({**t, "function": cleaned_fn})
        else:
            cleaned.append(t)
    return cleaned


def _map_aoai_error(exc: Exception) -> Exception:
    if isinstance(exc, GenAiBridgeError):
        return exc
    msg = str(exc)
    if "429" in msg or "RESOURCE_EXHAUSTED" in msg:
        return RateLimitError(msg)
    return exc


class AzureOpenAIBridgeClient(BridgeClient[genai.Client]):
    """Stage 2 Azure OpenAI wrapper exposing `.native` -> `google.genai.Client`."""

    def __init__(
        self,
        native_client: genai.Client | None = None,
        *,
        project_id: str = "e2e-project",
        region: str = "us-central1",
        model_armor_template: str = "",
        model_armor_enabled: bool = True,
        routing_map: str | dict[str, str] | None = None,
        transport: GenAiTransport | None = None,
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
    ) -> None:
        client = native_client if native_client is not None else genai.Client(api_key="offline-stage2-placeholder")
        super().__init__(client, schema_mode=schema_mode, bound_audit_actor=bound_audit_actor)
        self._project_id = project_id
        self._region = region
        self._model_armor_template = model_armor_template
        self._model_armor_enabled = model_armor_enabled
        self._routing_map = parse_model_routing_map(routing_map)
        self._transport: GenAiTransport = transport if transport is not None else InMemoryGenAiTransport()

    def _clone_with_actor(self, actor: AuditActor) -> AzureOpenAIBridgeClient:
        return AzureOpenAIBridgeClient(
            self._native,
            project_id=self._project_id,
            region=self._region,
            model_armor_template=self._model_armor_template,
            model_armor_enabled=self._model_armor_enabled,
            routing_map=self._routing_map,
            transport=self._transport,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
        )

    def _outgoing_headers(self, src_op: str) -> dict[str, str]:
        audit = self.build_audit_headers(src_op=src_op)
        headers: dict[str, str] = {}
        if audit.request_reason:
            headers["X-Goog-Request-Reason"] = audit.request_reason
        actor = self.effective_audit_actor()
        if actor is not None and actor.oidc_token:
            headers["Authorization"] = f"Bearer {actor.oidc_token}"
        headers["X-Bridge-Schema-Mode"] = self.schema_mode.value
        return headers

    def _enforce_prompt_armor(self, prompt_text: str, headers: dict[str, str]) -> None:
        if not (self._model_armor_template or self._model_armor_enabled):
            return
        tmpl = resolve_model_armor_template(
            project_id=self._project_id,
            region=self._region,
            configured_template=self._model_armor_template,
        )
        try:
            san = self._transport.sanitize_user_prompt(template=tmpl, text=prompt_text, headers=headers)
        except Exception as exc:
            raise _map_aoai_error(exc) from exc
        if san.matched:
            raise ContentFilterError()

    def chat_completions(
        self,
        *,
        model: str,
        messages: list[dict[str, Any]],
        tools: list[dict[str, Any]] | None = None,
        response_format: dict[str, Any] | None = None,
        temperature: float | None = None,
        max_tokens: int | None = None,
        stream: bool = False,
        stream_options: dict[str, Any] | None = None,
    ) -> dict[str, Any] | Iterator[dict[str, Any]]:
        if not messages:
            raise ValidationException("messages must contain at least one message")
        headers = self._outgoing_headers("aoai.ChatCompletionsCreate")
        self._enforce_prompt_armor(_extract_aoai_prompt_text(messages), headers)

        target = resolve_model_target(
            model,
            project_id=self._project_id,
            region=self._region,
            routing_map=self._routing_map,
            force_gemini_translation=True,
        )
        gen_cfg: dict[str, Any] = {}
        if temperature is not None:
            gen_cfg["temperature"] = temperature
        if max_tokens is not None:
            gen_cfg["maxOutputTokens"] = max_tokens
        if response_format:
            if response_format.get("type") == "json_object":
                gen_cfg["responseMimeType"] = "application/json"
            elif response_format.get("type") == "json_schema":
                gen_cfg["responseMimeType"] = "application/json"
                schema_obj = response_format.get("json_schema", {}).get("schema")
                if schema_obj is not None:
                    gen_cfg["responseSchema"] = normalize_tool_schema(schema_obj)

        cleaned_tools = _sanitize_aoai_tools(tools)
        payload: dict[str, Any] = {
            "contents": messages,
            "generationConfig": gen_cfg,
            **({"tools": cleaned_tools} if cleaned_tools else {}),
        }
        if stream:
            return self._stream_chat_completions(
                model=model,
                resource_path=target.resource_path,
                payload=payload,
                headers=headers,
                include_usage=bool((stream_options or {}).get("include_usage")),
            )

        try:
            resp = self._transport.generate_content(
                resource_path=target.resource_path,
                payload=payload,
                headers=headers,
            )
        except Exception as exc:
            raise _map_aoai_error(exc) from exc

        cands = resp.get("candidates", [])
        parts = cands[0].get("content", {}).get("parts", []) if cands else []
        text_out = "".join(p.get("text", "") for p in parts if "text" in p)
        tool_calls: list[dict[str, Any]] = []
        for idx, p in enumerate(parts):
            if "functionCall" in p:
                fc = p["functionCall"]
                tool_calls.append({
                    "id": deterministic_tool_use_id(0, idx, str(fc.get("name", "fn")), str(fc.get("id", ""))),
                    "type": "function",
                    "function": {"name": fc.get("name", ""), "arguments": json.dumps(fc.get("args", {}))},
                })
        um = resp.get("usageMetadata", {})
        in_tok = int(um.get("promptTokenCount", 0))
        out_tok = int(um.get("candidatesTokenCount", 0))
        msg_obj: dict[str, Any] = {"role": "assistant", "content": text_out if text_out or not tool_calls else None}
        if tool_calls:
            msg_obj["tool_calls"] = tool_calls
        return {
            "id": "chatcmpl-bridge",
            "object": "chat.completion",
            "created": int(time.time()),
            "model": model,
            "choices": [
                {
                    "index": 0,
                    "message": msg_obj,
                    "finish_reason": "tool_calls" if tool_calls else "stop",
                }
            ],
            "usage": {"prompt_tokens": in_tok, "completion_tokens": out_tok, "total_tokens": in_tok + out_tok},
        }

    def _stream_chat_completions(
        self,
        *,
        model: str,
        resource_path: str,
        payload: dict[str, Any],
        headers: dict[str, str],
        include_usage: bool,
    ) -> Iterator[dict[str, Any]]:
        try:
            chunks = self._transport.stream_generate_content(
                resource_path=resource_path,
                payload=payload,
                headers=headers,
            )
        except Exception as exc:
            raise _map_aoai_error(exc) from exc

        created = int(time.time())
        yield {
            "id": "chatcmpl-bridge",
            "object": "chat.completion.chunk",
            "created": created,
            "model": model,
            "choices": [{"index": 0, "delta": {"role": "assistant"}, "finish_reason": None}],
        }
        in_tok = 0
        out_tok = 0
        for chunk in chunks:
            cands = chunk.get("candidates", [])
            parts = cands[0].get("content", {}).get("parts", []) if cands else []
            for p in parts:
                if "text" in p:
                    yield {
                        "id": "chatcmpl-bridge",
                        "object": "chat.completion.chunk",
                        "created": created,
                        "model": model,
                        "choices": [{"index": 0, "delta": {"content": p["text"]}, "finish_reason": None}],
                    }
            um = chunk.get("usageMetadata", {})
            if um:
                in_tok = int(um.get("promptTokenCount", in_tok))
                out_tok = int(um.get("candidatesTokenCount", out_tok))
        yield {
            "id": "chatcmpl-bridge",
            "object": "chat.completion.chunk",
            "created": created,
            "model": model,
            "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
        }
        if include_usage:
            yield {
                "id": "chatcmpl-bridge",
                "object": "chat.completion.chunk",
                "created": created,
                "model": model,
                "choices": [],
                "usage": {"prompt_tokens": in_tok, "completion_tokens": out_tok, "total_tokens": in_tok + out_tok},
            }
        yield {"done": True, "sse_terminal": "[DONE]"}

    def responses(
        self,
        *,
        model: str,
        input: str | list[dict[str, Any]],
        instructions: str | None = None,
        tools: list[dict[str, Any]] | None = None,
        text: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        headers = self._outgoing_headers("aoai.ResponsesCreate")
        prompt_parts: list[str] = []
        if instructions:
            prompt_parts.append(instructions)
        if isinstance(input, str):
            prompt_parts.append(input)
        elif isinstance(input, list):
            for item in input:
                if isinstance(item, dict) and isinstance(item.get("content"), str):
                    prompt_parts.append(item["content"])
        else:
            raise ValidationException("input must be a string or list of message items")

        self._enforce_prompt_armor("\n".join(prompt_parts), headers)
        target = resolve_model_target(
            model,
            project_id=self._project_id,
            region=self._region,
            routing_map=self._routing_map,
            force_gemini_translation=True,
        )
        gen_cfg: dict[str, Any] = {}
        if text and isinstance(text.get("format"), dict):
            fmt = text["format"]
            if fmt.get("type") == "json_schema" and fmt.get("schema") is not None:
                gen_cfg["responseMimeType"] = "application/json"
                gen_cfg["responseSchema"] = normalize_tool_schema(fmt["schema"])
        payload: dict[str, Any] = {
            "contents": [{"role": "user", "parts": [{"text": p}]} for p in prompt_parts],
            "generationConfig": gen_cfg,
            **({"tools": _sanitize_aoai_tools(tools)} if tools else {}),
        }
        try:
            resp = self._transport.generate_content(
                resource_path=target.resource_path,
                payload=payload,
                headers=headers,
            )
        except Exception as exc:
            raise _map_aoai_error(exc) from exc
        cands = resp.get("candidates", [])
        out_txt = cands[0].get("content", {}).get("parts", [{}])[0].get("text", "") if cands else ""
        um = resp.get("usageMetadata", {})
        return {
            "id": "resp-bridge",
            "object": "response",
            "status": "completed",
            "model": model,
            "output": [
                {
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": out_txt}],
                }
            ],
            "usage": {
                "input_tokens": int(um.get("promptTokenCount", 0)),
                "output_tokens": int(um.get("candidatesTokenCount", 0)),
                "total_tokens": int(um.get("totalTokenCount", 0)),
            },
        }

    def embeddings(
        self,
        *,
        model: str,
        input: str | list[str],
        dimensions: int | None = None,
    ) -> dict[str, Any]:
        if isinstance(input, str):
            texts = [input]
        elif isinstance(input, list) and input and all(isinstance(x, str) for x in input):
            texts = list(input)
        else:
            raise ValidationException("input must be a non-empty string or list of strings")
        if any(t == "" for t in texts):
            raise ValidationException("embedding input strings must not be empty")

        headers = self._outgoing_headers("aoai.EmbeddingsCreate")
        dims = resolve_embedding_dimensions(model, dimensions)
        target = resolve_model_target(
            model,
            project_id=self._project_id,
            region=self._region,
            routing_map=self._routing_map,
        )
        try:
            pred = self._transport.predict_embeddings(
                resource_path=target.resource_path,
                texts=texts,
                output_dimensionality=dims,
                headers=headers,
            )
        except Exception as exc:
            raise _map_aoai_error(exc) from exc

        data: list[dict[str, Any]] = []
        total_tokens = 0
        for idx, item in enumerate(pred.get("predictions", [])):
            emb = item.get("embeddings", {})
            data.append({"object": "embedding", "index": idx, "embedding": emb.get("values", [])})
            total_tokens += int(emb.get("statistics", {}).get("token_count", 4))
        return {
            "object": "list",
            "data": data,
            "model": model,
            "usage": {"prompt_tokens": total_tokens, "total_tokens": total_tokens},
        }
