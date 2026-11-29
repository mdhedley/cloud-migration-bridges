"""Stage 2 AWS Bedrock Runtime client backed by Google GenAI, Vertex AI & Model Armor."""

from __future__ import annotations

import base64
import json
from collections.abc import Iterator
from typing import Any

from gcp_migration_bridges.core import AuditActor, BridgeClient, SchemaMode
from google import genai

from .exceptions import GenAiBridgeError, ThrottlingException, ValidationException
from .model_armor import (
    GenAiTransport,
    InMemoryGenAiTransport,
    resolve_model_armor_template,
    validate_guardrail_identifier,
)
from .routing import (
    deterministic_tool_use_id,
    normalize_tool_schema,
    parse_model_routing_map,
    resolve_embedding_dimensions,
    resolve_model_target,
    rewrite_anthropic_version,
)


def _extract_bedrock_prompt_text(messages: list[dict[str, Any]], system: list[dict[str, Any]] | None = None) -> str:
    parts: list[str] = []
    for sys_item in system or []:
        if isinstance(sys_item, dict) and isinstance(sys_item.get("text"), str):
            parts.append(sys_item["text"])
    for msg in messages:
        if not isinstance(msg, dict):
            continue
        for block in msg.get("content", []):
            if isinstance(block, dict) and isinstance(block.get("text"), str):
                parts.append(block["text"])
    return "\n".join(parts)


def _sanitize_tool_config(tool_config: dict[str, Any] | None) -> dict[str, Any] | None:
    if not tool_config:
        return None
    tools = tool_config.get("tools")
    if not isinstance(tools, list):
        return tool_config
    cleaned: list[dict[str, Any]] = []
    for t in tools:
        if not isinstance(t, dict):
            continue
        spec = t.get("toolSpec")
        if isinstance(spec, dict):
            in_schema = spec.get("inputSchema")
            if isinstance(in_schema, dict) and "json" in in_schema:
                cleaned_spec = dict(spec)
                cleaned_spec["inputSchema"] = {"json": normalize_tool_schema(in_schema["json"])}
                cleaned.append({"toolSpec": cleaned_spec})
                continue
        cleaned.append(t)
    return {**tool_config, "tools": cleaned}


def _map_vertex_error(exc: Exception) -> Exception:
    if isinstance(exc, GenAiBridgeError):
        return exc
    msg = str(exc)
    if "429" in msg or "RESOURCE_EXHAUSTED" in msg:
        return ThrottlingException(msg)
    return exc


class BedrockRuntimeBridgeClient(BridgeClient[genai.Client]):
    """Stage 2 AWS Bedrock Runtime wrapper exposing `.native` -> `google.genai.Client`."""

    def __init__(
        self,
        native_client: genai.Client | None = None,
        *,
        project_id: str = "e2e-project",
        region: str = "us-central1",
        model_armor_template: str = "",
        model_armor_enabled: bool = True,
        model_armor_scan_output: bool = False,
        routing_map: str | dict[str, str] | None = None,
        force_gemini_translation: bool = False,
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
        self._model_armor_scan_output = model_armor_scan_output
        self._routing_map = parse_model_routing_map(routing_map)
        self._force_gemini_translation = force_gemini_translation
        self._transport: GenAiTransport = transport if transport is not None else InMemoryGenAiTransport()

    def _clone_with_actor(self, actor: AuditActor) -> BedrockRuntimeBridgeClient:
        return BedrockRuntimeBridgeClient(
            self._native,
            project_id=self._project_id,
            region=self._region,
            model_armor_template=self._model_armor_template,
            model_armor_enabled=self._model_armor_enabled,
            model_armor_scan_output=self._model_armor_scan_output,
            routing_map=self._routing_map,
            force_gemini_translation=self._force_gemini_translation,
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

    def _should_run_guardrail(self, guardrail_id: str | None) -> bool:
        if guardrail_id is not None and guardrail_id != "":
            validate_guardrail_identifier(guardrail_id)
            return True
        return bool(self._model_armor_template or self._model_armor_enabled)

    def converse(
        self,
        *,
        modelId: str,
        messages: list[dict[str, Any]],
        system: list[dict[str, Any]] | None = None,
        inferenceConfig: dict[str, Any] | None = None,
        toolConfig: dict[str, Any] | None = None,
        guardrailConfig: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if not messages:
            raise ValidationException("messages must contain at least one message")
        headers = self._outgoing_headers("bedrock.Converse")
        guardrail_id = (guardrailConfig or {}).get("guardrailIdentifier")
        if self._should_run_guardrail(guardrail_id):
            tmpl = resolve_model_armor_template(
                project_id=self._project_id,
                region=self._region,
                configured_template=self._model_armor_template,
                guardrail_identifier=guardrail_id,
            )
            prompt_txt = _extract_bedrock_prompt_text(messages, system)
            try:
                san = self._transport.sanitize_user_prompt(template=tmpl, text=prompt_txt, headers=headers)
            except Exception as exc:
                raise _map_vertex_error(exc) from exc
            if san.matched:
                return {
                    "output": {
                        "message": {
                            "role": "assistant",
                            "content": [{"text": "Request blocked by Google Cloud Model Armor guardrail policy."}],
                        }
                    },
                    "stopReason": "guardrail_intervened",
                    "usage": {"inputTokens": 0, "outputTokens": 0, "totalTokens": 0},
                    "metrics": {"latencyMs": 1},
                    "trace": {
                        "guardrail": {
                            "action": "INTERVENED",
                            "inputAssessment": {"modelArmor": {"filterMatchState": "MATCH_FOUND"}},
                        }
                    },
                }

        target = resolve_model_target(
            modelId,
            project_id=self._project_id,
            region=self._region,
            routing_map=self._routing_map,
            force_gemini_translation=self._force_gemini_translation,
        )
        cleaned_tools = _sanitize_tool_config(toolConfig)
        payload: dict[str, Any] = {
            "contents": messages,
            "generationConfig": inferenceConfig or {},
            **({"tools": cleaned_tools["tools"]} if cleaned_tools and "tools" in cleaned_tools else {}),
        }
        try:
            resp = self._transport.generate_content(
                resource_path=target.resource_path,
                payload=payload,
                headers=headers,
            )
        except Exception as exc:
            raise _map_vertex_error(exc) from exc

        candidates = resp.get("candidates", [])
        parts = candidates[0].get("content", {}).get("parts", []) if candidates else []
        out_content: list[dict[str, Any]] = []
        stop_reason = "end_turn"
        for idx, part in enumerate(parts):
            if "text" in part:
                out_content.append({"text": part["text"]})
            elif "functionCall" in part:
                fc = part["functionCall"]
                out_content.append({
                    "toolUse": {
                        "toolUseId": deterministic_tool_use_id(0, idx, str(fc.get("name", "tool")), str(fc.get("id", ""))),
                        "name": fc.get("name", ""),
                        "input": fc.get("args", {}),
                    }
                })
                stop_reason = "tool_use"

        if self._model_armor_scan_output:
            tmpl = resolve_model_armor_template(
                project_id=self._project_id,
                region=self._region,
                configured_template=self._model_armor_template,
                guardrail_identifier=guardrail_id,
            )
            out_txt = "\n".join(c["text"] for c in out_content if "text" in c)
            out_san = self._transport.sanitize_model_response(template=tmpl, text=out_txt, headers=headers)
            if out_san.matched:
                return {
                    "output": {
                        "message": {
                            "role": "assistant",
                            "content": [{"text": "Response blocked by Google Cloud Model Armor guardrail policy."}],
                        }
                    },
                    "stopReason": "guardrail_intervened",
                    "usage": {"inputTokens": 0, "outputTokens": 0, "totalTokens": 0},
                    "metrics": {"latencyMs": 1},
                }

        usage_meta = resp.get("usageMetadata", {})
        in_tok = int(usage_meta.get("promptTokenCount", 0))
        out_tok = int(usage_meta.get("candidatesTokenCount", 0))
        result: dict[str, Any] = {
            "output": {"message": {"role": "assistant", "content": out_content}},
            "stopReason": stop_reason,
            "usage": {"inputTokens": in_tok, "outputTokens": out_tok, "totalTokens": in_tok + out_tok},
            "metrics": {"latencyMs": 5},
        }
        if self.schema_mode == SchemaMode.STRICT_ENVELOPE:
            result["_bridgeMeta"] = {"targetResource": target.resource_path, "schemaMode": self.schema_mode.value}
        return result

    def converse_stream(
        self,
        *,
        modelId: str,
        messages: list[dict[str, Any]],
        system: list[dict[str, Any]] | None = None,
        inferenceConfig: dict[str, Any] | None = None,
        toolConfig: dict[str, Any] | None = None,
        guardrailConfig: dict[str, Any] | None = None,
    ) -> Iterator[dict[str, Any]]:
        if not messages:
            raise ValidationException("messages must contain at least one message")
        headers = self._outgoing_headers("bedrock.ConverseStream")
        guardrail_id = (guardrailConfig or {}).get("guardrailIdentifier")
        if self._should_run_guardrail(guardrail_id):
            tmpl = resolve_model_armor_template(
                project_id=self._project_id,
                region=self._region,
                configured_template=self._model_armor_template,
                guardrail_identifier=guardrail_id,
            )
            prompt_txt = _extract_bedrock_prompt_text(messages, system)
            try:
                san = self._transport.sanitize_user_prompt(template=tmpl, text=prompt_txt, headers=headers)
            except Exception as exc:
                raise _map_vertex_error(exc) from exc
            if san.matched:
                yield {"messageStart": {"role": "assistant"}}
                yield {"contentBlockStart": {"contentBlockIndex": 0, "start": {}}}
                yield {"contentBlockDelta": {"contentBlockIndex": 0, "delta": {"text": "Request blocked by Google Cloud Model Armor guardrail policy."}}}
                yield {"contentBlockStop": {"contentBlockIndex": 0}}
                yield {"messageStop": {"stopReason": "guardrail_intervened"}}
                yield {"metadata": {"usage": {"inputTokens": 0, "outputTokens": 0, "totalTokens": 0}, "metrics": {"latencyMs": 1}}}
                return

        target = resolve_model_target(
            modelId,
            project_id=self._project_id,
            region=self._region,
            routing_map=self._routing_map,
            force_gemini_translation=self._force_gemini_translation,
        )
        cleaned_tools = _sanitize_tool_config(toolConfig)
        payload: dict[str, Any] = {
            "contents": messages,
            "generationConfig": inferenceConfig or {},
            **({"tools": cleaned_tools["tools"]} if cleaned_tools and "tools" in cleaned_tools else {}),
        }
        try:
            chunks = self._transport.stream_generate_content(
                resource_path=target.resource_path,
                payload=payload,
                headers=headers,
            )
        except Exception as exc:
            raise _map_vertex_error(exc) from exc

        yield {"messageStart": {"role": "assistant"}}
        yield {"contentBlockStart": {"contentBlockIndex": 0, "start": {}}}
        in_tok = 0
        out_tok = 0
        for chunk in chunks:
            cands = chunk.get("candidates", [])
            parts = cands[0].get("content", {}).get("parts", []) if cands else []
            for p in parts:
                if "text" in p:
                    yield {"contentBlockDelta": {"contentBlockIndex": 0, "delta": {"text": p["text"]}}}
            um = chunk.get("usageMetadata", {})
            if um:
                in_tok = int(um.get("promptTokenCount", in_tok))
                out_tok = int(um.get("candidatesTokenCount", out_tok))
        yield {"contentBlockStop": {"contentBlockIndex": 0}}
        yield {"messageStop": {"stopReason": "end_turn"}}
        yield {"metadata": {"usage": {"inputTokens": in_tok, "outputTokens": out_tok, "totalTokens": in_tok + out_tok}, "metrics": {"latencyMs": 5}}}

    def invoke_model(self, *, modelId: str, body: bytes | str | dict[str, Any]) -> dict[str, Any]:
        headers = self._outgoing_headers("bedrock.InvokeModel")
        if isinstance(body, (bytes, bytearray)):
            try:
                raw_str = body.decode("utf-8")
                raw_parsed = json.loads(raw_str)
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise ValidationException(f"Invalid InvokeModel JSON: {exc}") from exc
        elif isinstance(body, str):
            try:
                raw_parsed = json.loads(body)
            except json.JSONDecodeError as exc:
                raise ValidationException(f"Invalid InvokeModel JSON: {exc}") from exc
        elif isinstance(body, dict):
            raw_parsed = dict(body)
        else:
            raise ValidationException("body must be JSON bytes, str, or dict")
        if not isinstance(raw_parsed, dict):
            raise ValidationException("InvokeModel body must be a JSON object")
        parsed: dict[str, Any] = raw_parsed

        target = resolve_model_target(
            modelId,
            project_id=self._project_id,
            region=self._region,
            routing_map=self._routing_map,
            force_gemini_translation=self._force_gemini_translation,
        )
        if target.endpoint_mode == "predict":
            if "inputText" in parsed:
                raw_text = parsed["inputText"]
                if not isinstance(raw_text, str):
                    raise ValidationException("inputText must be a string")
                texts_in = [raw_text]
            elif "texts" in parsed:
                raw_texts = parsed["texts"]
                if isinstance(raw_texts, str):
                    texts_in = [raw_texts]
                elif isinstance(raw_texts, list) and all(isinstance(t, str) for t in raw_texts):
                    texts_in = list(raw_texts) if raw_texts else [""]
                else:
                    raise ValidationException("texts must be a string or list of strings")
            else:
                texts_in = [""]
            raw_dims = parsed.get("dimensions")
            if raw_dims is not None and (not isinstance(raw_dims, int) or isinstance(raw_dims, bool)):
                raise ValidationException("dimensions must be an integer between 1 and 4096")
            dims = resolve_embedding_dimensions(modelId, raw_dims)
            try:
                emb = self._transport.predict_embeddings(
                    resource_path=target.resource_path,
                    texts=texts_in,
                    output_dimensionality=dims,
                    headers=headers,
                )
            except Exception as exc:
                raise _map_vertex_error(exc) from exc
            preds = emb.get("predictions", [])
            vec = preds[0]["embeddings"]["values"] if preds else []
            return {"embedding": vec, "inputTextTokenCount": 4}

        rewritten = rewrite_anthropic_version(parsed)
        try:
            resp = self._transport.generate_content(
                resource_path=target.resource_path,
                payload=rewritten,
                headers=headers,
            )
        except Exception as exc:
            raise _map_vertex_error(exc) from exc
        cands = resp.get("candidates", [])
        txt = cands[0].get("content", {}).get("parts", [{}])[0].get("text", "") if cands else ""
        um = resp.get("usageMetadata", {})
        return {
            "id": "msg_bridge",
            "type": "message",
            "role": "assistant",
            "content": [{"type": "text", "text": txt}],
            "model": target.model_id,
            "stop_reason": "end_turn",
            "usage": {
                "input_tokens": int(um.get("promptTokenCount", 0)),
                "output_tokens": int(um.get("candidatesTokenCount", 0)),
            },
            "_vertexPayload": rewritten,
        }

    def invoke_model_with_response_stream(
        self, *, modelId: str, body: bytes | str | dict[str, Any]
    ) -> Iterator[dict[str, Any]]:
        res = self.invoke_model(modelId=modelId, body=body)
        chunk_bytes = json.dumps({"type": "content_block_delta", "delta": {"type": "text_delta", "text": res["content"][0]["text"]}}).encode("utf-8")
        yield {"chunk": {"bytes": base64.b64encode(chunk_bytes).decode("ascii")}}

    def apply_guardrail(
        self,
        *,
        guardrailIdentifier: str,
        guardrailVersion: str = "DRAFT",
        source: str = "INPUT",
        content: list[dict[str, Any]],
    ) -> dict[str, Any]:
        _ = guardrailVersion
        validate_guardrail_identifier(guardrailIdentifier)
        headers = self._outgoing_headers("bedrock.ApplyGuardrail")
        tmpl = resolve_model_armor_template(
            project_id=self._project_id,
            region=self._region,
            configured_template=self._model_armor_template,
            guardrail_identifier=guardrailIdentifier,
        )
        texts = [
            c["text"]["text"] if isinstance(c.get("text"), dict) else str(c.get("text", ""))
            for c in content
            if isinstance(c, dict)
        ]
        joined = "\n".join(t for t in texts if t)
        if source.upper() == "OUTPUT":
            res = self._transport.sanitize_model_response(template=tmpl, text=joined, headers=headers)
        else:
            res = self._transport.sanitize_user_prompt(template=tmpl, text=joined, headers=headers)
        if res.matched:
            return {
                "action": "GUARDRAIL_INTERVENED",
                "outputs": [{"text": "Blocked by Google Cloud Model Armor guardrail policy."}],
                "assessments": [{"modelArmor": {"filterMatchState": "MATCH_FOUND", "template": tmpl}}],
            }
        return {
            "action": "NONE",
            "outputs": [],
            "assessments": [{"modelArmor": {"filterMatchState": "NO_MATCH_FOUND", "template": tmpl}}],
        }
