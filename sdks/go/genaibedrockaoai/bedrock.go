package genaibedrockaoai

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/mdhedley/gcp-migration-bridges/sdks/go/core"
)

// BedrockClient exposes AWS Bedrock Runtime operations backed by Vertex AI & Model Armor.
type BedrockClient struct {
	client *Client
}

type ConverseInput struct {
	ModelID             string
	Messages            []map[string]any
	System              []map[string]any
	InferenceConfig     map[string]any
	ToolConfig          map[string]any
	GuardrailIdentifier string
}

func (b *BedrockClient) shouldRunGuardrail(guardrailID string) (bool, error) {
	if guardrailID != "" {
		if _, err := ValidateGuardrailIdentifier(guardrailID); err != nil {
			return false, err
		}
		return true, nil
	}
	return b.client.modelArmorTemplate != "" || b.client.modelArmorEnabled, nil
}

func extractBedrockPromptText(messages, system []map[string]any) string {
	var parts []string
	for _, s := range system {
		if txt, ok := s["text"].(string); ok {
			parts = append(parts, txt)
		}
	}
	for _, msg := range messages {
		if blocks, ok := msg["content"].([]map[string]any); ok {
			for _, bl := range blocks {
				if txt, ok := bl["text"].(string); ok {
					parts = append(parts, txt)
				}
			}
		} else if rawBlocks, ok := msg["content"].([]any); ok {
			for _, item := range rawBlocks {
				if bl, ok := item.(map[string]any); ok {
					if txt, ok := bl["text"].(string); ok {
						parts = append(parts, txt)
					}
				}
			}
		}
	}
	return strings.Join(parts, "\n")
}

func asMap(v any) map[string]any {
	if m, ok := v.(map[string]any); ok {
		return m
	}
	return nil
}

func asSliceOfMaps(v any) []map[string]any {
	switch s := v.(type) {
	case []map[string]any:
		return s
	case []any:
		out := make([]map[string]any, 0, len(s))
		for _, item := range s {
			if m, ok := item.(map[string]any); ok {
				out = append(out, m)
			}
		}
		return out
	default:
		return nil
	}
}

func asInt(v any) int {
	switch n := v.(type) {
	case int:
		return n
	case int64:
		return int(n)
	case int32:
		return int(n)
	case float64:
		return int(n)
	case float32:
		return int(n)
	case json.Number:
		i, _ := n.Int64()
		return int(i)
	default:
		return 0
	}
}

func sanitizeToolConfig(toolConfig map[string]any) map[string]any {
	if toolConfig == nil {
		return nil
	}
	rawTools, hasTools := toolConfig["tools"]
	if !hasTools {
		return toolConfig
	}
	tools := asSliceOfMaps(rawTools)
	if tools == nil {
		return toolConfig
	}
	cleaned := make([]map[string]any, 0, len(tools))
	for _, t := range tools {
		if spec := asMap(t["toolSpec"]); spec != nil {
			if inSchema := asMap(spec["inputSchema"]); inSchema != nil {
				if rawJSON, ok := inSchema["json"]; ok {
					cleanedSpec := make(map[string]any, len(spec))
					for k, v := range spec {
						cleanedSpec[k] = v
					}
					cleanedSpec["inputSchema"] = map[string]any{
						"json": NormalizeToolSchema(rawJSON),
					}
					cleanedTool := make(map[string]any, len(t))
					for k, v := range t {
						cleanedTool[k] = v
					}
					cleanedTool["toolSpec"] = cleanedSpec
					cleaned = append(cleaned, cleanedTool)
					continue
				}
			}
		}
		cleaned = append(cleaned, t)
	}
	out := make(map[string]any, len(toolConfig))
	for k, v := range toolConfig {
		out[k] = v
	}
	out["tools"] = cleaned
	return out
}

func mapBedrockError(err error) error {
	var be *BridgeError
	if errors.As(err, &be) {
		return err
	}
	msg := err.Error()
	if strings.Contains(msg, "429") || strings.Contains(msg, "RESOURCE_EXHAUSTED") {
		return &BridgeError{
			Code:        "ThrottlingException",
			Message:     msg,
			StatusCode:  429,
			ErrorOrigin: "gcp-quota",
			RetryAfter:  1,
			Sentinel:    ErrThrottling,
		}
	}
	return err
}

func (b *BedrockClient) Converse(ctx context.Context, in ConverseInput) (map[string]any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(in.Messages) == 0 {
		return nil, &BridgeError{
			Code:        "ValidationException",
			Message:     "messages must contain at least one message",
			StatusCode:  400,
			ErrorOrigin: "bridge-validation",
			Sentinel:    ErrValidation,
		}
	}
	headers := b.client.outgoingHeaders(ctx, "bedrock.Converse")
	runArmor, err := b.shouldRunGuardrail(in.GuardrailIdentifier)
	if err != nil {
		return nil, err
	}
	if runArmor {
		tmpl, err := ResolveModelArmorTemplate(b.client.projectID, b.client.region, b.client.modelArmorTemplate, in.GuardrailIdentifier)
		if err != nil {
			return nil, err
		}
		san, err := b.client.transport.SanitizeUserPrompt(ctx, tmpl, extractBedrockPromptText(in.Messages, in.System), headers)
		if err != nil {
			return nil, mapBedrockError(err)
		}
		if san.Matched() {
			return map[string]any{
				"output": map[string]any{
					"message": map[string]any{
						"role":    "assistant",
						"content": []map[string]any{{"text": "Request blocked by Google Cloud Model Armor guardrail policy."}},
					},
				},
				"stopReason": "guardrail_intervened",
				"usage":      map[string]any{"inputTokens": 0, "outputTokens": 0, "totalTokens": 0},
			}, nil
		}
	}

	target, err := ResolveModelTarget(in.ModelID, b.client.projectID, b.client.region, b.client.routingMap, b.client.forceGeminiTranslation)
	if err != nil {
		return nil, err
	}
	genCfg := in.InferenceConfig
	if genCfg == nil {
		genCfg = map[string]any{}
	}
	payload := map[string]any{
		"contents":         in.Messages,
		"generationConfig": genCfg,
	}
	if cleanedTools := sanitizeToolConfig(in.ToolConfig); cleanedTools != nil {
		if toolsVal, ok := cleanedTools["tools"]; ok {
			payload["tools"] = toolsVal
		}
	}
	resp, err := b.client.transport.GenerateContent(ctx, target.ResourcePath, payload, headers)
	if err != nil {
		return nil, mapBedrockError(err)
	}

	outContent := make([]map[string]any, 0)
	stopReason := "end_turn"
	if cands := asSliceOfMaps(resp["candidates"]); len(cands) > 0 {
		if contentMap := asMap(cands[0]["content"]); contentMap != nil {
			for idx, part := range asSliceOfMaps(contentMap["parts"]) {
				if txt, ok := part["text"].(string); ok {
					outContent = append(outContent, map[string]any{"text": txt})
				} else if fc := asMap(part["functionCall"]); fc != nil {
					fnName, _ := fc["name"].(string)
					if fnName == "" {
						fnName = "tool"
					}
					existingID, _ := fc["id"].(string)
					args := fc["args"]
					if args == nil {
						args = map[string]any{}
					}
					outContent = append(outContent, map[string]any{
						"toolUse": map[string]any{
							"toolUseId": DeterministicToolUseID(0, idx, fnName, existingID),
							"name":      fnName,
							"input":     args,
						},
					})
					stopReason = "tool_use"
				}
			}
		}
	}

	if b.client.modelArmorScanOutput {
		tmpl, err := ResolveModelArmorTemplate(b.client.projectID, b.client.region, b.client.modelArmorTemplate, in.GuardrailIdentifier)
		if err != nil {
			return nil, err
		}
		var textParts []string
		for _, c := range outContent {
			if txt, ok := c["text"].(string); ok && txt != "" {
				textParts = append(textParts, txt)
			}
		}
		outSan, err := b.client.transport.SanitizeModelResponse(ctx, tmpl, strings.Join(textParts, "\n"), headers)
		if err != nil {
			return nil, mapBedrockError(err)
		}
		if outSan.Matched() {
			return map[string]any{
				"output": map[string]any{
					"message": map[string]any{
						"role":    "assistant",
						"content": []map[string]any{{"text": "Response blocked by Google Cloud Model Armor guardrail policy."}},
					},
				},
				"stopReason": "guardrail_intervened",
				"usage":      map[string]any{"inputTokens": 0, "outputTokens": 0, "totalTokens": 0},
				"metrics":    map[string]any{"latencyMs": 1},
			}, nil
		}
	}

	um := asMap(resp["usageMetadata"])
	inTok := asInt(um["promptTokenCount"])
	outTok := asInt(um["candidatesTokenCount"])
	totalTok := asInt(um["totalTokenCount"])
	if totalTok == 0 {
		totalTok = inTok + outTok
	}

	out := map[string]any{
		"output": map[string]any{
			"message": map[string]any{
				"role":    "assistant",
				"content": outContent,
			},
		},
		"stopReason": stopReason,
		"usage":      map[string]any{"inputTokens": inTok, "outputTokens": outTok, "totalTokens": totalTok},
		"metrics":    map[string]any{"latencyMs": 5},
	}
	if b.client.SchemaMode() == core.StrictEnvelope {
		out["_bridgeMeta"] = map[string]any{"targetResource": target.ResourcePath, "schemaMode": string(b.client.SchemaMode())}
	}
	return out, nil
}

func (b *BedrockClient) ConverseStream(ctx context.Context, in ConverseInput) ([]map[string]any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(in.Messages) == 0 {
		return nil, &BridgeError{Code: "ValidationException", Message: "messages must contain at least one message", StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrValidation}
	}
	headers := b.client.outgoingHeaders(ctx, "bedrock.ConverseStream")
	runArmor, err := b.shouldRunGuardrail(in.GuardrailIdentifier)
	if err != nil {
		return nil, err
	}
	if runArmor {
		tmpl, err := ResolveModelArmorTemplate(b.client.projectID, b.client.region, b.client.modelArmorTemplate, in.GuardrailIdentifier)
		if err != nil {
			return nil, err
		}
		san, err := b.client.transport.SanitizeUserPrompt(ctx, tmpl, extractBedrockPromptText(in.Messages, in.System), headers)
		if err != nil {
			return nil, mapBedrockError(err)
		}
		if san.Matched() {
			return []map[string]any{
				{"messageStart": map[string]any{"role": "assistant"}},
				{"contentBlockStart": map[string]any{"contentBlockIndex": 0, "start": map[string]any{}}},
				{"contentBlockDelta": map[string]any{"contentBlockIndex": 0, "delta": map[string]any{"text": "Request blocked by Google Cloud Model Armor guardrail policy."}}},
				{"contentBlockStop": map[string]any{"contentBlockIndex": 0}},
				{"messageStop": map[string]any{"stopReason": "guardrail_intervened"}},
				{"metadata": map[string]any{"usage": map[string]any{"inputTokens": 0, "outputTokens": 0, "totalTokens": 0}, "metrics": map[string]any{"latencyMs": 1}}},
			}, nil
		}
	}

	target, err := ResolveModelTarget(in.ModelID, b.client.projectID, b.client.region, b.client.routingMap, b.client.forceGeminiTranslation)
	if err != nil {
		return nil, err
	}
	genCfg := in.InferenceConfig
	if genCfg == nil {
		genCfg = map[string]any{}
	}
	payload := map[string]any{
		"contents":         in.Messages,
		"generationConfig": genCfg,
	}
	if cleanedTools := sanitizeToolConfig(in.ToolConfig); cleanedTools != nil {
		if toolsVal, ok := cleanedTools["tools"]; ok {
			payload["tools"] = toolsVal
		}
	}
	chunks, err := b.client.transport.StreamGenerateContent(ctx, target.ResourcePath, payload, headers)
	if err != nil {
		return nil, mapBedrockError(err)
	}
	events := []map[string]any{
		{"messageStart": map[string]any{"role": "assistant"}},
		{"contentBlockStart": map[string]any{"contentBlockIndex": 0, "start": map[string]any{}}},
	}
	inTok := 0
	outTok := 0
	stopReason := "end_turn"
	for _, chunk := range chunks {
		if cands := asSliceOfMaps(chunk["candidates"]); len(cands) > 0 {
			if contentMap := asMap(cands[0]["content"]); contentMap != nil {
				for idx, part := range asSliceOfMaps(contentMap["parts"]) {
					if txt, ok := part["text"].(string); ok {
						events = append(events, map[string]any{
							"contentBlockDelta": map[string]any{
								"contentBlockIndex": 0,
								"delta":             map[string]any{"text": txt},
							},
						})
					} else if fc := asMap(part["functionCall"]); fc != nil {
						fnName, _ := fc["name"].(string)
						if fnName == "" {
							fnName = "tool"
						}
						existingID, _ := fc["id"].(string)
						argsBytes, _ := json.Marshal(fc["args"])
						events = append(events, map[string]any{
							"contentBlockDelta": map[string]any{
								"contentBlockIndex": 0,
								"delta": map[string]any{
									"toolUse": map[string]any{
										"toolUseId": DeterministicToolUseID(0, idx, fnName, existingID),
										"name":      fnName,
										"input":     string(argsBytes),
									},
								},
							},
						})
						stopReason = "tool_use"
					}
				}
			}
		}
		if um := asMap(chunk["usageMetadata"]); um != nil {
			if _, ok := um["promptTokenCount"]; ok {
				inTok = asInt(um["promptTokenCount"])
			}
			if _, ok := um["candidatesTokenCount"]; ok {
				outTok = asInt(um["candidatesTokenCount"])
			}
		}
	}
	events = append(events,
		map[string]any{"contentBlockStop": map[string]any{"contentBlockIndex": 0}},
		map[string]any{"messageStop": map[string]any{"stopReason": stopReason}},
		map[string]any{
			"metadata": map[string]any{
				"usage":   map[string]any{"inputTokens": inTok, "outputTokens": outTok, "totalTokens": inTok + outTok},
				"metrics": map[string]any{"latencyMs": 5},
			},
		},
	)
	return events, nil
}

func (b *BedrockClient) InvokeModel(ctx context.Context, modelID string, jsonBody []byte) (map[string]any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var parsed map[string]any
	if err := json.Unmarshal(jsonBody, &parsed); err != nil {
		return nil, &BridgeError{Code: "ValidationException", Message: err.Error(), StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrValidation}
	}
	headers := b.client.outgoingHeaders(ctx, "bedrock.InvokeModel")
	target, err := ResolveModelTarget(modelID, b.client.projectID, b.client.region, b.client.routingMap, b.client.forceGeminiTranslation)
	if err != nil {
		return nil, err
	}
	if target.EndpointMode == "predict" {
		var texts []string
		if s, ok := parsed["inputText"].(string); ok {
			texts = []string{s}
		} else if s, ok := parsed["texts"].(string); ok {
			texts = []string{s}
		} else if arr, ok := parsed["texts"].([]any); ok {
			for _, item := range arr {
				texts = append(texts, fmt.Sprint(item))
			}
		} else if arr, ok := parsed["texts"].([]string); ok {
			texts = arr
		}
		if len(texts) == 0 {
			texts = []string{""}
		}
		dims, err := ResolveEmbeddingDimensions(modelID, asInt(parsed["dimensions"]))
		if err != nil {
			return nil, err
		}
		emb, err := b.client.transport.PredictEmbeddings(ctx, target.ResourcePath, texts, dims, headers)
		if err != nil {
			return nil, mapBedrockError(err)
		}
		var vec any = []float64{}
		tokCount := 0
		if preds := asSliceOfMaps(emb["predictions"]); len(preds) > 0 {
			if embMap := asMap(preds[0]["embeddings"]); embMap != nil {
				if vals, ok := embMap["values"]; ok && vals != nil {
					vec = vals
				}
				if stats := asMap(embMap["statistics"]); stats != nil {
					tokCount = asInt(stats["token_count"])
				}
				if tokCount == 0 {
					tokCount = 4
				}
			}
		}
		return map[string]any{
			"embedding":           vec,
			"inputTextTokenCount": tokCount,
		}, nil
	}

	rewritten := RewriteAnthropicVersion(parsed)
	resp, err := b.client.transport.GenerateContent(ctx, target.ResourcePath, rewritten, headers)
	if err != nil {
		return nil, mapBedrockError(err)
	}
	var textBuf strings.Builder
	if cands := asSliceOfMaps(resp["candidates"]); len(cands) > 0 {
		if contentMap := asMap(cands[0]["content"]); contentMap != nil {
			for _, part := range asSliceOfMaps(contentMap["parts"]) {
				if txt, ok := part["text"].(string); ok {
					textBuf.WriteString(txt)
				}
			}
		}
	}
	um := asMap(resp["usageMetadata"])
	inTok := asInt(um["promptTokenCount"])
	outTok := asInt(um["candidatesTokenCount"])
	return map[string]any{
		"id":             "msg_bridge",
		"type":           "message",
		"role":           "assistant",
		"content":        []map[string]any{{"type": "text", "text": textBuf.String()}},
		"model":          target.ModelID,
		"stop_reason":    "end_turn",
		"usage":          map[string]any{"input_tokens": inTok, "output_tokens": outTok},
		"_vertexPayload": rewritten,
	}, nil
}

func (b *BedrockClient) InvokeModelWithResponseStream(ctx context.Context, modelID string, jsonBody []byte) ([]map[string]any, error) {
	res, err := b.InvokeModel(ctx, modelID, jsonBody)
	if err != nil {
		return nil, err
	}
	textOut := ""
	if content := asSliceOfMaps(res["content"]); len(content) > 0 {
		textOut, _ = content[0]["text"].(string)
	}
	payloadBytes, err := json.Marshal(map[string]any{
		"type":  "content_block_delta",
		"delta": map[string]any{"type": "text_delta", "text": textOut},
	})
	if err != nil {
		return nil, err
	}
	chunk := base64.StdEncoding.EncodeToString(payloadBytes)
	return []map[string]any{{"chunk": map[string]any{"bytes": chunk}}}, nil
}

func (b *BedrockClient) ApplyGuardrail(ctx context.Context, guardrailID, source string, texts []string) (map[string]any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, err := ValidateGuardrailIdentifier(guardrailID); err != nil {
		return nil, err
	}
	headers := b.client.outgoingHeaders(ctx, "bedrock.ApplyGuardrail")
	tmpl, err := ResolveModelArmorTemplate(b.client.projectID, b.client.region, b.client.modelArmorTemplate, guardrailID)
	if err != nil {
		return nil, err
	}
	joined := strings.Join(texts, "\n")
	var res SanitizationResult
	if strings.EqualFold(source, "OUTPUT") {
		res, err = b.client.transport.SanitizeModelResponse(ctx, tmpl, joined, headers)
	} else {
		res, err = b.client.transport.SanitizeUserPrompt(ctx, tmpl, joined, headers)
	}
	if err != nil {
		return nil, mapBedrockError(err)
	}
	action := "NONE"
	if res.Matched() {
		action = "GUARDRAIL_INTERVENED"
	}
	return map[string]any{"action": action, "template": tmpl}, nil
}
