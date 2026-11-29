package genaibedrockaoai

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

// AzureOpenAIClient exposes Azure OpenAI operations backed by Vertex AI & Model Armor.
type AzureOpenAIClient struct {
	client *Client
}

type chatCompletionsConfig struct {
	tools          []map[string]any
	responseFormat map[string]any
	temperature    *float64
	maxTokens      *int
	includeUsage   bool
}

// ChatCompletionsOption configures optional fields on ChatCompletions and ChatCompletionsStream.
type ChatCompletionsOption func(*chatCompletionsConfig)

func WithTools(tools []map[string]any) ChatCompletionsOption {
	return func(c *chatCompletionsConfig) { c.tools = tools }
}

func WithResponseFormat(rf map[string]any) ChatCompletionsOption {
	return func(c *chatCompletionsConfig) { c.responseFormat = rf }
}

func WithTemperature(t float64) ChatCompletionsOption {
	return func(c *chatCompletionsConfig) { c.temperature = &t }
}

func WithMaxTokens(m int) ChatCompletionsOption {
	return func(c *chatCompletionsConfig) { c.maxTokens = &m }
}

func WithIncludeUsage(include bool) ChatCompletionsOption {
	return func(c *chatCompletionsConfig) { c.includeUsage = include }
}

type responsesConfig struct {
	tools      []map[string]any
	textFormat map[string]any
}

// ResponsesOption configures optional fields on Responses.
type ResponsesOption func(*responsesConfig)

func WithResponsesTools(tools []map[string]any) ResponsesOption {
	return func(c *responsesConfig) { c.tools = tools }
}

func WithTextFormat(tf map[string]any) ResponsesOption {
	return func(c *responsesConfig) { c.textFormat = tf }
}

func extractAOAIPromptText(messages []map[string]any) string {
	var parts []string
	for _, msg := range messages {
		switch content := msg["content"].(type) {
		case string:
			parts = append(parts, content)
		case []map[string]any:
			for _, item := range content {
				if txt, ok := item["text"].(string); ok {
					parts = append(parts, txt)
				}
			}
		case []any:
			for _, raw := range content {
				if item, ok := raw.(map[string]any); ok {
					if txt, ok := item["text"].(string); ok {
						parts = append(parts, txt)
					}
				}
			}
		}
	}
	return strings.Join(parts, "\n")
}

func sanitizeAOAITools(tools []map[string]any) []map[string]any {
	if len(tools) == 0 {
		return nil
	}
	cleaned := make([]map[string]any, 0, len(tools))
	for _, t := range tools {
		if t == nil {
			continue
		}
		if fn := asMap(t["function"]); fn != nil {
			if params, hasParams := fn["parameters"]; hasParams {
				cleanedFn := make(map[string]any, len(fn))
				for k, v := range fn {
					cleanedFn[k] = v
				}
				cleanedFn["parameters"] = NormalizeToolSchema(params)
				cleanedTool := make(map[string]any, len(t))
				for k, v := range t {
					cleanedTool[k] = v
				}
				cleanedTool["function"] = cleanedFn
				cleaned = append(cleaned, cleanedTool)
				continue
			}
		}
		cleaned = append(cleaned, t)
	}
	return cleaned
}

func mapAOAIError(err error) error {
	var be *BridgeError
	if errors.As(err, &be) {
		return err
	}
	msg := err.Error()
	if strings.Contains(msg, "429") || strings.Contains(msg, "RESOURCE_EXHAUSTED") {
		return &BridgeError{
			Code:        "rate_limit_exceeded",
			Message:     msg,
			StatusCode:  429,
			ErrorOrigin: "gcp-quota",
			RetryAfter:  1,
			Sentinel:    ErrRateLimit,
		}
	}
	return err
}

func (a *AzureOpenAIClient) enforcePromptArmor(ctx context.Context, promptText string, headers map[string]string) error {
	if a.client.modelArmorTemplate == "" && !a.client.modelArmorEnabled {
		return nil
	}
	tmpl, err := ResolveModelArmorTemplate(a.client.projectID, a.client.region, a.client.modelArmorTemplate, "")
	if err != nil {
		return err
	}
	san, err := a.client.transport.SanitizeUserPrompt(ctx, tmpl, promptText, headers)
	if err != nil {
		return mapAOAIError(err)
	}
	if san.Matched() {
		return &BridgeError{
			Code:        "content_filter",
			Message:     "The response was filtered due to the prompt triggering Google Cloud Model Armor safety policy (ResponsibleAIPolicyViolation: jailbreak detected).",
			StatusCode:  400,
			ErrorOrigin: "gcp-model-armor",
			Sentinel:    ErrContentFilter,
		}
	}
	return nil
}

func buildAOAIGenConfig(cfg chatCompletionsConfig) map[string]any {
	genCfg := map[string]any{}
	if cfg.temperature != nil {
		genCfg["temperature"] = *cfg.temperature
	}
	if cfg.maxTokens != nil {
		genCfg["maxOutputTokens"] = *cfg.maxTokens
	}
	if cfg.responseFormat != nil {
		switch cfg.responseFormat["type"] {
		case "json_object":
			genCfg["responseMimeType"] = "application/json"
		case "json_schema":
			genCfg["responseMimeType"] = "application/json"
			if js := asMap(cfg.responseFormat["json_schema"]); js != nil && js["schema"] != nil {
				genCfg["responseSchema"] = NormalizeToolSchema(js["schema"])
			}
		}
	}
	return genCfg
}

func (a *AzureOpenAIClient) ChatCompletions(ctx context.Context, model string, messages []map[string]any, opts ...ChatCompletionsOption) (map[string]any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(messages) == 0 {
		return nil, &BridgeError{Code: "ValidationException", Message: "messages must contain at least one message", StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrValidation}
	}
	var cfg chatCompletionsConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	headers := a.client.outgoingHeaders(ctx, "aoai.ChatCompletionsCreate")
	if err := a.enforcePromptArmor(ctx, extractAOAIPromptText(messages), headers); err != nil {
		return nil, err
	}
	target, err := ResolveModelTarget(model, a.client.projectID, a.client.region, a.client.routingMap, true)
	if err != nil {
		return nil, err
	}
	payload := map[string]any{
		"contents":         messages,
		"generationConfig": buildAOAIGenConfig(cfg),
	}
	if cleanedTools := sanitizeAOAITools(cfg.tools); len(cleanedTools) > 0 {
		payload["tools"] = cleanedTools
	}
	resp, err := a.client.transport.GenerateContent(ctx, target.ResourcePath, payload, headers)
	if err != nil {
		return nil, mapAOAIError(err)
	}

	var textBuf strings.Builder
	var toolCalls []map[string]any
	if cands := asSliceOfMaps(resp["candidates"]); len(cands) > 0 {
		if contentMap := asMap(cands[0]["content"]); contentMap != nil {
			for idx, part := range asSliceOfMaps(contentMap["parts"]) {
				if txt, ok := part["text"].(string); ok {
					textBuf.WriteString(txt)
				} else if fc := asMap(part["functionCall"]); fc != nil {
					fnName, _ := fc["name"].(string)
					if fnName == "" {
						fnName = "fn"
					}
					existingID, _ := fc["id"].(string)
					args := fc["args"]
					if args == nil {
						args = map[string]any{}
					}
					argsJSON, err := json.Marshal(args)
					if err != nil {
						return nil, err
					}
					toolCalls = append(toolCalls, map[string]any{
						"id":   DeterministicToolUseID(0, idx, fnName, existingID),
						"type": "function",
						"function": map[string]any{
							"name":      fnName,
							"arguments": string(argsJSON),
						},
					})
				}
			}
		}
	}

	um := asMap(resp["usageMetadata"])
	inTok := asInt(um["promptTokenCount"])
	outTok := asInt(um["candidatesTokenCount"])
	totalTok := asInt(um["totalTokenCount"])
	if totalTok == 0 {
		totalTok = inTok + outTok
	}

	textOut := textBuf.String()
	var contentVal any = textOut
	finishReason := "stop"
	if len(toolCalls) > 0 {
		finishReason = "tool_calls"
		if textOut == "" {
			contentVal = nil
		}
	}
	msgObj := map[string]any{
		"role":    "assistant",
		"content": contentVal,
	}
	if len(toolCalls) > 0 {
		msgObj["tool_calls"] = toolCalls
	}

	return map[string]any{
		"id":      "chatcmpl-bridge",
		"object":  "chat.completion",
		"created": time.Now().Unix(),
		"model":   model,
		"choices": []map[string]any{
			{"index": 0, "message": msgObj, "finish_reason": finishReason},
		},
		"usage": map[string]any{
			"prompt_tokens":     inTok,
			"completion_tokens": outTok,
			"total_tokens":      totalTok,
		},
	}, nil
}

func (a *AzureOpenAIClient) ChatCompletionsStream(ctx context.Context, model string, messages []map[string]any, opts ...ChatCompletionsOption) ([]map[string]any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(messages) == 0 {
		return nil, &BridgeError{Code: "ValidationException", Message: "messages must contain at least one message", StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrValidation}
	}
	var cfg chatCompletionsConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	headers := a.client.outgoingHeaders(ctx, "aoai.ChatCompletionsCreate")
	if err := a.enforcePromptArmor(ctx, extractAOAIPromptText(messages), headers); err != nil {
		return nil, err
	}
	target, err := ResolveModelTarget(model, a.client.projectID, a.client.region, a.client.routingMap, true)
	if err != nil {
		return nil, err
	}
	payload := map[string]any{
		"contents":         messages,
		"generationConfig": buildAOAIGenConfig(cfg),
	}
	if cleanedTools := sanitizeAOAITools(cfg.tools); len(cleanedTools) > 0 {
		payload["tools"] = cleanedTools
	}
	chunks, err := a.client.transport.StreamGenerateContent(ctx, target.ResourcePath, payload, headers)
	if err != nil {
		return nil, mapAOAIError(err)
	}
	created := time.Now().Unix()
	sse := []map[string]any{
		{
			"id":      "chatcmpl-bridge",
			"object":  "chat.completion.chunk",
			"created": created,
			"model":   model,
			"choices": []map[string]any{
				{"index": 0, "delta": map[string]any{"role": "assistant"}, "finish_reason": nil},
			},
		},
	}
	inTok := 0
	outTok := 0
	for _, chunk := range chunks {
		if cands := asSliceOfMaps(chunk["candidates"]); len(cands) > 0 {
			if contentMap := asMap(cands[0]["content"]); contentMap != nil {
				for _, part := range asSliceOfMaps(contentMap["parts"]) {
					if txt, ok := part["text"].(string); ok {
						sse = append(sse, map[string]any{
							"id":      "chatcmpl-bridge",
							"object":  "chat.completion.chunk",
							"created": created,
							"model":   model,
							"choices": []map[string]any{
								{"index": 0, "delta": map[string]any{"content": txt}, "finish_reason": nil},
							},
						})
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
	sse = append(sse, map[string]any{
		"id":      "chatcmpl-bridge",
		"object":  "chat.completion.chunk",
		"created": created,
		"model":   model,
		"choices": []map[string]any{
			{"index": 0, "delta": map[string]any{}, "finish_reason": "stop"},
		},
	})
	if cfg.includeUsage {
		sse = append(sse, map[string]any{
			"id":      "chatcmpl-bridge",
			"object":  "chat.completion.chunk",
			"created": created,
			"model":   model,
			"choices": []map[string]any{},
			"usage": map[string]any{
				"prompt_tokens":     inTok,
				"completion_tokens": outTok,
				"total_tokens":      inTok + outTok,
			},
		})
	}
	sse = append(sse, map[string]any{"done": true, "sse_terminal": "[DONE]"})
	return sse, nil
}

func (a *AzureOpenAIClient) Responses(ctx context.Context, model, input, instructions string, opts ...ResponsesOption) (map[string]any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if input == "" {
		return nil, &BridgeError{Code: "ValidationException", Message: "input must not be empty", StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrValidation}
	}
	var cfg responsesConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	headers := a.client.outgoingHeaders(ctx, "aoai.ResponsesCreate")
	var promptParts []string
	if instructions != "" {
		promptParts = append(promptParts, instructions)
	}
	promptParts = append(promptParts, input)
	if err := a.enforcePromptArmor(ctx, strings.Join(promptParts, "\n"), headers); err != nil {
		return nil, err
	}
	target, err := ResolveModelTarget(model, a.client.projectID, a.client.region, a.client.routingMap, true)
	if err != nil {
		return nil, err
	}
	contents := make([]map[string]any, 0, len(promptParts))
	for _, p := range promptParts {
		contents = append(contents, map[string]any{
			"role":  "user",
			"parts": []map[string]any{{"text": p}},
		})
	}
	genCfg := map[string]any{}
	if cfg.textFormat != nil {
		if fmtObj := asMap(cfg.textFormat["format"]); fmtObj != nil {
			if fmtObj["type"] == "json_schema" && fmtObj["schema"] != nil {
				genCfg["responseMimeType"] = "application/json"
				genCfg["responseSchema"] = NormalizeToolSchema(fmtObj["schema"])
			}
		} else if cfg.textFormat["type"] == "json_schema" && cfg.textFormat["schema"] != nil {
			genCfg["responseMimeType"] = "application/json"
			genCfg["responseSchema"] = NormalizeToolSchema(cfg.textFormat["schema"])
		}
	}
	payload := map[string]any{
		"contents":         contents,
		"generationConfig": genCfg,
	}
	if cleanedTools := sanitizeAOAITools(cfg.tools); len(cleanedTools) > 0 {
		payload["tools"] = cleanedTools
	}
	resp, err := a.client.transport.GenerateContent(ctx, target.ResourcePath, payload, headers)
	if err != nil {
		return nil, mapAOAIError(err)
	}

	var outBuf strings.Builder
	if cands := asSliceOfMaps(resp["candidates"]); len(cands) > 0 {
		if contentMap := asMap(cands[0]["content"]); contentMap != nil {
			for _, part := range asSliceOfMaps(contentMap["parts"]) {
				if txt, ok := part["text"].(string); ok {
					outBuf.WriteString(txt)
				}
			}
		}
	}
	um := asMap(resp["usageMetadata"])
	inTok := asInt(um["promptTokenCount"])
	outTok := asInt(um["candidatesTokenCount"])
	totalTok := asInt(um["totalTokenCount"])
	if totalTok == 0 {
		totalTok = inTok + outTok
	}

	return map[string]any{
		"id":     "resp-bridge",
		"object": "response",
		"status": "completed",
		"model":  model,
		"output": []map[string]any{
			{
				"type": "message",
				"role": "assistant",
				"content": []map[string]any{
					{"type": "output_text", "text": outBuf.String()},
				},
			},
		},
		"usage": map[string]any{
			"input_tokens":  inTok,
			"output_tokens": outTok,
			"total_tokens":  totalTok,
		},
	}, nil
}

func (a *AzureOpenAIClient) Embeddings(ctx context.Context, model string, inputs []string, dimensions int) (map[string]any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(inputs) == 0 {
		return nil, &BridgeError{Code: "ValidationException", Message: "input must not be empty", StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrValidation}
	}
	for _, s := range inputs {
		if s == "" {
			return nil, &BridgeError{Code: "ValidationException", Message: "embedding input strings must not be empty", StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrValidation}
		}
	}
	headers := a.client.outgoingHeaders(ctx, "aoai.EmbeddingsCreate")
	dims, err := ResolveEmbeddingDimensions(model, dimensions)
	if err != nil {
		return nil, err
	}
	target, err := ResolveModelTarget(model, a.client.projectID, a.client.region, a.client.routingMap, false)
	if err != nil {
		return nil, err
	}
	pred, err := a.client.transport.PredictEmbeddings(ctx, target.ResourcePath, inputs, dims, headers)
	if err != nil {
		return nil, mapAOAIError(err)
	}
	preds := asSliceOfMaps(pred["predictions"])
	data := make([]map[string]any, 0, len(preds))
	totalTokens := 0
	for i, p := range preds {
		if emb := asMap(p["embeddings"]); emb != nil {
			data = append(data, map[string]any{"object": "embedding", "index": i, "embedding": emb["values"]})
			tok := 0
			if stats := asMap(emb["statistics"]); stats != nil {
				tok = asInt(stats["token_count"])
			}
			if tok == 0 {
				tok = 4
			}
			totalTokens += tok
		}
	}
	return map[string]any{
		"object": "list",
		"data":   data,
		"model":  model,
		"usage": map[string]any{
			"prompt_tokens": totalTokens,
			"total_tokens":  totalTokens,
		},
	}, nil
}
