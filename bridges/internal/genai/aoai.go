package genai

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

func (h *Handler) handleAOAIChatCompletions(w http.ResponseWriter, r *http.Request, rawDeployment string) error {
	ctx := r.Context()
	route, err := h.cfg.ResolveRoute(rawDeployment)
	if err != nil {
		return err
	}

	rawBody, err := io.ReadAll(io.LimitReader(r.Body, maxInboundBodyBytes))
	if err != nil {
		return validationErr("failed to read Azure OpenAI chat/completions body")
	}
	var req struct {
		Model    string `json:"model"`
		Messages []struct {
			Role       string `json:"role"`
			Content    any    `json:"content"`
			Name       string `json:"name,omitempty"`
			ToolCallID string `json:"tool_call_id,omitempty"`
			ToolCalls  []struct {
				ID       string `json:"id"`
				Type     string `json:"type"`
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls,omitempty"`
		} `json:"messages"`
		Temperature         *float64 `json:"temperature,omitempty"`
		TopP                *float64 `json:"top_p,omitempty"`
		MaxTokens           *int     `json:"max_tokens,omitempty"`
		MaxCompletionTokens *int     `json:"max_completion_tokens,omitempty"`
		Stop                any      `json:"stop,omitempty"`
		Stream              bool     `json:"stream,omitempty"`
		StreamOptions       *struct {
			IncludeUsage bool `json:"include_usage"`
		} `json:"stream_options,omitempty"`
		Tools []struct {
			Type     string `json:"type"`
			Function struct {
				Name        string         `json:"name"`
				Description string         `json:"description"`
				Parameters  map[string]any `json:"parameters"`
			} `json:"function"`
		} `json:"tools,omitempty"`
		ToolChoice     any `json:"tool_choice,omitempty"`
		ResponseFormat *struct {
			Type       string `json:"type"`
			JSONSchema *struct {
				Name   string         `json:"name"`
				Schema map[string]any `json:"schema"`
				Strict bool           `json:"strict"`
			} `json:"json_schema,omitempty"`
		} `json:"response_format,omitempty"`
	}
	if err := json.Unmarshal(rawBody, &req); err != nil {
		return validationErr("invalid JSON in Azure OpenAI chat/completions request")
	}
	if len(req.Messages) == 0 {
		return validationErr("messages must be non-empty")
	}

	var sysBuf, promptBuf strings.Builder
	irMsgs := make([]Message, 0, len(req.Messages))
	toolIDToName := make(map[string]string)

	for _, m := range req.Messages {
		role := strings.ToLower(strings.TrimSpace(m.Role))
		text := extractOpenAIContentText(m.Content)
		if role == "system" || role == "developer" {
			if text != "" {
				if sysBuf.Len() > 0 {
					sysBuf.WriteByte('\n')
				}
				sysBuf.WriteString(text)
			}
			continue
		}
		if role == "user" && text != "" {
			if promptBuf.Len() > 0 {
				promptBuf.WriteByte('\n')
			}
			promptBuf.WriteString(text)
		}
		var parts []Part
		if text != "" {
			parts = append(parts, Part{Text: text})
		}
		for _, tc := range m.ToolCalls {
			toolIDToName[tc.ID] = tc.Function.Name
			var args map[string]any
			if tc.Function.Arguments != "" {
				_ = json.Unmarshal([]byte(tc.Function.Arguments), &args)
			}
			parts = append(parts, Part{
				ToolCall: &ToolCall{
					ID:    tc.ID,
					Name:  tc.Function.Name,
					Input: args,
				},
			})
		}
		if role == "tool" {
			parts = append(parts, Part{
				ToolResult: &ToolResult{
					ToolUseID: m.ToolCallID,
					Name:      toolIDToName[m.ToolCallID],
					Content:   text,
				},
			})
		}
		irMsgs = append(irMsgs, Message{Role: role, Parts: parts})
	}
	if len(irMsgs) == 0 && sysBuf.Len() > 0 {
		irMsgs = append(irMsgs, Message{Role: "user", Parts: []Part{{Text: sysBuf.String()}}})
	}

	// Pre-prompt Model Armor check (always returns 400 content_filter on MATCH_FOUND).
	sanRes, err := EvaluatePrePrompt(ctx, h.cfg, h.backend, "", promptBuf.String())
	if err != nil {
		return err
	}
	if sanRes.Matched() {
		WriteAOAIContentFilterBlocked(w)
		return nil
	}

	maxTok := req.MaxCompletionTokens
	if maxTok == nil {
		maxTok = req.MaxTokens
	}
	genReq := GenerateRequest{
		TargetModelPath: route.ModelPath,
		Location:        h.cfg.Region,
		SystemPrompt:    sysBuf.String(),
		Messages:        irMsgs,
		ToolChoice:      req.ToolChoice,
		Config: GenerationConfig{
			Temperature:   req.Temperature,
			TopP:          req.TopP,
			MaxTokens:     maxTok,
			StopSequences: parseOpenAIStop(req.Stop),
		},
	}
	if req.ResponseFormat != nil {
		switch req.ResponseFormat.Type {
		case "json_object":
			genReq.Config.ResponseMIMEType = "application/json"
		case "json_schema":
			genReq.Config.ResponseMIMEType = "application/json"
			if req.ResponseFormat.JSONSchema != nil {
				genReq.Config.ResponseSchema = SanitizeToolSchema(req.ResponseFormat.JSONSchema.Schema)
			}
		}
	}
	for _, t := range req.Tools {
		if t.Type != "" && t.Type != "function" {
			continue
		}
		genReq.Tools = append(genReq.Tools, ToolDef{
			Name:        t.Function.Name,
			Description: t.Function.Description,
			InputSchema: SanitizeToolSchema(t.Function.Parameters),
		})
	}

	modelLabel := route.SourceModel
	if req.Model != "" {
		modelLabel = req.Model
	}
	reqID := uuid.NewString()
	created := time.Now().Unix()
	completionID := "chatcmpl-" + strings.ReplaceAll(reqID, "-", "")[:16]

	if !req.Stream {
		resp, err := h.backend.GenerateContent(ctx, genReq)
		if err != nil {
			return err
		}
		var outText strings.Builder
		var toolCalls []map[string]any
		for _, p := range resp.Parts {
			if p.Text != "" {
				outText.WriteString(p.Text)
			}
			if p.ToolCall != nil {
				argsRaw, _ := json.Marshal(p.ToolCall.Input)
				toolCalls = append(toolCalls, map[string]any{
					"id":   p.ToolCall.ID,
					"type": "function",
					"function": map[string]any{
						"name":      p.ToolCall.Name,
						"arguments": string(argsRaw),
					},
				})
			}
		}
		if h.cfg.ModelArmorScanOutput {
			postRes, err := EvaluatePostResponse(ctx, h.cfg, h.backend, "", outText.String())
			if err != nil {
				return err
			}
			if postRes.Matched() {
				WriteAOAIContentFilterBlocked(w)
				return nil
			}
		}

		msgObj := map[string]any{
			"role":    "assistant",
			"content": outText.String(),
		}
		if len(toolCalls) > 0 {
			msgObj["tool_calls"] = toolCalls
			if outText.Len() == 0 {
				msgObj["content"] = nil
			}
		}
		writeJSONResponse(w, http.StatusOK, map[string]any{
			"id":      completionID,
			"object":  "chat.completion",
			"created": created,
			"model":   modelLabel,
			"choices": []map[string]any{
				{
					"index":         0,
					"message":       msgObj,
					"finish_reason": aoaiFinishReason(resp.FinishReason),
				},
			},
			"usage": map[string]any{
				"prompt_tokens":     resp.Usage.InputTokens,
				"completion_tokens": resp.Usage.OutputTokens,
				"total_tokens":      resp.Usage.TotalTokens,
			},
		}, map[string]string{
			"x-ms-request-id": reqID,
			"apim-request-id": reqID,
		})
		return nil
	}

	// Streaming SSE response
	rc := http.NewResponseController(w)
	started := false
	finishReason := "stop"
	usage := Usage{InputTokens: 10, OutputTokens: 5, TotalTokens: 15}
	toolCallIdx := 0

	ensureStarted := func() {
		if started {
			return
		}
		started = true
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("x-ms-request-id", reqID)
		w.Header().Set("apim-request-id", reqID)
		w.WriteHeader(http.StatusOK)
		writeSSEJSON(w, rc, map[string]any{
			"id":      completionID,
			"object":  "chat.completion.chunk",
			"created": created,
			"model":   modelLabel,
			"choices": []map[string]any{
				{
					"index":         0,
					"delta":         map[string]any{"role": "assistant"},
					"finish_reason": nil,
				},
			},
		})
	}

	streamErr := h.backend.StreamGenerateContent(ctx, genReq, func(chunk StreamChunk) error {
		ensureStarted()
		if chunk.DeltaText != "" {
			writeSSEJSON(w, rc, map[string]any{
				"id":      completionID,
				"object":  "chat.completion.chunk",
				"created": created,
				"model":   modelLabel,
				"choices": []map[string]any{
					{
						"index":         0,
						"delta":         map[string]any{"content": chunk.DeltaText},
						"finish_reason": nil,
					},
				},
			})
		}
		if chunk.ToolCall != nil {
			argsRaw, _ := json.Marshal(chunk.ToolCall.Input)
			writeSSEJSON(w, rc, map[string]any{
				"id":      completionID,
				"object":  "chat.completion.chunk",
				"created": created,
				"model":   modelLabel,
				"choices": []map[string]any{
					{
						"index": 0,
						"delta": map[string]any{
							"tool_calls": []map[string]any{
								{
									"index": toolCallIdx,
									"id":    chunk.ToolCall.ID,
									"type":  "function",
									"function": map[string]any{
										"name":      chunk.ToolCall.Name,
										"arguments": string(argsRaw),
									},
								},
							},
						},
						"finish_reason": nil,
					},
				},
			})
			toolCallIdx++
		}
		if chunk.FinishReason != "" {
			finishReason = aoaiFinishReason(chunk.FinishReason)
		}
		if chunk.Usage != nil {
			usage = *chunk.Usage
		}
		return nil
	})
	if streamErr != nil {
		if !started {
			return streamErr
		}
		writeSSEJSON(w, rc, map[string]any{
			"error": map[string]any{
				"message": errmap.NormalizeDomainError(streamErr).Message,
				"type":    "server_error",
			},
		})
		_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
		_ = rc.Flush()
		return nil
	}

	ensureStarted()
	writeSSEJSON(w, rc, map[string]any{
		"id":      completionID,
		"object":  "chat.completion.chunk",
		"created": created,
		"model":   modelLabel,
		"choices": []map[string]any{
			{
				"index":         0,
				"delta":         map[string]any{},
				"finish_reason": finishReason,
			},
		},
	})
	if req.StreamOptions != nil && req.StreamOptions.IncludeUsage {
		writeSSEJSON(w, rc, map[string]any{
			"id":      completionID,
			"object":  "chat.completion.chunk",
			"created": created,
			"model":   modelLabel,
			"choices": []map[string]any{},
			"usage": map[string]any{
				"prompt_tokens":     usage.InputTokens,
				"completion_tokens": usage.OutputTokens,
				"total_tokens":      usage.TotalTokens,
			},
		})
	}
	_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	_ = rc.Flush()
	return nil
}

func (h *Handler) handleAOAIResponses(w http.ResponseWriter, r *http.Request, rawDeployment string) error {
	ctx := r.Context()
	route, err := h.cfg.ResolveRoute(rawDeployment)
	if err != nil {
		return err
	}

	rawBody, err := io.ReadAll(io.LimitReader(r.Body, maxInboundBodyBytes))
	if err != nil {
		return validationErr("failed to read Azure OpenAI responses body")
	}
	var req struct {
		Model           string   `json:"model"`
		Input           any      `json:"input"`
		Instructions    string   `json:"instructions,omitempty"`
		Temperature     *float64 `json:"temperature,omitempty"`
		TopP            *float64 `json:"top_p,omitempty"`
		MaxOutputTokens *int     `json:"max_output_tokens,omitempty"`
		Stream          bool     `json:"stream,omitempty"`
		Tools           []struct {
			Type        string         `json:"type"`
			Name        string         `json:"name"`
			Description string         `json:"description"`
			Parameters  map[string]any `json:"parameters"`
		} `json:"tools,omitempty"`
		Text *struct {
			Format *struct {
				Type   string         `json:"type"`
				Name   string         `json:"name"`
				Schema map[string]any `json:"schema"`
			} `json:"format,omitempty"`
		} `json:"text,omitempty"`
	}
	if err := json.Unmarshal(rawBody, &req); err != nil {
		return validationErr("invalid JSON in Azure OpenAI responses request")
	}

	var promptBuf strings.Builder
	var irMsgs []Message
	switch v := req.Input.(type) {
	case string:
		if strings.TrimSpace(v) != "" {
			promptBuf.WriteString(v)
			irMsgs = append(irMsgs, Message{Role: "user", Parts: []Part{{Text: v}}})
		}
	case []any:
		for _, item := range v {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			role, _ := m["role"].(string)
			if role == "" {
				role = "user"
			}
			txt := extractOpenAIContentText(m["content"])
			if txt == "" {
				if t, ok := m["text"].(string); ok {
					txt = t
				}
			}
			if role == "user" && txt != "" {
				if promptBuf.Len() > 0 {
					promptBuf.WriteByte('\n')
				}
				promptBuf.WriteString(txt)
			}
			irMsgs = append(irMsgs, Message{Role: role, Parts: []Part{{Text: txt}}})
		}
	}
	if len(irMsgs) == 0 {
		return validationErr("input must be non-empty")
	}

	sanRes, err := EvaluatePrePrompt(ctx, h.cfg, h.backend, "", promptBuf.String())
	if err != nil {
		return err
	}
	if sanRes.Matched() {
		WriteAOAIContentFilterBlocked(w)
		return nil
	}

	genReq := GenerateRequest{
		TargetModelPath: route.ModelPath,
		Location:        h.cfg.Region,
		SystemPrompt:    req.Instructions,
		Messages:        irMsgs,
		Config: GenerationConfig{
			Temperature: req.Temperature,
			TopP:        req.TopP,
			MaxTokens:   req.MaxOutputTokens,
		},
	}
	if req.Text != nil && req.Text.Format != nil {
		switch req.Text.Format.Type {
		case "json_object":
			genReq.Config.ResponseMIMEType = "application/json"
		case "json_schema":
			genReq.Config.ResponseMIMEType = "application/json"
			genReq.Config.ResponseSchema = SanitizeToolSchema(req.Text.Format.Schema)
		}
	}
	for _, t := range req.Tools {
		if t.Type != "" && t.Type != "function" {
			continue
		}
		genReq.Tools = append(genReq.Tools, ToolDef{
			Name:        t.Name,
			Description: t.Description,
			InputSchema: SanitizeToolSchema(t.Parameters),
		})
	}

	modelLabel := route.SourceModel
	if req.Model != "" {
		modelLabel = req.Model
	}
	reqID := uuid.NewString()
	respID := "resp_" + strings.ReplaceAll(reqID, "-", "")[:16]
	msgID := "msg_" + strings.ReplaceAll(reqID, "-", "")[:16]

	if !req.Stream {
		resp, err := h.backend.GenerateContent(ctx, genReq)
		if err != nil {
			return err
		}
		var outText strings.Builder
		var output []map[string]any
		var contentParts []map[string]any
		for _, p := range resp.Parts {
			if p.Text != "" {
				outText.WriteString(p.Text)
				contentParts = append(contentParts, map[string]any{
					"type":        "output_text",
					"text":        p.Text,
					"annotations": []any{},
				})
			}
			if p.ToolCall != nil {
				argsRaw, _ := json.Marshal(p.ToolCall.Input)
				output = append(output, map[string]any{
					"type":      "function_call",
					"id":        "fc_" + p.ToolCall.ID,
					"call_id":   p.ToolCall.ID,
					"name":      p.ToolCall.Name,
					"arguments": string(argsRaw),
					"status":    "completed",
				})
			}
		}
		if len(contentParts) > 0 || len(output) == 0 {
			output = append([]map[string]any{{
				"type":    "message",
				"id":      msgID,
				"role":    "assistant",
				"status":  "completed",
				"content": contentParts,
			}}, output...)
		}
		writeJSONResponse(w, http.StatusOK, map[string]any{
			"id":          respID,
			"object":      "response",
			"created_at":  time.Now().Unix(),
			"status":      "completed",
			"model":       modelLabel,
			"output":      output,
			"output_text": outText.String(),
			"usage": map[string]any{
				"input_tokens":  resp.Usage.InputTokens,
				"output_tokens": resp.Usage.OutputTokens,
				"total_tokens":  resp.Usage.TotalTokens,
			},
		}, map[string]string{
			"x-ms-request-id": reqID,
			"apim-request-id": reqID,
		})
		return nil
	}

	rc := http.NewResponseController(w)
	started := false
	var fullText strings.Builder
	usage := Usage{InputTokens: 10, OutputTokens: 5, TotalTokens: 15}
	ensureStarted := func() {
		if started {
			return
		}
		started = true
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("x-ms-request-id", reqID)
		w.Header().Set("apim-request-id", reqID)
		w.WriteHeader(http.StatusOK)
		writeSSEJSON(w, rc, map[string]any{
			"type":     "response.created",
			"response": map[string]any{"id": respID, "object": "response", "status": "in_progress", "model": modelLabel},
		})
	}
	err = h.backend.StreamGenerateContent(ctx, genReq, func(chunk StreamChunk) error {
		ensureStarted()
		if chunk.DeltaText != "" {
			fullText.WriteString(chunk.DeltaText)
			writeSSEJSON(w, rc, map[string]any{
				"type":    "response.output_text.delta",
				"item_id": msgID,
				"delta":   chunk.DeltaText,
			})
		}
		if chunk.Usage != nil {
			usage = *chunk.Usage
		}
		return nil
	})
	if err != nil {
		if !started {
			return err
		}
		writeSSEJSON(w, rc, map[string]any{
			"type": "error",
			"error": map[string]any{
				"message": errmap.NormalizeDomainError(err).Message,
				"type":    "server_error",
			},
		})
		_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
		_ = rc.Flush()
		return nil
	}
	ensureStarted()
	writeSSEJSON(w, rc, map[string]any{
		"type": "response.completed",
		"response": map[string]any{
			"id":          respID,
			"object":      "response",
			"status":      "completed",
			"model":       modelLabel,
			"output_text": fullText.String(),
			"usage": map[string]any{
				"input_tokens":  usage.InputTokens,
				"output_tokens": usage.OutputTokens,
				"total_tokens":  usage.TotalTokens,
			},
		},
	})
	_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	_ = rc.Flush()
	return nil
}

func (h *Handler) handleAOAIEmbeddings(w http.ResponseWriter, r *http.Request, rawDeployment string) error {
	route, err := h.cfg.ResolveRoute(rawDeployment)
	if err != nil {
		return err
	}
	rawBody, err := io.ReadAll(io.LimitReader(r.Body, maxInboundBodyBytes))
	if err != nil {
		return validationErr("failed to read Azure OpenAI embeddings body")
	}
	var req struct {
		Input      any    `json:"input"`
		Model      string `json:"model"`
		Dimensions *int   `json:"dimensions,omitempty"`
	}
	if err := json.Unmarshal(rawBody, &req); err != nil {
		return validationErr("invalid JSON in Azure OpenAI embeddings request")
	}

	var inputs []string
	switch v := req.Input.(type) {
	case string:
		if strings.TrimSpace(v) == "" {
			return validationErr("input string must be non-empty")
		}
		inputs = []string{v}
	case []any:
		if len(v) == 0 {
			return validationErr("input array must be non-empty")
		}
		for _, elem := range v {
			s, ok := elem.(string)
			if !ok {
				return validationErr("embeddings input array elements must be strings")
			}
			inputs = append(inputs, s)
		}
	default:
		return validationErr("input must be a string or array of strings")
	}

	dims := DefaultEmbeddingDimensions(route.SourceModel)
	if req.Dimensions != nil {
		if *req.Dimensions <= 0 || *req.Dimensions > 4096 {
			return validationErr("dimensions must be between 1 and 4096")
		}
		dims = *req.Dimensions
	}

	embedPath := route.ModelPath
	if route.Mode != RouteVertexEmbed {
		embedPath = fmt.Sprintf("projects/%s/locations/%s/publishers/google/models/gemini-embedding-001", h.cfg.ProjectID, h.cfg.Region)
	}

	resp, err := h.backend.PredictEmbeddings(r.Context(), EmbedRequest{
		TargetModelPath:      embedPath,
		Location:             h.cfg.Region,
		Inputs:               inputs,
		OutputDimensionality: dims,
	})
	if err != nil {
		return err
	}

	data := make([]map[string]any, 0, len(resp.Embeddings))
	for i, vec := range resp.Embeddings {
		data = append(data, map[string]any{
			"object":    "embedding",
			"index":     i,
			"embedding": vec,
		})
	}
	modelLabel := route.SourceModel
	if req.Model != "" {
		modelLabel = req.Model
	}
	reqID := uuid.NewString()
	writeJSONResponse(w, http.StatusOK, map[string]any{
		"object": "list",
		"data":   data,
		"model":  modelLabel,
		"usage": map[string]any{
			"prompt_tokens": resp.TotalTokens,
			"total_tokens":  resp.TotalTokens,
		},
	}, map[string]string{
		"x-ms-request-id": reqID,
		"apim-request-id": reqID,
	})
	return nil
}

func extractOpenAIContentText(raw any) string {
	switch c := raw.(type) {
	case string:
		return c
	case []any:
		var buf strings.Builder
		for _, item := range c {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			if txt, ok := m["text"].(string); ok && txt != "" {
				if buf.Len() > 0 {
					buf.WriteByte('\n')
				}
				buf.WriteString(txt)
			} else if inpTxt, ok := m["input_text"].(string); ok && inpTxt != "" {
				if buf.Len() > 0 {
					buf.WriteByte('\n')
				}
				buf.WriteString(inpTxt)
			}
		}
		return buf.String()
	default:
		return ""
	}
}

func parseOpenAIStop(raw any) []string {
	switch s := raw.(type) {
	case string:
		if s != "" {
			return []string{s}
		}
	case []any:
		var out []string
		for _, item := range s {
			if str, ok := item.(string); ok && str != "" {
				out = append(out, str)
			}
		}
		return out
	}
	return nil
}

func aoaiFinishReason(irReason string) string {
	switch irReason {
	case "tool_use":
		return "tool_calls"
	case "max_tokens":
		return "length"
	case "content_filter":
		return "content_filter"
	default:
		return "stop"
	}
}

func writeSSEJSON(w http.ResponseWriter, rc *http.ResponseController, v any) {
	raw, _ := json.Marshal(v)
	_, _ = fmt.Fprintf(w, "data: %s\n\n", raw)
	_ = rc.Flush()
}
