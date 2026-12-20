package genai

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

type aoaiChatRequest struct {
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

func (h *Handler) handleAOAIChatCompletions(w http.ResponseWriter, r *http.Request, rawDeployment string) error {
	ctx := r.Context()
	rawBody, err := io.ReadAll(io.LimitReader(r.Body, maxInboundBodyBytes))
	if err != nil {
		return validationErr("failed to read Azure OpenAI chat/completions body")
	}
	var req aoaiChatRequest
	if err := json.Unmarshal(rawBody, &req); err != nil {
		return validationErr("invalid JSON in Azure OpenAI chat/completions request")
	}

	modelKey := firstNonEmpty(rawDeployment, req.Model)
	route, err := h.resolveRouteForSurface(ctx, modelKey, "ChatCompletionsCreate", true)
	if err != nil {
		return err
	}
	if route.Mode == RouteVertexEmbed {
		return validationErr(fmt.Sprintf("model %q is an embedding model and cannot be invoked via chat/completions; use /embeddings", route.SourceModel))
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

	// Pre-prompt Model Armor check runs uniformly BEFORE every route mode (400 content_filter on MATCH_FOUND).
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
		Location:        route.Location,
		GeoResidency:    route.GeoResidency,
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
	includeUsage := req.StreamOptions != nil && req.StreamOptions.IncludeUsage

	setResolvedModelHeader(w, route)

	switch route.Mode {
	case RouteOpenAIResponses:
		return h.handleAOAIChatViaOpenAIResponses(ctx, w, route, req, sysBuf.String(), maxTok, reqID, completionID, modelLabel, created, includeUsage)

	case RouteOpenAIMaaS:
		return h.handleAOAIChatViaOpenAIMaaS(ctx, w, route, rawBody, req.Stream, reqID)

	case RouteAnthropicRawPredict:
		return h.handleAOAIChatViaAnthropic(ctx, w, route, genReq, req.Stream, reqID, completionID, modelLabel, created, includeUsage)

	case RouteGeminiGenerate:
		return h.handleAOAIChatViaGemini(ctx, w, genReq, req.Stream, reqID, completionID, modelLabel, created, includeUsage)

	default:
		return validationErr(fmt.Sprintf("unsupported route mode %q for chat/completions", route.Mode))
	}
}

func buildOpenAIResponsesFromChatRequest(route RouteTarget, req aoaiChatRequest, sysPrompt string, maxTok *int) ([]byte, error) {
	input := make([]map[string]any, 0, len(req.Messages))
	for _, m := range req.Messages {
		role := strings.ToLower(strings.TrimSpace(m.Role))
		if role == "system" || role == "developer" {
			continue
		}
		text := extractOpenAIContentText(m.Content)
		switch role {
		case "tool":
			input = append(input, map[string]any{
				"type":    "function_call_output",
				"call_id": m.ToolCallID,
				"output":  text,
			})
		case "assistant":
			if text != "" {
				input = append(input, map[string]any{
					"type":    "message",
					"role":    "assistant",
					"content": text,
				})
			}
			for _, tc := range m.ToolCalls {
				args := tc.Function.Arguments
				if strings.TrimSpace(args) == "" {
					args = "{}"
				}
				input = append(input, map[string]any{
					"type":      "function_call",
					"call_id":   tc.ID,
					"name":      tc.Function.Name,
					"arguments": args,
				})
			}
		default:
			if role == "" {
				role = "user"
			}
			input = append(input, map[string]any{
				"type":    "message",
				"role":    role,
				"content": text,
			})
		}
	}
	if len(input) == 0 && strings.TrimSpace(sysPrompt) != "" {
		input = append(input, map[string]any{
			"type":    "message",
			"role":    "user",
			"content": sysPrompt,
		})
	}

	payload := map[string]any{
		"model": route.ModelName,
		"input": input,
		"store": false,
	}
	if strings.TrimSpace(sysPrompt) != "" {
		payload["instructions"] = sysPrompt
	}
	if maxTok != nil && *maxTok > 0 {
		payload["max_output_tokens"] = *maxTok
	}
	if req.Temperature != nil {
		payload["temperature"] = *req.Temperature
	}
	if req.TopP != nil {
		payload["top_p"] = *req.TopP
	}
	if len(req.Tools) > 0 {
		tools := make([]map[string]any, 0, len(req.Tools))
		for _, t := range req.Tools {
			if t.Type != "" && t.Type != "function" {
				continue
			}
			toolObj := map[string]any{
				"type": "function",
				"name": t.Function.Name,
			}
			if t.Function.Description != "" {
				toolObj["description"] = t.Function.Description
			}
			if t.Function.Parameters != nil {
				toolObj["parameters"] = t.Function.Parameters
			}
			tools = append(tools, toolObj)
		}
		if len(tools) > 0 {
			payload["tools"] = tools
		}
	}
	if tc := translateToolChoiceToOpenAIResponses(req.ToolChoice); tc != nil {
		payload["tool_choice"] = tc
	}
	if req.ResponseFormat != nil {
		switch req.ResponseFormat.Type {
		case "json_object":
			payload["text"] = map[string]any{
				"format": map[string]any{"type": "json_object"},
			}
		case "json_schema":
			if req.ResponseFormat.JSONSchema != nil {
				name := strings.TrimSpace(req.ResponseFormat.JSONSchema.Name)
				if name == "" {
					name = "response"
				}
				fmtObj := map[string]any{
					"type":   "json_schema",
					"name":   name,
					"schema": req.ResponseFormat.JSONSchema.Schema,
				}
				if req.ResponseFormat.JSONSchema.Strict {
					fmtObj["strict"] = true
				}
				payload["text"] = map[string]any{"format": fmtObj}
			}
		}
	}
	if req.Stream {
		payload["stream"] = true
	}
	return json.Marshal(payload)
}

func (h *Handler) handleAOAIChatViaOpenAIResponses(
	ctx context.Context,
	w http.ResponseWriter,
	route RouteTarget,
	req aoaiChatRequest,
	sysPrompt string,
	maxTok *int,
	reqID, completionID, modelLabel string,
	created int64,
	includeUsage bool,
) error {
	body, err := buildOpenAIResponsesFromChatRequest(route, req, sysPrompt, maxTok)
	if err != nil {
		return validationErr("failed to encode Vertex OpenAI Responses request")
	}
	oaiReq := OpenAIResponsesRequest{
		ProjectID:    projectFromResource(route.ModelPath, h.cfg.ProjectID),
		Location:     route.Location,
		GeoResidency: route.GeoResidency,
		ModelName:    route.ModelName,
		Body:         body,
		ContentType:  "application/json",
	}

	if !req.Stream {
		rawResp, err := h.backend.OpenAIResponses(ctx, oaiReq)
		if err != nil {
			return err
		}
		genResp, err := parseOpenAIResponsesToGenerateResponse(rawResp.Body, route.ModelName)
		if err != nil {
			return err
		}
		return h.writeAOAIChatJSONResponse(ctx, w, genResp, reqID, completionID, modelLabel, created)
	}

	rc := http.NewResponseController(w)
	started := false
	finishReason := "stop"
	usage := Usage{}
	toolIdxByItem := make(map[string]int)
	toolArgDeltaSeen := make(map[string]bool)
	nextToolIdx := 0

	ensureStarted := func() {
		if started {
			return
		}
		started = true
		writeAOAISSEHeaders(w, reqID)
		writeSSEJSON(w, rc, map[string]any{
			"id":      completionID,
			"object":  "chat.completion.chunk",
			"created": created,
			"model":   modelLabel,
			"choices": []map[string]any{
				{"index": 0, "delta": map[string]any{"role": "assistant"}, "finish_reason": nil},
			},
		})
	}

	streamErr := h.backend.StreamOpenAIResponses(ctx, oaiReq, func(raw []byte) error {
		var ev struct {
			Type        string `json:"type"`
			ItemID      string `json:"item_id"`
			OutputIndex int    `json:"output_index"`
			Delta       string `json:"delta"`
			Item        *struct {
				Type      string `json:"type"`
				ID        string `json:"id"`
				CallID    string `json:"call_id"`
				Name      string `json:"name"`
				Arguments string `json:"arguments"`
			} `json:"item"`
			Response *struct {
				Status string `json:"status"`
				Usage  *struct {
					InputTokens  int `json:"input_tokens"`
					OutputTokens int `json:"output_tokens"`
					TotalTokens  int `json:"total_tokens"`
				} `json:"usage"`
			} `json:"response"`
		}
		if json.Unmarshal(raw, &ev) != nil {
			return nil
		}

		switch ev.Type {
		case "response.created":
			ensureStarted()

		case "response.output_text.delta":
			if ev.Delta != "" {
				ensureStarted()
				writeSSEJSON(w, rc, map[string]any{
					"id":      completionID,
					"object":  "chat.completion.chunk",
					"created": created,
					"model":   modelLabel,
					"choices": []map[string]any{
						{"index": 0, "delta": map[string]any{"content": ev.Delta}, "finish_reason": nil},
					},
				})
			}

		case "response.output_item.added":
			if ev.Item != nil && ev.Item.Type == "function_call" {
				ensureStarted()
				idx := nextToolIdx
				nextToolIdx++
				key := firstNonEmpty(ev.Item.ID, ev.Item.CallID, fmt.Sprintf("out_%d", ev.OutputIndex))
				toolIdxByItem[key] = idx
				finishReason = "tool_calls"
				callID := firstNonEmpty(ev.Item.CallID, ev.Item.ID, DeterministicToolUseID(0, idx, ev.Item.Name))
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
										"index": idx,
										"id":    callID,
										"type":  "function",
										"function": map[string]any{
											"name":      ev.Item.Name,
											"arguments": "",
										},
									},
								},
							},
							"finish_reason": nil,
						},
					},
				})
			}

		case "response.function_call_arguments.delta":
			if ev.Delta != "" {
				ensureStarted()
				key := firstNonEmpty(ev.ItemID, fmt.Sprintf("out_%d", ev.OutputIndex))
				idx, ok := toolIdxByItem[key]
				if !ok {
					idx = nextToolIdx
					nextToolIdx++
					toolIdxByItem[key] = idx
				}
				toolArgDeltaSeen[key] = true
				finishReason = "tool_calls"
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
										"index": idx,
										"function": map[string]any{
											"arguments": ev.Delta,
										},
									},
								},
							},
							"finish_reason": nil,
						},
					},
				})
			}

		case "response.output_item.done":
			if ev.Item != nil && ev.Item.Type == "function_call" {
				key := firstNonEmpty(ev.Item.ID, ev.Item.CallID, fmt.Sprintf("out_%d", ev.OutputIndex))
				idx, exists := toolIdxByItem[key]
				if !exists {
					ensureStarted()
					idx = nextToolIdx
					nextToolIdx++
					toolIdxByItem[key] = idx
					finishReason = "tool_calls"
					callID := firstNonEmpty(ev.Item.CallID, ev.Item.ID, DeterministicToolUseID(0, idx, ev.Item.Name))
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
											"index": idx,
											"id":    callID,
											"type":  "function",
											"function": map[string]any{
												"name":      ev.Item.Name,
												"arguments": ev.Item.Arguments,
											},
										},
									},
								},
								"finish_reason": nil,
							},
						},
					})
				} else if !toolArgDeltaSeen[key] && ev.Item.Arguments != "" {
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
											"index": idx,
											"function": map[string]any{
												"arguments": ev.Item.Arguments,
											},
										},
									},
								},
								"finish_reason": nil,
							},
						},
					})
				}
			}

		case "response.completed", "response.incomplete":
			if ev.Type == "response.incomplete" && finishReason == "stop" {
				finishReason = "length"
			}
			if ev.Response != nil && ev.Response.Usage != nil {
				usage = Usage{
					InputTokens:  ev.Response.Usage.InputTokens,
					OutputTokens: ev.Response.Usage.OutputTokens,
					TotalTokens:  ev.Response.Usage.TotalTokens,
				}
				if usage.TotalTokens == 0 {
					usage.TotalTokens = usage.InputTokens + usage.OutputTokens
				}
			}
		}
		return nil
	})
	if streamErr != nil {
		return writeAOAIChatStreamErr(w, rc, started, streamErr)
	}

	ensureStarted()
	writeAOAIChatStreamTail(w, rc, completionID, modelLabel, created, finishReason, usage, includeUsage)
	return nil
}

func (h *Handler) handleAOAIChatViaOpenAIMaaS(
	ctx context.Context,
	w http.ResponseWriter,
	route RouteTarget,
	rawBody []byte,
	stream bool,
	reqID string,
) error {
	var rawMap map[string]any
	if err := json.Unmarshal(rawBody, &rawMap); err != nil {
		return validationErr("invalid JSON in OpenAI MaaS request")
	}
	rawMap["model"] = route.ModelName
	rewritten, _ := json.Marshal(rawMap)

	maasReq := OpenAIMaaSRequest{
		ProjectID:    projectFromResource(route.ModelPath, h.cfg.ProjectID),
		Location:     route.Location,
		GeoResidency: route.GeoResidency,
		ModelName:    route.ModelName,
		Body:         rewritten,
		ContentType:  "application/json",
	}

	if !stream {
		rawResp, err := h.backend.OpenAIMaaSChatCompletions(ctx, maasReq)
		if err != nil {
			return err
		}
		if h.cfg.ModelArmorScanOutput {
			if genResp, parseErr := parseOpenAIChatToGenerateResponse(rawResp.Body, route.ModelName); parseErr == nil {
				var outTxt strings.Builder
				for _, p := range genResp.Parts {
					if p.Text != "" {
						outTxt.WriteString(p.Text)
					}
				}
				postRes, err := EvaluatePostResponse(ctx, h.cfg, h.backend, "", outTxt.String())
				if err != nil {
					return err
				}
				if postRes.Matched() {
					WriteAOAIContentFilterBlocked(w)
					return nil
				}
			}
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("x-ms-request-id", reqID)
		w.Header().Set("apim-request-id", reqID)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(rawResp.Body)
		return nil
	}

	rc := http.NewResponseController(w)
	started := false
	err := h.backend.StreamOpenAIMaaSChatCompletions(ctx, maasReq, func(chunk []byte) error {
		if !started {
			started = true
			writeAOAISSEHeaders(w, reqID)
		}
		_, _ = fmt.Fprintf(w, "data: %s\n\n", chunk)
		_ = rc.Flush()
		return nil
	})
	if err != nil {
		return writeAOAIChatStreamErr(w, rc, started, err)
	}
	if !started {
		writeAOAISSEHeaders(w, reqID)
	}
	_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	_ = rc.Flush()
	return nil
}

func (h *Handler) handleAOAIChatViaAnthropic(
	ctx context.Context,
	w http.ResponseWriter,
	route RouteTarget,
	genReq GenerateRequest,
	stream bool,
	reqID, completionID, modelLabel string,
	created int64,
	includeUsage bool,
) error {
	body, err := buildAnthropicMessagesPayload(genReq, stream)
	if err != nil {
		return validationErr("failed to encode Anthropic Messages request")
	}
	rawReq := RawPredictRequest{
		TargetModelPath: route.ModelPath,
		Location:        route.Location,
		GeoResidency:    route.GeoResidency,
		Body:            body,
		ContentType:     "application/json",
	}

	if !stream {
		rawResp, err := h.backend.RawPredict(ctx, rawReq)
		if err != nil {
			return err
		}
		genResp, err := parseAnthropicMessagesResponse(rawResp.Body, route.ModelName)
		if err != nil {
			return err
		}
		return h.writeAOAIChatJSONResponse(ctx, w, genResp, reqID, completionID, modelLabel, created)
	}

	rc := http.NewResponseController(w)
	started := false
	finishReason := "stop"
	usage := Usage{}
	toolIdxByBlock := make(map[int]int)
	nextToolIdx := 0

	ensureStarted := func() {
		if started {
			return
		}
		started = true
		writeAOAISSEHeaders(w, reqID)
		writeSSEJSON(w, rc, map[string]any{
			"id":      completionID,
			"object":  "chat.completion.chunk",
			"created": created,
			"model":   modelLabel,
			"choices": []map[string]any{
				{"index": 0, "delta": map[string]any{"role": "assistant"}, "finish_reason": nil},
			},
		})
	}

	streamErr := h.backend.StreamRawPredict(ctx, rawReq, func(raw []byte) error {
		var ev struct {
			Type    string `json:"type"`
			Index   int    `json:"index"`
			Message *struct {
				Usage *struct {
					InputTokens  int `json:"input_tokens"`
					OutputTokens int `json:"output_tokens"`
				} `json:"usage"`
			} `json:"message"`
			ContentBlock *struct {
				Type string `json:"type"`
				Text string `json:"text,omitempty"`
				ID   string `json:"id,omitempty"`
				Name string `json:"name,omitempty"`
			} `json:"content_block"`
			Delta *struct {
				Type        string `json:"type"`
				Text        string `json:"text,omitempty"`
				PartialJSON string `json:"partial_json,omitempty"`
				StopReason  string `json:"stop_reason,omitempty"`
			} `json:"delta"`
			Usage *struct {
				InputTokens  int `json:"input_tokens"`
				OutputTokens int `json:"output_tokens"`
			} `json:"usage"`
		}
		if json.Unmarshal(raw, &ev) != nil {
			return nil
		}

		switch ev.Type {
		case "message_start":
			ensureStarted()
			if ev.Message != nil && ev.Message.Usage != nil {
				usage.InputTokens = ev.Message.Usage.InputTokens
			}
		case "content_block_start":
			if ev.ContentBlock == nil {
				return nil
			}
			ensureStarted()
			if ev.ContentBlock.Type == "tool_use" {
				idx := nextToolIdx
				nextToolIdx++
				toolIdxByBlock[ev.Index] = idx
				finishReason = "tool_calls"
				callID := firstNonEmpty(ev.ContentBlock.ID, DeterministicToolUseID(0, idx, ev.ContentBlock.Name))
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
										"index":    idx,
										"id":       callID,
										"type":     "function",
										"function": map[string]any{"name": ev.ContentBlock.Name, "arguments": ""},
									},
								},
							},
							"finish_reason": nil,
						},
					},
				})
			} else if ev.ContentBlock.Type == "text" && ev.ContentBlock.Text != "" {
				writeSSEJSON(w, rc, map[string]any{
					"id":      completionID,
					"object":  "chat.completion.chunk",
					"created": created,
					"model":   modelLabel,
					"choices": []map[string]any{
						{"index": 0, "delta": map[string]any{"content": ev.ContentBlock.Text}, "finish_reason": nil},
					},
				})
			}
		case "content_block_delta":
			if ev.Delta == nil {
				return nil
			}
			ensureStarted()
			switch ev.Delta.Type {
			case "text_delta":
				if ev.Delta.Text != "" {
					writeSSEJSON(w, rc, map[string]any{
						"id":      completionID,
						"object":  "chat.completion.chunk",
						"created": created,
						"model":   modelLabel,
						"choices": []map[string]any{
							{"index": 0, "delta": map[string]any{"content": ev.Delta.Text}, "finish_reason": nil},
						},
					})
				}
			case "input_json_delta":
				if ev.Delta.PartialJSON != "" {
					if idx, ok := toolIdxByBlock[ev.Index]; ok {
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
											{"index": idx, "function": map[string]any{"arguments": ev.Delta.PartialJSON}},
										},
									},
									"finish_reason": nil,
								},
							},
						})
					}
				}
			}
		case "message_delta":
			if ev.Delta != nil && ev.Delta.StopReason != "" {
				finishReason = aoaiFinishReason(mapAnthropicStopReason(ev.Delta.StopReason, false))
			}
			if ev.Usage != nil {
				if ev.Usage.InputTokens > 0 {
					usage.InputTokens = ev.Usage.InputTokens
				}
				if ev.Usage.OutputTokens > 0 {
					usage.OutputTokens = ev.Usage.OutputTokens
				}
			}
		case "message_stop":
			if ev.Usage != nil {
				if ev.Usage.InputTokens > 0 {
					usage.InputTokens = ev.Usage.InputTokens
				}
				if ev.Usage.OutputTokens > 0 {
					usage.OutputTokens = ev.Usage.OutputTokens
				}
			}
		}
		return nil
	})
	if streamErr != nil {
		return writeAOAIChatStreamErr(w, rc, started, streamErr)
	}

	ensureStarted()
	usage.TotalTokens = usage.InputTokens + usage.OutputTokens
	writeAOAIChatStreamTail(w, rc, completionID, modelLabel, created, finishReason, usage, includeUsage)
	return nil
}

func (h *Handler) handleAOAIChatViaGemini(
	ctx context.Context,
	w http.ResponseWriter,
	genReq GenerateRequest,
	stream bool,
	reqID, completionID, modelLabel string,
	created int64,
	includeUsage bool,
) error {
	if !stream {
		resp, err := h.backend.GenerateContent(ctx, genReq)
		if err != nil {
			return err
		}
		return h.writeAOAIChatJSONResponse(ctx, w, resp, reqID, completionID, modelLabel, created)
	}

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
		writeAOAISSEHeaders(w, reqID)
		writeSSEJSON(w, rc, map[string]any{
			"id":      completionID,
			"object":  "chat.completion.chunk",
			"created": created,
			"model":   modelLabel,
			"choices": []map[string]any{
				{"index": 0, "delta": map[string]any{"role": "assistant"}, "finish_reason": nil},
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
					{"index": 0, "delta": map[string]any{"content": chunk.DeltaText}, "finish_reason": nil},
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
		return writeAOAIChatStreamErr(w, rc, started, streamErr)
	}

	ensureStarted()
	writeAOAIChatStreamTail(w, rc, completionID, modelLabel, created, finishReason, usage, includeUsage)
	return nil
}

func (h *Handler) writeAOAIChatJSONResponse(
	ctx context.Context,
	w http.ResponseWriter,
	resp *GenerateResponse,
	reqID, completionID, modelLabel string,
	created int64,
) error {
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
	totalTok := resp.Usage.TotalTokens
	if totalTok == 0 {
		totalTok = resp.Usage.InputTokens + resp.Usage.OutputTokens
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
			"total_tokens":      totalTok,
		},
	}, map[string]string{
		"x-ms-request-id": reqID,
		"apim-request-id": reqID,
	})
	return nil
}

func writeAOAISSEHeaders(w http.ResponseWriter, reqID string) {
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("x-ms-request-id", reqID)
	w.Header().Set("apim-request-id", reqID)
	w.WriteHeader(http.StatusOK)
}

func writeAOAIChatStreamErr(w http.ResponseWriter, rc *http.ResponseController, started bool, err error) error {
	if !started {
		return err
	}
	writeSSEJSON(w, rc, map[string]any{
		"error": map[string]any{
			"message": errmap.NormalizeDomainError(err).Message,
			"type":    "server_error",
		},
	})
	_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	_ = rc.Flush()
	return nil
}

func writeAOAIChatStreamTail(
	w http.ResponseWriter,
	rc *http.ResponseController,
	completionID, modelLabel string,
	created int64,
	finishReason string,
	usage Usage,
	includeUsage bool,
) {
	writeSSEJSON(w, rc, map[string]any{
		"id":      completionID,
		"object":  "chat.completion.chunk",
		"created": created,
		"model":   modelLabel,
		"choices": []map[string]any{
			{"index": 0, "delta": map[string]any{}, "finish_reason": finishReason},
		},
	})
	if includeUsage {
		totalTok := usage.TotalTokens
		if totalTok == 0 {
			totalTok = usage.InputTokens + usage.OutputTokens
		}
		writeSSEJSON(w, rc, map[string]any{
			"id":      completionID,
			"object":  "chat.completion.chunk",
			"created": created,
			"model":   modelLabel,
			"choices": []map[string]any{},
			"usage": map[string]any{
				"prompt_tokens":     usage.InputTokens,
				"completion_tokens": usage.OutputTokens,
				"total_tokens":      totalTok,
			},
		})
	}
	_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	_ = rc.Flush()
}

func (h *Handler) handleAOAIResponses(w http.ResponseWriter, r *http.Request, rawDeployment string) error {
	ctx := r.Context()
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
		ToolChoice any `json:"tool_choice,omitempty"`
		Text       *struct {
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

	modelKey := firstNonEmpty(rawDeployment, req.Model)
	route, err := h.resolveRouteForSurface(ctx, modelKey, "ResponsesCreate", true)
	if err != nil {
		return err
	}
	if route.Mode == RouteVertexEmbed {
		return validationErr(fmt.Sprintf("model %q is an embedding model and cannot be invoked via /responses; use /embeddings", route.SourceModel))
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
			itemType, _ := m["type"].(string)
			switch itemType {
			case "function_call":
				callID, _ := m["call_id"].(string)
				name, _ := m["name"].(string)
				argsStr, _ := m["arguments"].(string)
				var args map[string]any
				if argsStr != "" {
					_ = json.Unmarshal([]byte(argsStr), &args)
				}
				irMsgs = append(irMsgs, Message{
					Role: "assistant",
					Parts: []Part{{
						ToolCall: &ToolCall{ID: callID, Name: name, Input: args},
					}},
				})
				continue
			case "function_call_output":
				callID, _ := m["call_id"].(string)
				outStr, _ := m["output"].(string)
				irMsgs = append(irMsgs, Message{
					Role: "tool",
					Parts: []Part{{
						ToolResult: &ToolResult{ToolUseID: callID, Content: outStr},
					}},
				})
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

	// Pre-prompt Model Armor evaluation runs uniformly BEFORE every route mode.
	sanRes, err := EvaluatePrePrompt(ctx, h.cfg, h.backend, "", promptBuf.String())
	if err != nil {
		return err
	}
	if sanRes.Matched() {
		WriteAOAIContentFilterBlocked(w)
		return nil
	}

	reqID := uuid.NewString()

	setResolvedModelHeader(w, route)

	// Native OpenAI Responses pass-through to Vertex /publishers/openai/v1/responses.
	if route.Mode == RouteOpenAIResponses {
		return h.handleAOAIResponsesNativePassThrough(ctx, w, route, rawBody, req.Stream, reqID)
	}

	genReq := GenerateRequest{
		TargetModelPath: route.ModelPath,
		Location:        route.Location,
		GeoResidency:    route.GeoResidency,
		SystemPrompt:    req.Instructions,
		Messages:        irMsgs,
		ToolChoice:      req.ToolChoice,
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
	respID := "resp_" + strings.ReplaceAll(reqID, "-", "")[:16]
	msgID := "msg_" + strings.ReplaceAll(reqID, "-", "")[:16]

	if !req.Stream {
		resp, err := h.executeNormalizedGenerate(ctx, route, genReq)
		if err != nil {
			return err
		}
		if h.cfg.ModelArmorScanOutput {
			var outTxt strings.Builder
			for _, p := range resp.Parts {
				if p.Text != "" {
					outTxt.WriteString(p.Text)
				}
			}
			postRes, err := EvaluatePostResponse(ctx, h.cfg, h.backend, "", outTxt.String())
			if err != nil {
				return err
			}
			if postRes.Matched() {
				WriteAOAIContentFilterBlocked(w)
				return nil
			}
		}
		writeAOAIResponsesJSON(w, resp, reqID, respID, msgID, modelLabel)
		return nil
	}

	switch route.Mode {
	case RouteAnthropicRawPredict:
		return h.streamAOAIResponsesFromAnthropic(ctx, w, route, genReq, reqID, respID, msgID, modelLabel)
	case RouteOpenAIMaaS:
		return h.streamAOAIResponsesFromOpenAIMaaS(ctx, w, route, genReq, reqID, respID, msgID, modelLabel)
	case RouteGeminiGenerate:
		return h.streamAOAIResponsesFromGemini(ctx, w, genReq, reqID, respID, msgID, modelLabel)
	default:
		return validationErr(fmt.Sprintf("unsupported route mode %q for /responses", route.Mode))
	}
}

func (h *Handler) handleAOAIResponsesNativePassThrough(
	ctx context.Context,
	w http.ResponseWriter,
	route RouteTarget,
	rawBody []byte,
	stream bool,
	reqID string,
) error {
	var bodyMap map[string]any
	if err := json.Unmarshal(rawBody, &bodyMap); err != nil {
		return validationErr("invalid JSON in OpenAI responses request")
	}
	bodyMap["model"] = route.ModelName
	if _, hasStore := bodyMap["store"]; !hasStore {
		bodyMap["store"] = false
	}
	rewritten, _ := json.Marshal(bodyMap)

	oaiReq := OpenAIResponsesRequest{
		ProjectID:    projectFromResource(route.ModelPath, h.cfg.ProjectID),
		Location:     route.Location,
		GeoResidency: route.GeoResidency,
		ModelName:    route.ModelName,
		Body:         rewritten,
		ContentType:  "application/json",
	}

	if !stream {
		rawResp, err := h.backend.OpenAIResponses(ctx, oaiReq)
		if err != nil {
			return err
		}
		if h.cfg.ModelArmorScanOutput {
			if genResp, parseErr := parseOpenAIResponsesToGenerateResponse(rawResp.Body, route.ModelName); parseErr == nil {
				var outTxt strings.Builder
				for _, p := range genResp.Parts {
					if p.Text != "" {
						outTxt.WriteString(p.Text)
					}
				}
				postRes, err := EvaluatePostResponse(ctx, h.cfg, h.backend, "", outTxt.String())
				if err != nil {
					return err
				}
				if postRes.Matched() {
					WriteAOAIContentFilterBlocked(w)
					return nil
				}
			}
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("x-ms-request-id", reqID)
		w.Header().Set("apim-request-id", reqID)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(rawResp.Body)
		return nil
	}

	rc := http.NewResponseController(w)
	started := false
	err := h.backend.StreamOpenAIResponses(ctx, oaiReq, func(evBytes []byte) error {
		if !started {
			started = true
			writeAOAISSEHeaders(w, reqID)
		}
		var header struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(evBytes, &header) == nil && header.Type != "" {
			_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", header.Type, evBytes)
		} else {
			_, _ = fmt.Fprintf(w, "data: %s\n\n", evBytes)
		}
		_ = rc.Flush()
		return nil
	})
	if err != nil {
		if !started {
			return err
		}
		writeSSEEventJSON(w, rc, "error", map[string]any{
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
	if !started {
		writeAOAISSEHeaders(w, reqID)
	}
	return nil
}

func writeAOAIResponsesJSON(w http.ResponseWriter, resp *GenerateResponse, reqID, respID, msgID, modelLabel string) {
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
	totalTok := resp.Usage.TotalTokens
	if totalTok == 0 {
		totalTok = resp.Usage.InputTokens + resp.Usage.OutputTokens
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
			"total_tokens":  totalTok,
		},
	}, map[string]string{
		"x-ms-request-id": reqID,
		"apim-request-id": reqID,
	})
}

func (h *Handler) streamAOAIResponsesFromGemini(
	ctx context.Context,
	w http.ResponseWriter,
	genReq GenerateRequest,
	reqID, respID, msgID, modelLabel string,
) error {
	rc := http.NewResponseController(w)
	started := false
	var fullText strings.Builder
	usage := Usage{InputTokens: 10, OutputTokens: 5, TotalTokens: 15}
	ensureStarted := func() {
		if started {
			return
		}
		started = true
		writeAOAISSEHeaders(w, reqID)
		writeSSEEventJSON(w, rc, "response.created", map[string]any{
			"type":     "response.created",
			"response": map[string]any{"id": respID, "object": "response", "status": "in_progress", "model": modelLabel},
		})
	}
	err := h.backend.StreamGenerateContent(ctx, genReq, func(chunk StreamChunk) error {
		ensureStarted()
		if chunk.DeltaText != "" {
			fullText.WriteString(chunk.DeltaText)
			writeSSEEventJSON(w, rc, "response.output_text.delta", map[string]any{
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
		return writeAOAIResponsesStreamErr(w, rc, started, err)
	}
	ensureStarted()
	writeAOAIResponsesStreamCompleted(w, rc, respID, modelLabel, fullText.String(), usage)
	return nil
}

func (h *Handler) streamAOAIResponsesFromAnthropic(
	ctx context.Context,
	w http.ResponseWriter,
	route RouteTarget,
	genReq GenerateRequest,
	reqID, respID, msgID, modelLabel string,
) error {
	body, err := buildAnthropicMessagesPayload(genReq, true)
	if err != nil {
		return validationErr("failed to encode Anthropic Messages streaming request")
	}
	rc := http.NewResponseController(w)
	started := false
	var fullText strings.Builder
	usage := Usage{}
	ensureStarted := func() {
		if started {
			return
		}
		started = true
		writeAOAISSEHeaders(w, reqID)
		writeSSEEventJSON(w, rc, "response.created", map[string]any{
			"type":     "response.created",
			"response": map[string]any{"id": respID, "object": "response", "status": "in_progress", "model": modelLabel},
		})
	}
	streamErr := h.backend.StreamRawPredict(ctx, RawPredictRequest{
		TargetModelPath: route.ModelPath,
		Location:        route.Location,
		GeoResidency:    route.GeoResidency,
		Body:            body,
		ContentType:     "application/json",
	}, func(raw []byte) error {
		var ev struct {
			Type    string `json:"type"`
			Message *struct {
				Usage *struct {
					InputTokens int `json:"input_tokens"`
				} `json:"usage"`
			} `json:"message"`
			Delta *struct {
				Type string `json:"type"`
				Text string `json:"text,omitempty"`
			} `json:"delta"`
			Usage *struct {
				InputTokens  int `json:"input_tokens"`
				OutputTokens int `json:"output_tokens"`
			} `json:"usage"`
		}
		if json.Unmarshal(raw, &ev) != nil {
			return nil
		}
		switch ev.Type {
		case "message_start":
			ensureStarted()
			if ev.Message != nil && ev.Message.Usage != nil {
				usage.InputTokens = ev.Message.Usage.InputTokens
			}
		case "content_block_delta":
			if ev.Delta != nil && ev.Delta.Type == "text_delta" && ev.Delta.Text != "" {
				ensureStarted()
				fullText.WriteString(ev.Delta.Text)
				writeSSEEventJSON(w, rc, "response.output_text.delta", map[string]any{
					"type":    "response.output_text.delta",
					"item_id": msgID,
					"delta":   ev.Delta.Text,
				})
			}
		case "message_delta", "message_stop":
			if ev.Usage != nil {
				if ev.Usage.InputTokens > 0 {
					usage.InputTokens = ev.Usage.InputTokens
				}
				if ev.Usage.OutputTokens > 0 {
					usage.OutputTokens = ev.Usage.OutputTokens
				}
			}
		}
		return nil
	})
	if streamErr != nil {
		return writeAOAIResponsesStreamErr(w, rc, started, streamErr)
	}
	ensureStarted()
	usage.TotalTokens = usage.InputTokens + usage.OutputTokens
	writeAOAIResponsesStreamCompleted(w, rc, respID, modelLabel, fullText.String(), usage)
	return nil
}

func (h *Handler) streamAOAIResponsesFromOpenAIMaaS(
	ctx context.Context,
	w http.ResponseWriter,
	route RouteTarget,
	genReq GenerateRequest,
	reqID, respID, msgID, modelLabel string,
) error {
	body, err := buildOpenAIChatPayloadFromIR(route, genReq, true)
	if err != nil {
		return validationErr("failed to encode Vertex OpenAI MaaS streaming request")
	}
	rc := http.NewResponseController(w)
	started := false
	var fullText strings.Builder
	usage := Usage{}
	ensureStarted := func() {
		if started {
			return
		}
		started = true
		writeAOAISSEHeaders(w, reqID)
		writeSSEEventJSON(w, rc, "response.created", map[string]any{
			"type":     "response.created",
			"response": map[string]any{"id": respID, "object": "response", "status": "in_progress", "model": modelLabel},
		})
	}
	streamErr := h.backend.StreamOpenAIMaaSChatCompletions(ctx, OpenAIMaaSRequest{
		ProjectID:    projectFromResource(route.ModelPath, h.cfg.ProjectID),
		Location:     route.Location,
		GeoResidency: route.GeoResidency,
		ModelName:    route.ModelName,
		Body:         body,
		ContentType:  "application/json",
	}, func(raw []byte) error {
		var ch struct {
			Choices []struct {
				Delta struct {
					Content string `json:"content"`
				} `json:"delta"`
			} `json:"choices"`
			Usage *struct {
				PromptTokens     int `json:"prompt_tokens"`
				CompletionTokens int `json:"completion_tokens"`
				TotalTokens      int `json:"total_tokens"`
			} `json:"usage"`
		}
		if json.Unmarshal(raw, &ch) != nil {
			return nil
		}
		if ch.Usage != nil {
			usage = Usage{
				InputTokens:  ch.Usage.PromptTokens,
				OutputTokens: ch.Usage.CompletionTokens,
				TotalTokens:  ch.Usage.TotalTokens,
			}
		}
		if len(ch.Choices) > 0 && ch.Choices[0].Delta.Content != "" {
			ensureStarted()
			fullText.WriteString(ch.Choices[0].Delta.Content)
			writeSSEEventJSON(w, rc, "response.output_text.delta", map[string]any{
				"type":    "response.output_text.delta",
				"item_id": msgID,
				"delta":   ch.Choices[0].Delta.Content,
			})
		}
		return nil
	})
	if streamErr != nil {
		return writeAOAIResponsesStreamErr(w, rc, started, streamErr)
	}
	ensureStarted()
	if usage.TotalTokens == 0 {
		usage.TotalTokens = usage.InputTokens + usage.OutputTokens
	}
	writeAOAIResponsesStreamCompleted(w, rc, respID, modelLabel, fullText.String(), usage)
	return nil
}

func writeAOAIResponsesStreamErr(w http.ResponseWriter, rc *http.ResponseController, started bool, err error) error {
	if !started {
		return err
	}
	writeSSEEventJSON(w, rc, "error", map[string]any{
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

func writeAOAIResponsesStreamCompleted(w http.ResponseWriter, rc *http.ResponseController, respID, modelLabel, fullText string, usage Usage) {
	totalTok := usage.TotalTokens
	if totalTok == 0 {
		totalTok = usage.InputTokens + usage.OutputTokens
	}
	writeSSEEventJSON(w, rc, "response.completed", map[string]any{
		"type": "response.completed",
		"response": map[string]any{
			"id":          respID,
			"object":      "response",
			"status":      "completed",
			"model":       modelLabel,
			"output_text": fullText,
			"usage": map[string]any{
				"input_tokens":  usage.InputTokens,
				"output_tokens": usage.OutputTokens,
				"total_tokens":  totalTok,
			},
		},
	})
	_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	_ = rc.Flush()
}

func (h *Handler) handleAOAIEmbeddings(w http.ResponseWriter, r *http.Request, rawDeployment string) error {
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

	modelKey := firstNonEmpty(rawDeployment, req.Model)
	route, err := h.resolveRouteForSurface(r.Context(), modelKey, "EmbeddingsCreate", true)
	if err != nil {
		return err
	}
	if route.Mode != RouteVertexEmbed {
		return validationErr(fmt.Sprintf(
			"model %q resolves to %s mode and cannot be invoked via /embeddings; pass a Vertex embedding model (e.g. gemini-embedding-2) or configure MODEL_ROUTING_MAP",
			route.SourceModel, route.Mode,
		))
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

	setResolvedModelHeader(w, route)

	resp, err := h.backend.PredictEmbeddings(r.Context(), EmbedRequest{
		TargetModelPath:      route.ModelPath,
		Location:             route.Location,
		GeoResidency:         route.GeoResidency,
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

func writeSSEEventJSON(w http.ResponseWriter, rc *http.ResponseController, eventName string, v any) {
	raw, _ := json.Marshal(v)
	if eventName != "" {
		_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", eventName, raw)
	} else {
		_, _ = fmt.Fprintf(w, "data: %s\n\n", raw)
	}
	_ = rc.Flush()
}
