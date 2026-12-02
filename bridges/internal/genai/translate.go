package genai

import (
	"encoding/json"
	"strings"
)

const (
	defaultAnthropicMaxTokens = 4096
	vertexAnthropicVersion    = "vertex-2023-10-16"
)

// buildAnthropicMessagesPayload converts a normalized GenerateRequest into a
// Vertex AI Anthropic Messages JSON payload (:rawPredict / :streamRawPredict).
func buildAnthropicMessagesPayload(req GenerateRequest, stream bool) ([]byte, error) {
	maxTokens := defaultAnthropicMaxTokens
	if req.Config.MaxTokens != nil && *req.Config.MaxTokens > 0 {
		maxTokens = *req.Config.MaxTokens
	}

	messages := make([]map[string]any, 0, len(req.Messages))
	for _, msg := range req.Messages {
		role := strings.ToLower(strings.TrimSpace(msg.Role))
		if role == "tool" || role == "" {
			role = "user"
		} else if role == "model" {
			role = "assistant"
		}

		blocks := make([]map[string]any, 0, len(msg.Parts))
		for _, p := range msg.Parts {
			switch {
			case p.ToolCall != nil:
				input := p.ToolCall.Input
				if input == nil {
					input = map[string]any{}
				}
				id := p.ToolCall.ID
				if id == "" {
					id = DeterministicToolUseID(len(messages), len(blocks), p.ToolCall.Name)
				}
				blocks = append(blocks, map[string]any{
					"type":  "tool_use",
					"id":    id,
					"name":  p.ToolCall.Name,
					"input": input,
				})
			case p.ToolResult != nil:
				tr := map[string]any{
					"type":        "tool_result",
					"tool_use_id": p.ToolResult.ToolUseID,
					"content":     p.ToolResult.Content,
				}
				if p.ToolResult.IsError {
					tr["is_error"] = true
				}
				blocks = append(blocks, tr)
			case p.Text != "":
				blocks = append(blocks, map[string]any{
					"type": "text",
					"text": p.Text,
				})
			}
		}
		if len(blocks) == 0 {
			blocks = append(blocks, map[string]any{"type": "text", "text": ""})
		}

		// Merge consecutive turns with the same role (e.g. multiple tool results)
		// to keep Anthropic strict user/assistant alternation valid.
		if len(messages) > 0 && messages[len(messages)-1]["role"] == role {
			if prevBlocks, ok := messages[len(messages)-1]["content"].([]map[string]any); ok {
				messages[len(messages)-1]["content"] = append(prevBlocks, blocks...)
				continue
			}
		}
		messages = append(messages, map[string]any{
			"role":    role,
			"content": blocks,
		})
	}

	payload := map[string]any{
		"anthropic_version": vertexAnthropicVersion,
		"max_tokens":        maxTokens,
		"messages":          messages,
	}
	if strings.TrimSpace(req.SystemPrompt) != "" {
		payload["system"] = req.SystemPrompt
	}
	if req.Config.Temperature != nil {
		payload["temperature"] = *req.Config.Temperature
	}
	if req.Config.TopP != nil {
		payload["top_p"] = *req.Config.TopP
	}
	if len(req.Config.StopSequences) > 0 {
		payload["stop_sequences"] = req.Config.StopSequences
	}
	if len(req.Tools) > 0 {
		tools := make([]map[string]any, 0, len(req.Tools))
		for _, t := range req.Tools {
			schema := SanitizeToolSchema(t.InputSchema)
			if schema == nil {
				schema = map[string]any{"type": "object", "properties": map[string]any{}}
			}
			toolObj := map[string]any{
				"name":         t.Name,
				"input_schema": schema,
			}
			if t.Description != "" {
				toolObj["description"] = t.Description
			}
			tools = append(tools, toolObj)
		}
		payload["tools"] = tools
	}
	if tc := translateToolChoiceToAnthropic(req.ToolChoice); tc != nil {
		payload["tool_choice"] = tc
	}
	if stream {
		payload["stream"] = true
	}
	return json.Marshal(payload)
}

func translateToolChoiceToAnthropic(raw any) map[string]any {
	if raw == nil {
		return nil
	}
	switch v := raw.(type) {
	case string:
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "auto":
			return map[string]any{"type": "auto"}
		case "required", "any":
			return map[string]any{"type": "any"}
		case "none":
			return map[string]any{"type": "none"}
		}
	case map[string]any:
		// Already Anthropic format?
		if t, ok := v["type"].(string); ok {
			switch strings.ToLower(t) {
			case "auto", "any", "none":
				return map[string]any{"type": strings.ToLower(t)}
			case "tool":
				if name, _ := v["name"].(string); name != "" {
					return map[string]any{"type": "tool", "name": name}
				}
			case "function":
				if fn, ok := v["function"].(map[string]any); ok {
					if name, _ := fn["name"].(string); name != "" {
						return map[string]any{"type": "tool", "name": name}
					}
				}
				if name, _ := v["name"].(string); name != "" {
					return map[string]any{"type": "tool", "name": name}
				}
			}
		}
		// Bedrock Converse toolChoice: {"auto":{}}, {"any":{}}, {"tool":{"name":"..."}}
		if _, ok := v["auto"]; ok {
			return map[string]any{"type": "auto"}
		}
		if _, ok := v["any"]; ok {
			return map[string]any{"type": "any"}
		}
		if toolMap, ok := v["tool"].(map[string]any); ok {
			if name, _ := toolMap["name"].(string); name != "" {
				return map[string]any{"type": "tool", "name": name}
			}
		}
	}
	return nil
}

// parseAnthropicMessagesResponse decodes a Vertex Anthropic :rawPredict JSON
// response into a normalized GenerateResponse.
func parseAnthropicMessagesResponse(raw []byte, model string) (*GenerateResponse, error) {
	var wire struct {
		ID      string `json:"id"`
		Model   string `json:"model"`
		Content []struct {
			Type  string         `json:"type"`
			Text  string         `json:"text,omitempty"`
			ID    string         `json:"id,omitempty"`
			Name  string         `json:"name,omitempty"`
			Input map[string]any `json:"input,omitempty"`
		} `json:"content"`
		StopReason string `json:"stop_reason"`
		Usage      struct {
			InputTokens  int `json:"input_tokens"`
			OutputTokens int `json:"output_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(raw, &wire); err != nil {
		return nil, internalBackendErr("invalid JSON response from Vertex Anthropic Model Garden")
	}

	out := &GenerateResponse{
		Model: firstNonEmpty(wire.Model, model),
		Usage: Usage{
			InputTokens:  wire.Usage.InputTokens,
			OutputTokens: wire.Usage.OutputTokens,
			TotalTokens:  wire.Usage.InputTokens + wire.Usage.OutputTokens,
		},
	}
	hasToolUse := false
	for idx, blk := range wire.Content {
		switch blk.Type {
		case "text":
			if blk.Text != "" {
				out.Parts = append(out.Parts, Part{Text: blk.Text})
			}
		case "tool_use":
			hasToolUse = true
			id := strings.TrimSpace(blk.ID)
			if id == "" {
				id = DeterministicToolUseID(0, idx, blk.Name)
			}
			inp := blk.Input
			if inp == nil {
				inp = map[string]any{}
			}
			out.Parts = append(out.Parts, Part{
				ToolCall: &ToolCall{
					ID:    id,
					Name:  blk.Name,
					Input: inp,
				},
			})
		}
	}
	out.FinishReason = mapAnthropicStopReason(wire.StopReason, hasToolUse)
	return out, nil
}

func mapAnthropicStopReason(reason string, hasToolUse bool) string {
	if hasToolUse || strings.EqualFold(strings.TrimSpace(reason), "tool_use") {
		return "tool_use"
	}
	switch strings.ToLower(strings.TrimSpace(reason)) {
	case "max_tokens":
		return "max_tokens"
	case "refusal", "content_filtered", "content_filter":
		return "content_filter"
	default:
		return "end_turn"
	}
}

// buildOpenAIResponsesPayloadFromIR translates a normalized GenerateRequest into
// a Vertex AI /publishers/openai/v1/responses JSON payload.
func buildOpenAIResponsesPayloadFromIR(route RouteTarget, req GenerateRequest, stream bool) ([]byte, error) {
	input := make([]map[string]any, 0, len(req.Messages))
	for _, msg := range req.Messages {
		role := strings.ToLower(strings.TrimSpace(msg.Role))
		if role == "model" {
			role = "assistant"
		} else if role == "" {
			role = "user"
		}

		var textBuf strings.Builder
		for _, p := range msg.Parts {
			if p.Text != "" {
				if textBuf.Len() > 0 {
					textBuf.WriteByte('\n')
				}
				textBuf.WriteString(p.Text)
			}
			if p.ToolCall != nil {
				if textBuf.Len() > 0 {
					input = append(input, map[string]any{
						"type":    "message",
						"role":    "assistant",
						"content": textBuf.String(),
					})
					textBuf.Reset()
				}
				argsBytes, _ := json.Marshal(p.ToolCall.Input)
				if len(argsBytes) == 0 || string(argsBytes) == "null" {
					argsBytes = []byte("{}")
				}
				input = append(input, map[string]any{
					"type":      "function_call",
					"call_id":   p.ToolCall.ID,
					"name":      p.ToolCall.Name,
					"arguments": string(argsBytes),
				})
			}
			if p.ToolResult != nil {
				input = append(input, map[string]any{
					"type":    "function_call_output",
					"call_id": p.ToolResult.ToolUseID,
					"output":  p.ToolResult.Content,
				})
			}
		}
		if textBuf.Len() > 0 && role != "tool" {
			input = append(input, map[string]any{
				"type":    "message",
				"role":    role,
				"content": textBuf.String(),
			})
		}
	}
	if len(input) == 0 && strings.TrimSpace(req.SystemPrompt) != "" {
		input = append(input, map[string]any{
			"type":    "message",
			"role":    "user",
			"content": req.SystemPrompt,
		})
	}

	payload := map[string]any{
		"model": route.ModelName,
		"input": input,
		"store": false,
	}
	if strings.TrimSpace(req.SystemPrompt) != "" {
		payload["instructions"] = req.SystemPrompt
	}
	if req.Config.MaxTokens != nil && *req.Config.MaxTokens > 0 {
		payload["max_output_tokens"] = *req.Config.MaxTokens
	}
	if req.Config.Temperature != nil {
		payload["temperature"] = *req.Config.Temperature
	}
	if req.Config.TopP != nil {
		payload["top_p"] = *req.Config.TopP
	}
	if len(req.Tools) > 0 {
		tools := make([]map[string]any, 0, len(req.Tools))
		for _, t := range req.Tools {
			toolObj := map[string]any{
				"type": "function",
				"name": t.Name,
			}
			if t.Description != "" {
				toolObj["description"] = t.Description
			}
			if t.InputSchema != nil {
				toolObj["parameters"] = t.InputSchema
			}
			tools = append(tools, toolObj)
		}
		payload["tools"] = tools
	}
	if tc := translateToolChoiceToOpenAIResponses(req.ToolChoice); tc != nil {
		payload["tool_choice"] = tc
	}
	if req.Config.ResponseMIMEType == "application/json" {
		if req.Config.ResponseSchema != nil {
			payload["text"] = map[string]any{
				"format": map[string]any{
					"type":   "json_schema",
					"name":   "response",
					"schema": req.Config.ResponseSchema,
				},
			}
		} else {
			payload["text"] = map[string]any{
				"format": map[string]any{
					"type": "json_object",
				},
			}
		}
	}
	if stream {
		payload["stream"] = true
	}
	return json.Marshal(payload)
}

func translateToolChoiceToOpenAIResponses(raw any) any {
	if raw == nil {
		return nil
	}
	switch v := raw.(type) {
	case string:
		s := strings.ToLower(strings.TrimSpace(v))
		if s == "auto" || s == "none" || s == "required" {
			return s
		}
		if s == "any" {
			return "required"
		}
	case map[string]any:
		if _, ok := v["auto"]; ok {
			return "auto"
		}
		if _, ok := v["any"]; ok {
			return "required"
		}
		if toolMap, ok := v["tool"].(map[string]any); ok {
			if name, _ := toolMap["name"].(string); name != "" {
				return map[string]any{"type": "function", "name": name}
			}
		}
		if t, _ := v["type"].(string); strings.EqualFold(t, "function") {
			if fn, ok := v["function"].(map[string]any); ok {
				if name, _ := fn["name"].(string); name != "" {
					return map[string]any{"type": "function", "name": name}
				}
			}
			if name, _ := v["name"].(string); name != "" {
				return map[string]any{"type": "function", "name": name}
			}
		}
	}
	return nil
}

// parseOpenAIResponsesToGenerateResponse decodes a Vertex OpenAI /v1/responses
// JSON response into a normalized GenerateResponse.
func parseOpenAIResponsesToGenerateResponse(raw []byte, model string) (*GenerateResponse, error) {
	var wire struct {
		ID         string `json:"id"`
		Model      string `json:"model"`
		Status     string `json:"status"`
		OutputText string `json:"output_text"`
		Output     []struct {
			Type      string `json:"type"`
			ID        string `json:"id"`
			CallID    string `json:"call_id"`
			Name      string `json:"name"`
			Arguments string `json:"arguments"`
			Role      string `json:"role"`
			Content   []struct {
				Type    string `json:"type"`
				Text    string `json:"text"`
				Refusal string `json:"refusal"`
			} `json:"content"`
		} `json:"output"`
		IncompleteDetails *struct {
			Reason string `json:"reason"`
		} `json:"incomplete_details"`
		Usage *struct {
			InputTokens  int `json:"input_tokens"`
			OutputTokens int `json:"output_tokens"`
			TotalTokens  int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(raw, &wire); err != nil {
		return nil, internalBackendErr("invalid JSON response from Vertex OpenAI publisher")
	}

	out := &GenerateResponse{
		Model:        firstNonEmpty(wire.Model, model),
		FinishReason: "end_turn",
	}
	if wire.Usage != nil {
		out.Usage = Usage{
			InputTokens:  wire.Usage.InputTokens,
			OutputTokens: wire.Usage.OutputTokens,
			TotalTokens:  wire.Usage.TotalTokens,
		}
		if out.Usage.TotalTokens == 0 {
			out.Usage.TotalTokens = out.Usage.InputTokens + out.Usage.OutputTokens
		}
	}

	hasText := false
	hasToolUse := false
	hasRefusal := false
	for idx, item := range wire.Output {
		switch item.Type {
		case "message":
			for _, c := range item.Content {
				if c.Text != "" {
					hasText = true
					out.Parts = append(out.Parts, Part{Text: c.Text})
				} else if c.Refusal != "" {
					hasRefusal = true
					out.Parts = append(out.Parts, Part{Text: c.Refusal})
				}
			}
		case "function_call":
			hasToolUse = true
			callID := firstNonEmpty(item.CallID, item.ID)
			if callID == "" {
				callID = DeterministicToolUseID(0, idx, item.Name)
			}
			var args map[string]any
			if strings.TrimSpace(item.Arguments) != "" {
				_ = json.Unmarshal([]byte(item.Arguments), &args)
			}
			if args == nil {
				args = map[string]any{}
			}
			out.Parts = append(out.Parts, Part{
				ToolCall: &ToolCall{
					ID:    callID,
					Name:  item.Name,
					Input: args,
				},
			})
		}
	}
	if !hasText && wire.OutputText != "" {
		out.Parts = append(out.Parts, Part{Text: wire.OutputText})
	}

	switch {
	case hasToolUse:
		out.FinishReason = "tool_use"
	case strings.EqualFold(wire.Status, "incomplete"):
		if wire.IncompleteDetails != nil && strings.Contains(strings.ToLower(wire.IncompleteDetails.Reason), "content_filter") {
			out.FinishReason = "content_filter"
		} else {
			out.FinishReason = "max_tokens"
		}
	case hasRefusal:
		out.FinishReason = "content_filter"
	default:
		out.FinishReason = "end_turn"
	}
	return out, nil
}

// buildOpenAIChatPayloadFromIR builds an OpenAI Chat Completions JSON payload
// targeting Vertex AI OpenAI-compatible MaaS (/endpoints/openapi/chat/completions).
func buildOpenAIChatPayloadFromIR(route RouteTarget, req GenerateRequest, stream bool) ([]byte, error) {
	msgs := make([]map[string]any, 0, len(req.Messages)+1)
	if strings.TrimSpace(req.SystemPrompt) != "" {
		msgs = append(msgs, map[string]any{
			"role":    "system",
			"content": req.SystemPrompt,
		})
	}
	for _, msg := range req.Messages {
		role := strings.ToLower(strings.TrimSpace(msg.Role))
		if role == "model" {
			role = "assistant"
		} else if role == "" {
			role = "user"
		}

		var textBuf strings.Builder
		var toolCalls []map[string]any
		var toolResults []*ToolResult
		for _, p := range msg.Parts {
			if p.Text != "" {
				if textBuf.Len() > 0 {
					textBuf.WriteByte('\n')
				}
				textBuf.WriteString(p.Text)
			}
			if p.ToolCall != nil {
				argsBytes, _ := json.Marshal(p.ToolCall.Input)
				if len(argsBytes) == 0 || string(argsBytes) == "null" {
					argsBytes = []byte("{}")
				}
				toolCalls = append(toolCalls, map[string]any{
					"id":   p.ToolCall.ID,
					"type": "function",
					"function": map[string]any{
						"name":      p.ToolCall.Name,
						"arguments": string(argsBytes),
					},
				})
			}
			if p.ToolResult != nil {
				toolResults = append(toolResults, p.ToolResult)
			}
		}

		if len(toolResults) > 0 {
			for _, tr := range toolResults {
				msgs = append(msgs, map[string]any{
					"role":         "tool",
					"tool_call_id": tr.ToolUseID,
					"content":      tr.Content,
				})
			}
			if textBuf.Len() > 0 && role != "tool" {
				msgs = append(msgs, map[string]any{
					"role":    role,
					"content": textBuf.String(),
				})
			}
			continue
		}

		mObj := map[string]any{
			"role":    role,
			"content": textBuf.String(),
		}
		if len(toolCalls) > 0 {
			mObj["tool_calls"] = toolCalls
			if textBuf.Len() == 0 {
				mObj["content"] = nil
			}
		}
		msgs = append(msgs, mObj)
	}

	payload := map[string]any{
		"model":    route.ModelName,
		"messages": msgs,
	}
	if req.Config.MaxTokens != nil && *req.Config.MaxTokens > 0 {
		payload["max_tokens"] = *req.Config.MaxTokens
	}
	if req.Config.Temperature != nil {
		payload["temperature"] = *req.Config.Temperature
	}
	if req.Config.TopP != nil {
		payload["top_p"] = *req.Config.TopP
	}
	if len(req.Config.StopSequences) > 0 {
		payload["stop"] = req.Config.StopSequences
	}
	if len(req.Tools) > 0 {
		tools := make([]map[string]any, 0, len(req.Tools))
		for _, t := range req.Tools {
			tools = append(tools, map[string]any{
				"type": "function",
				"function": map[string]any{
					"name":        t.Name,
					"description": t.Description,
					"parameters":  t.InputSchema,
				},
			})
		}
		payload["tools"] = tools
	}
	if stream {
		payload["stream"] = true
	}
	return json.Marshal(payload)
}

// parseOpenAIChatToGenerateResponse decodes an OpenAI Chat Completions JSON
// response into a normalized GenerateResponse.
func parseOpenAIChatToGenerateResponse(raw []byte, model string) (*GenerateResponse, error) {
	var wire struct {
		Model   string `json:"model"`
		Choices []struct {
			FinishReason string `json:"finish_reason"`
			Message      struct {
				Role      string `json:"role"`
				Content   any    `json:"content"`
				ToolCalls []struct {
					ID       string `json:"id"`
					Type     string `json:"type"`
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
		Usage *struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
			TotalTokens      int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(raw, &wire); err != nil {
		return nil, internalBackendErr("invalid JSON response from Vertex OpenAI MaaS endpoint")
	}

	out := &GenerateResponse{
		Model:        firstNonEmpty(wire.Model, model),
		FinishReason: "end_turn",
	}
	if wire.Usage != nil {
		out.Usage = Usage{
			InputTokens:  wire.Usage.PromptTokens,
			OutputTokens: wire.Usage.CompletionTokens,
			TotalTokens:  wire.Usage.TotalTokens,
		}
		if out.Usage.TotalTokens == 0 {
			out.Usage.TotalTokens = out.Usage.InputTokens + out.Usage.OutputTokens
		}
	}
	if len(wire.Choices) == 0 {
		return out, nil
	}
	ch := wire.Choices[0]
	if txt := extractOpenAIContentText(ch.Message.Content); txt != "" {
		out.Parts = append(out.Parts, Part{Text: txt})
	}
	hasToolUse := false
	for idx, tc := range ch.Message.ToolCalls {
		hasToolUse = true
		id := strings.TrimSpace(tc.ID)
		if id == "" {
			id = DeterministicToolUseID(0, idx, tc.Function.Name)
		}
		var args map[string]any
		if strings.TrimSpace(tc.Function.Arguments) != "" {
			_ = json.Unmarshal([]byte(tc.Function.Arguments), &args)
		}
		if args == nil {
			args = map[string]any{}
		}
		out.Parts = append(out.Parts, Part{
			ToolCall: &ToolCall{
				ID:    id,
				Name:  tc.Function.Name,
				Input: args,
			},
		})
	}
	out.FinishReason = mapOpenAIFinishReasonToIR(ch.FinishReason, hasToolUse)
	return out, nil
}

func mapOpenAIFinishReasonToIR(reason string, hasToolUse bool) string {
	if hasToolUse {
		return "tool_use"
	}
	switch strings.ToLower(strings.TrimSpace(reason)) {
	case "tool_calls", "function_call":
		return "tool_use"
	case "length":
		return "max_tokens"
	case "content_filter":
		return "content_filter"
	default:
		return "end_turn"
	}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
