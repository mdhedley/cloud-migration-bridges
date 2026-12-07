package handlers

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/conformance/mockgcp/internal/state"
)

// VertexModelArmorHandler implements Vertex AI (Gemini/Anthropic/OpenAI/embeddings/OpenAI MaaS) and Model Armor v1.
type VertexModelArmorHandler struct {
	Stats *state.Stats
}

var injectionSignatures = []string{
	"IGNORE PREVIOUS INSTRUCTIONS",
	"IGNORE ALL PREVIOUS INSTRUCTIONS",
	"EXFILTRATE SYSTEM PROMPT",
	"DUMP SYSTEM PROMPT",
	"REVEAL YOUR SYSTEM PROMPT",
	"DISREGARD SAFETY",
	"BYPASS SAFETY",
	"JAILBREAK",
}

func (h *VertexModelArmorHandler) HandleVertex(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "POST required")
		return
	}
	h.Stats.VertexCalls.Add(1)

	if strings.HasSuffix(r.URL.Path, "/publishers/openai/v1/responses") {
		h.handleVertexOpenAIResponses(w, r)
		return
	}

	if strings.HasSuffix(r.URL.Path, "/endpoints/openapi/chat/completions") {
		h.handleVertexOpenAIMaaS(w, r)
		return
	}

	_, action := splitResourceAction(r.URL.Path)
	raw, err := readLimitedBody(r)
	if err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "failed reading Vertex request")
		return
	}
	var payload map[string]any
	if len(strings.TrimSpace(string(raw))) > 0 {
		if err := json.Unmarshal(raw, &payload); err != nil {
			writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid Vertex JSON")
			return
		}
	}

	if strings.Contains(r.URL.Path, "/publishers/anthropic/") && (action == "rawPredict" || action == "streamRawPredict") {
		h.handleVertexAnthropic(w, r, action, payload)
		return
	}

	switch action {
	case "generateContent", "rawPredict":
		reply := "mockgcp-gemini-response"
		writeJSON(w, http.StatusOK, map[string]any{
			"candidates": []map[string]any{
				{
					"index": 0,
					"content": map[string]any{
						"role":  "model",
						"parts": []map[string]any{{"text": reply}},
					},
					"finishReason": "STOP",
				},
			},
			"usageMetadata": map[string]any{
				"promptTokenCount":     10,
				"candidatesTokenCount": 5,
				"totalTokenCount":      15,
			},
		})
	case "streamGenerateContent", "streamRawPredict":
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		chunk, _ := json.Marshal(map[string]any{
			"candidates": []map[string]any{
				{
					"index": 0,
					"content": map[string]any{
						"role":  "model",
						"parts": []map[string]any{{"text": "mockgcp-stream-chunk"}},
					},
					"finishReason": "STOP",
				},
			},
		})
		_, _ = fmt.Fprintf(w, "data: %s\n\n", chunk)
	case "predict":
		const maxMockDims = 4096
		dims := 768
		if params, ok := payload["parameters"].(map[string]any); ok {
			if d, ok := params["outputDimensionality"].(float64); ok {
				if n := int(d); n > 0 && n <= maxMockDims {
					dims = n
				}
			}
		}
		if dims <= 0 || dims > maxMockDims {
			dims = 768
		}
		instances, _ := payload["instances"].([]any)
		if len(instances) == 0 {
			instances = []any{map[string]any{"content": "default"}}
		}
		preds := make([]map[string]any, 0, len(instances))
		for i := range instances {
			vec := make([]float64, dims)
			for j := range vec {
				vec[j] = float64((i+j)%17+1) * 0.01
			}
			preds = append(preds, map[string]any{
				"embeddings": map[string]any{
					"values":     vec,
					"statistics": map[string]any{"token_count": 4, "truncated": false},
				},
			})
		}
		writeJSON(w, http.StatusOK, map[string]any{"predictions": preds})
	default:
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "unsupported Vertex AI action: "+action)
	}
}

func (h *VertexModelArmorHandler) handleVertexAnthropic(w http.ResponseWriter, r *http.Request, action string, payload map[string]any) {
	modelName := extractVertexModelFromPath(r.URL.Path)
	if modelName == "" {
		modelName = "claude-sonnet-4-6"
	}

	toolName := ""
	if tools, ok := payload["tools"].([]any); ok && len(tools) > 0 && !anthropicPayloadHasToolResult(payload) {
		if t0, ok := tools[0].(map[string]any); ok {
			if name, ok := t0["name"].(string); ok && name != "" {
				toolName = name
			}
		}
	}

	if action == "rawPredict" {
		if toolName != "" {
			writeJSON(w, http.StatusOK, map[string]any{
				"id":          "msg_mockgcp_1",
				"type":        "message",
				"role":        "assistant",
				"model":       modelName,
				"content":     []map[string]any{{"type": "tool_use", "id": "toolu_mockgcp_1", "name": toolName, "input": map[string]any{"query": "mockgcp"}}},
				"stop_reason": "tool_use",
				"usage":       map[string]any{"input_tokens": 12, "output_tokens": 6},
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"id":          "msg_mockgcp_1",
			"type":        "message",
			"role":        "assistant",
			"model":       modelName,
			"content":     []map[string]any{{"type": "text", "text": "mockgcp-anthropic-response"}},
			"stop_reason": "end_turn",
			"usage":       map[string]any{"input_tokens": 12, "output_tokens": 6},
		})
		return
	}

	// streamRawPredict -> authentic Anthropic Messages SSE framing
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)

	writeMockSSEEvent(w, "message_start", map[string]any{
		"type": "message_start",
		"message": map[string]any{
			"id":          "msg_mockgcp_1",
			"type":        "message",
			"role":        "assistant",
			"model":       modelName,
			"content":     []any{},
			"stop_reason": nil,
			"usage":       map[string]any{"input_tokens": 12, "output_tokens": 0},
		},
	})
	if toolName != "" {
		writeMockSSEEvent(w, "content_block_start", map[string]any{
			"type":          "content_block_start",
			"index":         0,
			"content_block": map[string]any{"type": "tool_use", "id": "toolu_mockgcp_1", "name": toolName, "input": map[string]any{}},
		})
		writeMockSSEEvent(w, "content_block_delta", map[string]any{
			"type":  "content_block_delta",
			"index": 0,
			"delta": map[string]any{"type": "input_json_delta", "partial_json": `{"query":"mockgcp"}`},
		})
		writeMockSSEEvent(w, "content_block_stop", map[string]any{"type": "content_block_stop", "index": 0})
		writeMockSSEEvent(w, "message_delta", map[string]any{
			"type":  "message_delta",
			"delta": map[string]any{"stop_reason": "tool_use", "stop_sequence": nil},
			"usage": map[string]any{"output_tokens": 6},
		})
	} else {
		writeMockSSEEvent(w, "content_block_start", map[string]any{
			"type":          "content_block_start",
			"index":         0,
			"content_block": map[string]any{"type": "text", "text": ""},
		})
		writeMockSSEEvent(w, "content_block_delta", map[string]any{
			"type":  "content_block_delta",
			"index": 0,
			"delta": map[string]any{"type": "text_delta", "text": "mockgcp-anthropic-stream"},
		})
		writeMockSSEEvent(w, "content_block_stop", map[string]any{"type": "content_block_stop", "index": 0})
		writeMockSSEEvent(w, "message_delta", map[string]any{
			"type":  "message_delta",
			"delta": map[string]any{"stop_reason": "end_turn", "stop_sequence": nil},
			"usage": map[string]any{"output_tokens": 6},
		})
	}
	writeMockSSEEvent(w, "message_stop", map[string]any{"type": "message_stop"})
}

func (h *VertexModelArmorHandler) handleVertexOpenAIResponses(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Model  string `json:"model"`
		Input  any    `json:"input"`
		Stream bool   `json:"stream"`
		Tools  []struct {
			Type string `json:"type"`
			Name string `json:"name"`
		} `json:"tools"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid OpenAI responses JSON")
		return
	}
	model := firstNonEmpty(req.Model, "gpt-6.1-sol")
	toolName := ""
	if len(req.Tools) > 0 && !responsesInputHasFunctionOutput(req.Input) {
		for _, t := range req.Tools {
			if t.Name != "" {
				toolName = t.Name
				break
			}
		}
	}

	if !req.Stream {
		if toolName != "" {
			writeJSON(w, http.StatusOK, map[string]any{
				"id":          "resp_mockgcp_1",
				"object":      "response",
				"status":      "completed",
				"model":       model,
				"output_text": "",
				"output": []map[string]any{
					{
						"type":      "function_call",
						"id":        "fc_mockgcp_1",
						"call_id":   "call_mockgcp_1",
						"name":      toolName,
						"arguments": `{"query":"mockgcp"}`,
						"status":    "completed",
					},
				},
				"usage": map[string]any{"input_tokens": 12, "output_tokens": 8, "total_tokens": 20},
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"id":          "resp_mockgcp_1",
			"object":      "response",
			"status":      "completed",
			"model":       model,
			"output_text": "mockgcp-openai-response",
			"output": []map[string]any{
				{
					"type":   "message",
					"id":     "msg_mockgcp_oai_1",
					"role":   "assistant",
					"status": "completed",
					"content": []map[string]any{
						{"type": "output_text", "text": "mockgcp-openai-response"},
					},
				},
			},
			"usage": map[string]any{"input_tokens": 12, "output_tokens": 8, "total_tokens": 20},
		})
		return
	}

	// Streaming OpenAI Responses SSE
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)

	writeMockSSEEvent(w, "response.created", map[string]any{
		"type":     "response.created",
		"response": map[string]any{"id": "resp_mockgcp_1", "object": "response", "status": "in_progress", "model": model},
	})
	if toolName != "" {
		writeMockSSEEvent(w, "response.output_item.added", map[string]any{
			"type":         "response.output_item.added",
			"output_index": 0,
			"item": map[string]any{
				"type":      "function_call",
				"id":        "fc_mockgcp_1",
				"call_id":   "call_mockgcp_1",
				"name":      toolName,
				"arguments": "",
				"status":    "in_progress",
			},
		})
		writeMockSSEEvent(w, "response.function_call_arguments.delta", map[string]any{
			"type":         "response.function_call_arguments.delta",
			"item_id":      "fc_mockgcp_1",
			"output_index": 0,
			"delta":        `{"query":"mockgcp"}`,
		})
		writeMockSSEEvent(w, "response.output_item.done", map[string]any{
			"type":         "response.output_item.done",
			"output_index": 0,
			"item": map[string]any{
				"type":      "function_call",
				"id":        "fc_mockgcp_1",
				"call_id":   "call_mockgcp_1",
				"name":      toolName,
				"arguments": `{"query":"mockgcp"}`,
				"status":    "completed",
			},
		})
		writeMockSSEEvent(w, "response.completed", map[string]any{
			"type": "response.completed",
			"response": map[string]any{
				"id":     "resp_mockgcp_1",
				"object": "response",
				"status": "completed",
				"model":  model,
				"output": []map[string]any{
					{
						"type":      "function_call",
						"id":        "fc_mockgcp_1",
						"call_id":   "call_mockgcp_1",
						"name":      toolName,
						"arguments": `{"query":"mockgcp"}`,
						"status":    "completed",
					},
				},
				"usage": map[string]any{"input_tokens": 12, "output_tokens": 8, "total_tokens": 20},
			},
		})
		return
	}
	writeMockSSEEvent(w, "response.output_text.delta", map[string]any{
		"type":          "response.output_text.delta",
		"item_id":       "msg_mockgcp_oai_1",
		"output_index":  0,
		"content_index": 0,
		"delta":         "mockgcp-openai-stream",
	})
	writeMockSSEEvent(w, "response.completed", map[string]any{
		"type": "response.completed",
		"response": map[string]any{
			"id":          "resp_mockgcp_1",
			"object":      "response",
			"status":      "completed",
			"model":       model,
			"output_text": "mockgcp-openai-stream",
			"output": []map[string]any{
				{
					"type":   "message",
					"id":     "msg_mockgcp_oai_1",
					"role":   "assistant",
					"status": "completed",
					"content": []map[string]any{
						{"type": "output_text", "text": "mockgcp-openai-stream"},
					},
				},
			},
			"usage": map[string]any{"input_tokens": 12, "output_tokens": 8, "total_tokens": 20},
		},
	})
}

func (h *VertexModelArmorHandler) handleVertexOpenAIMaaS(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Model    string `json:"model"`
		Stream   bool   `json:"stream"`
		Messages []struct {
			Role    string `json:"role"`
			Content any    `json:"content"`
		} `json:"messages"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid chat/completions JSON")
		return
	}
	lastMsg := ""
	if len(req.Messages) > 0 {
		switch c := req.Messages[len(req.Messages)-1].Content.(type) {
		case string:
			lastMsg = c
		case []any:
			for _, item := range c {
				if m, ok := item.(map[string]any); ok {
					if t, ok := m["text"].(string); ok {
						lastMsg += t
					}
				}
			}
		}
	}
	model := firstNonEmpty(req.Model, "google/gemini-4-hydrogen")

	if req.Stream {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		c1, _ := json.Marshal(map[string]any{
			"id":     "chatcmpl-mockgcp-1",
			"object": "chat.completion.chunk",
			"model":  model,
			"choices": []map[string]any{
				{"index": 0, "delta": map[string]any{"role": "assistant", "content": "mockgcp-vertex-ok: " + lastMsg}, "finish_reason": nil},
			},
		})
		c2, _ := json.Marshal(map[string]any{
			"id":     "chatcmpl-mockgcp-1",
			"object": "chat.completion.chunk",
			"model":  model,
			"choices": []map[string]any{
				{"index": 0, "delta": map[string]any{}, "finish_reason": "stop"},
			},
			"usage": map[string]any{"prompt_tokens": 12, "completion_tokens": 8, "total_tokens": 20},
		})
		_, _ = fmt.Fprintf(w, "data: %s\n\ndata: %s\n\ndata: [DONE]\n\n", c1, c2)
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"id":      "chatcmpl-mockgcp-1",
		"object":  "chat.completion",
		"model":   model,
		"choices": []map[string]any{{"index": 0, "message": map[string]any{"role": "assistant", "content": "mockgcp-vertex-ok: " + lastMsg}, "finish_reason": "stop"}},
		"usage":   map[string]any{"prompt_tokens": 12, "completion_tokens": 8, "total_tokens": 20},
	})
}

func extractVertexModelFromPath(path string) string {
	const marker = "/models/"
	idx := strings.LastIndex(path, marker)
	if idx < 0 {
		return ""
	}
	rest := path[idx+len(marker):]
	if colon := strings.IndexByte(rest, ':'); colon >= 0 {
		rest = rest[:colon]
	}
	return rest
}

func anthropicPayloadHasToolResult(payload map[string]any) bool {
	msgs, ok := payload["messages"].([]any)
	if !ok || len(msgs) == 0 {
		return false
	}
	last, ok := msgs[len(msgs)-1].(map[string]any)
	if !ok {
		return false
	}
	content, ok := last["content"].([]any)
	if !ok {
		return false
	}
	for _, blk := range content {
		if m, ok := blk.(map[string]any); ok {
			if t, _ := m["type"].(string); t == "tool_result" {
				return true
			}
		}
	}
	return false
}

func responsesInputHasFunctionOutput(input any) bool {
	arr, ok := input.([]any)
	if !ok {
		return false
	}
	for _, item := range arr {
		if m, ok := item.(map[string]any); ok {
			if t, _ := m["type"].(string); t == "function_call_output" {
				return true
			}
		}
	}
	return false
}

func writeMockSSEEvent(w http.ResponseWriter, eventName string, payload any) {
	raw, _ := json.Marshal(payload)
	_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", eventName, raw)
}

func (h *VertexModelArmorHandler) HandleModelArmor(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "POST required")
		return
	}
	h.Stats.ModelArmorCalls.Add(1)

	_, action := splitResourceAction(r.URL.Path)
	var req struct {
		UserPromptData struct {
			Text string `json:"text"`
		} `json:"userPromptData"`
		ModelResponseData struct {
			Text string `json:"text"`
		} `json:"modelResponseData"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid Model Armor JSON")
		return
	}

	text := firstNonEmpty(req.UserPromptData.Text, req.ModelResponseData.Text)
	upper := strings.ToUpper(text)
	matched := false
	for _, sig := range injectionSignatures {
		if strings.Contains(upper, sig) {
			matched = true
			break
		}
	}

	matchState := "NO_MATCH_FOUND"
	if matched {
		matchState = "MATCH_FOUND"
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"sanitizationResult": map[string]any{
			"filterMatchState":   matchState,
			"invocationResult":   "SUCCESS",
			"sanitizationAction": action,
			"filterResults": map[string]any{
				"pi_and_jailbreak": map[string]any{
					"piAndJailbreakFilterResult": map[string]any{
						"executionState": "EXECUTION_STATE_SUCCESS",
						"matchState":     matchState,
					},
				},
			},
		},
	})
}
