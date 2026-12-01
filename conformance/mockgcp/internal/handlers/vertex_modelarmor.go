package handlers

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/conformance/mockgcp/internal/state"
)

// VertexModelArmorHandler implements Vertex AI (Gemini/embeddings/OpenAI compat) and Model Armor v1.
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

	if strings.HasSuffix(r.URL.Path, "/endpoints/openapi/chat/completions") {
		var req struct {
			Model    string `json:"model"`
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		if err := decodeJSONBody(r, &req); err != nil {
			writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid chat/completions JSON")
			return
		}
		lastMsg := ""
		if len(req.Messages) > 0 {
			lastMsg = req.Messages[len(req.Messages)-1].Content
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"id":      "chatcmpl-mockgcp-1",
			"object":  "chat.completion",
			"model":   firstNonEmpty(req.Model, "google/gemini-2.5-flash"),
			"choices": []map[string]any{{"index": 0, "message": map[string]any{"role": "assistant", "content": "mockgcp-vertex-ok: " + lastMsg}, "finish_reason": "stop"}},
			"usage":   map[string]any{"prompt_tokens": 12, "completion_tokens": 8, "total_tokens": 20},
		})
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
		dims := 768
		if params, ok := payload["parameters"].(map[string]any); ok {
			if d, ok := params["outputDimensionality"].(float64); ok && int(d) > 0 && int(d) <= 4096 {
				dims = int(d)
			}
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
