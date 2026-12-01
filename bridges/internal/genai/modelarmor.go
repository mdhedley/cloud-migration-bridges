package genai

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

const modelArmorBlockedMessage = "Request blocked by Google Cloud Model Armor guardrail policy."

// EvaluatePrePrompt runs Model Armor :sanitizeUserPrompt if enabled by config or guardrail header.
func EvaluatePrePrompt(ctx context.Context, cfg Config, backend Backend, guardrailOverride, text string) (*SanitizeResult, error) {
	hasOverride := strings.TrimSpace(guardrailOverride) != ""
	if !cfg.ModelArmorEnabled && !hasOverride {
		return &SanitizeResult{FilterMatchState: "NO_MATCH_FOUND"}, nil
	}

	templatePath := cfg.ModelArmorTemplate
	if hasOverride {
		var err error
		templatePath, err = NormalizeGuardrailTemplate(cfg.ProjectID, cfg.Region, guardrailOverride)
		if err != nil {
			return nil, err
		}
	}
	if strings.TrimSpace(text) == "" {
		return &SanitizeResult{FilterMatchState: "NO_MATCH_FOUND"}, nil
	}
	return backend.SanitizeUserPrompt(ctx, SanitizeRequest{
		TemplatePath: templatePath,
		Text:         text,
	})
}

// EvaluatePostResponse runs Model Armor :sanitizeModelResponse when MODEL_ARMOR_SCAN_OUTPUT=true.
func EvaluatePostResponse(ctx context.Context, cfg Config, backend Backend, guardrailOverride, text string) (*SanitizeResult, error) {
	if !cfg.ModelArmorScanOutput || strings.TrimSpace(text) == "" {
		return &SanitizeResult{FilterMatchState: "NO_MATCH_FOUND"}, nil
	}
	templatePath := cfg.ModelArmorTemplate
	if strings.TrimSpace(guardrailOverride) != "" {
		var err error
		templatePath, err = NormalizeGuardrailTemplate(cfg.ProjectID, cfg.Region, guardrailOverride)
		if err != nil {
			return nil, err
		}
	}
	return backend.SanitizeModelResponse(ctx, SanitizeRequest{
		TemplatePath: templatePath,
		Text:         text,
	})
}

// WriteBedrockGuardrailBlocked writes the canonical HTTP 200 Bedrock Converse
// response when Model Armor blocks a request (zero Vertex AI tokens billed).
func WriteBedrockGuardrailBlocked(w http.ResponseWriter) {
	payload := map[string]any{
		"output": map[string]any{
			"message": map[string]any{
				"role": "assistant",
				"content": []map[string]any{
					{"text": modelArmorBlockedMessage},
				},
			},
		},
		"stopReason": "guardrail_intervened",
		"usage": map[string]any{
			"inputTokens":  0,
			"outputTokens": 0,
			"totalTokens":  0,
		},
		"metrics": map[string]any{
			"latencyMs": 1,
		},
		"trace": map[string]any{
			"guardrail": map[string]any{
				"action": "INTERVENED",
				"inputAssessment": map[string]any{
					"modelArmor": map[string]any{
						"filterMatchState": "MATCH_FOUND",
					},
				},
			},
		},
	}
	writeJSONResponse(w, http.StatusOK, payload, map[string]string{
		"X-Amzn-RequestId": uuid.NewString(),
	})
}

// WriteBedrockConverseStreamBlocked writes a binary AWS EventStream response
// conveying guardrail_intervened when Model Armor blocks a streaming Converse call.
func WriteBedrockConverseStreamBlocked(w http.ResponseWriter) {
	w.Header().Set("Content-Type", protocol.ContentTypeEventStream)
	w.Header().Set("X-Amzn-RequestId", uuid.NewString())
	w.WriteHeader(http.StatusOK)

	frames := []struct {
		eventType string
		payload   any
	}{
		{"messageStart", map[string]any{"role": "assistant"}},
		{"contentBlockStart", map[string]any{"contentBlockIndex": 0, "start": map[string]any{}}},
		{"contentBlockDelta", map[string]any{"contentBlockIndex": 0, "delta": map[string]any{"text": modelArmorBlockedMessage}}},
		{"contentBlockStop", map[string]any{"contentBlockIndex": 0}},
		{"messageStop", map[string]any{"stopReason": "guardrail_intervened"}},
		{"metadata", map[string]any{
			"usage":   map[string]any{"inputTokens": 0, "outputTokens": 0, "totalTokens": 0},
			"metrics": map[string]any{"latencyMs": 1},
		}},
	}
	rc := http.NewResponseController(w)
	for _, f := range frames {
		raw, _ := json.Marshal(f.payload)
		_ = protocol.EncodeEventStreamMessage(w, protocol.NewEventMessage(f.eventType, "application/json", raw))
		_ = rc.Flush()
	}
}

// WriteAOAIContentFilterBlocked writes the canonical HTTP 400 Azure OpenAI
// ResponsibleAIPolicyViolation error payload when Model Armor matches.
func WriteAOAIContentFilterBlocked(w http.ResponseWriter) {
	payload := map[string]any{
		"error": map[string]any{
			"message": "The response was filtered due to the prompt triggering Google Cloud Model Armor safety policy (ResponsibleAIPolicyViolation: jailbreak detected).",
			"type":    "invalid_request_error",
			"param":   "prompt",
			"code":    "content_filter",
			"status":  400,
			"innererror": map[string]any{
				"code": "ResponsibleAIPolicyViolation",
				"content_filter_result": map[string]any{
					"jailbreak": map[string]any{
						"filtered": true,
						"detected": true,
					},
				},
			},
		},
	}
	writeJSONResponse(w, http.StatusBadRequest, payload, map[string]string{
		errmap.HeaderBridgeErrorOrigin: string(errmap.OriginGCPBackend),
	})
}
