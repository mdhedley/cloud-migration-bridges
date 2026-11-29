package genaibedrockaoai

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"strings"
)

var (
	claudeRe       = regexp.MustCompile(`^(?:(?:us|eu|apac)\.)?anthropic\.claude-.*$`)
	claudePrefixRe = regexp.MustCompile(`^(?:(?:us|eu|apac)\.)?(?:anthropic\.)?`)
	embedRe        = regexp.MustCompile(`^(?:amazon\.titan-embed-|cohere\.embed-|text-embedding-).*$`)
	flashRe        = regexp.MustCompile(`^(?:gpt-4o-mini|gpt-4\.1-mini|amazon\.nova-lite|amazon\.nova-micro).*$`)
	strippedKeys   = map[string]bool{
		"$schema":              true,
		"$id":                  true,
		"$defs":                true,
		"$comment":             true,
		"additionalProperties": true,
		"strict":               true,
	}
)

// ModelTarget describes the resolved Vertex AI publisher model endpoint.
type ModelTarget struct {
	SourceModel  string
	Publisher    string
	ModelID      string
	EndpointMode string
	ResourcePath string
}

// ParseModelRoutingMap parses a JSON object string mapping source model IDs to Vertex model IDs or resource paths.
func ParseModelRoutingMap(raw string) (map[string]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return map[string]string{}, nil
	}
	var out map[string]string
	if err := json.Unmarshal([]byte(trimmed), &out); err != nil {
		return nil, &BridgeError{
			Code:        "ValidationException",
			Message:     fmt.Sprintf("invalid MODEL_ROUTING_MAP JSON: %v", err),
			StatusCode:  400,
			ErrorOrigin: "bridge-validation",
			Sentinel:    ErrValidation,
		}
	}
	if out == nil {
		return map[string]string{}, nil
	}
	return out, nil
}

// ResolveModelTarget maps a URL-encoded or plain Bedrock/AOAI model identifier to a Vertex AI target.
func ResolveModelTarget(rawModelID, projectID, region string, routingMap map[string]string, forceGeminiTranslation bool) (ModelTarget, error) {
	unescaped, err := url.PathUnescape(rawModelID)
	if err != nil {
		unescaped = rawModelID
	}
	model := strings.TrimSpace(unescaped)
	if model == "" {
		return ModelTarget{}, &BridgeError{
			Code:        "ValidationException",
			Message:     "modelId / deployment must not be empty",
			StatusCode:  400,
			ErrorOrigin: "bridge-validation",
			Sentinel:    ErrValidation,
		}
	}
	if projectID == "" {
		projectID = "e2e-project"
	}
	if region == "" {
		region = "us-central1"
	}

	if mapped, ok := routingMap[model]; ok && strings.TrimSpace(mapped) != "" {
		m := strings.TrimSpace(mapped)
		if strings.HasPrefix(m, "projects/") {
			mode := "generateContent"
			if idx := strings.LastIndex(m, ":"); idx >= 0 {
				mode = m[idx+1:]
			}
			pub := "google"
			if strings.Contains(m, "/publishers/anthropic/") {
				pub = "anthropic"
			}
			tail := m
			if idx := strings.LastIndex(m, "/models/"); idx >= 0 {
				tail = m[idx+len("/models/"):]
			}
			mID := strings.SplitN(tail, ":", 2)[0]
			return ModelTarget{
				SourceModel:  model,
				Publisher:    pub,
				ModelID:      mID,
				EndpointMode: mode,
				ResourcePath: m,
			}, nil
		}
		return ModelTarget{
			SourceModel:  model,
			Publisher:    "google",
			ModelID:      m,
			EndpointMode: "generateContent",
			ResourcePath: fmt.Sprintf("projects/%s/locations/%s/publishers/google/models/%s:generateContent", projectID, region, m),
		}, nil
	}

	if claudeRe.MatchString(model) {
		if forceGeminiTranslation {
			return ModelTarget{
				SourceModel:  model,
				Publisher:    "google",
				ModelID:      "gemini-2.5-pro",
				EndpointMode: "generateContent",
				ResourcePath: fmt.Sprintf("projects/%s/locations/%s/publishers/google/models/gemini-2.5-pro:generateContent", projectID, region),
			}, nil
		}
		bare := claudePrefixRe.ReplaceAllString(model, "")
		return ModelTarget{
			SourceModel:  model,
			Publisher:    "anthropic",
			ModelID:      bare,
			EndpointMode: "rawPredict",
			ResourcePath: fmt.Sprintf("projects/%s/locations/%s/publishers/anthropic/models/%s:rawPredict", projectID, region, bare),
		}, nil
	}

	if embedRe.MatchString(model) {
		return ModelTarget{
			SourceModel:  model,
			Publisher:    "google",
			ModelID:      "gemini-embedding-001",
			EndpointMode: "predict",
			ResourcePath: fmt.Sprintf("projects/%s/locations/%s/publishers/google/models/gemini-embedding-001:predict", projectID, region),
		}, nil
	}

	targetModel := "gemini-2.5-pro"
	if flashRe.MatchString(model) {
		targetModel = "gemini-2.5-flash"
	}
	return ModelTarget{
		SourceModel:  model,
		Publisher:    "google",
		ModelID:      targetModel,
		EndpointMode: "generateContent",
		ResourcePath: fmt.Sprintf("projects/%s/locations/%s/publishers/google/models/%s:generateContent", projectID, region, targetModel),
	}, nil
}

// NormalizeToolSchema strips unsupported draft keywords and converts nullable type unions.
func NormalizeToolSchema(schema any) any {
	switch v := schema.(type) {
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = NormalizeToolSchema(item)
		}
		return out
	case []map[string]any:
		out := make([]map[string]any, len(v))
		for i, item := range v {
			if norm, ok := NormalizeToolSchema(item).(map[string]any); ok {
				out[i] = norm
			}
		}
		return out
	case map[string]string:
		out := make(map[string]any, len(v))
		for k, val := range v {
			if strippedKeys[k] {
				continue
			}
			out[k] = val
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, val := range v {
			if strippedKeys[k] {
				continue
			}
			if k == "type" {
				if arr, ok := val.([]any); ok {
					hasNull := false
					firstNonNull := ""
					for _, elem := range arr {
						s := fmt.Sprint(elem)
						if s == "null" {
							hasNull = true
						} else if firstNonNull == "" {
							firstNonNull = s
						}
					}
					if hasNull {
						out["nullable"] = true
					}
					if firstNonNull != "" {
						out["type"] = firstNonNull
					}
					continue
				}
				if strs, ok := val.([]string); ok {
					hasNull := false
					firstNonNull := ""
					for _, s := range strs {
						if s == "null" {
							hasNull = true
						} else if firstNonNull == "" {
							firstNonNull = s
						}
					}
					if hasNull {
						out["nullable"] = true
					}
					if firstNonNull != "" {
						out["type"] = firstNonNull
					}
					continue
				}
			}
			out[k] = NormalizeToolSchema(val)
		}
		return out
	default:
		return schema
	}
}

// DeterministicToolUseID produces call_<12-hex-sha256> when existingID is empty.
func DeterministicToolUseID(turn, index int, fnName, existingID string) string {
	if trimmed := strings.TrimSpace(existingID); trimmed != "" {
		return trimmed
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d:%d:%s", turn, index, fnName)))
	return "call_" + hex.EncodeToString(sum[:])[:12]
}

// ResolveEmbeddingDimensions resolves default or explicit outputDimensionality.
func ResolveEmbeddingDimensions(modelOrDeployment string, dimensions int) (int, error) {
	if dimensions > 0 {
		if dimensions > 4096 {
			return 0, &BridgeError{
				Code:        "ValidationException",
				Message:     "dimensions must be between 1 and 4096",
				StatusCode:  400,
				ErrorOrigin: "bridge-validation",
				Sentinel:    ErrValidation,
			}
		}
		return dimensions, nil
	}
	if dimensions < 0 {
		return 0, &BridgeError{
			Code:        "ValidationException",
			Message:     "dimensions must be positive",
			StatusCode:  400,
			ErrorOrigin: "bridge-validation",
			Sentinel:    ErrValidation,
		}
	}
	unescaped, err := url.PathUnescape(modelOrDeployment)
	if err != nil {
		unescaped = modelOrDeployment
	}
	lower := strings.ToLower(strings.TrimSpace(unescaped))
	switch {
	case strings.Contains(lower, "text-embedding-3-large"):
		return 3072, nil
	case strings.Contains(lower, "text-embedding-3-small"), strings.Contains(lower, "text-embedding-ada-002"):
		return 1536, nil
	default:
		return 768, nil
	}
}

// RewriteAnthropicVersion rewrites anthropic_version to vertex-2023-10-16 for Model Garden rawPredict.
func RewriteAnthropicVersion(payload map[string]any) map[string]any {
	cloned := make(map[string]any, len(payload))
	for k, v := range payload {
		cloned[k] = v
	}
	if _, hasVer := cloned["anthropic_version"]; hasVer || cloned["messages"] != nil {
		cloned["anthropic_version"] = "vertex-2023-10-16"
	}
	return cloned
}
