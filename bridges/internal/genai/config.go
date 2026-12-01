package genai

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

const (
	EnvVertexEndpoint               = "VERTEX_ENDPOINT"
	EnvVertexFallbackLocations      = "VERTEX_FALLBACK_LOCATIONS"
	EnvVertexForceGeminiTranslation = "VERTEX_FORCE_GEMINI_TRANSLATION"
	EnvModelArmorEndpoint           = "MODEL_ARMOR_ENDPOINT"
	EnvModelArmorTemplate           = "MODEL_ARMOR_TEMPLATE"
	EnvModelArmorScanOutput         = "MODEL_ARMOR_SCAN_OUTPUT"
	EnvModelRoutingMap              = "MODEL_ROUTING_MAP"
)

// RouteMode determines which Vertex AI endpoint & wire dialect a model routes to.
type RouteMode string

const (
	RouteGeminiGenerate      RouteMode = "gemini_generate"
	RouteAnthropicRawPredict RouteMode = "anthropic_raw_predict"
	RouteVertexEmbed         RouteMode = "vertex_embed"
)

// RouteTarget is the resolved Vertex AI resource path and invocation mode.
type RouteTarget struct {
	SourceModel string
	ModelPath   string // e.g. projects/{p}/locations/{l}/publishers/google/models/gemini-2.5-pro
	ModelName   string
	Publisher   string
	Mode        RouteMode
}

// Config holds runtime configuration for the genai-bedrock-aoai bridge.
type Config struct {
	ProjectID              string
	Region                 string
	VertexEndpoint         string
	FallbackLocations      []string
	ForceGeminiTranslation bool
	TargetingMockGCP       bool
	ModelArmorEndpoint     string
	ModelArmorTemplate     string
	ModelArmorEnabled      bool
	ModelArmorScanOutput   bool
	ModelRoutingMap        map[string]string
	SchemaMode             codec.SchemaMode
	JWKSVerifier           *auth.JWKSVerifier
}

// LoadConfig builds Config from bridgecore.Config and process environment variables.
func LoadConfig(base bridgecore.Config) (Config, error) {
	return LoadConfigFromLookup(base, os.LookupEnv)
}

// LoadConfigFromLookup builds Config using lookup (testable without mutating env).
func LoadConfigFromLookup(base bridgecore.Config, lookup func(string) (string, bool)) (Config, error) {
	if lookup == nil {
		lookup = func(string) (string, bool) { return "", false }
	}

	projectID := strings.TrimSpace(base.GCPProjectID)
	if projectID == "" {
		projectID = "demo-project"
	}
	region := strings.TrimSpace(base.GCPRegion)
	if region == "" {
		region = "us-central1"
	}

	mockEndpoint, hasMockGCP := base.Emulators.HTTPEndpoint(gcpclient.ServiceMockGCP)

	vertexEndpoint := ""
	if raw, ok := lookup(EnvVertexEndpoint); ok {
		vertexEndpoint = strings.TrimSpace(raw)
	}
	if vertexEndpoint == "" && hasMockGCP {
		vertexEndpoint = mockEndpoint
	}
	if vertexEndpoint == "" {
		vertexEndpoint = fmt.Sprintf("https://%s-aiplatform.googleapis.com", region)
	}
	vertexEndpoint = normalizeHTTPURL(vertexEndpoint)

	targetingMockGCP := hasMockGCP && (vertexEndpoint == normalizeHTTPURL(mockEndpoint))

	var fallbacks []string
	if raw, ok := lookup(EnvVertexFallbackLocations); ok && strings.TrimSpace(raw) != "" {
		seen := map[string]struct{}{region: {}}
		for _, part := range strings.Split(raw, ",") {
			loc := strings.TrimSpace(part)
			if loc == "" {
				continue
			}
			if _, dup := seen[loc]; !dup {
				seen[loc] = struct{}{}
				fallbacks = append(fallbacks, loc)
			}
		}
	}

	forceGemini := targetingMockGCP
	if raw, ok := lookup(EnvVertexForceGeminiTranslation); ok && strings.TrimSpace(raw) != "" {
		v, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			return Config{}, fmt.Errorf("genai: invalid %s=%q: %w", EnvVertexForceGeminiTranslation, raw, err)
		}
		forceGemini = v
	}

	armorEndpoint := ""
	if raw, ok := lookup(EnvModelArmorEndpoint); ok {
		armorEndpoint = strings.TrimSpace(raw)
	}
	if armorEndpoint == "" && hasMockGCP {
		armorEndpoint = mockEndpoint
	}
	armorConfigured := armorEndpoint != ""
	if armorEndpoint == "" {
		armorEndpoint = fmt.Sprintf("https://modelarmor.%s.rep.googleapis.com", region)
	}
	armorEndpoint = normalizeHTTPURL(armorEndpoint)

	rawTemplate := ""
	if raw, ok := lookup(EnvModelArmorTemplate); ok {
		rawTemplate = strings.TrimSpace(raw)
	}
	var templatePath string
	if rawTemplate != "" {
		var err error
		templatePath, err = NormalizeGuardrailTemplate(projectID, region, rawTemplate)
		if err != nil {
			return Config{}, fmt.Errorf("genai: invalid %s: %w", EnvModelArmorTemplate, err)
		}
	} else {
		templatePath = fmt.Sprintf("projects/%s/locations/%s/templates/default", projectID, region)
	}

	armorEnabled := rawTemplate != "" || armorConfigured || hasMockGCP

	scanOutput := false
	if raw, ok := lookup(EnvModelArmorScanOutput); ok && strings.TrimSpace(raw) != "" {
		v, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			return Config{}, fmt.Errorf("genai: invalid %s=%q: %w", EnvModelArmorScanOutput, raw, err)
		}
		scanOutput = v
	}

	routingMap := make(map[string]string)
	if raw, ok := lookup(EnvModelRoutingMap); ok && strings.TrimSpace(raw) != "" {
		if err := json.Unmarshal([]byte(raw), &routingMap); err != nil {
			return Config{}, fmt.Errorf("genai: invalid %s JSON: %w", EnvModelRoutingMap, err)
		}
		for k, v := range routingMap {
			if strings.TrimSpace(k) == "" || strings.TrimSpace(v) == "" {
				return Config{}, fmt.Errorf("genai: %s contains empty key or target value", EnvModelRoutingMap)
			}
		}
	}

	schemaMode := base.SchemaMode
	if schemaMode == "" {
		schemaMode = codec.SchemaModeBilingualNative
	}

	return Config{
		ProjectID:              projectID,
		Region:                 region,
		VertexEndpoint:         vertexEndpoint,
		FallbackLocations:      fallbacks,
		ForceGeminiTranslation: forceGemini,
		TargetingMockGCP:       targetingMockGCP,
		ModelArmorEndpoint:     armorEndpoint,
		ModelArmorTemplate:     templatePath,
		ModelArmorEnabled:      armorEnabled,
		ModelArmorScanOutput:   scanOutput,
		ModelRoutingMap:        routingMap,
		SchemaMode:             schemaMode,
	}, nil
}

func normalizeHTTPURL(raw string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "" {
		return ""
	}
	if !strings.HasPrefix(trimmed, "http://") && !strings.HasPrefix(trimmed, "https://") {
		return "https://" + trimmed
	}
	return trimmed
}

var (
	guardrailIDRegexp   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	guardrailFullPathRe = regexp.MustCompile(`^projects/[A-Za-z0-9._-]+/locations/[A-Za-z0-9._-]+/templates/[A-Za-z0-9._-]+$`)
	claudeModelPrefixRe = regexp.MustCompile(`^(?:us\.|eu\.|apac\.)?anthropic\.claude-(.+)$`)
	embedModelPrefixRe  = regexp.MustCompile(`^(?:amazon\.titan-embed-|cohere\.embed-|text-embedding-|gemini-embedding-)`)
	flashModelPrefixRe  = regexp.MustCompile(`^(?:gpt-4o-mini|gpt-4\.1-mini|amazon\.nova-lite|amazon\.nova-micro|gemini-2\.5-flash|gemini-2\.0-flash)`)
)

// NormalizeGuardrailTemplate validates a short guardrail ID, Bedrock ARN, or
// full Model Armor resource path and returns projects/{p}/locations/{l}/templates/{id}.
func NormalizeGuardrailTemplate(projectID, region, raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fmt.Sprintf("projects/%s/locations/%s/templates/default", projectID, region), nil
	}
	for i := 0; i < len(trimmed); i++ {
		c := trimmed[i]
		if c < 0x20 || c == 0x7f || c == ' ' || c == '\t' || c == '\r' || c == '\n' {
			return "", validationErr("guardrail identifier contains invalid whitespace or control characters")
		}
	}
	if strings.Contains(trimmed, "..") || strings.ContainsAny(trimmed, "?#%\\") {
		return "", validationErr("guardrail identifier contains illegal path characters")
	}

	if strings.HasPrefix(trimmed, "projects/") {
		if !guardrailFullPathRe.MatchString(trimmed) {
			return "", validationErr("malformed Model Armor template resource path")
		}
		return trimmed, nil
	}

	id := trimmed
	if strings.HasPrefix(trimmed, "arn:aws:bedrock:") {
		idx := strings.LastIndex(trimmed, "/")
		if idx < 0 || idx == len(trimmed)-1 {
			return "", validationErr("malformed Bedrock guardrail ARN")
		}
		id = trimmed[idx+1:]
	}
	if !guardrailIDRegexp.MatchString(id) {
		return "", validationErr("invalid guardrail identifier")
	}
	return fmt.Sprintf("projects/%s/locations/%s/templates/%s", projectID, region, id), nil
}

// ResolveRoute maps a URL-encoded or raw Bedrock modelId / Azure deployment
// name to a Vertex AI publisher model resource path and invocation mode.
func (c Config) ResolveRoute(rawModelID string) (RouteTarget, error) {
	decoded := strings.TrimSpace(rawModelID)
	if strings.Contains(decoded, "%") {
		if u, err := url.PathUnescape(decoded); err == nil {
			decoded = strings.TrimSpace(u)
		}
	}
	if decoded == "" {
		return RouteTarget{}, validationErr("model or deployment identifier is required")
	}
	for i := 0; i < len(decoded); i++ {
		if decoded[i] < 0x20 || decoded[i] == 0x7f {
			return RouteTarget{}, validationErr("model identifier contains invalid control characters")
		}
	}

	if target, ok := c.ModelRoutingMap[decoded]; ok {
		return c.parseExplicitRoute(decoded, target), nil
	}
	if target, ok := c.ModelRoutingMap[rawModelID]; ok {
		return c.parseExplicitRoute(decoded, target), nil
	}

	lower := strings.ToLower(decoded)
	switch {
	case claudeModelPrefixRe.MatchString(lower):
		if c.ForceGeminiTranslation {
			return RouteTarget{
				SourceModel: decoded,
				ModelPath:   fmt.Sprintf("projects/%s/locations/%s/publishers/google/models/gemini-2.5-pro", c.ProjectID, c.Region),
				ModelName:   "gemini-2.5-pro",
				Publisher:   "google",
				Mode:        RouteGeminiGenerate,
			}, nil
		}
		mappedClaude := mapClaudeModelName(decoded)
		return RouteTarget{
			SourceModel: decoded,
			ModelPath:   fmt.Sprintf("projects/%s/locations/%s/publishers/anthropic/models/%s", c.ProjectID, c.Region, mappedClaude),
			ModelName:   mappedClaude,
			Publisher:   "anthropic",
			Mode:        RouteAnthropicRawPredict,
		}, nil

	case embedModelPrefixRe.MatchString(lower):
		return RouteTarget{
			SourceModel: decoded,
			ModelPath:   fmt.Sprintf("projects/%s/locations/%s/publishers/google/models/gemini-embedding-001", c.ProjectID, c.Region),
			ModelName:   "gemini-embedding-001",
			Publisher:   "google",
			Mode:        RouteVertexEmbed,
		}, nil

	case flashModelPrefixRe.MatchString(lower):
		return RouteTarget{
			SourceModel: decoded,
			ModelPath:   fmt.Sprintf("projects/%s/locations/%s/publishers/google/models/gemini-2.5-flash", c.ProjectID, c.Region),
			ModelName:   "gemini-2.5-flash",
			Publisher:   "google",
			Mode:        RouteGeminiGenerate,
		}, nil

	default:
		return RouteTarget{
			SourceModel: decoded,
			ModelPath:   fmt.Sprintf("projects/%s/locations/%s/publishers/google/models/gemini-2.5-pro", c.ProjectID, c.Region),
			ModelName:   "gemini-2.5-pro",
			Publisher:   "google",
			Mode:        RouteGeminiGenerate,
		}, nil
	}
}

func (c Config) parseExplicitRoute(sourceModel, rawTarget string) RouteTarget {
	clean := strings.TrimSpace(rawTarget)
	mode := RouteGeminiGenerate
	if idx := strings.LastIndex(clean, ":"); idx > 0 {
		action := clean[idx+1:]
		clean = clean[:idx]
		switch action {
		case "rawPredict", "streamRawPredict":
			if !c.ForceGeminiTranslation {
				mode = RouteAnthropicRawPredict
			}
		case "predict":
			mode = RouteVertexEmbed
		}
	} else if strings.Contains(clean, "/publishers/anthropic/") && !c.ForceGeminiTranslation {
		mode = RouteAnthropicRawPredict
	} else if strings.Contains(strings.ToLower(clean), "embedding") {
		mode = RouteVertexEmbed
	}

	if !strings.HasPrefix(clean, "projects/") {
		pub := "google"
		if strings.HasPrefix(strings.ToLower(clean), "claude-") {
			pub = "anthropic"
			if !c.ForceGeminiTranslation {
				mode = RouteAnthropicRawPredict
			}
		}
		clean = fmt.Sprintf("projects/%s/locations/%s/publishers/%s/models/%s", c.ProjectID, c.Region, pub, strings.TrimPrefix(clean, "/"))
	}

	if c.ForceGeminiTranslation && mode == RouteAnthropicRawPredict {
		mode = RouteGeminiGenerate
		clean = fmt.Sprintf("projects/%s/locations/%s/publishers/google/models/gemini-2.5-pro", c.ProjectID, c.Region)
	}

	modelName := clean
	if idx := strings.LastIndex(clean, "/"); idx >= 0 && idx+1 < len(clean) {
		modelName = clean[idx+1:]
	}
	publisher := "google"
	if strings.Contains(clean, "/publishers/anthropic/") {
		publisher = "anthropic"
	}
	return RouteTarget{
		SourceModel: sourceModel,
		ModelPath:   clean,
		ModelName:   modelName,
		Publisher:   publisher,
		Mode:        mode,
	}
}

func mapClaudeModelName(modelID string) string {
	lower := strings.ToLower(modelID)
	for _, prefix := range []string{"us.", "eu.", "apac."} {
		if strings.HasPrefix(lower, prefix) {
			modelID = modelID[len(prefix):]
			break
		}
	}
	modelID = strings.TrimPrefix(modelID, "anthropic.")
	if idx := strings.Index(modelID, ":"); idx > 0 {
		modelID = modelID[:idx]
	}
	modelID = strings.TrimSuffix(modelID, "-v1")
	modelID = strings.TrimSuffix(modelID, "-v2")
	// Map Bedrock date-stamped IDs to Vertex Model Garden @date format when present.
	if m := regexp.MustCompile(`^(claude-.+)-(\d{8})$`).FindStringSubmatch(modelID); len(m) == 3 {
		return m[1] + "@" + m[2]
	}
	return modelID
}

// DefaultEmbeddingDimensions returns the canonical embedding vector width for
// a source model or Azure OpenAI deployment name when dimensions is omitted.
func DefaultEmbeddingDimensions(deploymentOrModel string) int {
	lower := strings.ToLower(strings.TrimSpace(deploymentOrModel))
	switch {
	case strings.Contains(lower, "text-embedding-3-large"):
		return 3072
	case strings.Contains(lower, "text-embedding-3-small"), strings.Contains(lower, "text-embedding-ada-002"), strings.Contains(lower, "ada-002"):
		return 1536
	default:
		return 768
	}
}

func validationErr(msg string) *errmap.DomainError {
	return &errmap.DomainError{
		Kind:       errmap.KindInvalidArgument,
		Code:       "ValidationException",
		HTTPStatus: http.StatusBadRequest,
		Message:    msg,
		ExtraHeaders: map[string]string{
			"X-Bridge-Error-Origin": "bridge-validation",
		},
	}
}

type hmacKeyEnvEntry struct {
	KeyID                string `json:"keyId"`
	Secret               string `json:"secret"`
	TargetServiceAccount string `json:"targetServiceAccount,omitempty"`
	PrincipalLabel       string `json:"principalLabel,omitempty"`
	Cloud                string `json:"cloud,omitempty"`
}

func inferHMACCloud(keyID, cloud string) auth.Cloud {
	switch strings.ToLower(strings.TrimSpace(cloud)) {
	case "aws":
		return auth.CloudAWS
	case "azure":
		return auth.CloudAzure
	}
	if strings.HasPrefix(keyID, "AKIA") || strings.HasPrefix(keyID, "ASIA") {
		return auth.CloudAWS
	}
	return auth.CloudAzure
}

// SecretProviderFromEnv loads AWS SigV4 (AKIA/ASIA) and Azure OpenAI (api-key)
// HMAC verification secrets from process environment variables.
func SecretProviderFromEnv() (auth.SecretVerifierProvider, error) {
	return SecretProviderFromLookup(os.LookupEnv)
}

// SecretProviderFromLookup loads HMAC verification secrets using lookup.
func SecretProviderFromLookup(lookup func(string) (string, bool)) (auth.SecretVerifierProvider, error) {
	if lookup == nil {
		lookup = func(string) (string, bool) { return "", false }
	}
	var records []*auth.HMACKeyRecord

	if rawVal, ok := lookup("BRIDGE_HMAC_KEYS_JSON"); ok {
		if raw := strings.TrimSpace(rawVal); raw != "" {
			var list []hmacKeyEnvEntry
			var byID map[string]hmacKeyEnvEntry
			var strMap map[string]string
			switch {
			case json.Unmarshal([]byte(raw), &list) == nil:
				for _, item := range list {
					kid := strings.TrimSpace(item.KeyID)
					if kid != "" && item.Secret != "" {
						records = append(records, &auth.HMACKeyRecord{
							KeyID:                kid,
							Secret:               []byte(item.Secret),
							TargetServiceAccount: item.TargetServiceAccount,
							PrincipalLabel:       item.PrincipalLabel,
							Cloud:                inferHMACCloud(kid, item.Cloud),
						})
					}
				}
			case json.Unmarshal([]byte(raw), &byID) == nil:
				for k, item := range byID {
					kid := strings.TrimSpace(item.KeyID)
					if kid == "" {
						kid = strings.TrimSpace(k)
					}
					if kid != "" && item.Secret != "" {
						records = append(records, &auth.HMACKeyRecord{
							KeyID:                kid,
							Secret:               []byte(item.Secret),
							TargetServiceAccount: item.TargetServiceAccount,
							PrincipalLabel:       item.PrincipalLabel,
							Cloud:                inferHMACCloud(kid, item.Cloud),
						})
					}
				}
			default:
				if err := json.Unmarshal([]byte(raw), &strMap); err != nil {
					return nil, fmt.Errorf("genai: invalid BRIDGE_HMAC_KEYS_JSON: %w", err)
				}
				for k, sec := range strMap {
					kid := strings.TrimSpace(k)
					if kid != "" && sec != "" {
						records = append(records, &auth.HMACKeyRecord{
							KeyID:  kid,
							Secret: []byte(sec),
							Cloud:  inferHMACCloud(kid, ""),
						})
					}
				}
			}
		}
	}

	if rawKey, ok := lookup("AZURE_OPENAI_API_KEY"); ok {
		if key := strings.TrimSpace(rawKey); key != "" && key != "unused-workload-identity-placeholder" {
			records = append(records, &auth.HMACKeyRecord{
				KeyID:  "api-key",
				Secret: []byte(key),
				Cloud:  auth.CloudAzure,
			})
		}
	}

	if rawAKID, ok1 := lookup("AWS_ACCESS_KEY_ID"); ok1 {
		if rawSec, ok2 := lookup("AWS_SECRET_ACCESS_KEY"); ok2 {
			akid := strings.TrimSpace(rawAKID)
			secret := strings.TrimSpace(rawSec)
			if akid != "" && secret != "" {
				records = append(records, &auth.HMACKeyRecord{
					KeyID:  akid,
					Secret: []byte(secret),
					Cloud:  auth.CloudAWS,
				})
			}
		}
	}

	if len(records) == 0 {
		return nil, nil
	}
	static := auth.NewStaticSecretProvider(records...)
	cached, err := auth.NewCachedSecretProvider(static, 60*time.Second, nil)
	if err != nil {
		_ = static.Close()
		return nil, err
	}
	return cached, nil
}
