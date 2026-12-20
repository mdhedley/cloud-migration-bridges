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
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

const (
	EnvVertexEndpoint          = "VERTEX_ENDPOINT"
	EnvVertexFallbackLocations = "VERTEX_FALLBACK_LOCATIONS"
	EnvModelArmorEndpoint      = "MODEL_ARMOR_ENDPOINT"
	EnvModelArmorTemplate      = "MODEL_ARMOR_TEMPLATE"
	EnvModelArmorScanOutput    = "MODEL_ARMOR_SCAN_OUTPUT"
	EnvModelRoutingMap         = "MODEL_ROUTING_MAP"
	EnvEnableOpenAIUpgradeMap  = "ENABLE_OPENAI_UPGRADE_MAP"

	// HeaderBridgeResolvedModel is emitted on HTTP responses whenever the bridge
	// maps or translates a caller's source model identifier into a resolved target
	// Vertex AI model (via MODEL_ROUTING_MAP, Tier-2 catalog translation, or the
	// explicit ENABLE_OPENAI_UPGRADE_MAP opt-in).
	HeaderBridgeResolvedModel = "X-Bridge-Resolved-Model"

	// SemanticGuardUnsupportedModel is the canonical semantic guard ID emitted
	// when strict Model Garden routing rejects an unmapped/unsupported model.
	SemanticGuardUnsupportedModel = "genai.unsupported_model"
)

// RouteMode determines which Vertex AI endpoint & wire dialect a model routes to.
type RouteMode string

const (
	RouteGeminiGenerate      RouteMode = "gemini_generate"
	RouteAnthropicRawPredict RouteMode = "anthropic_raw_predict"
	RouteOpenAIResponses     RouteMode = "openai_responses"
	RouteOpenAIMaaS          RouteMode = "openai_maas"
	RouteVertexEmbed         RouteMode = "vertex_embed"
)

// RouteTarget is the resolved Vertex AI resource path, location, and invocation mode.
type RouteTarget struct {
	SourceModel  string
	ModelPath    string // e.g. projects/{p}/locations/global/publishers/google/models/gemini-4-hydrogen
	ModelName    string
	Location     string // e.g. "global", "us-central1", "europe-west4", "asia-southeast1", or explicit {loc}
	GeoResidency string // optional geographic residency boundary ("us", "eu", "apac") enforced during failover
	Publisher    string
	Mode         RouteMode
	Mapped       bool // true when the requested model was mapped/translated to a resolved target model
}

// Config holds runtime configuration for the genai-bedrock-aoai bridge.
type Config struct {
	ProjectID              string
	Region                 string
	VertexEndpoint         string
	FallbackLocations      []string
	TargetingMockGCP       bool
	ModelArmorEndpoint     string
	ModelArmorTemplate     string
	ModelArmorEnabled      bool
	ModelArmorScanOutput   bool
	ModelRoutingMap        map[string]string
	EnableOpenAIUpgradeMap bool
	SchemaMode             codec.SchemaMode
	JWKSVerifier           *auth.JWKSVerifier
	Metrics                *telemetry.Metrics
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
		if region == "global" {
			vertexEndpoint = "https://aiplatform.googleapis.com"
		} else {
			vertexEndpoint = fmt.Sprintf("https://%s-aiplatform.googleapis.com", region)
		}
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

	enableOpenAIUpgradeMap := false
	if raw, ok := lookup(EnvEnableOpenAIUpgradeMap); ok && strings.TrimSpace(raw) != "" {
		v, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			return Config{}, fmt.Errorf("genai: invalid %s=%q: %w", EnvEnableOpenAIUpgradeMap, raw, err)
		}
		enableOpenAIUpgradeMap = v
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
		TargetingMockGCP:       targetingMockGCP,
		ModelArmorEndpoint:     armorEndpoint,
		ModelArmorTemplate:     templatePath,
		ModelArmorEnabled:      armorEnabled,
		ModelArmorScanOutput:   scanOutput,
		ModelRoutingMap:        routingMap,
		EnableOpenAIUpgradeMap: enableOpenAIUpgradeMap,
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
	directModelTokenRe  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._@-]{0,127}$`)
	openaiMaaSIDRe      = regexp.MustCompile(`^openai/gpt-oss-[A-Za-z0-9._-]{1,120}$`)
	publisherModelRe    = regexp.MustCompile(`^publishers/([A-Za-z0-9._-]+)/models/([A-Za-z0-9._@-]+)$`)
	fullResourceModelRe = regexp.MustCompile(`^projects/([A-Za-z0-9._-]+)/locations/([A-Za-z0-9._-]+)/publishers/([A-Za-z0-9._-]+)/models/([A-Za-z0-9._@-]+)$`)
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

func (c Config) effectiveProject() string {
	if p := strings.TrimSpace(c.ProjectID); p != "" {
		return p
	}
	return "demo-project"
}

func (c Config) effectiveRegion() string {
	if r := strings.TrimSpace(c.Region); r != "" {
		return r
	}
	return "us-central1"
}

// ResolveRoute resolves a URL-encoded or raw Bedrock modelId / Azure OpenAI
// deployment name in four strict, deterministic tiers (F48 §2):
//  1. Explicit operator MODEL_ROUTING_MAP
//  2. Published 1:1 same-family translation table (model_catalog.go)
//  3. Direct exact GCP model pass-through (Gemini 4 / gemini-*, gemini-embedding-*,
//     direct claude-*, direct gpt-6*, openai/gpt-oss-*, publishers/..., projects/...)
//  4. Fail closed with OriginBridgeSemanticStrict (zero forced migration)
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

	// Tier 1: Explicit operator MODEL_ROUTING_MAP (decoded key, then raw key).
	if target, ok := c.ModelRoutingMap[decoded]; ok {
		return c.parseExplicitRoute(decoded, target)
	}
	if target, ok := c.ModelRoutingMap[rawModelID]; ok {
		return c.parseExplicitRoute(decoded, target)
	}

	// Tier 2: Published 1:1 matching-weights translation table.
	if route, ok := ResolvePublishedCatalogRoute(c.effectiveProject(), decoded); ok {
		return route, nil
	}

	// Tier 2 (Opt-In): Explicit prior-gen OpenAI -> GPT-6 upgrade map when
	// ENABLE_OPENAI_UPGRADE_MAP=true (disabled by default to preserve strict
	// matching-weights guarantees).
	if c.EnableOpenAIUpgradeMap {
		if route, ok := ResolveOpenAIUpgradeRoute(c.effectiveProject(), decoded); ok {
			return route, nil
		}
	}

	// Tier 3: Direct exact GCP model name pass-through.
	if route, ok := c.resolveDirectGCPModel(decoded, decoded, ""); ok {
		return route, nil
	}

	// Tier 4: Fail closed — never silently swap across model families or generations.
	return RouteTarget{}, unsupportedModelErr(decoded)
}

func (c Config) parseExplicitRoute(sourceModel, rawTarget string) (RouteTarget, error) {
	clean := strings.TrimSpace(rawTarget)
	actionOverride := ""
	if idx := strings.LastIndex(clean, ":"); idx > 0 {
		candidateAction := clean[idx+1:]
		switch candidateAction {
		case "rawPredict", "streamRawPredict", "predict", "generateContent", "streamGenerateContent":
			actionOverride = candidateAction
			clean = clean[:idx]
		}
	}

	if route, ok := c.resolveDirectGCPModel(sourceModel, clean, actionOverride); ok {
		route.Mapped = true
		return route, nil
	}

	// Also allow operators to map an alias to any Tier-2 published canonical ID or
	// explicit bare Vertex model ID (e.g. text-embedding-005).
	if route, ok := ResolvePublishedCatalogRoute(c.effectiveProject(), clean); ok {
		route.SourceModel = sourceModel
		route.Mapped = true
		return applyActionOverride(route, actionOverride), nil
	}

	if directModelTokenRe.MatchString(clean) && !strings.Contains(clean, "..") {
		proj := c.effectiveProject()
		lower := strings.ToLower(clean)
		mode := RouteGeminiGenerate
		loc := "global"
		if strings.Contains(lower, "embedding") {
			mode = RouteVertexEmbed
			loc = c.effectiveRegion()
		}
		route := RouteTarget{
			SourceModel: sourceModel,
			ModelPath:   fmt.Sprintf("projects/%s/locations/%s/publishers/google/models/%s", proj, loc, clean),
			ModelName:   clean,
			Location:    loc,
			Publisher:   "google",
			Mode:        mode,
			Mapped:      true,
		}
		return applyActionOverride(route, actionOverride), nil
	}

	return RouteTarget{}, validationErr(fmt.Sprintf("invalid MODEL_ROUTING_MAP target %q for model %q", rawTarget, sourceModel))
}

func (c Config) resolveDirectGCPModel(sourceModel, candidate, actionOverride string) (RouteTarget, bool) {
	clean := strings.TrimSpace(candidate)
	if clean == "" || strings.Contains(clean, "..") || strings.ContainsAny(clean, "?#%\\") {
		return RouteTarget{}, false
	}

	proj := c.effectiveProject()
	lower := strings.ToLower(clean)

	// 1. Full Vertex AI resource path: projects/{p}/locations/{loc}/publishers/{pub}/models/{id}
	if m := fullResourceModelRe.FindStringSubmatch(clean); len(m) == 5 {
		return c.routeFromPublisherResource(sourceModel, m[1], m[2], m[3], m[4], actionOverride), true
	}

	// 2. Publisher-relative path: publishers/{pub}/models/{id}
	if m := publisherModelRe.FindStringSubmatch(clean); len(m) == 3 {
		pub, id := m[1], m[2]
		loc := defaultLocationForPublisherModel(pub, id, c.effectiveRegion())
		return c.routeFromPublisherResource(sourceModel, proj, loc, pub, id, actionOverride), true
	}

	// 3. Direct OpenAI open-weight MaaS ID: openai/gpt-oss-*
	if openaiMaaSIDRe.MatchString(lower) {
		route := RouteTarget{
			SourceModel: sourceModel,
			ModelPath:   fmt.Sprintf("projects/%s/locations/global/endpoints/openapi/chat/completions", proj),
			ModelName:   clean,
			Location:    "global",
			Publisher:   "openai",
			Mode:        RouteOpenAIMaaS,
		}
		return applyActionOverride(route, actionOverride), true
	}

	// Single-segment direct Vertex AI model IDs.
	if !directModelTokenRe.MatchString(clean) {
		return RouteTarget{}, false
	}

	// 4. Direct Vertex Embeddings: gemini-embedding-2 (global) and gemini-embedding-* (cfg.Region)
	if strings.HasPrefix(lower, "gemini-embedding-") && len(clean) > len("gemini-embedding-") {
		loc := c.effectiveRegion()
		if lower == "gemini-embedding-2" {
			loc = "global"
		}
		route := RouteTarget{
			SourceModel: sourceModel,
			ModelPath:   fmt.Sprintf("projects/%s/locations/%s/publishers/google/models/%s", proj, loc, clean),
			ModelName:   clean,
			Location:    loc,
			Publisher:   "google",
			Mode:        RouteVertexEmbed,
		}
		return applyActionOverride(route, actionOverride), true
	}

	// 5. Direct Gemini (Gemini 4 default tier & version-agnostic gemini-*) on global
	if strings.HasPrefix(lower, "gemini-") && len(clean) > len("gemini-") {
		route := RouteTarget{
			SourceModel: sourceModel,
			ModelPath:   fmt.Sprintf("projects/%s/locations/global/publishers/google/models/%s", proj, clean),
			ModelName:   clean,
			Location:    "global",
			Publisher:   "google",
			Mode:        RouteGeminiGenerate,
		}
		return applyActionOverride(route, actionOverride), true
	}

	// 6. Direct Anthropic Claude (4.x & 5.x) on global
	if strings.HasPrefix(lower, "claude-") && len(clean) > len("claude-") {
		route := RouteTarget{
			SourceModel: sourceModel,
			ModelPath:   fmt.Sprintf("projects/%s/locations/global/publishers/anthropic/models/%s", proj, clean),
			ModelName:   clean,
			Location:    "global",
			Publisher:   "anthropic",
			Mode:        RouteAnthropicRawPredict,
		}
		return applyActionOverride(route, actionOverride), true
	}

	// 7. Direct OpenAI GPT-6* on global
	if strings.HasPrefix(lower, "gpt-6") && len(clean) > len("gpt-6") {
		route := RouteTarget{
			SourceModel: sourceModel,
			ModelPath:   fmt.Sprintf("projects/%s/locations/global/publishers/openai/v1/responses", proj),
			ModelName:   clean,
			Location:    "global",
			Publisher:   "openai",
			Mode:        RouteOpenAIResponses,
		}
		return applyActionOverride(route, actionOverride), true
	}

	return RouteTarget{}, false
}

func defaultLocationForPublisherModel(pub, id, region string) string {
	lowerPub := strings.ToLower(pub)
	lowerID := strings.ToLower(id)
	if lowerPub == "google" && strings.Contains(lowerID, "embedding") && lowerID != "gemini-embedding-2" {
		return region
	}
	return "global"
}

func (c Config) routeFromPublisherResource(sourceModel, proj, loc, pub, id, actionOverride string) RouteTarget {
	lowerPub := strings.ToLower(pub)
	lowerID := strings.ToLower(id)
	modelPath := fmt.Sprintf("projects/%s/locations/%s/publishers/%s/models/%s", proj, loc, pub, id)
	modelName := id
	mode := RouteGeminiGenerate

	switch {
	case lowerPub == "anthropic":
		mode = RouteAnthropicRawPredict
	case lowerPub == "openai" && strings.HasSuffix(lowerID, "-maas"):
		mode = RouteOpenAIMaaS
		modelName = pub + "/" + id
	case lowerPub == "openai":
		mode = RouteOpenAIResponses
	case strings.HasPrefix(lowerID, "gemini-embedding-") || (lowerPub == "google" && strings.Contains(lowerID, "embedding")):
		mode = RouteVertexEmbed
	case strings.HasSuffix(lowerID, "-maas"):
		mode = RouteOpenAIMaaS
		modelName = pub + "/" + id
	default:
		mode = RouteGeminiGenerate
	}

	route := RouteTarget{
		SourceModel: sourceModel,
		ModelPath:   modelPath,
		ModelName:   modelName,
		Location:    loc,
		Publisher:   pub,
		Mode:        mode,
	}
	return applyActionOverride(route, actionOverride)
}

func applyActionOverride(route RouteTarget, action string) RouteTarget {
	switch action {
	case "rawPredict", "streamRawPredict":
		route.Mode = RouteAnthropicRawPredict
	case "predict":
		route.Mode = RouteVertexEmbed
	case "generateContent", "streamGenerateContent":
		route.Mode = RouteGeminiGenerate
	}
	return route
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
		Origin:     errmap.OriginBridgeValidation,
		Code:       "ValidationException",
		HTTPStatus: http.StatusBadRequest,
		Message:    msg,
		ExtraHeaders: map[string]string{
			errmap.HeaderBridgeErrorOrigin: string(errmap.OriginBridgeValidation),
		},
	}
}

func unsupportedModelErr(modelID string) *errmap.DomainError {
	msg := fmt.Sprintf(
		"model %q is unsupported under strict Model Garden routing (zero-forced-migration): no published 1:1 matching-weights Vertex AI Model Garden mapping or direct GCP model ID matched. Opt in explicitly via MODEL_ROUTING_MAP or see docs/specs/tier-2/01-genai-bedrock-aoai.md",
		modelID,
	)
	if IsOpenAIUpgradeModel(modelID) {
		msg = fmt.Sprintf(
			"model %q is a prior-generation OpenAI model without matching weights on Vertex AI Model Garden and fails closed by default (zero-forced-migration). Opt in explicitly via MODEL_ROUTING_MAP or set %s=true to enable the published OpenAI upgrade map; see docs/specs/tier-2/01-genai-bedrock-aoai.md",
			modelID, EnvEnableOpenAIUpgradeMap,
		)
	}
	return &errmap.DomainError{
		Kind:       errmap.KindInvalidArgument,
		Origin:     errmap.OriginBridgeSemanticStrict,
		Code:       "ValidationException",
		HTTPStatus: http.StatusBadRequest,
		Message:    msg,
		ExtraHeaders: map[string]string{
			errmap.HeaderBridgeErrorOrigin: string(errmap.OriginBridgeSemanticStrict),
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
