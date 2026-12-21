package genai

import (
	"fmt"
	"regexp"
	"strings"
)

// CatalogEntry describes a single authoritative Tier-2 published 1:1
// same-family model translation owned by model_catalog.go and mirrored
// verbatim into docs/specs/tier-2/01-genai-bedrock-aoai.md (§3.1).
type CatalogEntry struct {
	Pattern   string
	GCPModel  string
	Publisher string
	Location  string
	Mode      RouteMode
}

var (
	bedrockCrossRegionPrefixes = []struct {
		prefix       string
		geoResidency string
		location     string
	}{
		{prefix: "us.", geoResidency: "us", location: "us-central1"},
		{prefix: "eu.", geoResidency: "eu", location: "europe-west4"},
		{prefix: "apac.", geoResidency: "apac", location: "asia-southeast1"},
		{prefix: "global.", geoResidency: "", location: "global"},
	}
	claudeDateStampedRe = regexp.MustCompile(`^(claude-[a-z0-9][a-z0-9.-]*)-(\d{8})$`)
)

// publishedCatalogEntries is the single source of truth for default Tier-2
// published 1:1 matching-weights translations across Anthropic Claude (4.x &
// 5.x), OpenAI GPT-6 (verbatim), and AWS Bedrock OpenAI open-weight MaaS.
var publishedCatalogEntries = []CatalogEntry{
	// §3.1a AWS Bedrock Anthropic Claude (4.x & 5.x) -> Vertex AI Anthropic Model Garden (global)
	{Pattern: "anthropic.claude-opus-5-5", GCPModel: "claude-opus-5-5", Publisher: "anthropic", Location: "global", Mode: RouteAnthropicRawPredict},
	{Pattern: "anthropic.claude-sonnet-5-5", GCPModel: "claude-sonnet-5-5", Publisher: "anthropic", Location: "global", Mode: RouteAnthropicRawPredict},
	{Pattern: "anthropic.claude-haiku-5-5", GCPModel: "claude-haiku-5-5", Publisher: "anthropic", Location: "global", Mode: RouteAnthropicRawPredict},
	{Pattern: "anthropic.claude-opus-5", GCPModel: "claude-opus-5", Publisher: "anthropic", Location: "global", Mode: RouteAnthropicRawPredict},
	{Pattern: "anthropic.claude-sonnet-5", GCPModel: "claude-sonnet-5", Publisher: "anthropic", Location: "global", Mode: RouteAnthropicRawPredict},
	{Pattern: "anthropic.claude-fable-5", GCPModel: "claude-fable-5", Publisher: "anthropic", Location: "global", Mode: RouteAnthropicRawPredict},
	{Pattern: "anthropic.claude-fable-5-1", GCPModel: "claude-fable-5-1", Publisher: "anthropic", Location: "global", Mode: RouteAnthropicRawPredict},
	{Pattern: "anthropic.claude-fable-5-2", GCPModel: "claude-fable-5-2", Publisher: "anthropic", Location: "global", Mode: RouteAnthropicRawPredict},
	{Pattern: "anthropic.claude-opus-4-8", GCPModel: "claude-opus-4-8", Publisher: "anthropic", Location: "global", Mode: RouteAnthropicRawPredict},
	{Pattern: "anthropic.claude-opus-4-7", GCPModel: "claude-opus-4-7", Publisher: "anthropic", Location: "global", Mode: RouteAnthropicRawPredict},
	{Pattern: "anthropic.claude-opus-4-6", GCPModel: "claude-opus-4-6", Publisher: "anthropic", Location: "global", Mode: RouteAnthropicRawPredict},
	{Pattern: "anthropic.claude-sonnet-4-6", GCPModel: "claude-sonnet-4-6", Publisher: "anthropic", Location: "global", Mode: RouteAnthropicRawPredict},
	{Pattern: "anthropic.claude-opus-4-5-20251101", GCPModel: "claude-opus-4-5@20251101", Publisher: "anthropic", Location: "global", Mode: RouteAnthropicRawPredict},
	{Pattern: "anthropic.claude-sonnet-4-5-20250929", GCPModel: "claude-sonnet-4-5@20250929", Publisher: "anthropic", Location: "global", Mode: RouteAnthropicRawPredict},
	{Pattern: "anthropic.claude-haiku-4-5-20251001", GCPModel: "claude-haiku-4-5@20251001", Publisher: "anthropic", Location: "global", Mode: RouteAnthropicRawPredict},
	{Pattern: "anthropic.claude-opus-4-1-20250805", GCPModel: "claude-opus-4-1@20250805", Publisher: "anthropic", Location: "global", Mode: RouteAnthropicRawPredict},
	{Pattern: "anthropic.claude-opus-4", GCPModel: "claude-opus-4-6", Publisher: "anthropic", Location: "global", Mode: RouteAnthropicRawPredict},
	{Pattern: "anthropic.claude-opus-4-20250514", GCPModel: "claude-opus-4@20250514", Publisher: "anthropic", Location: "global", Mode: RouteAnthropicRawPredict},
	{Pattern: "anthropic.claude-sonnet-4", GCPModel: "claude-sonnet-4-6", Publisher: "anthropic", Location: "global", Mode: RouteAnthropicRawPredict},
	{Pattern: "anthropic.claude-sonnet-4-20250514", GCPModel: "claude-sonnet-4@20250514", Publisher: "anthropic", Location: "global", Mode: RouteAnthropicRawPredict},

	// §3.1b OpenAI / Azure OpenAI GPT-6 (preserved verbatim on Vertex OpenAI Publisher)
	{Pattern: "gpt-6.2-astra", GCPModel: "gpt-6.2-astra", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
	{Pattern: "gpt-6.2-sol", GCPModel: "gpt-6.2-sol", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
	{Pattern: "gpt-6.1-sol", GCPModel: "gpt-6.1-sol", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
	{Pattern: "gpt-6.1-terra", GCPModel: "gpt-6.1-terra", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
	{Pattern: "gpt-6-astra", GCPModel: "gpt-6-astra", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
	{Pattern: "gpt-6-luna", GCPModel: "gpt-6-luna", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},

	// §3.1b AWS Bedrock OpenAI open-weight MaaS -> Vertex AI OpenAI-compat MaaS
	{Pattern: "openai.gpt-oss-120b", GCPModel: "openai/gpt-oss-120b-maas", Publisher: "openai", Location: "global", Mode: RouteOpenAIMaaS},
	{Pattern: "openai.gpt-oss-20b", GCPModel: "openai/gpt-oss-20b-maas", Publisher: "openai", Location: "global", Mode: RouteOpenAIMaaS},
}

// openAIUpgradeCatalogEntries holds the explicit opt-in prior-generation OpenAI
// to GPT-6 upgrade map. These entries are NEVER active by default (fail closed
// under strict matching-weights routing) and require either explicit operator
// ENABLE_OPENAI_UPGRADE_MAP=true or explicit per-model entries in MODEL_ROUTING_MAP.
var openAIUpgradeCatalogEntries = []CatalogEntry{
	// §3.1b (Opt-In Upgrade Map) OpenAI prior-gen frontier reasoning / Codex -> gpt-6.2-astra
	{Pattern: "o1", GCPModel: "gpt-6.2-astra", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
	{Pattern: "o1-pro", GCPModel: "gpt-6.2-astra", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
	{Pattern: "o3", GCPModel: "gpt-6.2-astra", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
	{Pattern: "o3-pro", GCPModel: "gpt-6.2-astra", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
	{Pattern: "gpt-5-pro", GCPModel: "gpt-6.2-astra", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
	{Pattern: "gpt-5.2-pro", GCPModel: "gpt-6.2-astra", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
	{Pattern: "gpt-5-codex", GCPModel: "gpt-6.2-astra", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},

	// §3.1b (Opt-In Upgrade Map) OpenAI prior-gen flagship & general coding -> gpt-6.1-sol
	{Pattern: "gpt-4o", GCPModel: "gpt-6.1-sol", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
	{Pattern: "gpt-4.1", GCPModel: "gpt-6.1-sol", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
	{Pattern: "gpt-4-turbo", GCPModel: "gpt-6.1-sol", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
	{Pattern: "gpt-5", GCPModel: "gpt-6.1-sol", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
	{Pattern: "gpt-5.1", GCPModel: "gpt-6.1-sol", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
	{Pattern: "gpt-5.2", GCPModel: "gpt-6.1-sol", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
	{Pattern: "o3-mini", GCPModel: "gpt-6.1-sol", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
	{Pattern: "o4-mini", GCPModel: "gpt-6.1-sol", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},

	// §3.1b (Opt-In Upgrade Map) OpenAI fast mini/nano -> gpt-6-luna
	{Pattern: "gpt-4o-mini", GCPModel: "gpt-6-luna", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
	{Pattern: "gpt-4.1-mini", GCPModel: "gpt-6-luna", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
	{Pattern: "gpt-4.1-nano", GCPModel: "gpt-6-luna", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
	{Pattern: "gpt-5-mini", GCPModel: "gpt-6-luna", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
	{Pattern: "gpt-5-nano", GCPModel: "gpt-6-luna", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
	{Pattern: "gpt-35-turbo", GCPModel: "gpt-6-luna", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
	{Pattern: "gpt-3.5-turbo", GCPModel: "gpt-6-luna", Publisher: "openai", Location: "global", Mode: RouteOpenAIResponses},
}

var (
	anthropicCatalogByPattern map[string]CatalogEntry
	openaiCatalogByPattern    map[string]CatalogEntry
	openaiMaaSByPattern       map[string]CatalogEntry
	openAIUpgradeByPattern    map[string]CatalogEntry
)

func init() {
	anthropicCatalogByPattern = make(map[string]CatalogEntry)
	openaiCatalogByPattern = make(map[string]CatalogEntry)
	openaiMaaSByPattern = make(map[string]CatalogEntry)
	openAIUpgradeByPattern = make(map[string]CatalogEntry)
	for _, entry := range publishedCatalogEntries {
		key := strings.ToLower(entry.Pattern)
		switch entry.Mode {
		case RouteAnthropicRawPredict:
			anthropicCatalogByPattern[key] = entry
		case RouteOpenAIResponses:
			openaiCatalogByPattern[key] = entry
		case RouteOpenAIMaaS:
			openaiMaaSByPattern[key] = entry
		}
	}
	for _, entry := range openAIUpgradeCatalogEntries {
		openAIUpgradeByPattern[strings.ToLower(entry.Pattern)] = entry
	}
}

// PublishedCatalogEntries returns a copy of all canonical default Tier-2
// published matching-weights translation rows for documentation drift-sync
// verification and diagnostics.
func PublishedCatalogEntries() []CatalogEntry {
	out := make([]CatalogEntry, len(publishedCatalogEntries))
	copy(out, publishedCatalogEntries)
	return out
}

// OpenAIUpgradeCatalogEntries returns a copy of the opt-in prior-gen OpenAI to
// GPT-6 upgrade catalog rows (active only when ENABLE_OPENAI_UPGRADE_MAP=true).
func OpenAIUpgradeCatalogEntries() []CatalogEntry {
	out := make([]CatalogEntry, len(openAIUpgradeCatalogEntries))
	copy(out, openAIUpgradeCatalogEntries)
	return out
}

// IsOpenAIUpgradeModel reports whether decodedModel is a prior-gen OpenAI model
// covered by the opt-in ENABLE_OPENAI_UPGRADE_MAP table.
func IsOpenAIUpgradeModel(decodedModel string) bool {
	_, ok := openAIUpgradeByPattern[strings.ToLower(strings.TrimSpace(decodedModel))]
	return ok
}

// splitBedrockCrossRegionPrefix extracts optional AWS Bedrock cross-region
// inference prefixes ("us.", "eu.", "apac.", "global.") case-insensitively and
// maps regional geo-residency prefixes to their corresponding Vertex AI
// regional endpoints so caller-requested data residency boundaries are
// preserved rather than downgraded to "global".
func splitBedrockCrossRegionPrefix(modelID string) (geoResidency, location, rest string) {
	lower := strings.ToLower(modelID)
	for _, item := range bedrockCrossRegionPrefixes {
		if strings.HasPrefix(lower, item.prefix) {
			return item.geoResidency, item.location, modelID[len(item.prefix):]
		}
	}
	return "", "", modelID
}

// normalizeBedrockClaudeKey normalizes an AWS Bedrock Anthropic Claude ID by
// extracting optional cross-region prefixes ("us.", "eu.", "apac.", "global."),
// optional trailing ":0", and optional "-v1" / "-v2" suffixes while preserving
// any requested regional Vertex AI endpoint and geo-residency boundary.
func normalizeBedrockClaudeKey(decoded string) (key, geoResidency, location string, ok bool) {
	geoResidency, location, rest := splitBedrockCrossRegionPrefix(strings.TrimSpace(decoded))
	stripped := strings.ToLower(rest)
	if !strings.HasPrefix(stripped, "anthropic.claude-") {
		return "", "", "", false
	}
	stripped = strings.TrimSuffix(stripped, ":0")
	if strings.HasSuffix(stripped, "-v1") {
		stripped = strings.TrimSuffix(stripped, "-v1")
	} else if strings.HasSuffix(stripped, "-v2") {
		stripped = strings.TrimSuffix(stripped, "-v2")
	}
	// Reject any remaining colon or slash suffixes outside the published pattern.
	if strings.ContainsAny(stripped, ":/\\?#%") {
		return "", "", "", false
	}
	return stripped, geoResidency, location, true
}

// normalizeBedrockOpenAIMaaSKey normalizes an AWS Bedrock open-weight OpenAI ID
// by extracting optional cross-region prefixes ("us.", "eu.", "apac.", "global."),
// optional trailing ":0", and optional "-1" suffix while preserving any
// requested regional Vertex AI endpoint and geo-residency boundary.
func normalizeBedrockOpenAIMaaSKey(decoded string) (key, geoResidency, location string, ok bool) {
	geoResidency, location, rest := splitBedrockCrossRegionPrefix(strings.TrimSpace(decoded))
	stripped := strings.ToLower(rest)
	if !strings.HasPrefix(stripped, "openai.gpt-oss-") {
		return "", "", "", false
	}
	stripped = strings.TrimSuffix(stripped, ":0")
	stripped = strings.TrimSuffix(stripped, "-1")
	if strings.ContainsAny(stripped, ":/\\?#%") {
		return "", "", "", false
	}
	return stripped, geoResidency, location, true
}

// ResolvePublishedCatalogRoute resolves default Tier-2 published 1:1
// matching-weights routes for AWS Bedrock Anthropic Claude 4.x/5.x,
// OpenAI/Azure OpenAI GPT-6 (verbatim), and AWS Bedrock OpenAI MaaS models.
// Prior-gen OpenAI upgrades (o1/o3/gpt-4o/etc.) are NOT resolved here; callers
// must explicitly opt in via MODEL_ROUTING_MAP or ENABLE_OPENAI_UPGRADE_MAP.
// Regional AWS Bedrock cross-region prefixes ("us.", "eu.", "apac.") resolve to
// matching regional Vertex AI endpoints ("us-central1", "europe-west4",
// "asia-southeast1"); "global." and unprefixed IDs target "global".
func ResolvePublishedCatalogRoute(projectID, decodedModel string) (RouteTarget, bool) {
	clean := strings.TrimSpace(decodedModel)
	if clean == "" {
		return RouteTarget{}, false
	}

	// 1. AWS Bedrock Anthropic Claude 4.x & 5.x -> Vertex AI Anthropic Model Garden
	if key, geoResidency, locOverride, ok := normalizeBedrockClaudeKey(clean); ok {
		if entry, matched := anthropicCatalogByPattern[key]; matched {
			return routeFromCatalogEntry(projectID, clean, entry, geoResidency, locOverride), true
		}
		// Generic Bedrock date-stamped variant: anthropic.claude-<family>-<YYYYMMDD> -> claude-<family>@<YYYYMMDD>
		claudeName := strings.TrimPrefix(key, "anthropic.")
		if m := claudeDateStampedRe.FindStringSubmatch(claudeName); len(m) == 3 {
			gcpModel := m[1] + "@" + m[2]
			loc := locOverride
			if loc == "" {
				loc = "global"
			}
			return RouteTarget{
				SourceModel:  clean,
				ModelPath:    fmt.Sprintf("projects/%s/locations/%s/publishers/anthropic/models/%s", projectID, loc, gcpModel),
				ModelName:    gcpModel,
				Location:     loc,
				GeoResidency: geoResidency,
				Publisher:    "anthropic",
				Mode:         RouteAnthropicRawPredict,
				Mapped:       true,
			}, true
		}
		return RouteTarget{}, false
	}

	// 2. AWS Bedrock OpenAI open-weight MaaS -> Vertex AI OpenAI-compat MaaS
	if key, geoResidency, locOverride, ok := normalizeBedrockOpenAIMaaSKey(clean); ok {
		if entry, matched := openaiMaaSByPattern[key]; matched {
			return routeFromCatalogEntry(projectID, clean, entry, geoResidency, locOverride), true
		}
		return RouteTarget{}, false
	}

	// 3. OpenAI / Azure OpenAI GPT-6 verbatim -> Vertex OpenAI Publisher (global)
	lower := strings.ToLower(clean)
	if entry, matched := openaiCatalogByPattern[lower]; matched {
		return routeFromCatalogEntry(projectID, clean, entry, "", ""), true
	}

	return RouteTarget{}, false
}

// ResolveOpenAIUpgradeRoute resolves opt-in prior-gen OpenAI model upgrades
// (o1, o3, gpt-4o, gpt-4o-mini, gpt-4.1, gpt-5, gpt-3.5-turbo, etc.) into
// Vertex AI OpenAI Publisher GPT-6 targets when ENABLE_OPENAI_UPGRADE_MAP=true.
func ResolveOpenAIUpgradeRoute(projectID, decodedModel string) (RouteTarget, bool) {
	clean := strings.TrimSpace(decodedModel)
	if clean == "" {
		return RouteTarget{}, false
	}
	entry, matched := openAIUpgradeByPattern[strings.ToLower(clean)]
	if !matched {
		return RouteTarget{}, false
	}
	rt := routeFromCatalogEntry(projectID, clean, entry, "", "")
	rt.Mapped = true
	return rt, true
}

func routeFromCatalogEntry(projectID, sourceModel string, entry CatalogEntry, geoResidency, locationOverride string) RouteTarget {
	loc := locationOverride
	if loc == "" {
		loc = entry.Location
	}
	if loc == "" {
		loc = "global"
	}
	var modelPath string
	switch entry.Mode {
	case RouteAnthropicRawPredict:
		modelPath = fmt.Sprintf("projects/%s/locations/%s/publishers/anthropic/models/%s", projectID, loc, entry.GCPModel)
	case RouteOpenAIResponses:
		modelPath = fmt.Sprintf("projects/%s/locations/%s/publishers/openai/v1/responses", projectID, loc)
	case RouteOpenAIMaaS:
		modelPath = fmt.Sprintf("projects/%s/locations/%s/endpoints/openapi/chat/completions", projectID, loc)
	default:
		modelPath = fmt.Sprintf("projects/%s/locations/%s/publishers/%s/models/%s", projectID, loc, entry.Publisher, entry.GCPModel)
	}
	return RouteTarget{
		SourceModel:  sourceModel,
		ModelPath:    modelPath,
		ModelName:    entry.GCPModel,
		Location:     loc,
		GeoResidency: geoResidency,
		Publisher:    entry.Publisher,
		Mode:         entry.Mode,
		Mapped:       !strings.EqualFold(strings.TrimSpace(sourceModel), strings.TrimSpace(entry.GCPModel)),
	}
}
