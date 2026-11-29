package identity

import (
	"bytes"
	"encoding/json"
	"net/http"
	"sort"
	"strings"
	"time"
)

const (
	ClaimsOverflowWarningFeature = "custom_claims_overflow_1000b"
	BridgeSlug                   = "identity-cognito-entra"
)

// UnmappedWarningRecorder records unmapped-feature telemetry warnings without
// introducing an import cycle with bridgecore/telemetry.
type UnmappedWarningRecorder interface {
	RecordUnmappedFeature(bridge, feature string)
}

// BlockingClaimsHandler handles Identity Platform beforeSignIn & beforeCreate
// Blocking Function webhooks and enforces the 1,000-byte UTF-8 JSON ceiling.
type BlockingClaimsHandler struct {
	cfg      Config
	store    OverflowStore
	signer   *TokenSigner
	warnings UnmappedWarningRecorder
}

// NewBlockingClaimsHandler constructs a BlockingClaimsHandler.
func NewBlockingClaimsHandler(cfg Config, store OverflowStore, signer *TokenSigner, warnings UnmappedWarningRecorder) *BlockingClaimsHandler {
	return &BlockingClaimsHandler{
		cfg:      cfg,
		store:    store,
		signer:   signer,
		warnings: warnings,
	}
}

// Handle dispatches /_blocking/beforeSignIn and /_blocking/beforeCreate.
func (h *BlockingClaimsHandler) Handle(w http.ResponseWriter, r *http.Request) error {
	if r.Method != http.MethodPost {
		return cognitoInvalidParam("POST method is required for blocking webhooks")
	}
	var raw map[string]any
	if err := decodeLimitedJSON(r, &raw); err != nil {
		return cognitoInvalidParam("malformed blocking webhook JSON payload")
	}

	uid, tid, cognitoUser, claims, issueToken := normalizeBlockingInput(raw)
	if uid == "" {
		return cognitoInvalidParam("uid or userRecord.uid is required")
	}

	// Bilingual claim stamping (Cognito + Entra + Identity Platform).
	if _, ok := claims["oid"]; !ok || claims["oid"] == "" {
		claims["oid"] = uid
	}
	if tid != "" {
		claims["tid"] = tid
	}
	if cognitoUser != "" {
		if _, ok := claims["cognito:username"]; !ok {
			claims["cognito:username"] = cognitoUser
		}
	}

	maxBytes := h.cfg.ClaimsOverflowMaxBytes
	if maxBytes <= 0 || maxBytes > HardClaimsOverflowCeilingBytes {
		maxBytes = DefaultClaimsOverflowMaxBytes
	}

	untruncated := cloneAnyMap(claims)
	var (
		trimmed    map[string]any
		overflowed bool
		idToken    string
	)

	if (issueToken || tid != "") && h.signer != nil {
		now := time.Now().UTC()
		tokClaims := cloneAnyMap(claims)
		tokClaims["sub"] = uid
		if h.cfg.OIDCPublicIssuerBase != "" {
			tokClaims["iss"] = h.cfg.OIDCPublicIssuerBase
		}
		if h.cfg.DefaultClientID != "" {
			tokClaims["aud"] = h.cfg.DefaultClientID
		}
		tokClaims["iat"] = now.Unix()
		tokClaims["exp"] = now.Add(time.Hour).Unix()
		tokClaims["jti"] = "00000000-0000-0000-0000-000000000000"

		// Account for GCP Identity Platform's tenant/provider JWT envelope overhead (~80B)
		// when checking the 1,000-byte custom-claims ceiling in tenant/token mode.
		effectiveBudget := maxBytes
		if tid != "" {
			tenantOverhead := len(compactJSONBytes(map[string]any{
				"firebase": map[string]any{
					"sign_in_provider": "custom",
					"tenant":           tid,
				},
			}))
			if effectiveBudget > tenantOverhead+256 {
				effectiveBudget -= tenantOverhead
			}
		}

		var trimmedTok map[string]any
		trimmedTok, overflowed = enforceClaimsByteBudget(tokClaims, effectiveBudget)
		delete(trimmedTok, "jti")
		if tok, err := h.signer.SignCustomClaimsJWT(trimmedTok, h.cfg.OIDCPublicIssuerBase, h.cfg.DefaultClientID, time.Hour); err == nil {
			idToken = tok
		}

		// Mirror trimmed claims (without JWT envelope fields that weren't in input) to sessionClaims/customClaims.
		trimmed = cloneAnyMap(trimmedTok)
		for _, envKey := range []string{"sub", "iss", "aud", "iat", "exp"} {
			if _, existed := claims[envKey]; !existed {
				delete(trimmed, envKey)
			}
		}
	} else {
		trimmed, overflowed = enforceClaimsByteBudget(claims, maxBytes)
	}

	if overflowed {
		if h.store != nil {
			_ = h.store.PutOverflowClaims(r.Context(), uid, untruncated)
		}
		if h.warnings != nil {
			h.warnings.RecordUnmappedFeature(BridgeSlug, ClaimsOverflowWarningFeature)
		}
	}

	resp := map[string]any{
		"sessionClaims": trimmed,
		"customClaims":  trimmed,
	}
	if idToken != "" {
		resp["idToken"] = idToken
	}

	writeJSON(w, http.StatusOK, resp)
	return nil
}

func normalizeBlockingInput(raw map[string]any) (uid, tid, cognitoUser string, claims map[string]any, issueToken bool) {
	claims = make(map[string]any)

	if v, ok := raw["issueToken"].(bool); ok {
		issueToken = v
	}

	if ur, ok := raw["userRecord"].(map[string]any); ok {
		if s, ok := ur["uid"].(string); ok {
			uid = strings.TrimSpace(s)
		}
		if s, ok := ur["tenantId"].(string); ok && tid == "" {
			tid = strings.TrimSpace(s)
		}
		if s, ok := ur["email"].(string); ok && cognitoUser == "" {
			cognitoUser = strings.TrimSpace(s)
		}
		if cc, ok := ur["customClaims"].(map[string]any); ok {
			for k, v := range cc {
				claims[k] = v
			}
		}
	}

	for _, k := range []string{"uid", "localId", "sub", "oid"} {
		if uid != "" {
			break
		}
		if s, ok := raw[k].(string); ok && strings.TrimSpace(s) != "" {
			uid = strings.TrimSpace(s)
		}
	}
	if s, ok := raw["tid"].(string); ok && strings.TrimSpace(s) != "" {
		tid = strings.TrimSpace(s)
	}
	if s, ok := raw["tenantId"].(string); ok && tid == "" && strings.TrimSpace(s) != "" {
		tid = strings.TrimSpace(s)
	}
	if s, ok := raw["cognito:username"].(string); ok && strings.TrimSpace(s) != "" {
		cognitoUser = strings.TrimSpace(s)
	} else if s, ok := raw["email"].(string); ok && cognitoUser == "" && strings.TrimSpace(s) != "" {
		cognitoUser = strings.TrimSpace(s)
	}

	if sc, ok := raw["sessionClaims"].(map[string]any); ok {
		for k, v := range sc {
			claims[k] = v
		}
	}
	if cc, ok := raw["customClaims"].(map[string]any); ok {
		for k, v := range cc {
			claims[k] = v
		}
	}

	return uid, tid, cognitoUser, claims, issueToken
}

func enforceClaimsByteBudget(claims map[string]any, maxBytes int) (map[string]any, bool) {
	if compactJSONByteLen(claims) <= maxBytes {
		return claims, false
	}

	trimmed := cloneAnyMap(claims)
	if trimmed == nil {
		trimmed = make(map[string]any)
	}
	uid, _ := trimmed["oid"].(string)
	trimmed["claims_overflow"] = true
	if uid != "" {
		trimmed["claims_ref"] = uid
	}

	// Step 1: Iteratively binary-search trim the largest array-valued claim
	// (e.g. cognito:groups, roles, scp) until serialized UTF-8 JSON fits <= maxBytes.
	for compactJSONByteLen(trimmed) > maxBytes {
		bestKey := ""
		bestLen := 0
		for k, v := range trimmed {
			if n := sliceValLen(v); n > bestLen {
				bestLen = n
				bestKey = k
			}
		}
		if bestKey == "" || bestLen == 0 {
			break
		}

		// Compute the exact maximum prefix length of trimmed[bestKey] that fits,
		// or shrink by binary search toward 0 if other claims also need trimming.
		orig := trimmed[bestKey]
		lo, hi := 0, bestLen-1
		bestFit := 0
		for lo <= hi {
			mid := (lo + hi) / 2
			trimmed[bestKey] = slicePrefix(orig, mid)
			if compactJSONByteLen(trimmed) <= maxBytes {
				bestFit = mid
				lo = mid + 1
			} else {
				hi = mid - 1
			}
		}
		if bestFit > 0 {
			trimmed[bestKey] = slicePrefix(orig, bestFit)
			break
		}
		// Even 0 elements in bestKey wasn't enough on its own (another large claim exists);
		// empty/drop this array and continue trimming the next largest array.
		trimmed[bestKey] = slicePrefix(orig, 0)
		if compactJSONByteLen(trimmed) > maxBytes {
			delete(trimmed, bestKey)
		}
	}

	// Step 2: If non-array custom claims still exceed maxBytes, drop lowest-priority
	// non-reserved keys deterministically until <= maxBytes.
	if compactJSONByteLen(trimmed) > maxBytes {
		reserved := map[string]bool{
			"claims_overflow":  true,
			"claims_ref":       true,
			"oid":              true,
			"tid":              true,
			"cognito:username": true,
			"sub":              true,
			"email":            true,
			"iss":              true,
			"aud":              true,
			"exp":              true,
			"iat":              true,
			"jti":              true,
		}
		var droppable []string
		for k := range trimmed {
			if !reserved[k] {
				droppable = append(droppable, k)
			}
		}
		sort.Slice(droppable, func(i, j int) bool {
			li := len(compactJSONBytes(trimmed[droppable[i]]))
			lj := len(compactJSONBytes(trimmed[droppable[j]]))
			if li != lj {
				return li > lj
			}
			return droppable[i] < droppable[j]
		})
		for _, k := range droppable {
			if compactJSONByteLen(trimmed) <= maxBytes {
				break
			}
			delete(trimmed, k)
		}
	}

	// Step 3: Ultimate safety guard against absurdly huge reserved strings (>900B),
	// including "sub", "iss", and "aud" so total serialized claims always obey maxBytes.
	for _, limit := range []int{64, 16} {
		if compactJSONByteLen(trimmed) <= maxBytes {
			break
		}
		for _, k := range []string{"cognito:username", "email", "tid", "oid", "claims_ref", "sub", "iss", "aud"} {
			if compactJSONByteLen(trimmed) <= maxBytes {
				break
			}
			if s, ok := trimmed[k].(string); ok && len(s) > limit {
				trimmed[k] = truncateUTF8(s, limit)
			}
		}
	}

	return trimmed, true
}

func sliceValLen(v any) int {
	switch tv := v.(type) {
	case []string:
		return len(tv)
	case []any:
		return len(tv)
	default:
		return 0
	}
}

func slicePrefix(v any, n int) any {
	if n < 0 {
		n = 0
	}
	switch tv := v.(type) {
	case []string:
		if n > len(tv) {
			n = len(tv)
		}
		out := make([]string, n)
		copy(out, tv[:n])
		return out
	case []any:
		if n > len(tv) {
			n = len(tv)
		}
		out := make([]any, n)
		copy(out, tv[:n])
		return out
	default:
		return v
	}
}

func compactJSONBytes(v any) []byte {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
}

// compactJSONByteLen returns the conservative upper-bound UTF-8 byte length across
// both standard json.Marshal and unescaped Python-style compact JSON.
func compactJSONByteLen(v any) int {
	b1, _ := json.Marshal(v)
	b2 := compactJSONBytes(v)
	if len(b1) > len(b2) {
		return len(b1)
	}
	return len(b2)
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	for maxBytes > 0 && (s[maxBytes]&0xc0) == 0x80 {
		maxBytes--
	}
	return s[:maxBytes]
}
