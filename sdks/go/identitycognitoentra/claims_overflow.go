package identitycognitoentra

import (
	"bytes"
	"encoding/json"
	"sort"
	"strings"
)

const (
	DefaultClaimsOverflowMaxBytes   = 950
	HardClaimsCeilingBytes          = 1000
	DefaultClaimsOverflowCollection = "_bridge_idp_claims"
)

var reservedClaimKeys = map[string]bool{
	"claims_overflow":  true,
	"claims_ref":       true,
	"oid":              true,
	"tid":              true,
	"sub":              true,
	"cognito:username": true,
}

var priorityArrayKeys = []string{"cognito:groups", "roles", "scp"}

func compactJSONBytes(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

// CompactJSONByteLen returns the UTF-8 byte length of claims serialized as compact JSON.
func CompactJSONByteLen(claims map[string]any) (int, error) {
	b, err := compactJSONBytes(claims)
	if err != nil {
		return 0, err
	}
	return len(b), nil
}

func deepCopyValue(v any) any {
	switch tv := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(tv))
		for k, val := range tv {
			out[k] = deepCopyValue(val)
		}
		return out
	case []any:
		out := make([]any, len(tv))
		for i, val := range tv {
			out[i] = deepCopyValue(val)
		}
		return out
	case []string:
		out := make([]any, len(tv))
		for i, val := range tv {
			out[i] = val
		}
		return out
	default:
		return v
	}
}

func deepCopyClaims(src map[string]any) map[string]any {
	if src == nil {
		return map[string]any{}
	}
	out, _ := deepCopyValue(src).(map[string]any)
	if out == nil {
		return map[string]any{}
	}
	return out
}

func pickLargestArrayKey(claims map[string]any) (string, []any, bool) {
	bestKey := ""
	var bestArr []any
	bestBytes := -1

	checkKey := func(k string) {
		val, exists := claims[k]
		if !exists {
			return
		}
		arr, ok := val.([]any)
		if !ok || len(arr) == 0 {
			return
		}
		b, err := compactJSONBytes(arr)
		if err != nil {
			return
		}
		if len(b) > bestBytes {
			bestBytes = len(b)
			bestKey = k
			bestArr = arr
		}
	}

	for _, k := range priorityArrayKeys {
		checkKey(k)
	}
	otherKeys := make([]string, 0, len(claims))
	for k := range claims {
		if k == "cognito:groups" || k == "roles" || k == "scp" {
			continue
		}
		otherKeys = append(otherKeys, k)
	}
	sort.Strings(otherKeys)
	for _, k := range otherKeys {
		checkKey(k)
	}
	return bestKey, bestArr, bestKey != ""
}

// EnforceClaimsBudget stamps bilingual scalar claims and trims oversized arrays/scalars
// so compact UTF-8 JSON remains <= maxBytes (and strictly <= 1000 bytes).
func EnforceClaimsBudget(uid string, claims map[string]any, maxBytes int) (trimmed map[string]any, fullCopy map[string]any, overflow bool, err error) {
	if maxBytes <= 0 {
		maxBytes = DefaultClaimsOverflowMaxBytes
	}
	if maxBytes > HardClaimsCeilingBytes {
		return nil, nil, false, &BridgeError{
			Code:        "InvalidParameterException",
			Message:     "claims_overflow_max_bytes cannot exceed 1000 UTF-8 bytes",
			StatusCode:  400,
			ErrorOrigin: "bridge-validation",
			Sentinel:    ErrInvalidParameter,
		}
	}

	normalized := deepCopyClaims(claims)
	cleanUID := strings.TrimSpace(uid)
	if cleanUID != "" {
		if _, hasOID := normalized["oid"]; !hasOID {
			normalized["oid"] = cleanUID
		}
	}

	size, err := CompactJSONByteLen(normalized)
	if err != nil {
		return nil, nil, false, &BridgeError{
			Code:        "ValidationException",
			Message:     "failed to serialize customClaims: " + err.Error(),
			StatusCode:  400,
			ErrorOrigin: "bridge-validation",
			Sentinel:    ErrValidation,
		}
	}
	if size <= maxBytes {
		return normalized, deepCopyClaims(normalized), false, nil
	}

	fullCopy = deepCopyClaims(normalized)
	trimmed = deepCopyClaims(normalized)
	trimmed["claims_overflow"] = true
	if cleanUID != "" {
		trimmed["claims_ref"] = cleanUID
	} else if sub, ok := trimmed["sub"].(string); ok && strings.TrimSpace(sub) != "" {
		trimmed["claims_ref"] = strings.TrimSpace(sub)
	} else if oid, ok := trimmed["oid"].(string); ok && strings.TrimSpace(oid) != "" {
		trimmed["claims_ref"] = strings.TrimSpace(oid)
	} else {
		trimmed["claims_ref"] = "unknown"
	}

	for {
		curLen, err := CompactJSONByteLen(trimmed)
		if err != nil {
			return nil, nil, false, err
		}
		if curLen <= maxBytes {
			break
		}

		arrKey, arr, ok := pickLargestArrayKey(trimmed)
		if ok {
			// Binary search largest prefix length in [0, len(arr)-1] that fits maxBytes.
			lo, hi := 0, len(arr)-1
			bestPrefix := -1
			for lo <= hi {
				mid := (lo + hi) / 2
				trimmed[arrKey] = arr[:mid]
				nLen, merr := CompactJSONByteLen(trimmed)
				if merr != nil {
					return nil, nil, false, merr
				}
				if nLen <= maxBytes {
					bestPrefix = mid
					lo = mid + 1
				} else {
					hi = mid - 1
				}
			}
			if bestPrefix > 0 {
				trimmed[arrKey] = arr[:bestPrefix]
				break
			}
			// Even 0 elements did not fit (another array or key is still too large).
			if reservedClaimKeys[arrKey] {
				trimmed[arrKey] = []any{}
			} else {
				delete(trimmed, arrKey)
			}
			continue
		}

		// Drop empty non-reserved array keys first, then lowest-priority non-reserved scalars.
		dropped := false
		keys := make([]string, 0, len(trimmed))
		for k := range trimmed {
			if !reservedClaimKeys[k] {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		for _, k := range keys {
			if sliceVal, isSlice := trimmed[k].([]any); isSlice && len(sliceVal) == 0 {
				delete(trimmed, k)
				dropped = true
				break
			}
		}
		if dropped {
			continue
		}
		if len(keys) > 0 {
			delete(trimmed, keys[0])
			continue
		}

		// Only reserved keys remain and still > maxBytes.
		break
	}

	finalLen, err := CompactJSONByteLen(trimmed)
	if err != nil {
		return nil, nil, false, err
	}
	if finalLen > HardClaimsCeilingBytes || finalLen > maxBytes {
		return nil, nil, false, &BridgeError{
			Code:        "ValidationException",
			Message:     "reserved claims alone exceed custom claims byte ceiling",
			StatusCode:  400,
			ErrorOrigin: "bridge-validation",
			Sentinel:    ErrValidation,
		}
	}

	return trimmed, fullCopy, true, nil
}
