package genai

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"strings"
)

var unsupportedSchemaKeys = map[string]struct{}{
	"$schema":               {},
	"$id":                   {},
	"$comment":              {},
	"$vocabulary":           {},
	"$dynamicRef":           {},
	"$dynamicAnchor":        {},
	"unevaluatedProperties": {},
	"propertyNames":         {},
	"dependentSchemas":      {},
	"dependentRequired":     {},
}

// SanitizeToolSchema deep-clones a JSON Schema map, strips unsupported JSON
// Schema draft keywords ($schema, $id, etc.), and normalizes nullable type
// unions (e.g. ["string", "null"] or anyOf/oneOf with null) into Vertex-compatible
// nullable schemas without mutating the caller's input map.
func SanitizeToolSchema(raw map[string]any) map[string]any {
	if raw == nil {
		return nil
	}
	v, ok := sanitizeSchemaNode(raw).(map[string]any)
	if !ok {
		return nil
	}
	return v
}

func sanitizeSchemaNode(node any) any {
	switch v := node.(type) {
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, val := range v {
			if _, drop := unsupportedSchemaKeys[k]; drop {
				continue
			}
			out[k] = sanitizeSchemaNode(val)
		}
		normalizeNullableType(out)
		normalizeNullableUnion(out, "anyOf")
		normalizeNullableUnion(out, "oneOf")
		return out

	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = sanitizeSchemaNode(item)
		}
		return out

	default:
		return v
	}
}

func normalizeNullableType(m map[string]any) {
	rawType, ok := m["type"]
	if !ok {
		return
	}
	var types []string
	switch t := rawType.(type) {
	case []string:
		types = t
	case []any:
		for _, elem := range t {
			if s, ok := elem.(string); ok {
				types = append(types, s)
			}
		}
	default:
		return
	}
	if len(types) == 0 {
		return
	}
	hasNull := false
	nonNull := make([]string, 0, len(types))
	for _, s := range types {
		if strings.EqualFold(s, "null") {
			hasNull = true
		} else if s != "" {
			nonNull = append(nonNull, s)
		}
	}
	if len(nonNull) == 1 {
		m["type"] = nonNull[0]
		if hasNull {
			m["nullable"] = true
		}
	} else if len(nonNull) > 1 {
		m["type"] = nonNull[0]
		if hasNull {
			m["nullable"] = true
		}
	}
}

func normalizeNullableUnion(m map[string]any, key string) {
	raw, ok := m[key]
	if !ok {
		return
	}
	arr, ok := raw.([]any)
	if !ok || len(arr) != 2 {
		return
	}
	var nonNullSchema map[string]any
	hasNull := false
	for _, elem := range arr {
		sub, ok := elem.(map[string]any)
		if !ok {
			return
		}
		if t, _ := sub["type"].(string); strings.EqualFold(t, "null") && len(sub) == 1 {
			hasNull = true
			continue
		}
		if nonNullSchema != nil {
			return
		}
		nonNullSchema = sub
	}
	if hasNull && nonNullSchema != nil {
		delete(m, key)
		maps.Copy(m, nonNullSchema)
		m["nullable"] = true
	}
}

// DeterministicToolUseID synthesizes a stable call_<12-hex-sha256> ID whenever
// Vertex AI returns a FunctionCall with an empty Id field.
func DeterministicToolUseID(turnIdx, callIdx int, fnName string) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d:%d:%s", turnIdx, callIdx, fnName)))
	return "call_" + hex.EncodeToString(sum[:6])
}
