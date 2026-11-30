package nosqlstore

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"reflect"
	"strconv"
	"strings"
	"time"
)

const (
	bridgeTypesField = "_bridge_types"
	maxSafeJSONInt64 = int64(1) << 53
	minSafeJSONInt64 = -maxSafeJSONInt64
)

// encodeStoreFieldsJSON serializes Document.Fields to JSON for Spanner and
// Bigtable while keeping all user fields at their exact native JSON paths
// (for BILINGUAL_NATIVE readback and Spanner JSON_VALUE SQL pushdown) and
// attaching a sparse "_bridge_types" metadata map only when fields require
// Go type or >2^53 int64 precision restoration on readback.
func encodeStoreFieldsJSON(fields map[string]any) ([]byte, error) {
	if fields == nil {
		return []byte("{}"), nil
	}
	meta := extractStoreMapTypeMeta(fields)
	if len(meta) == 0 {
		return json.Marshal(fields)
	}
	out := make(map[string]any, len(fields)+1)
	for k, v := range fields {
		if k == bridgeTypesField {
			continue
		}
		out[k] = v
	}
	out[bridgeTypesField] = meta
	return json.Marshal(out)
}

// decodeStoreFieldsJSON decodes JSON bytes into Document.Fields using
// json.Decoder.UseNumber() and restores native Go types from "_bridge_types".
func decodeStoreFieldsJSON(raw []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return nil, err
	}
	return restoreStoreFieldsMap(m), nil
}

// restoreStoreFieldsMap clones m, strips "_bridge_types" if present, and
// restores []byte, int64 (including >2^53 via "I:<decimal>"), and time.Time
// values while normalizing any json.Number instances.
func restoreStoreFieldsMap(m map[string]any) map[string]any {
	if m == nil {
		return make(map[string]any)
	}
	metaMap, _ := m[bridgeTypesField].(map[string]any)
	out := make(map[string]any, len(m))
	for k, v := range m {
		if k == bridgeTypesField {
			continue
		}
		var childMeta any
		if metaMap != nil {
			childMeta = metaMap[k]
		}
		out[k] = restoreStoreValue(v, childMeta)
	}
	return out
}

func extractStoreMapTypeMeta(m map[string]any) map[string]any {
	if len(m) == 0 {
		return nil
	}
	var meta map[string]any
	for k, v := range m {
		if k == bridgeTypesField {
			continue
		}
		if cm := extractStoreValueTypeMeta(v); cm != nil {
			if meta == nil {
				meta = make(map[string]any)
			}
			meta[k] = cm
		}
	}
	return meta
}

func extractStoreValueTypeMeta(v any) any {
	if v == nil {
		return nil
	}
	switch tv := v.(type) {
	case []byte:
		return "B"
	case time.Time:
		return "T"
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		if iv, ok := toSignedInt64(tv); ok {
			if iv > maxSafeJSONInt64 || iv < minSafeJSONInt64 {
				return "I:" + strconv.FormatInt(iv, 10)
			}
			return "I"
		}
		return nil
	case map[string]any:
		m := extractStoreMapTypeMeta(tv)
		if len(m) == 0 {
			return nil
		}
		return m
	case []any:
		if len(tv) == 0 {
			return nil
		}
		var meta map[string]any
		for i, elem := range tv {
			if cm := extractStoreValueTypeMeta(elem); cm != nil {
				if meta == nil {
					meta = make(map[string]any)
				}
				meta[strconv.Itoa(i)] = cm
			}
		}
		return meta
	case [][]byte:
		if len(tv) == 0 {
			return nil
		}
		meta := make(map[string]any, len(tv))
		for i := range tv {
			meta[strconv.Itoa(i)] = "B"
		}
		return meta
	case []int:
		if len(tv) == 0 {
			return nil
		}
		meta := make(map[string]any, len(tv))
		for i, elem := range tv {
			meta[strconv.Itoa(i)] = extractStoreValueTypeMeta(int64(elem))
		}
		return meta
	case []int64:
		if len(tv) == 0 {
			return nil
		}
		meta := make(map[string]any, len(tv))
		for i, elem := range tv {
			meta[strconv.Itoa(i)] = extractStoreValueTypeMeta(elem)
		}
		return meta
	case []time.Time:
		if len(tv) == 0 {
			return nil
		}
		meta := make(map[string]any, len(tv))
		for i := range tv {
			meta[strconv.Itoa(i)] = "T"
		}
		return meta
	case string, bool, float32, float64, []string, []float64, []bool:
		return nil
	}

	rv := reflect.ValueOf(v)
	if rv.Kind() == reflect.Slice {
		n := rv.Len()
		if n == 0 {
			return nil
		}
		var meta map[string]any
		for i := 0; i < n; i++ {
			if cm := extractStoreValueTypeMeta(rv.Index(i).Interface()); cm != nil {
				if meta == nil {
					meta = make(map[string]any)
				}
				meta[strconv.Itoa(i)] = cm
			}
		}
		return meta
	}
	return nil
}

func restoreStoreValue(v any, meta any) any {
	if metaStr, ok := meta.(string); ok {
		switch {
		case metaStr == "B":
			if v == nil {
				return []byte(nil)
			}
			if s, ok := v.(string); ok {
				if b, err := base64.StdEncoding.DecodeString(s); err == nil {
					return b
				}
			}
			if b, ok := v.([]byte); ok {
				cp := make([]byte, len(b))
				copy(cp, b)
				return cp
			}
		case metaStr == "T":
			if s, ok := v.(string); ok {
				if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
					return t.UTC()
				}
			}
			if t, ok := v.(time.Time); ok {
				return t.UTC()
			}
		case metaStr == "I":
			if iv, ok := toSignedInt64(v); ok {
				return iv
			}
			if f, ok := v.(float64); ok {
				return int64(f)
			}
			if jn, ok := v.(json.Number); ok {
				if iv, err := jn.Int64(); err == nil {
					return iv
				}
				if fv, err := jn.Float64(); err == nil {
					return int64(fv)
				}
			}
		case strings.HasPrefix(metaStr, "I:"):
			if iv, err := strconv.ParseInt(strings.TrimPrefix(metaStr, "I:"), 10, 64); err == nil {
				return iv
			}
		}
	}

	switch tv := v.(type) {
	case map[string]any:
		childMeta, _ := meta.(map[string]any)
		out := make(map[string]any, len(tv))
		for k, val := range tv {
			var cm any
			if childMeta != nil {
				cm = childMeta[k]
			}
			out[k] = restoreStoreValue(val, cm)
		}
		return out
	case []any:
		childMeta, _ := meta.(map[string]any)
		out := make([]any, len(tv))
		for i, elem := range tv {
			var cm any
			if childMeta != nil {
				cm = childMeta[strconv.Itoa(i)]
			}
			out[i] = restoreStoreValue(elem, cm)
		}
		return out
	case json.Number:
		if iv, err := tv.Int64(); err == nil {
			return iv
		}
		if fv, err := tv.Float64(); err == nil {
			return fv
		}
		return tv.String()
	case []byte:
		cp := make([]byte, len(tv))
		copy(cp, tv)
		return cp
	default:
		return v
	}
}
