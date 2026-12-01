package ddb

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
)

const (
	metaFieldName      = "_ddb_meta"
	strictRawFieldName = "_ddb_raw"
	strictVerFieldName = "_ddb_schema_v"
)

// DocIDForKey builds the deterministic, sort-preserving Document ID for key under schema.
func DocIDForKey(schema TableSchema, key Item) (string, error) {
	pkVal, ok := key[schema.PK.Name]
	if !ok {
		return "", validationErr(fmt.Sprintf("Missing partition key %q", schema.PK.Name))
	}
	encPK, err := encodeKeyPart(schema.PK.Type, pkVal, false)
	if err != nil {
		return "", err
	}
	if schema.SK == nil {
		return encPK, nil
	}
	skVal, ok := key[schema.SK.Name]
	if !ok {
		return "", validationErr(fmt.Sprintf("Missing sort key %q", schema.SK.Name))
	}
	encSK, err := encodeKeyPart(schema.SK.Type, skVal, true)
	if err != nil {
		return "", err
	}
	return nosqlstore.CompositeDocID(encPK, encSK), nil
}

// PrefixForPK returns the DocID prefix "<enc_pk>#~#" (or "<enc_pk>") for scanning a single PK.
func PrefixForPK(schema TableSchema, pkVal AttributeValue) (string, error) {
	encPK, err := encodeKeyPart(schema.PK.Type, pkVal, false)
	if err != nil {
		return "", err
	}
	if schema.SK == nil {
		return encPK, nil
	}
	return encPK + "#~#", nil
}

func encodeKeyPart(keyType string, av AttributeValue, isSortKey bool) (string, error) {
	switch keyType {
	case "S":
		if av.S == nil {
			return "", validationErr("Key attribute type mismatch: expected S")
		}
		if isSortKey {
			return nosqlstore.EncodeOrderedStringKey(*av.S), nil
		}
		return nosqlstore.EncodeDocKeyComponent(*av.S), nil
	case "N":
		if av.N == nil {
			return "", validationErr("Key attribute type mismatch: expected N")
		}
		return nosqlstore.EncodeELEN(*av.N)
	case "B":
		if !av.HasB() {
			return "", validationErr("Key attribute type mismatch: expected B")
		}
		return hex.EncodeToString(av.B), nil
	default:
		return "", validationErr("Unsupported key type " + keyType)
	}
}

// ItemToDocumentFields translates a DynamoDB Item into native Document.Fields
// under BILINGUAL_NATIVE or STRICT_ENVELOPE.
func ItemToDocumentFields(item Item, mode codec.SchemaMode) (map[string]any, error) {
	if mode == codec.SchemaModeStrictEnvelope {
		raw, err := json.Marshal(item)
		if err != nil {
			return nil, err
		}
		fields := map[string]any{
			strictRawFieldName: string(raw),
			strictVerFieldName: int64(1),
		}
		// Keep PK/SK readable at top level for native debugging/indexing.
		for _, k := range []string{"PK", "SK"} {
			if av, ok := item[k]; ok {
				if av.S != nil {
					fields[k] = *av.S
				} else if av.N != nil {
					fields[k] = *av.N
				}
			}
		}
		return fields, nil
	}

	sets := make(map[string]string)
	bigNums := make(map[string]string)
	nsExact := make(map[string][]string)

	fields := make(map[string]any, len(item)+1)
	for k, av := range item {
		val, err := avToNative(escapeMetaPathSegment(k), av, sets, bigNums, nsExact)
		if err != nil {
			return nil, err
		}
		fields[k] = val
	}

	meta := make(map[string]any)
	if len(sets) > 0 {
		setsAny := make(map[string]any, len(sets))
		for k, v := range sets {
			setsAny[k] = v
		}
		meta["sets"] = setsAny
	}
	if len(bigNums) > 0 {
		bnAny := make(map[string]any, len(bigNums))
		for k, v := range bigNums {
			bnAny[k] = v
		}
		meta["big_nums"] = bnAny
	}
	if len(nsExact) > 0 {
		nsAny := make(map[string]any, len(nsExact))
		for k, v := range nsExact {
			arr := make([]any, len(v))
			for i, s := range v {
				arr[i] = s
			}
			nsAny[k] = arr
		}
		meta["ns_exact"] = nsAny
	}
	if len(meta) > 0 {
		fields[metaFieldName] = meta
	}
	return fields, nil
}

func avToNative(path string, av AttributeValue, sets map[string]string, bigNums map[string]string, nsExact map[string][]string) (any, error) {
	switch {
	case av.S != nil:
		return *av.S, nil
	case av.N != nil:
		raw := *av.N
		if i, err := strconv.ParseInt(raw, 10, 64); err == nil && strconv.FormatInt(i, 10) == raw {
			return i, nil
		}
		if f, ok := parseLosslessFloat64(raw); ok {
			return f, nil
		}
		// High-precision (>int64 integers like 10^37, trailing-zero strings, or non-lossless float64)
		// stored as exact string + recorded in big_nums so string representation never shifts.
		bigNums[path] = raw
		return raw, nil
	case av.HasB():
		cp := make([]byte, len(av.B))
		copy(cp, av.B)
		return cp, nil
	case av.BOOL != nil:
		return *av.BOOL, nil
	case av.NULL != nil:
		return nil, nil
	case av.HasL():
		out := make([]any, len(av.L))
		for i, elem := range av.L {
			nv, err := avToNative(fmt.Sprintf("%s[%d]", path, i), elem, sets, bigNums, nsExact)
			if err != nil {
				return nil, err
			}
			out[i] = nv
		}
		return out, nil
	case av.HasM():
		out := make(map[string]any, len(av.M))
		for k, val := range av.M {
			nv, err := avToNative(path+"."+escapeMetaPathSegment(k), val, sets, bigNums, nsExact)
			if err != nil {
				return nil, err
			}
			out[k] = nv
		}
		return out, nil
	case av.HasSS():
		sets[path] = "SS"
		out := make([]any, len(av.SS))
		for i, s := range av.SS {
			out[i] = s
		}
		return out, nil
	case av.HasNS():
		sets[path] = "NS"
		nsExact[path] = append([]string(nil), av.NS...)
		out := make([]any, len(av.NS))
		for i, raw := range av.NS {
			if iv, err := strconv.ParseInt(raw, 10, 64); err == nil && strconv.FormatInt(iv, 10) == raw {
				out[i] = iv
			} else if fv, ok := parseLosslessFloat64(raw); ok {
				out[i] = fv
			} else {
				out[i] = raw
			}
		}
		return out, nil
	case av.HasBS():
		sets[path] = "BS"
		out := make([]any, len(av.BS))
		for i, b := range av.BS {
			cp := make([]byte, len(b))
			copy(cp, b)
			out[i] = cp
		}
		return out, nil
	default:
		return nil, validationErr("AttributeValue has no type")
	}
}

// DocumentFieldsToItem translates stored Document.Fields back to a DynamoDB Item.
// Supports both Stage 1/2 documents with optional _ddb_meta AND Stage 3 native GCP writes without _ddb_meta!
func DocumentFieldsToItem(fields map[string]any, mode codec.SchemaMode) (Item, error) {
	if fields == nil {
		return nil, nil
	}
	if mode == codec.SchemaModeStrictEnvelope {
		if rawStr, ok := fields[strictRawFieldName].(string); ok {
			var item Item
			if err := json.Unmarshal([]byte(rawStr), &item); err != nil {
				return nil, err
			}
			return item, nil
		}
	}

	sets := make(map[string]string)
	bigNums := make(map[string]string)
	nsExact := make(map[string][]string)

	if rawMeta, ok := fields[metaFieldName].(map[string]any); ok {
		if rawSets, ok := rawMeta["sets"].(map[string]any); ok {
			for k, v := range rawSets {
				if s, ok := v.(string); ok {
					sets[k] = s
				}
			}
		}
		if rawBig, ok := rawMeta["big_nums"].(map[string]any); ok {
			for k, v := range rawBig {
				if s, ok := v.(string); ok {
					bigNums[k] = s
				}
			}
		}
		if rawNS, ok := rawMeta["ns_exact"].(map[string]any); ok {
			for k, v := range rawNS {
				if arr, ok := v.([]any); ok {
					ss := make([]string, 0, len(arr))
					for _, x := range arr {
						if s, ok := x.(string); ok {
							ss = append(ss, s)
						}
					}
					nsExact[k] = ss
				}
			}
		}
	}

	out := make(Item, len(fields))
	for k, v := range fields {
		if k == metaFieldName || k == strictRawFieldName || k == strictVerFieldName || strings.HasPrefix(k, "_bridge_") {
			continue
		}
		av, err := nativeToAV(escapeMetaPathSegment(k), v, sets, bigNums, nsExact)
		if err != nil {
			return nil, err
		}
		out[k] = av
	}
	return out, nil
}

func nativeToAV(path string, v any, sets map[string]string, bigNums map[string]string, nsExact map[string][]string) (AttributeValue, error) {
	if setType, isSet := sets[path]; isSet {
		switch setType {
		case "SS":
			var ss []string
			switch arr := v.(type) {
			case []any:
				for _, x := range arr {
					if s, ok := x.(string); ok {
						ss = append(ss, s)
					}
				}
			case []string:
				ss = append(ss, arr...)
			}
			return SSAV(ss), nil
		case "NS":
			if exact, ok := nsExact[path]; ok && len(exact) > 0 {
				return NSAV(append([]string(nil), exact...)), nil
			}
			var ns []string
			if arr, ok := v.([]any); ok {
				for _, x := range arr {
					ns = append(ns, formatNativeNum(x))
				}
			}
			return NSAV(ns), nil
		case "BS":
			var bs [][]byte
			switch arr := v.(type) {
			case [][]byte:
				bs = arr
			case []any:
				for _, x := range arr {
					switch b := x.(type) {
					case []byte:
						bs = append(bs, b)
					case string:
						dec, err := base64.StdEncoding.DecodeString(b)
						if err == nil {
							bs = append(bs, dec)
						}
					}
				}
			}
			return BSAV(bs), nil
		}
	}

	if exactNum, isBig := bigNums[path]; isBig {
		return NumAV(exactNum), nil
	}

	switch tv := v.(type) {
	case nil:
		return NullAV(), nil
	case string:
		return StringAV(tv), nil
	case bool:
		return BoolAV(tv), nil
	case int:
		return NumAV(strconv.Itoa(tv)), nil
	case int64:
		return NumAV(strconv.FormatInt(tv, 10)), nil
	case float64:
		return NumAV(strconv.FormatFloat(tv, 'g', -1, 64)), nil
	case []byte:
		return BytesAV(tv), nil
	case []any:
		list := make([]AttributeValue, len(tv))
		for i, elem := range tv {
			av, err := nativeToAV(fmt.Sprintf("%s[%d]", path, i), elem, sets, bigNums, nsExact)
			if err != nil {
				return AttributeValue{}, err
			}
			list[i] = av
		}
		return ListAV(list), nil
	case []string:
		list := make([]AttributeValue, len(tv))
		for i, s := range tv {
			list[i] = StringAV(s)
		}
		return ListAV(list), nil
	case map[string]any:
		m := make(map[string]AttributeValue, len(tv))
		for k, val := range tv {
			av, err := nativeToAV(path+"."+escapeMetaPathSegment(k), val, sets, bigNums, nsExact)
			if err != nil {
				return AttributeValue{}, err
			}
			m[k] = av
		}
		return MapAV(m), nil
	case time.Time:
		return StringAV(tv.UTC().Format(time.RFC3339Nano)), nil
	default:
		return StringAV(fmt.Sprintf("%v", tv)), nil
	}
}

func parseLosslessFloat64(raw string) (float64, bool) {
	if !strings.ContainsAny(raw, ".eE") {
		return 0, false
	}
	f, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	if strconv.FormatFloat(f, 'g', -1, 64) == raw || strconv.FormatFloat(f, 'f', -1, 64) == raw {
		return f, true
	}
	return 0, false
}

// PreserveNativeTimeFields restores untouched Stage 3 native time.Time fields
// in updated when their serialized RFC3339Nano string still matches existing.
func PreserveNativeTimeFields(existing, updated map[string]any) {
	if len(existing) == 0 || len(updated) == 0 {
		return
	}
	for k, oldVal := range existing {
		newVal, exists := updated[k]
		if !exists {
			continue
		}
		updated[k] = restoreNativeTimeValue(oldVal, newVal)
	}
}

func restoreNativeTimeValue(oldVal, newVal any) any {
	switch ov := oldVal.(type) {
	case time.Time:
		if s, ok := newVal.(string); ok && s == ov.UTC().Format(time.RFC3339Nano) {
			return ov
		}
	case map[string]any:
		if nm, ok := newVal.(map[string]any); ok {
			PreserveNativeTimeFields(ov, nm)
		}
	case []any:
		if na, ok := newVal.([]any); ok && len(na) == len(ov) {
			for i := range ov {
				na[i] = restoreNativeTimeValue(ov[i], na[i])
			}
		}
	}
	return newVal
}

func escapeMetaPathSegment(seg string) string {
	return strings.NewReplacer("~", "~0", ".", "~1", "[", "~2", "]", "~3").Replace(seg)
}

func formatNativeNum(v any) string {
	switch tv := v.(type) {
	case int64:
		return strconv.FormatInt(tv, 10)
	case int:
		return strconv.Itoa(tv)
	case float64:
		return strconv.FormatFloat(tv, 'g', -1, 64)
	case string:
		return tv
	default:
		return fmt.Sprintf("%v", tv)
	}
}
