package ddbcore

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/batchcodec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
)

const (
	MetaFieldName      = "_ddb_meta"
	StrictRawFieldName = "_ddb_raw"
	StrictVerFieldName = "_ddb_schema_v"
)

// DocIDForKey builds the deterministic, sort-preserving Document ID for key under schema.
func DocIDForKey(schema TableSchema, key Item) (string, error) {
	pkVal, ok := key[schema.PK.Name]
	if !ok {
		return "", validationErr(fmt.Sprintf("Missing partition key %q", schema.PK.Name))
	}
	encPK, err := EncodeKeyPart(schema.PK.Type, pkVal, false)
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
	encSK, err := EncodeKeyPart(schema.SK.Type, skVal, true)
	if err != nil {
		return "", err
	}
	return coretypes.CompositeDocID(encPK, encSK), nil
}

// PrefixForPK returns the DocID prefix "<enc_pk>#~#" (or "<enc_pk>") for scanning a single PK.
func PrefixForPK(schema TableSchema, pkVal AttributeValue) (string, error) {
	encPK, err := EncodeKeyPart(schema.PK.Type, pkVal, false)
	if err != nil {
		return "", err
	}
	if schema.SK == nil {
		return encPK, nil
	}
	return encPK + "#~#", nil
}

// EncodeKeyPart encodes a partition or sort key AttributeValue into a Firestore-safe,
// sort-preserving key segment.
func EncodeKeyPart(keyType string, av AttributeValue, isSortKey bool) (string, error) {
	switch keyType {
	case "S":
		if av.S == nil {
			return "", validationErr("Key attribute type mismatch: expected S")
		}
		if isSortKey {
			return coretypes.EncodeOrderedStringKey(*av.S), nil
		}
		return coretypes.EncodeDocKeyComponent(*av.S), nil
	case "N":
		if av.N == nil {
			return "", validationErr("Key attribute type mismatch: expected N")
		}
		enc, err := coretypes.EncodeELEN(*av.N)
		if err != nil {
			return "", validationErr(err.Error())
		}
		return enc, nil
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
func ItemToDocumentFields(item Item, mode coretypes.SchemaMode) (map[string]any, error) {
	for k := range item {
		if k == "" {
			return nil, validationErr("Attribute name cannot be empty")
		}
		if IsReservedAttributeName(k) {
			return nil, validationErr(fmt.Sprintf("Attribute name %q is reserved for internal bridge metadata", k))
		}
	}
	if mode == coretypes.SchemaModeStrictEnvelope {
		raw, err := json.Marshal(item)
		if err != nil {
			return nil, err
		}
		fields := map[string]any{
			StrictRawFieldName: string(raw),
			StrictVerFieldName: int64(1),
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
		fields[MetaFieldName] = meta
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
		dedup := dedupSortedStrings(av.SS)
		out := make([]any, len(dedup))
		for i, s := range dedup {
			out[i] = s
		}
		return out, nil
	case av.HasNS():
		sets[path] = "NS"
		dedup := dedupNumericStrings(av.NS)
		nsExact[path] = append([]string(nil), dedup...)
		out := make([]any, len(dedup))
		for i, raw := range dedup {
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
		dedup := dedupByteSlices(av.BS)
		out := make([]any, len(dedup))
		for i, b := range dedup {
			out[i] = b
		}
		return out, nil
	default:
		return nil, validationErr("AttributeValue has no type")
	}
}

// DocumentFieldsToItem translates stored Document.Fields back to a DynamoDB Item.
// Supports both Stage 1/2 documents with optional _ddb_meta AND Stage 3 native GCP writes without _ddb_meta.
func DocumentFieldsToItem(fields map[string]any, mode coretypes.SchemaMode) (Item, error) {
	if fields == nil {
		return nil, nil
	}
	if mode == coretypes.SchemaModeStrictEnvelope {
		if rawStr, ok := fields[StrictRawFieldName].(string); ok {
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

	if rawMeta, ok := fields[MetaFieldName].(map[string]any); ok {
		if rawSets, ok := rawMeta["sets"].(map[string]any); ok {
			for k, v := range rawSets {
				if s, ok := v.(string); ok {
					sets[k] = s
				}
			}
		} else if rawSets, ok := rawMeta["sets"].(map[string]string); ok {
			for k, v := range rawSets {
				sets[k] = v
			}
		}
		if rawBig, ok := rawMeta["big_nums"].(map[string]any); ok {
			for k, v := range rawBig {
				if s, ok := v.(string); ok {
					bigNums[k] = s
				}
			}
		} else if rawBig, ok := rawMeta["big_nums"].(map[string]string); ok {
			for k, v := range rawBig {
				bigNums[k] = v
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
				} else if arr, ok := v.([]string); ok {
					nsExact[k] = append([]string(nil), arr...)
				}
			}
		}
	}

	out := make(Item, len(fields))
	for k, v := range fields {
		if k == MetaFieldName || k == StrictRawFieldName || k == StrictVerFieldName || strings.HasPrefix(k, "_bridge_") {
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
			if ss, ok := extractStringSet(v); ok {
				return SSAV(dedupSortedStrings(ss)), nil
			}
		case "NS":
			if liveNums, liveIsStr, ok := extractNumberSet(v); ok {
				if exact, hasExact := nsExact[path]; hasExact && nsExactMatchesLive(exact, liveNums, liveIsStr) {
					return NSAV(dedupNumericStrings(exact)), nil
				}
				return NSAV(dedupNumericStrings(liveNums)), nil
			}
		case "BS":
			if bs, ok := extractBinarySet(v); ok {
				return BSAV(dedupByteSlices(bs)), nil
			}
		}
	}

	if exactNum, isBig := bigNums[path]; isBig {
		if s, ok := v.(string); ok && s == exactNum {
			return NumAV(exactNum), nil
		}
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
	case uint64:
		return NumAV(strconv.FormatUint(tv, 10)), nil
	case float64:
		return NumAV(FormatFloatGoG(tv)), nil
	case float32:
		return NumAV(FormatFloatGoG(float64(tv))), nil
	case json.Number:
		return NumAV(tv.String()), nil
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

// FormatFloatGoG formats a float64 using canonical Go 'g' shortest representation
// with -0.0 normalized to "0".
func FormatFloatGoG(f float64) string {
	if f == 0 {
		return "0"
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}

func dedupSortedStrings(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
}

func dedupNumericStrings(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, raw := range in {
		key, err := coretypes.EncodeELEN(raw)
		if err != nil {
			key = raw
		}
		if _, ok := seen[key]; !ok {
			seen[key] = struct{}{}
			out = append(out, raw)
		}
	}
	return out
}

func dedupByteSlices(in [][]byte) [][]byte {
	out := make([][]byte, 0, len(in))
	for _, b := range in {
		found := false
		for _, existing := range out {
			if bytes.Equal(existing, b) {
				found = true
				break
			}
		}
		if !found {
			cp := make([]byte, len(b))
			copy(cp, b)
			out = append(out, cp)
		}
	}
	return out
}

func extractStringSet(v any) ([]string, bool) {
	switch arr := v.(type) {
	case []string:
		if len(arr) == 0 {
			return nil, false
		}
		return append([]string(nil), arr...), true
	case []any:
		if len(arr) == 0 {
			return nil, false
		}
		ss := make([]string, 0, len(arr))
		for _, x := range arr {
			s, ok := x.(string)
			if !ok {
				return nil, false
			}
			ss = append(ss, s)
		}
		return ss, true
	default:
		return nil, false
	}
}

func extractNumberSet(v any) ([]string, []bool, bool) {
	arr, ok := v.([]any)
	if !ok || len(arr) == 0 {
		return nil, nil, false
	}
	nums := make([]string, 0, len(arr))
	isStr := make([]bool, 0, len(arr))
	for _, x := range arr {
		switch tv := x.(type) {
		case int:
			nums = append(nums, strconv.Itoa(tv))
			isStr = append(isStr, false)
		case int64:
			nums = append(nums, strconv.FormatInt(tv, 10))
			isStr = append(isStr, false)
		case uint64:
			nums = append(nums, strconv.FormatUint(tv, 10))
			isStr = append(isStr, false)
		case float64:
			if math.IsNaN(tv) || math.IsInf(tv, 0) {
				return nil, nil, false
			}
			nums = append(nums, FormatFloatGoG(tv))
			isStr = append(isStr, false)
		case float32:
			f := float64(tv)
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return nil, nil, false
			}
			nums = append(nums, FormatFloatGoG(f))
			isStr = append(isStr, false)
		case json.Number:
			s := tv.String()
			if coretypes.ValidateDecimal(s) != nil {
				return nil, nil, false
			}
			nums = append(nums, s)
			isStr = append(isStr, false)
		case string:
			if coretypes.ValidateDecimal(tv) != nil {
				return nil, nil, false
			}
			nums = append(nums, tv)
			isStr = append(isStr, true)
		default:
			return nil, nil, false
		}
	}
	return nums, isStr, true
}

func extractBinarySet(v any) ([][]byte, bool) {
	switch arr := v.(type) {
	case [][]byte:
		if len(arr) == 0 {
			return nil, false
		}
		return arr, true
	case []any:
		if len(arr) == 0 {
			return nil, false
		}
		bs := make([][]byte, 0, len(arr))
		for _, x := range arr {
			b, ok := x.([]byte)
			if !ok {
				return nil, false
			}
			bs = append(bs, b)
		}
		return bs, true
	default:
		return nil, false
	}
}

func nsExactMatchesLive(exact []string, liveNums []string, liveIsStr []bool) bool {
	if len(exact) == 0 || len(exact) != len(liveNums) {
		return false
	}
	for i := range exact {
		if liveIsStr[i] {
			if liveNums[i] != exact[i] {
				return false
			}
			continue
		}
		eExact, err1 := coretypes.EncodeELEN(exact[i])
		eLive, err2 := coretypes.EncodeELEN(liveNums[i])
		if err1 != nil || err2 != nil || eExact != eLive {
			return false
		}
	}
	return true
}

func parseLosslessFloat64(raw string) (float64, bool) {
	if !strings.ContainsAny(raw, ".eE") {
		return 0, false
	}
	f, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	if FormatFloatGoG(f) == raw {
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
	case uint64:
		return strconv.FormatUint(tv, 10)
	case int:
		return strconv.Itoa(tv)
	case float64:
		return FormatFloatGoG(tv)
	case string:
		return tv
	default:
		return fmt.Sprintf("%v", tv)
	}
}

// BatchValueToItem converts a zero-reflection batchcodec.Value (KindObject or
// KindRawJSON object) representing bilingual/native document fields into a
// DynamoDB Item, preserving >2^53 integers and _ddb_meta fidelity.
func BatchValueToItem(v batchcodec.Value, mode coretypes.SchemaMode) (Item, error) {
	if v.Kind == batchcodec.KindRawJSON {
		dec, err := batchcodec.DecodeJSONValue(v.Bytes)
		if err != nil {
			return nil, validationErr(fmt.Sprintf("invalid raw JSON document: %v", err))
		}
		v = dec
	}
	if v.Kind == batchcodec.KindNull {
		return nil, nil
	}
	if v.Kind != batchcodec.KindObject {
		return nil, validationErr(fmt.Sprintf("expected object document, got %s", v.Kind))
	}

	if mode == coretypes.SchemaModeStrictEnvelope {
		if rawVal, ok := v.Get(StrictRawFieldName); ok {
			if rawVal.Kind == batchcodec.KindRawJSON {
				dec, err := batchcodec.DecodeJSONValue(rawVal.Bytes)
				if err != nil {
					return nil, err
				}
				rawVal = dec
			}
			if rawVal.Kind == batchcodec.KindString {
				var item Item
				if err := json.Unmarshal([]byte(rawVal.Str), &item); err != nil {
					return nil, err
				}
				return item, nil
			}
		}
	}

	sets := make(map[string]string)
	bigNums := make(map[string]string)
	nsExact := make(map[string][]string)

	if metaVal, ok := v.Get(MetaFieldName); ok {
		if metaVal.Kind == batchcodec.KindRawJSON {
			if dec, err := batchcodec.DecodeJSONValue(metaVal.Bytes); err == nil {
				metaVal = dec
			}
		}
		if metaVal.Kind == batchcodec.KindObject {
			if setsVal, ok := metaVal.Get("sets"); ok && setsVal.Kind == batchcodec.KindObject {
				for _, f := range setsVal.Object {
					if f.Value.Kind == batchcodec.KindString {
						sets[f.Key] = f.Value.Str
					}
				}
			}
			if bigVal, ok := metaVal.Get("big_nums"); ok && bigVal.Kind == batchcodec.KindObject {
				for _, f := range bigVal.Object {
					if f.Value.Kind == batchcodec.KindString {
						bigNums[f.Key] = f.Value.Str
					}
				}
			}
			if nsVal, ok := metaVal.Get("ns_exact"); ok && nsVal.Kind == batchcodec.KindObject {
				for _, f := range nsVal.Object {
					if f.Value.Kind == batchcodec.KindArray {
						ss := make([]string, 0, len(f.Value.Array))
						for _, elem := range f.Value.Array {
							if elem.Kind == batchcodec.KindString {
								ss = append(ss, elem.Str)
							}
						}
						nsExact[f.Key] = ss
					}
				}
			}
		}
	}

	out := make(Item, len(v.Object))
	for _, f := range v.Object {
		if f.Key == MetaFieldName || f.Key == StrictRawFieldName || f.Key == StrictVerFieldName || strings.HasPrefix(f.Key, "_bridge_") {
			continue
		}
		av, err := batchValToAV(escapeMetaPathSegment(f.Key), f.Value, sets, bigNums, nsExact)
		if err != nil {
			return nil, err
		}
		out[f.Key] = av
	}
	return out, nil
}

func batchValToAV(path string, v batchcodec.Value, sets map[string]string, bigNums map[string]string, nsExact map[string][]string) (AttributeValue, error) {
	if v.Kind == batchcodec.KindRawJSON {
		rawTrim := strings.TrimSpace(string(v.Bytes))
		if isRawDecimalLiteral(rawTrim) {
			if _, isBig := bigNums[path]; !isBig && coretypes.ValidateDecimal(rawTrim) == nil {
				return NumAV(rawTrim), nil
			}
		}
		dec, err := batchcodec.DecodeJSONValue(v.Bytes)
		if err != nil {
			return AttributeValue{}, validationErr(fmt.Sprintf("invalid raw JSON value: %v", err))
		}
		v = dec
	}

	if setType, isSet := sets[path]; isSet {
		switch setType {
		case "SS":
			if v.Kind == batchcodec.KindArray && len(v.Array) > 0 {
				ss := make([]string, 0, len(v.Array))
				allStrings := true
				for _, el := range v.Array {
					if el.Kind != batchcodec.KindString {
						allStrings = false
						break
					}
					ss = append(ss, el.Str)
				}
				if allStrings {
					return SSAV(dedupSortedStrings(ss)), nil
				}
			}
		case "NS":
			if v.Kind == batchcodec.KindArray && len(v.Array) > 0 {
				liveNums := make([]string, 0, len(v.Array))
				liveIsStr := make([]bool, 0, len(v.Array))
				allNums := true
				for _, el := range v.Array {
					switch el.Kind {
					case batchcodec.KindInt64:
						liveNums = append(liveNums, strconv.FormatInt(el.Int64, 10))
						liveIsStr = append(liveIsStr, false)
					case batchcodec.KindUint64:
						liveNums = append(liveNums, strconv.FormatUint(el.Uint64, 10))
						liveIsStr = append(liveIsStr, false)
					case batchcodec.KindFloat64:
						if math.IsNaN(el.Float64) || math.IsInf(el.Float64, 0) {
							allNums = false
						} else {
							liveNums = append(liveNums, FormatFloatGoG(el.Float64))
							liveIsStr = append(liveIsStr, false)
						}
					case batchcodec.KindString:
						if coretypes.ValidateDecimal(el.Str) != nil {
							allNums = false
						} else {
							liveNums = append(liveNums, el.Str)
							liveIsStr = append(liveIsStr, true)
						}
					default:
						allNums = false
					}
					if !allNums {
						break
					}
				}
				if allNums {
					if exact, ok := nsExact[path]; ok && nsExactMatchesLive(exact, liveNums, liveIsStr) {
						return NSAV(dedupNumericStrings(exact)), nil
					}
					return NSAV(dedupNumericStrings(liveNums)), nil
				}
			}
		case "BS":
			if v.Kind == batchcodec.KindArray && len(v.Array) > 0 {
				bs := make([][]byte, 0, len(v.Array))
				allBytes := true
				for _, el := range v.Array {
					if el.Kind != batchcodec.KindBytes {
						allBytes = false
						break
					}
					cp := make([]byte, len(el.Bytes))
					copy(cp, el.Bytes)
					bs = append(bs, cp)
				}
				if allBytes {
					return BSAV(dedupByteSlices(bs)), nil
				}
			}
		}
	}

	if exactNum, isBig := bigNums[path]; isBig {
		if v.Kind == batchcodec.KindString && v.Str == exactNum {
			return NumAV(exactNum), nil
		}
	}

	switch v.Kind {
	case batchcodec.KindNull:
		return NullAV(), nil
	case batchcodec.KindBool:
		return BoolAV(v.Bool), nil
	case batchcodec.KindInt64:
		return NumAV(strconv.FormatInt(v.Int64, 10)), nil
	case batchcodec.KindUint64:
		return NumAV(strconv.FormatUint(v.Uint64, 10)), nil
	case batchcodec.KindFloat64:
		return NumAV(FormatFloatGoG(v.Float64)), nil
	case batchcodec.KindString:
		return StringAV(v.Str), nil
	case batchcodec.KindBytes:
		return BytesAV(v.Bytes), nil
	case batchcodec.KindArray:
		list := make([]AttributeValue, len(v.Array))
		for i, elem := range v.Array {
			av, err := batchValToAV(fmt.Sprintf("%s[%d]", path, i), elem, sets, bigNums, nsExact)
			if err != nil {
				return AttributeValue{}, err
			}
			list[i] = av
		}
		return ListAV(list), nil
	case batchcodec.KindObject:
		m := make(map[string]AttributeValue, len(v.Object))
		for _, f := range v.Object {
			av, err := batchValToAV(path+"."+escapeMetaPathSegment(f.Key), f.Value, sets, bigNums, nsExact)
			if err != nil {
				return AttributeValue{}, err
			}
			m[f.Key] = av
		}
		return MapAV(m), nil
	default:
		return AttributeValue{}, validationErr(fmt.Sprintf("unsupported batchcodec ValueKind %s", v.Kind))
	}
}

func isRawDecimalLiteral(s string) bool {
	if s == "" {
		return false
	}
	i := 0
	if s[0] == '-' {
		i++
	}
	if i >= len(s) {
		return false
	}
	hasDigit := false
	for ; i < len(s); i++ {
		c := s[i]
		if c >= '0' && c <= '9' {
			hasDigit = true
			continue
		}
		if c == '.' || c == 'e' || c == 'E' || c == '+' || c == '-' {
			continue
		}
		return false
	}
	return hasDigit
}

// BatchValueToWireItem converts a batchcodec.Value holding DynamoDB wire
// AttributeValue JSON objects (e.g. {"pk":{"S":"P0"},"n":{"N":"9007199254740993"}})
// into a DynamoDB Item without reflection.
func BatchValueToWireItem(v batchcodec.Value) (Item, error) {
	if v.Kind == batchcodec.KindRawJSON {
		dec, err := batchcodec.DecodeJSONValue(v.Bytes)
		if err != nil {
			return nil, validationErr(fmt.Sprintf("invalid raw JSON wire item: %v", err))
		}
		v = dec
	}
	if v.Kind == batchcodec.KindNull {
		return nil, nil
	}
	if v.Kind != batchcodec.KindObject {
		return nil, validationErr(fmt.Sprintf("expected wire item object, got %s", v.Kind))
	}
	out := make(Item, len(v.Object))
	for _, f := range v.Object {
		av, err := batchValToWireAV(f.Value)
		if err != nil {
			return nil, err
		}
		out[f.Key] = av
	}
	return out, nil
}

func batchValToWireAV(v batchcodec.Value) (AttributeValue, error) {
	if v.Kind == batchcodec.KindRawJSON {
		dec, err := batchcodec.DecodeJSONValue(v.Bytes)
		if err != nil {
			return AttributeValue{}, validationErr(fmt.Sprintf("invalid raw JSON AttributeValue: %v", err))
		}
		v = dec
	}
	if v.Kind != batchcodec.KindObject || len(v.Object) != 1 {
		return AttributeValue{}, validationErr("wire AttributeValue must be an object with exactly one type key")
	}
	f := v.Object[0]
	fv := f.Value
	if fv.Kind == batchcodec.KindRawJSON {
		dec, err := batchcodec.DecodeJSONValue(fv.Bytes)
		if err != nil {
			return AttributeValue{}, err
		}
		fv = dec
	}
	switch f.Key {
	case "S":
		if fv.Kind != batchcodec.KindString {
			return AttributeValue{}, validationErr("AttributeValue S must be a string")
		}
		return StringAV(fv.Str), nil
	case "N":
		if fv.Kind != batchcodec.KindString {
			return AttributeValue{}, validationErr("AttributeValue N must be a string")
		}
		return NumAV(fv.Str), nil
	case "B":
		switch fv.Kind {
		case batchcodec.KindBytes:
			return BytesAV(fv.Bytes), nil
		case batchcodec.KindString:
			dec, err := base64.StdEncoding.DecodeString(fv.Str)
			if err != nil {
				return AttributeValue{}, validationErr(fmt.Sprintf("invalid base64 in AttributeValue B: %v", err))
			}
			return BytesAV(dec), nil
		default:
			return AttributeValue{}, validationErr("AttributeValue B must be bytes or base64 string")
		}
	case "BOOL":
		if fv.Kind != batchcodec.KindBool {
			return AttributeValue{}, validationErr("AttributeValue BOOL must be a bool")
		}
		return BoolAV(fv.Bool), nil
	case "NULL":
		if fv.Kind != batchcodec.KindBool {
			return AttributeValue{}, validationErr("AttributeValue NULL must be a bool")
		}
		return NullAVWithValue(fv.Bool), nil
	case "L":
		if fv.Kind != batchcodec.KindArray {
			return AttributeValue{}, validationErr("AttributeValue L must be an array")
		}
		list := make([]AttributeValue, len(fv.Array))
		for i, el := range fv.Array {
			av, err := batchValToWireAV(el)
			if err != nil {
				return AttributeValue{}, err
			}
			list[i] = av
		}
		return ListAV(list), nil
	case "M":
		if fv.Kind != batchcodec.KindObject {
			return AttributeValue{}, validationErr("AttributeValue M must be an object")
		}
		m := make(map[string]AttributeValue, len(fv.Object))
		for _, mf := range fv.Object {
			av, err := batchValToWireAV(mf.Value)
			if err != nil {
				return AttributeValue{}, err
			}
			m[mf.Key] = av
		}
		return MapAV(m), nil
	case "SS":
		if fv.Kind != batchcodec.KindArray {
			return AttributeValue{}, validationErr("AttributeValue SS must be an array")
		}
		ss := make([]string, len(fv.Array))
		for i, el := range fv.Array {
			if el.Kind != batchcodec.KindString {
				return AttributeValue{}, validationErr("AttributeValue SS element must be string")
			}
			ss[i] = el.Str
		}
		return SSAV(ss), nil
	case "NS":
		if fv.Kind != batchcodec.KindArray {
			return AttributeValue{}, validationErr("AttributeValue NS must be an array")
		}
		ns := make([]string, len(fv.Array))
		for i, el := range fv.Array {
			if el.Kind != batchcodec.KindString {
				return AttributeValue{}, validationErr("AttributeValue NS element must be string")
			}
			ns[i] = el.Str
		}
		return NSAV(ns), nil
	case "BS":
		if fv.Kind != batchcodec.KindArray {
			return AttributeValue{}, validationErr("AttributeValue BS must be an array")
		}
		bs := make([][]byte, len(fv.Array))
		for i, el := range fv.Array {
			switch el.Kind {
			case batchcodec.KindBytes:
				cp := make([]byte, len(el.Bytes))
				copy(cp, el.Bytes)
				bs[i] = cp
			case batchcodec.KindString:
				dec, err := base64.StdEncoding.DecodeString(el.Str)
				if err != nil {
					return AttributeValue{}, validationErr(fmt.Sprintf("invalid base64 in AttributeValue BS: %v", err))
				}
				bs[i] = dec
			default:
				return AttributeValue{}, validationErr("AttributeValue BS element must be bytes or base64 string")
			}
		}
		return BSAV(bs), nil
	default:
		return AttributeValue{}, validationErr(fmt.Sprintf("unknown AttributeValue key %q", f.Key))
	}
}

// DocumentFieldsToBatchValue converts native document fields into a sorted
// zero-reflection batchcodec.Value without encoding to JSON.
func DocumentFieldsToBatchValue(fields map[string]any) (batchcodec.Value, error) {
	return batchcodec.ValueFromAny(fields)
}

// ItemToBatchValue converts a DynamoDB Item into a bilingual-native batchcodec.Value.
func ItemToBatchValue(item Item, mode coretypes.SchemaMode) (batchcodec.Value, error) {
	fields, err := ItemToDocumentFields(item, mode)
	if err != nil {
		return batchcodec.Value{}, err
	}
	return batchcodec.ValueFromAny(fields)
}

// ItemMatchesKey reports whether it contains every attribute in key with equal values.
func ItemMatchesKey(it Item, key Item) bool {
	for k, v := range key {
		iv, ok := it[k]
		if !ok || !AttributeValuesEqual(iv, v) {
			return false
		}
	}
	return len(key) > 0
}

// SortedUniqueFields returns sorted, deduplicated non-empty field names.
func SortedUniqueFields(fields []string) []string {
	if len(fields) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(fields))
	out := make([]string, 0, len(fields))
	for _, f := range fields {
		if f == "" {
			continue
		}
		if _, ok := seen[f]; !ok {
			seen[f] = struct{}{}
			out = append(out, f)
		}
	}
	sort.Strings(out)
	return out
}
