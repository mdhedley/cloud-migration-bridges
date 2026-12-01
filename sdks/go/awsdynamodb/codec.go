package awsdynamodb

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"sort"
	"strconv"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
)

const (
	MaxDynamoDBItemBytes = 400 * 1024
	StrictRawField       = "_ddb_raw"
	StrictVerField       = "_ddb_schema_v"
	DDBMetaField         = "_ddb_meta"
	elenExpOffset        = 500
	elenMaxDigits        = 38
	minDynamoDBExp       = -130
	maxDynamoDBExp       = 126
)

var (
	ErrValidation                  = errors.New("awsdynamodb: ValidationException")
	ErrConditionalCheckFailed      = errors.New("awsdynamodb: ConditionalCheckFailedException")
	ErrTransactionCanceled         = errors.New("awsdynamodb: TransactionCanceledException")
	ErrIdempotentParameterMismatch = errors.New("awsdynamodb: IdempotentParameterMismatchException")
)

type CancellationReason struct {
	Code    string
	Message string
	Item    Item
}

type BridgeError struct {
	Code                string
	Message             string
	HTTPStatus          int
	Sentinel            error
	Item                Item
	CancellationReasons []CancellationReason
}

func (e *BridgeError) Error() string { return e.Code + ": " + e.Message }
func (e *BridgeError) Unwrap() error { return e.Sentinel }

func validationErr(msg string) error {
	return &BridgeError{Code: "ValidationException", Message: msg, HTTPStatus: 400, Sentinel: ErrValidation}
}

// AttributeValue represents any of the 10 DynamoDB AttributeValue types.
type AttributeValue struct {
	S    *string
	N    *string
	B    []byte
	BOOL *bool
	NULL *bool
	L    []AttributeValue
	M    map[string]AttributeValue
	SS   []string
	NS   []string
	BS   [][]byte

	hasB, hasL, hasM, hasSS, hasNS, hasBS bool
}

type Item map[string]AttributeValue

func StringAV(s string) AttributeValue { return AttributeValue{S: &s} }
func NumAV(n string) AttributeValue    { return AttributeValue{N: &n} }
func BoolAV(b bool) AttributeValue     { return AttributeValue{BOOL: &b} }
func NullAV(v bool) AttributeValue     { return AttributeValue{NULL: &v} }
func BytesAV(b []byte) AttributeValue {
	cp := append([]byte(nil), b...)
	if cp == nil {
		cp = []byte{}
	}
	return AttributeValue{B: cp, hasB: true}
}
func ListAV(l []AttributeValue) AttributeValue {
	if l == nil {
		l = []AttributeValue{}
	}
	return AttributeValue{L: l, hasL: true}
}
func MapAV(m map[string]AttributeValue) AttributeValue {
	if m == nil {
		m = map[string]AttributeValue{}
	}
	return AttributeValue{M: m, hasM: true}
}
func SSAV(ss []string) AttributeValue { return AttributeValue{SS: ss, hasSS: true} }
func NSAV(ns []string) AttributeValue { return AttributeValue{NS: ns, hasNS: true} }
func BSAV(bs [][]byte) AttributeValue { return AttributeValue{BS: bs, hasBS: true} }

func (a AttributeValue) MarshalJSON() ([]byte, error) {
	return json.Marshal(a.toWireMap())
}

func (a AttributeValue) toWireMap() map[string]any {
	switch {
	case a.S != nil:
		return map[string]any{"S": *a.S}
	case a.N != nil:
		return map[string]any{"N": *a.N}
	case a.hasB || a.B != nil:
		return map[string]any{"B": base64.StdEncoding.EncodeToString(a.B)}
	case a.BOOL != nil:
		return map[string]any{"BOOL": *a.BOOL}
	case a.NULL != nil:
		return map[string]any{"NULL": *a.NULL}
	case a.hasL || a.L != nil:
		arr := make([]map[string]any, len(a.L))
		for i, el := range a.L {
			arr[i] = el.toWireMap()
		}
		return map[string]any{"L": arr}
	case a.hasM || a.M != nil:
		mm := make(map[string]any, len(a.M))
		for k, v := range a.M {
			mm[k] = v.toWireMap()
		}
		return map[string]any{"M": mm}
	case a.hasSS || a.SS != nil:
		return map[string]any{"SS": a.SS}
	case a.hasNS || a.NS != nil:
		return map[string]any{"NS": a.NS}
	case a.hasBS || a.BS != nil:
		arr := make([]string, len(a.BS))
		for i, b := range a.BS {
			arr[i] = base64.StdEncoding.EncodeToString(b)
		}
		return map[string]any{"BS": arr}
	default:
		return map[string]any{}
	}
}

func (a *AttributeValue) UnmarshalJSON(data []byte) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	for k, v := range raw {
		switch k {
		case "S":
			var s string
			if err := json.Unmarshal(v, &s); err != nil {
				return err
			}
			a.S = &s
		case "N":
			var s string
			if err := json.Unmarshal(v, &s); err != nil {
				return err
			}
			a.N = &s
		case "B":
			var s string
			if err := json.Unmarshal(v, &s); err != nil {
				return err
			}
			b, err := base64.StdEncoding.DecodeString(s)
			if err != nil {
				return err
			}
			a.B = b
			a.hasB = true
		case "BOOL":
			var b bool
			if err := json.Unmarshal(v, &b); err != nil {
				return err
			}
			a.BOOL = &b
		case "NULL":
			var b bool
			if err := json.Unmarshal(v, &b); err != nil {
				return err
			}
			a.NULL = &b
		case "L":
			var l []AttributeValue
			if err := json.Unmarshal(v, &l); err != nil {
				return err
			}
			a.L = l
			a.hasL = true
		case "M":
			var m map[string]AttributeValue
			if err := json.Unmarshal(v, &m); err != nil {
				return err
			}
			a.M = m
			a.hasM = true
		case "SS":
			var ss []string
			if err := json.Unmarshal(v, &ss); err != nil {
				return err
			}
			a.SS = ss
			a.hasSS = true
		case "NS":
			var ns []string
			if err := json.Unmarshal(v, &ns); err != nil {
				return err
			}
			a.NS = ns
			a.hasNS = true
		case "BS":
			var b64s []string
			if err := json.Unmarshal(v, &b64s); err != nil {
				return err
			}
			bs := make([][]byte, len(b64s))
			for i, item := range b64s {
				b, err := base64.StdEncoding.DecodeString(item)
				if err != nil {
					return err
				}
				bs[i] = b
			}
			a.BS = bs
			a.hasBS = true
		}
	}
	return nil
}

func isPlainSafeKey(s string) bool {
	if len(s) == 0 || len(s) > 256 {
		return false
	}
	if s == "." || s == ".." || (strings.HasPrefix(s, "__") && strings.HasSuffix(s, "__")) {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlnum := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
		if isAlnum || c == '_' || c == '-' || c == '#' || c == ':' || c == '@' || c == '.' {
			continue
		}
		return false
	}
	return true
}

// EncodeDocKeyComponent encodes PK / generic key string matching Stage 1 nosqlstore.EncodeDocKeyComponent.
func EncodeDocKeyComponent(input string) string {
	if isPlainSafeKey(input) {
		return input
	}
	return "~b64u~" + base64.RawURLEncoding.EncodeToString([]byte(input))
}

// EncodeOrderedStringKey encodes sort key string matching Stage 1 nosqlstore.EncodeOrderedStringKey.
func EncodeOrderedStringKey(input string) string {
	if isPlainSafeKey(input) {
		return input
	}
	return "~x~" + hex.EncodeToString([]byte(input))
}

// EncodeELEN converts a DynamoDB number string (up to 38 significant digits) into
// an order-preserving ASCII key matching Stage 1 nosqlstore.EncodeELEN.
func EncodeELEN(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", validationErr("empty number")
	}
	lower := strings.ToLower(s)
	if lower == "nan" || lower == "inf" || lower == "+inf" || lower == "-inf" || lower == "infinity" || lower == "+infinity" || lower == "-infinity" {
		return "", validationErr("non-finite number: " + raw)
	}

	neg := false
	switch s[0] {
	case '-':
		neg = true
		s = s[1:]
	case '+':
		s = s[1:]
	}
	if s == "" {
		return "", validationErr("invalid number: " + raw)
	}

	mantissa := s
	expAdj := 0
	if idx := strings.IndexAny(s, "eE"); idx >= 0 {
		mantissa = s[:idx]
		expStr := s[idx+1:]
		if mantissa == "" || expStr == "" {
			return "", validationErr("invalid exponent: " + raw)
		}
		eSign := 1
		if expStr[0] == '-' {
			eSign = -1
			expStr = expStr[1:]
		} else if expStr[0] == '+' {
			expStr = expStr[1:]
		}
		if expStr == "" {
			return "", validationErr("invalid exponent: " + raw)
		}
		for i := 0; i < len(expStr); i++ {
			if expStr[i] < '0' || expStr[i] > '9' {
				return "", validationErr("invalid exponent: " + raw)
			}
			expAdj = expAdj*10 + int(expStr[i]-'0')
			if expAdj > 10000 {
				return "", validationErr("exponent overflow: " + raw)
			}
		}
		expAdj *= eSign
	}

	dot := strings.IndexByte(mantissa, '.')
	var intPart, fracPart string
	if dot >= 0 {
		intPart = mantissa[:dot]
		fracPart = mantissa[dot+1:]
		if strings.IndexByte(fracPart, '.') >= 0 {
			return "", validationErr("invalid number: " + raw)
		}
	} else {
		intPart = mantissa
	}
	if intPart == "" && fracPart == "" {
		return "", validationErr("invalid number: " + raw)
	}
	for i := 0; i < len(intPart); i++ {
		if intPart[i] < '0' || intPart[i] > '9' {
			return "", validationErr("invalid number: " + raw)
		}
	}
	for i := 0; i < len(fracPart); i++ {
		if fracPart[i] < '0' || fracPart[i] > '9' {
			return "", validationErr("invalid number: " + raw)
		}
	}

	comb := intPart + fracPart
	lead := -1
	for i := 0; i < len(comb); i++ {
		if comb[i] != '0' {
			lead = i
			break
		}
	}
	if lead < 0 {
		return "1", nil
	}
	sig := strings.TrimRight(comb[lead:], "0")
	if len(sig) > elenMaxDigits {
		return "", validationErr("number exceeds 38 significant digits")
	}
	exp := expAdj + len(intPart) - lead
	if exp < minDynamoDBExp || exp > maxDynamoDBExp+1 {
		return "", validationErr("number exponent out of DynamoDB range")
	}
	shifted := exp + elenExpOffset
	if shifted < 0 || shifted > 999 {
		return "", validationErr("number exponent out of ELEN range")
	}
	if !neg {
		return fmt.Sprintf("2%03d%s", shifted, sig), nil
	}
	var out strings.Builder
	fmt.Fprintf(&out, "0%03d", 999-shifted)
	for i := 0; i < len(sig); i++ {
		out.WriteByte('0' + ('9' - sig[i]))
	}
	out.WriteByte('~')
	return out.String(), nil
}

func avByteSize(av AttributeValue) (int, error) {
	count := 0
	if av.S != nil {
		count++
	}
	if av.N != nil {
		count++
	}
	if av.hasB || av.B != nil {
		count++
	}
	if av.BOOL != nil {
		count++
	}
	if av.NULL != nil {
		count++
	}
	if av.hasL || av.L != nil {
		count++
	}
	if av.hasM || av.M != nil {
		count++
	}
	if av.hasSS || av.SS != nil {
		count++
	}
	if av.hasNS || av.NS != nil {
		count++
	}
	if av.hasBS || av.BS != nil {
		count++
	}
	if count != 1 {
		return 0, validationErr("AttributeValue must specify exactly one type")
	}
	switch {
	case av.S != nil:
		return len(*av.S), nil
	case av.N != nil:
		return len(*av.N), nil
	case av.hasB || av.B != nil:
		return len(av.B), nil
	case av.BOOL != nil:
		return 1, nil
	case av.NULL != nil:
		if !*av.NULL {
			return 0, validationErr("NULL attribute value cannot be false")
		}
		return 1, nil
	case av.hasL || av.L != nil:
		sum := 3
		for _, el := range av.L {
			n, err := avByteSize(el)
			if err != nil {
				return 0, err
			}
			sum += 1 + n
		}
		return sum, nil
	case av.hasM || av.M != nil:
		sum := 3
		for k, v := range av.M {
			n, err := avByteSize(v)
			if err != nil {
				return 0, err
			}
			sum += len(k) + n
		}
		return sum, nil
	case av.hasSS || av.SS != nil:
		if len(av.SS) == 0 {
			return 0, validationErr("An AttributeValue of type SS cannot be empty")
		}
		sum := 0
		for _, s := range av.SS {
			sum += len(s)
		}
		return sum, nil
	case av.hasNS || av.NS != nil:
		if len(av.NS) == 0 {
			return 0, validationErr("An AttributeValue of type NS cannot be empty")
		}
		sum := 0
		for _, n := range av.NS {
			sum += len(n)
		}
		return sum, nil
	case av.hasBS || av.BS != nil:
		if len(av.BS) == 0 {
			return 0, validationErr("An AttributeValue of type BS cannot be empty")
		}
		sum := 0
		for _, b := range av.BS {
			sum += len(b)
		}
		return sum, nil
	}
	return 0, validationErr("unsupported AttributeValue")
}

// ValidateItem validates AttributeValues and checks the 400 KiB item limit.
func ValidateItem(item Item, strictLimit bool) (int, error) {
	total := 0
	for k, v := range item {
		if k == "" {
			return 0, validationErr("Attribute name cannot be empty")
		}
		n, err := avByteSize(v)
		if err != nil {
			return 0, err
		}
		total += len(k) + n
	}
	if strictLimit && total > MaxDynamoDBItemBytes {
		return 0, validationErr(fmt.Sprintf("Item size %d exceeds %d bytes", total, MaxDynamoDBItemBytes))
	}
	return total, nil
}

// ItemToDocumentFields converts Item into Firestore document fields matching Stage 1 bilingual/strict rules.
func ItemToDocumentFields(item Item, mode core.SchemaMode, strictLimit bool) (map[string]any, error) {
	if _, err := ValidateItem(item, strictLimit); err != nil {
		return nil, err
	}
	if mode == core.StrictEnvelope {
		raw, err := json.Marshal(item)
		if err != nil {
			return nil, err
		}
		fields := map[string]any{
			StrictRawField: string(raw),
			StrictVerField: int64(1),
		}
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
		fields[k] = avToNative(k, av, sets, bigNums, nsExact)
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
		fields[DDBMetaField] = meta
	}
	return fields, nil
}

// DocumentFieldsToItem reconstructs Item from stored document fields.
func DocumentFieldsToItem(fields map[string]any) (Item, error) {
	if rawStr, ok := fields[StrictRawField].(string); ok {
		var it Item
		if err := json.Unmarshal([]byte(rawStr), &it); err != nil {
			return nil, err
		}
		return it, nil
	}

	sets := make(map[string]string)
	bigNums := make(map[string]string)
	nsExact := make(map[string][]string)

	if rawMeta, ok := fields[DDBMetaField].(map[string]any); ok {
		if rawSets, ok := rawMeta["sets"].(map[string]any); ok {
			for k, v := range rawSets {
				if s, ok := v.(string); ok {
					sets[k] = s
				}
			}
		} else if rawSets, ok := rawMeta["sets"].(map[string]string); ok {
			maps.Copy(sets, rawSets)
		}
		if rawBig, ok := rawMeta["big_nums"].(map[string]any); ok {
			for k, v := range rawBig {
				if s, ok := v.(string); ok {
					bigNums[k] = s
				}
			}
		} else if rawBig, ok := rawMeta["big_nums"].(map[string]string); ok {
			maps.Copy(bigNums, rawBig)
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
		if k == DDBMetaField || k == StrictRawField || k == StrictVerField || strings.HasPrefix(k, "_bridge_") {
			continue
		}
		out[k] = nativeToAV(k, v, sets, bigNums, nsExact)
	}
	return out, nil
}

func avToNative(path string, av AttributeValue, sets map[string]string, bigNums map[string]string, nsExact map[string][]string) any {
	switch {
	case av.S != nil:
		return *av.S
	case av.N != nil:
		raw := *av.N
		if i, err := strconv.ParseInt(raw, 10, 64); err == nil && strconv.FormatInt(i, 10) == raw {
			return i
		}
		if strings.Contains(raw, ".") && !strings.ContainsAny(raw, "eE") && len(raw) <= 15 {
			if f, err := strconv.ParseFloat(raw, 64); err == nil && strconv.FormatFloat(f, 'f', -1, 64) == raw {
				return f
			}
		}
		bigNums[path] = raw
		return raw
	case av.hasB || av.B != nil:
		return append([]byte(nil), av.B...)
	case av.BOOL != nil:
		return *av.BOOL
	case av.NULL != nil:
		return nil
	case av.hasL || av.L != nil:
		arr := make([]any, len(av.L))
		for i, el := range av.L {
			arr[i] = avToNative(fmt.Sprintf("%s[%d]", path, i), el, sets, bigNums, nsExact)
		}
		return arr
	case av.hasM || av.M != nil:
		mm := make(map[string]any, len(av.M))
		for k, v := range av.M {
			mm[k] = avToNative(path+"."+k, v, sets, bigNums, nsExact)
		}
		return mm
	case av.hasSS || av.SS != nil:
		sets[path] = "SS"
		dedup := slicesUniqueSorted(av.SS)
		out := make([]any, len(dedup))
		for i, s := range dedup {
			out[i] = s
		}
		return out
	case av.hasNS || av.NS != nil:
		sets[path] = "NS"
		dedup := slicesUniquePreserveOrder(av.NS)
		nsExact[path] = dedup
		out := make([]any, len(dedup))
		for i, raw := range dedup {
			if iv, err := strconv.ParseInt(raw, 10, 64); err == nil && strconv.FormatInt(iv, 10) == raw {
				out[i] = iv
			} else if strings.Contains(raw, ".") && !strings.ContainsAny(raw, "eE") && len(raw) <= 15 {
				if fv, err := strconv.ParseFloat(raw, 64); err == nil && strconv.FormatFloat(fv, 'f', -1, 64) == raw {
					out[i] = fv
				} else {
					out[i] = raw
				}
			} else {
				out[i] = raw
			}
		}
		return out
	case av.hasBS || av.BS != nil:
		sets[path] = "BS"
		out := make([]any, len(av.BS))
		for i, b := range av.BS {
			out[i] = append([]byte(nil), b...)
		}
		return out
	}
	return nil
}

func nativeToAV(path string, val any, sets map[string]string, bigNums map[string]string, nsExact map[string][]string) AttributeValue {
	if setType, isSet := sets[path]; isSet {
		switch setType {
		case "SS":
			var ss []string
			switch arr := val.(type) {
			case []any:
				for _, x := range arr {
					if s, ok := x.(string); ok {
						ss = append(ss, s)
					}
				}
			case []string:
				ss = append(ss, arr...)
			}
			sort.Strings(ss)
			return SSAV(ss)
		case "NS":
			if exact, ok := nsExact[path]; ok && len(exact) > 0 {
				return NSAV(append([]string(nil), exact...))
			}
			var ns []string
			if arr, ok := val.([]any); ok {
				for _, x := range arr {
					ns = append(ns, formatNativeNum(x))
				}
			}
			return NSAV(ns)
		case "BS":
			var bs [][]byte
			switch arr := val.(type) {
			case [][]byte:
				bs = arr
			case []any:
				for _, x := range arr {
					if b, ok := x.([]byte); ok {
						bs = append(bs, b)
					}
				}
			}
			return BSAV(bs)
		}
	}

	if exactNum, isBig := bigNums[path]; isBig {
		return NumAV(exactNum)
	}

	switch v := val.(type) {
	case nil:
		return NullAV(true)
	case bool:
		return BoolAV(v)
	case int64:
		return NumAV(strconv.FormatInt(v, 10))
	case int:
		return NumAV(strconv.Itoa(v))
	case float64:
		return NumAV(strconv.FormatFloat(v, 'g', -1, 64))
	case []byte:
		return BytesAV(v)
	case string:
		return StringAV(v)
	case []any:
		out := make([]AttributeValue, len(v))
		for i, el := range v {
			out[i] = nativeToAV(fmt.Sprintf("%s[%d]", path, i), el, sets, bigNums, nsExact)
		}
		return ListAV(out)
	case []string:
		out := make([]AttributeValue, len(v))
		for i, s := range v {
			out[i] = StringAV(s)
		}
		return ListAV(out)
	case map[string]any:
		out := make(map[string]AttributeValue, len(v))
		for k, mv := range v {
			out[k] = nativeToAV(path+"."+k, mv, sets, bigNums, nsExact)
		}
		return MapAV(out)
	default:
		return StringAV(fmt.Sprint(val))
	}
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
		return fmt.Sprint(tv)
	}
}

func slicesUniqueSorted(in []string) []string {
	out := slicesUniquePreserveOrder(in)
	sort.Strings(out)
	return out
}

func slicesUniquePreserveOrder(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	return out
}

func cloneItem(it Item) Item {
	out := make(Item, len(it))
	maps.Copy(out, it)
	return out
}
