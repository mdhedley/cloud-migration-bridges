package ddb

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"

	"github.com/fxamacker/cbor/v2"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

const (
	// MaxDynamoDBItemBytes is DynamoDB's strict 400 KiB item size limit.
	MaxDynamoDBItemBytes = 400 * 1024 // 409,600 bytes
)

// AttributeValue represents any of the 10 DynamoDB AttributeValue types.
// Only one field may be non-nil on a valid AttributeValue.
type AttributeValue struct {
	S    *string                   `json:"S,omitempty" cbor:"S,omitempty"`
	N    *string                   `json:"N,omitempty" cbor:"N,omitempty"`
	B    []byte                    `json:"B,omitempty" cbor:"B,omitempty"`
	BOOL *bool                     `json:"BOOL,omitempty" cbor:"BOOL,omitempty"`
	NULL *bool                     `json:"NULL,omitempty" cbor:"NULL,omitempty"`
	L    []AttributeValue          `json:"L,omitempty" cbor:"L,omitempty"`
	M    map[string]AttributeValue `json:"M,omitempty" cbor:"M,omitempty"`
	SS   []string                  `json:"SS,omitempty" cbor:"SS,omitempty"`
	NS   []string                  `json:"NS,omitempty" cbor:"NS,omitempty"`
	BS   [][]byte                  `json:"BS,omitempty" cbor:"BS,omitempty"`

	// Explicit presence flags distinguish empty slices/maps (e.g. {"B":""}, {"L":[]},
	// {"M":{}}, {"SS":[]}) from omitted fields during JSON/CBOR round-tripping.
	hasB  bool
	hasL  bool
	hasM  bool
	hasSS bool
	hasNS bool
	hasBS bool
}

// Item is a DynamoDB item or key attribute map.
type Item map[string]AttributeValue

// Constructors for clean Go usage.
func StringAV(s string) AttributeValue { return AttributeValue{S: &s} }
func NumAV(n string) AttributeValue    { return AttributeValue{N: &n} }
func BoolAV(b bool) AttributeValue     { return AttributeValue{BOOL: &b} }
func NullAV() AttributeValue           { t := true; return AttributeValue{NULL: &t} }
func BytesAV(b []byte) AttributeValue {
	cp := make([]byte, len(b))
	copy(cp, b)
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

// HasB reports whether B is set (including empty []byte{}).
func (a AttributeValue) HasB() bool { return a.hasB || a.B != nil }

// HasL reports whether L is set (including empty []).
func (a AttributeValue) HasL() bool { return a.hasL || a.L != nil }

// HasM reports whether M is set (including empty {}).
func (a AttributeValue) HasM() bool { return a.hasM || a.M != nil }

// HasSS reports whether SS is set.
func (a AttributeValue) HasSS() bool { return a.hasSS || a.SS != nil }

// HasNS reports whether NS is set.
func (a AttributeValue) HasNS() bool { return a.hasNS || a.NS != nil }

// HasBS reports whether BS is set.
func (a AttributeValue) HasBS() bool { return a.hasBS || a.BS != nil }

// TypeCode returns the DynamoDB type code ("S", "N", "B", "BOOL", "NULL", "L", "M", "SS", "NS", "BS").
func (a AttributeValue) TypeCode() string {
	switch {
	case a.S != nil:
		return "S"
	case a.N != nil:
		return "N"
	case a.HasB():
		return "B"
	case a.BOOL != nil:
		return "BOOL"
	case a.NULL != nil:
		return "NULL"
	case a.HasL():
		return "L"
	case a.HasM():
		return "M"
	case a.HasSS():
		return "SS"
	case a.HasNS():
		return "NS"
	case a.HasBS():
		return "BS"
	default:
		return ""
	}
}

func validationErr(msg string) error {
	return &errmap.DomainError{
		Kind:       errmap.KindInvalidArgument,
		Code:       "ValidationException",
		HTTPStatus: http.StatusBadRequest,
		Message:    msg,
	}
}

// ValidateAndNormalize validates an AttributeValue against DynamoDB rules and
// deduplicates SS/NS/BS sets.
func ValidateAndNormalize(av AttributeValue) (AttributeValue, error) {
	count := 0
	if av.S != nil {
		count++
	}
	if av.N != nil {
		count++
	}
	if av.HasB() {
		count++
	}
	if av.BOOL != nil {
		count++
	}
	if av.NULL != nil {
		count++
	}
	if av.HasL() {
		count++
	}
	if av.HasM() {
		count++
	}
	if av.HasSS() {
		count++
	}
	if av.HasNS() {
		count++
	}
	if av.HasBS() {
		count++
	}
	if count != 1 {
		return AttributeValue{}, validationErr(fmt.Sprintf("Supplied AttributeValue must contain exactly one type key, found %d", count))
	}

	if av.NULL != nil && !*av.NULL {
		return AttributeValue{}, validationErr("Invalid AttributeValue: NULL attribute value cannot be false")
	}

	if av.N != nil {
		if err := nosqlstore.ValidateDecimal(*av.N); err != nil {
			return AttributeValue{}, validationErr(fmt.Sprintf("Invalid number value %q: %v", *av.N, err))
		}
	}

	if av.HasSS() {
		if len(av.SS) == 0 {
			return AttributeValue{}, validationErr("An AttributeValue of type SS cannot be empty")
		}
		seen := make(map[string]struct{}, len(av.SS))
		dedup := make([]string, 0, len(av.SS))
		for _, s := range av.SS {
			if _, ok := seen[s]; !ok {
				seen[s] = struct{}{}
				dedup = append(dedup, s)
			}
		}
		sort.Strings(dedup)
		av.SS = dedup
		av.hasSS = true
	}

	if av.HasNS() {
		if len(av.NS) == 0 {
			return AttributeValue{}, validationErr("An AttributeValue of type NS cannot be empty")
		}
		seenELEN := make(map[string]struct{}, len(av.NS))
		type nsItem struct {
			raw  string
			elen string
		}
		items := make([]nsItem, 0, len(av.NS))
		for _, raw := range av.NS {
			elen, err := nosqlstore.EncodeELEN(raw)
			if err != nil {
				return AttributeValue{}, validationErr(fmt.Sprintf("Invalid number in NS %q: %v", raw, err))
			}
			if _, ok := seenELEN[elen]; !ok {
				seenELEN[elen] = struct{}{}
				items = append(items, nsItem{raw: raw, elen: elen})
			}
		}
		sort.Slice(items, func(i, j int) bool { return items[i].elen < items[j].elen })
		dedup := make([]string, len(items))
		for i, it := range items {
			dedup[i] = it.raw
		}
		av.NS = dedup
		av.hasNS = true
	}

	if av.HasBS() {
		if len(av.BS) == 0 {
			return AttributeValue{}, validationErr("An AttributeValue of type BS cannot be empty")
		}
		dedup := make([][]byte, 0, len(av.BS))
		for _, b := range av.BS {
			found := false
			for _, existing := range dedup {
				if bytes.Equal(existing, b) {
					found = true
					break
				}
			}
			if !found {
				cp := make([]byte, len(b))
				copy(cp, b)
				dedup = append(dedup, cp)
			}
		}
		av.BS = dedup
		av.hasBS = true
	}

	if av.HasL() {
		normList := make([]AttributeValue, len(av.L))
		for i, elem := range av.L {
			ne, err := ValidateAndNormalize(elem)
			if err != nil {
				return AttributeValue{}, err
			}
			normList[i] = ne
		}
		av.L = normList
		av.hasL = true
	}

	if av.HasM() {
		normMap := make(map[string]AttributeValue, len(av.M))
		for k, val := range av.M {
			nv, err := ValidateAndNormalize(val)
			if err != nil {
				return AttributeValue{}, err
			}
			normMap[k] = nv
		}
		av.M = normMap
		av.hasM = true
	}

	return av, nil
}

// ValidateAndNormalizeItem validates all attributes in item and returns a normalized copy.
func ValidateAndNormalizeItem(item Item) (Item, error) {
	if len(item) == 0 {
		return nil, validationErr("Item cannot be empty")
	}
	out := make(Item, len(item))
	for k, v := range item {
		nv, err := ValidateAndNormalize(v)
		if err != nil {
			return nil, err
		}
		out[k] = nv
	}
	return out, nil
}

// CalculateItemSizeBytes calculates the DynamoDB wire/storage item byte size.
func CalculateItemSizeBytes(item Item) int {
	total := 0
	for k, v := range item {
		total += len(k) + attrValueSizeBytes(v)
	}
	return total
}

func attrValueSizeBytes(av AttributeValue) int {
	switch {
	case av.S != nil:
		return len(*av.S)
	case av.N != nil:
		return len(*av.N)
	case av.HasB():
		return len(av.B)
	case av.BOOL != nil, av.NULL != nil:
		return 1
	case av.HasL():
		sz := 3
		for _, elem := range av.L {
			sz += 1 + attrValueSizeBytes(elem)
		}
		return sz
	case av.HasM():
		sz := 3
		for k, val := range av.M {
			sz += 1 + len(k) + attrValueSizeBytes(val)
		}
		return sz
	case av.HasSS():
		sz := 0
		for _, s := range av.SS {
			sz += len(s)
		}
		return sz
	case av.HasNS():
		sz := 0
		for _, n := range av.NS {
			sz += len(n)
		}
		return sz
	case av.HasBS():
		sz := 0
		for _, b := range av.BS {
			sz += len(b)
		}
		return sz
	default:
		return 0
	}
}

// MarshalJSON implements DynamoDB JSON 1.0 serialization (Base64 for B and BS).
func (a AttributeValue) MarshalJSON() ([]byte, error) {
	m := make(map[string]any, 1)
	switch {
	case a.S != nil:
		m["S"] = *a.S
	case a.N != nil:
		m["N"] = *a.N
	case a.HasB():
		m["B"] = base64.StdEncoding.EncodeToString(a.B)
	case a.BOOL != nil:
		m["BOOL"] = *a.BOOL
	case a.NULL != nil:
		m["NULL"] = *a.NULL
	case a.HasL():
		if a.L == nil {
			m["L"] = []AttributeValue{}
		} else {
			m["L"] = a.L
		}
	case a.HasM():
		if a.M == nil {
			m["M"] = map[string]AttributeValue{}
		} else {
			m["M"] = a.M
		}
	case a.HasSS():
		if a.SS == nil {
			m["SS"] = []string{}
		} else {
			m["SS"] = a.SS
		}
	case a.HasNS():
		if a.NS == nil {
			m["NS"] = []string{}
		} else {
			m["NS"] = a.NS
		}
	case a.HasBS():
		encoded := make([]string, len(a.BS))
		for i, b := range a.BS {
			encoded[i] = base64.StdEncoding.EncodeToString(b)
		}
		m["BS"] = encoded
	}
	return json.Marshal(m)
}

// UnmarshalJSON implements DynamoDB JSON 1.0 deserialization (accepting empty strings for B).
func (a *AttributeValue) UnmarshalJSON(data []byte) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	*a = AttributeValue{}
	for k, v := range raw {
		switch k {
		case "S":
			var s string
			if err := json.Unmarshal(v, &s); err != nil {
				return err
			}
			a.S = &s
		case "N":
			var n string
			if err := json.Unmarshal(v, &n); err != nil {
				return err
			}
			a.N = &n
		case "B":
			var b64 string
			if err := json.Unmarshal(v, &b64); err != nil {
				return err
			}
			dec, err := base64.StdEncoding.DecodeString(b64)
			if err != nil {
				return err
			}
			if dec == nil {
				dec = []byte{}
			}
			a.B = dec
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
			if l == nil {
				l = []AttributeValue{}
			}
			a.L = l
			a.hasL = true
		case "M":
			var m map[string]AttributeValue
			if err := json.Unmarshal(v, &m); err != nil {
				return err
			}
			if m == nil {
				m = map[string]AttributeValue{}
			}
			a.M = m
			a.hasM = true
		case "SS":
			var ss []string
			if err := json.Unmarshal(v, &ss); err != nil {
				return err
			}
			if ss == nil {
				ss = []string{}
			}
			a.SS = ss
			a.hasSS = true
		case "NS":
			var ns []string
			if err := json.Unmarshal(v, &ns); err != nil {
				return err
			}
			if ns == nil {
				ns = []string{}
			}
			a.NS = ns
			a.hasNS = true
		case "BS":
			var b64s []string
			if err := json.Unmarshal(v, &b64s); err != nil {
				return err
			}
			bs := make([][]byte, len(b64s))
			for i, s := range b64s {
				dec, err := base64.StdEncoding.DecodeString(s)
				if err != nil {
					return err
				}
				if dec == nil {
					dec = []byte{}
				}
				bs[i] = dec
			}
			a.BS = bs
			a.hasBS = true
		default:
			return fmt.Errorf("unknown AttributeValue key %q", k)
		}
	}
	return nil
}

// MarshalCBOR encodes AttributeValue using Smithy rpc-v2-cbor (raw bstr for B/BS).
func (a AttributeValue) MarshalCBOR() ([]byte, error) {
	m := make(map[string]any, 1)
	switch {
	case a.S != nil:
		m["S"] = *a.S
	case a.N != nil:
		m["N"] = *a.N
	case a.HasB():
		if a.B == nil {
			m["B"] = []byte{}
		} else {
			m["B"] = a.B
		}
	case a.BOOL != nil:
		m["BOOL"] = *a.BOOL
	case a.NULL != nil:
		m["NULL"] = *a.NULL
	case a.HasL():
		if a.L == nil {
			m["L"] = []AttributeValue{}
		} else {
			m["L"] = a.L
		}
	case a.HasM():
		if a.M == nil {
			m["M"] = map[string]AttributeValue{}
		} else {
			m["M"] = a.M
		}
	case a.HasSS():
		if a.SS == nil {
			m["SS"] = []string{}
		} else {
			m["SS"] = a.SS
		}
	case a.HasNS():
		if a.NS == nil {
			m["NS"] = []string{}
		} else {
			m["NS"] = a.NS
		}
	case a.HasBS():
		if a.BS == nil {
			m["BS"] = [][]byte{}
		} else {
			m["BS"] = a.BS
		}
	}
	return cbor.Marshal(m)
}

// UnmarshalCBOR decodes AttributeValue from Smithy rpc-v2-cbor (raw bstr for B/BS).
func (a *AttributeValue) UnmarshalCBOR(data []byte) error {
	var raw map[string]cbor.RawMessage
	if err := cbor.Unmarshal(data, &raw); err != nil {
		return err
	}
	*a = AttributeValue{}
	for k, v := range raw {
		switch k {
		case "S":
			var s string
			if err := cbor.Unmarshal(v, &s); err != nil {
				return err
			}
			a.S = &s
		case "N":
			var n string
			if err := cbor.Unmarshal(v, &n); err != nil {
				return err
			}
			a.N = &n
		case "B":
			var b []byte
			if err := cbor.Unmarshal(v, &b); err != nil {
				return err
			}
			if b == nil {
				b = []byte{}
			}
			a.B = b
			a.hasB = true
		case "BOOL":
			var b bool
			if err := cbor.Unmarshal(v, &b); err != nil {
				return err
			}
			a.BOOL = &b
		case "NULL":
			var b bool
			if err := cbor.Unmarshal(v, &b); err != nil {
				return err
			}
			a.NULL = &b
		case "L":
			var l []AttributeValue
			if err := cbor.Unmarshal(v, &l); err != nil {
				return err
			}
			if l == nil {
				l = []AttributeValue{}
			}
			a.L = l
			a.hasL = true
		case "M":
			var m map[string]AttributeValue
			if err := cbor.Unmarshal(v, &m); err != nil {
				return err
			}
			if m == nil {
				m = map[string]AttributeValue{}
			}
			a.M = m
			a.hasM = true
		case "SS":
			var ss []string
			if err := cbor.Unmarshal(v, &ss); err != nil {
				return err
			}
			if ss == nil {
				ss = []string{}
			}
			a.SS = ss
			a.hasSS = true
		case "NS":
			var ns []string
			if err := cbor.Unmarshal(v, &ns); err != nil {
				return err
			}
			if ns == nil {
				ns = []string{}
			}
			a.NS = ns
			a.hasNS = true
		case "BS":
			var bs [][]byte
			if err := cbor.Unmarshal(v, &bs); err != nil {
				return err
			}
			if bs == nil {
				bs = [][]byte{}
			}
			a.BS = bs
			a.hasBS = true
		default:
			return errors.New("unknown AttributeValue CBOR key: " + k)
		}
	}
	return nil
}

// ItemToWireMap converts an Item to map[string]any with JSON-compatible B/BS encoding
// (used for errmap.DomainError.Item and CancellationReasons).
func ItemToWireMap(item Item) map[string]any {
	if item == nil {
		return nil
	}
	raw, err := json.Marshal(item)
	if err != nil {
		return nil
	}
	var out map[string]any
	_ = json.Unmarshal(raw, &out)
	return out
}

// CloneItem returns a deep copy of item.
func CloneItem(item Item) Item {
	if item == nil {
		return nil
	}
	out := make(Item, len(item))
	for k, v := range item {
		out[k] = CloneAV(v)
	}
	return out
}

// CloneAV returns a deep copy of av.
func CloneAV(av AttributeValue) AttributeValue {
	cp := av
	if av.S != nil {
		s := *av.S
		cp.S = &s
	}
	if av.N != nil {
		n := *av.N
		cp.N = &n
	}
	if av.HasB() {
		b := make([]byte, len(av.B))
		copy(b, av.B)
		cp.B = b
		cp.hasB = true
	}
	if av.BOOL != nil {
		b := *av.BOOL
		cp.BOOL = &b
	}
	if av.NULL != nil {
		b := *av.NULL
		cp.NULL = &b
	}
	if av.HasL() {
		l := make([]AttributeValue, len(av.L))
		for i, x := range av.L {
			l[i] = CloneAV(x)
		}
		cp.L = l
		cp.hasL = true
	}
	if av.HasM() {
		m := make(map[string]AttributeValue, len(av.M))
		for k, x := range av.M {
			m[k] = CloneAV(x)
		}
		cp.M = m
		cp.hasM = true
	}
	if av.HasSS() {
		ss := make([]string, len(av.SS))
		copy(ss, av.SS)
		cp.SS = ss
		cp.hasSS = true
	}
	if av.HasNS() {
		ns := make([]string, len(av.NS))
		copy(ns, av.NS)
		cp.NS = ns
		cp.hasNS = true
	}
	if av.HasBS() {
		bs := make([][]byte, len(av.BS))
		for i, b := range av.BS {
			bc := make([]byte, len(b))
			copy(bc, b)
			bs[i] = bc
		}
		cp.BS = bs
		cp.hasBS = true
	}
	return cp
}

// AttributeValuesEqual tests semantic equality of two AttributeValues.
func AttributeValuesEqual(a, b AttributeValue) bool {
	if a.TypeCode() != b.TypeCode() {
		return false
	}
	switch a.TypeCode() {
	case "S":
		return *a.S == *b.S
	case "N":
		cmp, err := nosqlstore.CompareDecimal(*a.N, *b.N)
		return err == nil && cmp == 0
	case "B":
		return bytes.Equal(a.B, b.B)
	case "BOOL":
		return *a.BOOL == *b.BOOL
	case "NULL":
		return *a.NULL == *b.NULL
	case "L":
		if len(a.L) != len(b.L) {
			return false
		}
		for i := range a.L {
			if !AttributeValuesEqual(a.L[i], b.L[i]) {
				return false
			}
		}
		return true
	case "M":
		if len(a.M) != len(b.M) {
			return false
		}
		for k, v := range a.M {
			bv, ok := b.M[k]
			if !ok || !AttributeValuesEqual(v, bv) {
				return false
			}
		}
		return true
	case "SS":
		if len(a.SS) != len(b.SS) {
			return false
		}
		sa := append([]string(nil), a.SS...)
		sb := append([]string(nil), b.SS...)
		sort.Strings(sa)
		sort.Strings(sb)
		for i := range sa {
			if sa[i] != sb[i] {
				return false
			}
		}
		return true
	case "NS":
		if len(a.NS) != len(b.NS) {
			return false
		}
		ea := make([]string, len(a.NS))
		eb := make([]string, len(b.NS))
		for i := range a.NS {
			ea[i], _ = nosqlstore.EncodeELEN(a.NS[i])
			eb[i], _ = nosqlstore.EncodeELEN(b.NS[i])
		}
		sort.Strings(ea)
		sort.Strings(eb)
		for i := range ea {
			if ea[i] != eb[i] {
				return false
			}
		}
		return true
	case "BS":
		if len(a.BS) != len(b.BS) {
			return false
		}
		for _, ab := range a.BS {
			found := false
			for _, bb := range b.BS {
				if bytes.Equal(ab, bb) {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true
	default:
		return false
	}
}
