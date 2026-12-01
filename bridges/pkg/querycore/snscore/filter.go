package snscore

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net/netip"
	"sort"
	"strconv"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/batchcodec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
)

const (
	// MaxPubSubFilterBytes is GCP Pub/Sub's subscription filter expression byte limit.
	MaxPubSubFilterBytes = 256

	// DefaultFilterCacheCapacity is the bounded LRU cache size for parsed
	// FilterPolicy ASTs and compiled Pub/Sub filter strings (Speedup #2).
	DefaultFilterCacheCapacity = 512

	maxDecimalExponent = 10000
)

type filterCacheKey struct {
	policyJSON string
	scope      string
}

type compiledFilterEntry struct {
	expr string
	ok   bool
}

// FilterCache is a goroutine-safe bounded LRU cache (Speedup #2) storing
// parsed/validated FilterPolicy instances and compiled Pub/Sub filter strings
// keyed by (policyJSON, scope).
type FilterCache struct {
	parsed   *coretypes.LRUCache[filterCacheKey, *FilterPolicy]
	compiled *coretypes.LRUCache[filterCacheKey, compiledFilterEntry]
}

// NewFilterCache creates a bounded FilterCache. Non-positive capacity defaults
// to DefaultFilterCacheCapacity (512).
func NewFilterCache(capacity int) *FilterCache {
	if capacity <= 0 {
		capacity = DefaultFilterCacheCapacity
	}
	return &FilterCache{
		parsed:   coretypes.NewLRUCache[filterCacheKey, *FilterPolicy](capacity),
		compiled: coretypes.NewLRUCache[filterCacheKey, compiledFilterEntry](capacity),
	}
}

// Cap returns the capacity of each underlying LRU cache.
func (c *FilterCache) Cap() int {
	return c.parsed.Cap()
}

// ParsedLen returns the number of cached parsed FilterPolicy entries.
func (c *FilterCache) ParsedLen() int {
	return c.parsed.Len()
}

// CompiledLen returns the number of cached compiled Pub/Sub filter entries.
func (c *FilterCache) CompiledLen() int {
	return c.compiled.Len()
}

// Clear empties both parsed and compiled caches.
func (c *FilterCache) Clear() {
	c.parsed.Clear()
	c.compiled.Clear()
}

var defaultFilterCache = NewFilterCache(DefaultFilterCacheCapacity)

// FilterPolicy represents a parsed SNS FilterPolicy JSON object.
type FilterPolicy struct {
	Raw   string
	Scope string // "MessageAttributes" (default) | "MessageBody"
	root  map[string]any
}

// FilterMessage represents a single message evaluated in EvalFilterPolicyBatch.
type FilterMessage struct {
	Body       string
	Attributes map[string]MessageAttribute
}

// ParseFilterPolicy parses and validates an SNS FilterPolicy JSON string using
// the bounded package-level LRU cache. Empty policyJSON returns (nil, nil).
func ParseFilterPolicy(policyJSON, scope string) (*FilterPolicy, error) {
	return defaultFilterCache.ParseFilterPolicy(policyJSON, scope)
}

// ParseFilterPolicy parses and validates an SNS FilterPolicy JSON string using c.
func (c *FilterCache) ParseFilterPolicy(policyJSON, scope string) (*FilterPolicy, error) {
	trimmed := strings.TrimSpace(policyJSON)
	if trimmed == "" {
		return nil, nil
	}
	if scope == "" {
		scope = "MessageAttributes"
	}
	if scope != "MessageAttributes" && scope != "MessageBody" {
		return nil, coretypes.NewBadRequestError("InvalidParameterValue", fmt.Sprintf("invalid FilterPolicyScope %q", scope))
	}

	key := filterCacheKey{policyJSON: trimmed, scope: scope}
	if cached, ok := c.parsed.Get(key); ok {
		return cached, nil
	}

	root, err := decodeJSONObjectBytes([]byte(trimmed))
	if err != nil {
		return nil, coretypes.NewBadRequestError("InvalidParameterValue", fmt.Sprintf("invalid FilterPolicy JSON: %v", err))
	}
	fp := &FilterPolicy{
		Raw:   trimmed,
		Scope: scope,
		root:  root,
	}
	c.parsed.Put(key, fp)
	return fp, nil
}

// Match evaluates whether a published message matches this FilterPolicy.
func (fp *FilterPolicy) Match(body string, attrs map[string]MessageAttribute) bool {
	if fp == nil || len(fp.root) == 0 {
		return true
	}
	if fp.Scope == "MessageBody" {
		return fp.MatchBodyBytes([]byte(body))
	}
	return evalPolicyMapAttrs(fp.root, attrs)
}

// MatchBodyBytes evaluates a MessageBody-scoped FilterPolicy directly against
// raw UTF-8 JSON body bytes without unnecessary string allocations.
func (fp *FilterPolicy) MatchBodyBytes(body []byte) bool {
	if fp == nil || len(fp.root) == 0 {
		return true
	}
	bodyObj, err := decodeJSONObjectBytes(body)
	if err != nil {
		return false
	}
	return evalPolicyMapBody(fp.root, bodyObj)
}

// EvalFilterPolicy parses/fetches the cached FilterPolicy and evaluates it
// against a single message. Returns (false, *coretypes.QueryError) on invalid
// policy JSON or scope.
func EvalFilterPolicy(policyJSON, scope, body string, attrs map[string]MessageAttribute) (bool, error) {
	fp, err := ParseFilterPolicy(policyJSON, scope)
	if err != nil {
		return false, err
	}
	return fp.Match(body, attrs), nil
}

// MatchesFilterPolicy is a convenience wrapper returning true iff policyJSON is
// valid and matches the message.
func MatchesFilterPolicy(policyJSON string, attrs map[string]MessageAttribute, body, scope string) bool {
	matched, err := EvalFilterPolicy(policyJSON, scope, body, attrs)
	return err == nil && matched
}

// EvalFilterPolicyBatch parses/fetches the cached FilterPolicy once and evaluates
// all messages, returning the 0-based indices of matching messages.
func EvalFilterPolicyBatch(policyJSON, scope string, messages []FilterMessage) ([]int32, error) {
	fp, err := ParseFilterPolicy(policyJSON, scope)
	if err != nil {
		return nil, err
	}
	matched := make([]int32, 0, len(messages))
	for i := range messages {
		if fp.Match(messages[i].Body, messages[i].Attributes) {
			matched = append(matched, int32(i))
		}
	}
	return matched, nil
}

// EvalFilterPolicyBatchValues evaluates a batch of zero-reflection batchcodec.Value
// objects (each containing optional "body"/"messageBody" and "attributes"/"messageAttributes")
// against policyJSON and returns the 0-based indices of matching messages.
func EvalFilterPolicyBatchValues(policyJSON, scope string, docs []batchcodec.Value) ([]int32, error) {
	fp, err := ParseFilterPolicy(policyJSON, scope)
	if err != nil {
		return nil, err
	}
	matched := make([]int32, 0, len(docs))
	for i := range docs {
		if fp == nil || len(fp.root) == 0 {
			matched = append(matched, int32(i))
			continue
		}
		if fp.Scope == "MessageBody" {
			bodyVal, ok := lookupFieldFold(docs[i], "body", "messageBody", "Body", "MessageBody")
			if !ok {
				continue
			}
			var rawBody []byte
			switch bodyVal.Kind {
			case batchcodec.KindRawJSON:
				rawBody = bodyVal.Bytes
			case batchcodec.KindString:
				rawBody = []byte(bodyVal.Str)
			case batchcodec.KindObject:
				var encErr error
				rawBody, encErr = batchcodec.EncodeJSONValue(bodyVal)
				if encErr != nil {
					continue
				}
			default:
				continue
			}
			if fp.MatchBodyBytes(rawBody) {
				matched = append(matched, int32(i))
			}
			continue
		}

		attrsVal, ok := lookupFieldFold(docs[i], "attributes", "messageAttributes", "Attributes", "MessageAttributes")
		var attrs map[string]MessageAttribute
		if ok {
			attrs = decodeBatchAttributes(attrsVal)
		}
		if evalPolicyMapAttrs(fp.root, attrs) {
			matched = append(matched, int32(i))
		}
	}
	return matched, nil
}

func lookupFieldFold(v batchcodec.Value, keys ...string) (batchcodec.Value, bool) {
	if v.Kind != batchcodec.KindObject {
		return batchcodec.Value{}, false
	}
	for _, k := range keys {
		if fv, ok := v.Get(k); ok {
			return fv, true
		}
	}
	return batchcodec.Value{}, false
}

func decodeBatchAttributes(v batchcodec.Value) map[string]MessageAttribute {
	if v.Kind == batchcodec.KindRawJSON {
		var err error
		v, err = batchcodec.DecodeJSONValue(v.Bytes)
		if err != nil {
			return nil
		}
	}
	if v.Kind != batchcodec.KindObject || len(v.Object) == 0 {
		return nil
	}
	out := make(map[string]MessageAttribute, len(v.Object))
	for _, f := range v.Object {
		attrVal := f.Value
		if attrVal.Kind == batchcodec.KindRawJSON {
			if decoded, err := batchcodec.DecodeJSONValue(attrVal.Bytes); err == nil {
				attrVal = decoded
			}
		}
		switch attrVal.Kind {
		case batchcodec.KindObject:
			var ma MessageAttribute
			if dt, ok := lookupFieldFold(attrVal, "DataType", "dataType", "Type", "type"); ok && dt.Kind == batchcodec.KindString {
				ma.DataType = dt.Str
			}
			if sv, ok := lookupFieldFold(attrVal, "StringValue", "stringValue", "Value", "value"); ok {
				switch sv.Kind {
				case batchcodec.KindString:
					ma.StringValue = sv.Str
				case batchcodec.KindInt64:
					ma.StringValue = strconv.FormatInt(sv.Int64, 10)
				case batchcodec.KindUint64:
					ma.StringValue = strconv.FormatUint(sv.Uint64, 10)
				case batchcodec.KindFloat64:
					ma.StringValue = strconv.FormatFloat(sv.Float64, 'g', -1, 64)
				case batchcodec.KindBool:
					ma.StringValue = strconv.FormatBool(sv.Bool)
				case batchcodec.KindRawJSON:
					ma.StringValue = string(sv.Bytes)
				}
			}
			if bv, ok := lookupFieldFold(attrVal, "BinaryValue", "binaryValue"); ok && bv.Kind == batchcodec.KindBytes {
				ma.BinaryValue = bv.Bytes
			}
			if ma.DataType == "" {
				ma.DataType = "String"
			}
			out[f.Key] = ma
		case batchcodec.KindString:
			out[f.Key] = MessageAttribute{DataType: "String", StringValue: attrVal.Str}
		case batchcodec.KindInt64:
			out[f.Key] = MessageAttribute{DataType: "Number", StringValue: strconv.FormatInt(attrVal.Int64, 10)}
		case batchcodec.KindUint64:
			out[f.Key] = MessageAttribute{DataType: "Number", StringValue: strconv.FormatUint(attrVal.Uint64, 10)}
		case batchcodec.KindFloat64:
			out[f.Key] = MessageAttribute{DataType: "Number", StringValue: strconv.FormatFloat(attrVal.Float64, 'g', -1, 64)}
		case batchcodec.KindBool:
			out[f.Key] = MessageAttribute{DataType: "String", StringValue: strconv.FormatBool(attrVal.Bool)}
		}
	}
	return out
}

func decodeJSONObjectBytes(raw []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var root any
	if err := dec.Decode(&root); err != nil {
		return nil, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, errors.New("trailing tokens in JSON")
	}
	obj, ok := root.(map[string]any)
	if !ok || obj == nil {
		return nil, errors.New("expected JSON object")
	}
	return obj, nil
}

func evalPolicyMapAttrs(policy map[string]any, attrs map[string]MessageAttribute) bool {
	for key, ruleRaw := range policy {
		if key == "$or" {
			branches, ok := ruleRaw.([]any)
			if !ok || len(branches) == 0 {
				return false
			}
			matchedBranch := false
			for _, b := range branches {
				bm, ok := b.(map[string]any)
				if ok && evalPolicyMapAttrs(bm, attrs) {
					matchedBranch = true
					break
				}
			}
			if !matchedBranch {
				return false
			}
			continue
		}

		matchers, ok := ruleRaw.([]any)
		if !ok {
			return false
		}
		attr, exists := attrs[key]
		if !evalMatcherList(matchers, exists, attr) {
			return false
		}
	}
	return true
}

func evalPolicyMapBody(policy map[string]any, body map[string]any) bool {
	for key, ruleRaw := range policy {
		if key == "$or" {
			branches, ok := ruleRaw.([]any)
			if !ok || len(branches) == 0 {
				return false
			}
			matchedBranch := false
			for _, b := range branches {
				bm, ok := b.(map[string]any)
				if ok && evalPolicyMapBody(bm, body) {
					matchedBranch = true
					break
				}
			}
			if !matchedBranch {
				return false
			}
			continue
		}

		val, exists := body[key]
		if nested, ok := ruleRaw.(map[string]any); ok {
			if !exists {
				if !evalPolicyMapBody(nested, map[string]any{}) {
					return false
				}
				continue
			}
			if !evalNestedBody(nested, val) {
				return false
			}
			continue
		}

		matchers, ok := ruleRaw.([]any)
		if !ok {
			return false
		}
		if !evalBodyValueMatchers(matchers, exists, val) {
			return false
		}
	}
	return true
}

func evalNestedBody(nested map[string]any, val any) bool {
	switch tv := val.(type) {
	case map[string]any:
		return evalPolicyMapBody(nested, tv)
	case []any:
		for _, elem := range tv {
			if evalNestedBody(nested, elem) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func evalBodyValueMatchers(matchers []any, exists bool, val any) bool {
	// If val is a JSON array (SNS MessageBody / EventBridge array matching), match if any element matches.
	if arr, isArr := val.([]any); exists && isArr {
		if len(arr) == 0 {
			return evalBodyScalarMatchers(matchers, false, nil)
		}
		for _, elem := range arr {
			if evalBodyValueMatchers(matchers, true, elem) {
				return true
			}
		}
		return false
	}
	return evalBodyScalarMatchers(matchers, exists, val)
}

func evalBodyScalarMatchers(matchers []any, exists bool, val any) bool {
	if exists && val == nil {
		for _, m := range matchers {
			if m == nil {
				return true
			}
			if op, ok := m.(map[string]any); ok {
				if rawEx, hasEx := op["exists"]; hasEx {
					if want, ok := rawEx.(bool); ok && want {
						return true
					}
				}
			}
		}
		return false
	}

	var attr MessageAttribute
	if exists {
		switch v := val.(type) {
		case string:
			attr = MessageAttribute{DataType: "String", StringValue: v}
		case json.Number:
			attr = MessageAttribute{DataType: "Number", StringValue: v.String()}
		case float64:
			attr = MessageAttribute{DataType: "Number", StringValue: strconv.FormatFloat(v, 'g', -1, 64)}
		case int64:
			attr = MessageAttribute{DataType: "Number", StringValue: strconv.FormatInt(v, 10)}
		case uint64:
			attr = MessageAttribute{DataType: "Number", StringValue: strconv.FormatUint(v, 10)}
		case bool:
			attr = MessageAttribute{DataType: "Boolean", StringValue: strconv.FormatBool(v)}
		default:
			raw, _ := json.Marshal(v)
			attr = MessageAttribute{DataType: "String", StringValue: string(raw)}
		}
	}
	for _, m := range matchers {
		if m == nil {
			continue
		}
		if evalSingleMatcher(m, exists, attr, true) {
			return true
		}
	}
	return false
}

func evalMatcherList(matchers []any, exists bool, attr MessageAttribute) bool {
	if len(matchers) == 0 {
		return false
	}
	// Support String.Array JSON values in attributes as SNS does.
	if exists && attr.DataType == "String.Array" {
		dec := json.NewDecoder(strings.NewReader(attr.StringValue))
		dec.UseNumber()
		var elems []any
		if err := dec.Decode(&elems); err == nil {
			for _, elem := range elems {
				if evalBodyScalarMatchers(matchers, true, elem) {
					return true
				}
			}
		}
	}
	for _, m := range matchers {
		if evalSingleMatcher(m, exists, attr, false) {
			return true
		}
	}
	return false
}

func evalSingleMatcher(m any, exists bool, attr MessageAttribute, strictBodyBool bool) bool {
	switch v := m.(type) {
	case string:
		if !exists {
			return false
		}
		if strictBodyBool && attr.DataType != "String" {
			return false
		}
		return attr.StringValue == v
	case json.Number:
		if !exists {
			return false
		}
		if strictBodyBool && attr.DataType != "Number" {
			return false
		}
		return numbersEqual(attr.StringValue, v.String())
	case float64:
		if !exists || math.IsNaN(v) || math.IsInf(v, 0) {
			return false
		}
		if strictBodyBool && attr.DataType != "Number" {
			return false
		}
		return numbersEqual(attr.StringValue, strconv.FormatFloat(v, 'g', -1, 64))
	case int64:
		if !exists {
			return false
		}
		if strictBodyBool && attr.DataType != "Number" {
			return false
		}
		return numbersEqual(attr.StringValue, strconv.FormatInt(v, 10))
	case bool:
		if !exists {
			return false
		}
		if strictBodyBool && attr.DataType != "Boolean" {
			return false
		}
		return strings.EqualFold(attr.StringValue, strconv.FormatBool(v))
	case map[string]any:
		return evalOperatorMap(v, exists, attr)
	default:
		return false
	}
}

func evalOperatorMap(op map[string]any, exists bool, attr MessageAttribute) bool {
	if rawEx, hasEx := op["exists"]; hasEx {
		want, ok := rawEx.(bool)
		if !ok {
			return false
		}
		return exists == want
	}
	if !exists {
		return false
	}
	if rawPrefix, ok := op["prefix"]; ok {
		switch p := rawPrefix.(type) {
		case string:
			return strings.HasPrefix(attr.StringValue, p)
		case map[string]any:
			if eqIC, ok := p["equals-ignore-case"].(string); ok {
				return len(attr.StringValue) >= len(eqIC) && strings.EqualFold(attr.StringValue[:len(eqIC)], eqIC)
			}
		}
		return false
	}
	if rawSuffix, ok := op["suffix"]; ok {
		switch s := rawSuffix.(type) {
		case string:
			return strings.HasSuffix(attr.StringValue, s)
		case map[string]any:
			if eqIC, ok := s["equals-ignore-case"].(string); ok {
				return len(attr.StringValue) >= len(eqIC) && strings.EqualFold(attr.StringValue[len(attr.StringValue)-len(eqIC):], eqIC)
			}
		}
		return false
	}
	if rawIC, ok := op["equals-ignore-case"].(string); ok {
		return strings.EqualFold(attr.StringValue, rawIC)
	}
	if rawWild, ok := op["wildcard"].(string); ok {
		return wildcardMatch(rawWild, attr.StringValue)
	}
	if rawCIDR, ok := op["cidr"].(string); ok {
		pfx, err := netip.ParsePrefix(strings.TrimSpace(rawCIDR))
		if err != nil {
			return false
		}
		addr, err := netip.ParseAddr(strings.TrimSpace(attr.StringValue))
		if err != nil {
			return false
		}
		return pfx.Contains(addr)
	}
	if rawNumeric, ok := op["numeric"].([]any); ok {
		return evalNumericMatcher(rawNumeric, attr.StringValue)
	}
	if rawAB, ok := op["anything-but"]; ok {
		return evalAnythingBut(rawAB, attr)
	}
	return false
}

func evalNumericMatcher(clauses []any, rawVal string) bool {
	if len(clauses) == 0 || len(clauses)%2 != 0 {
		return false
	}
	val, ok := parseExactDecimal(rawVal)
	if !ok {
		return false
	}
	for i := 0; i < len(clauses); i += 2 {
		opStr, ok1 := clauses[i].(string)
		boundStr, ok2 := extractNumberString(clauses[i+1])
		if !ok1 || !ok2 {
			return false
		}
		bound, ok3 := parseExactDecimal(boundStr)
		if !ok3 {
			return false
		}
		cmp := val.Cmp(bound)
		switch opStr {
		case "=":
			if cmp != 0 {
				return false
			}
		case "!=":
			if cmp == 0 {
				return false
			}
		case ">":
			if cmp <= 0 {
				return false
			}
		case ">=":
			if cmp < 0 {
				return false
			}
		case "<":
			if cmp >= 0 {
				return false
			}
		case "<=":
			if cmp > 0 {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func evalAnythingBut(rawAB any, attr MessageAttribute) bool {
	switch ab := rawAB.(type) {
	case string:
		return attr.StringValue != ab
	case json.Number:
		if _, ok := parseExactDecimal(attr.StringValue); !ok {
			return true
		}
		return !numbersEqual(attr.StringValue, ab.String())
	case float64:
		if math.IsNaN(ab) || math.IsInf(ab, 0) {
			return false
		}
		if _, ok := parseExactDecimal(attr.StringValue); !ok {
			return true
		}
		return !numbersEqual(attr.StringValue, strconv.FormatFloat(ab, 'g', -1, 64))
	case []any:
		for _, item := range ab {
			if evalSingleMatcher(item, true, attr, false) {
				return false
			}
		}
		return true
	case map[string]any:
		return !evalOperatorMap(ab, true, attr)
	default:
		return false
	}
}

func extractNumberString(v any) (string, bool) {
	switch n := v.(type) {
	case json.Number:
		return n.String(), true
	case float64:
		if math.IsNaN(n) || math.IsInf(n, 0) {
			return "", false
		}
		return strconv.FormatFloat(n, 'g', -1, 64), true
	case int64:
		return strconv.FormatInt(n, 10), true
	case uint64:
		return strconv.FormatUint(n, 10), true
	case int:
		return strconv.Itoa(n), true
	default:
		return "", false
	}
}

func numbersEqual(a, b string) bool {
	ra, okA := parseExactDecimal(a)
	rb, okB := parseExactDecimal(b)
	if !okA || !okB {
		return false
	}
	return ra.Cmp(rb) == 0
}

// parseExactDecimal parses a decimal or scientific-notation number string into an
// exact *big.Rat, preserving full precision for integers > 2^53 while rejecting
// non-decimal forms (fractions, hex, underscores, NaN/Inf, extreme exponents).
func parseExactDecimal(raw string) (*big.Rat, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, false
	}
	i := 0
	if s[i] == '+' || s[i] == '-' {
		i++
	}
	if i >= len(s) {
		return nil, false
	}
	intDigits := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		intDigits++
		i++
	}
	fracDigits := 0
	if i < len(s) && s[i] == '.' {
		i++
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			fracDigits++
			i++
		}
	}
	if intDigits == 0 && fracDigits == 0 {
		return nil, false
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			i++
		}
		expStart := i
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		if i == expStart {
			return nil, false
		}
		expVal, err := strconv.Atoi(s[expStart:i])
		if err != nil || expVal > maxDecimalExponent {
			return nil, false
		}
	}
	if i != len(s) {
		return nil, false
	}
	r, ok := new(big.Rat).SetString(s)
	return r, ok
}

// wildcardMatch matches s against pat where unescaped '*' matches any sequence
// of bytes and '\*' or '\\' match literal '*' or '\' (linear-time, ReDoS-safe).
func wildcardMatch(pat, s string) bool {
	type patTok struct {
		star bool
		ch   byte
	}
	toks := make([]patTok, 0, len(pat))
	for i := 0; i < len(pat); i++ {
		if pat[i] == '\\' && i+1 < len(pat) {
			i++
			toks = append(toks, patTok{ch: pat[i]})
			continue
		}
		if pat[i] == '*' {
			toks = append(toks, patTok{star: true})
			continue
		}
		toks = append(toks, patTok{ch: pat[i]})
	}
	pi, si := 0, 0
	starIdx, matchIdx := -1, 0
	for si < len(s) {
		if pi < len(toks) && !toks[pi].star && toks[pi].ch == s[si] {
			pi++
			si++
		} else if pi < len(toks) && toks[pi].star {
			starIdx = pi
			matchIdx = si
			pi++
		} else if starIdx != -1 {
			pi = starIdx + 1
			matchIdx++
			si = matchIdx
		} else {
			return false
		}
	}
	for pi < len(toks) && toks[pi].star {
		pi++
	}
	return pi == len(toks)
}

// CompilePubSubFilter translates supported MessageAttributes-scoped SNS FilterPolicy
// clauses into a GCP Pub/Sub subscription filter expression (<= 256 bytes).
// Returns "" when the policy cannot be compiled.
func CompilePubSubFilter(policyJSON string) string {
	expr, ok := CompilePubSubFilterWithScope(policyJSON, "MessageAttributes")
	if !ok {
		return ""
	}
	return expr
}

// CompilePubSubFilterWithScope translates supported SNS FilterPolicy clauses into
// a GCP Pub/Sub subscription filter expression (<= 256 bytes), cached in the
// package-level LRU cache.
func CompilePubSubFilterWithScope(policyJSON, scope string) (string, bool) {
	return defaultFilterCache.CompilePubSubFilterWithScope(policyJSON, scope)
}

// CompilePubSubFilterWithScope translates supported SNS FilterPolicy clauses into
// a GCP Pub/Sub subscription filter expression (<= 256 bytes) using c.
func (c *FilterCache) CompilePubSubFilterWithScope(policyJSON, scope string) (string, bool) {
	trimmed := strings.TrimSpace(policyJSON)
	if trimmed == "" || scope == "MessageBody" {
		return "", false
	}
	if scope == "" {
		scope = "MessageAttributes"
	}
	if scope != "MessageAttributes" {
		return "", false
	}

	key := filterCacheKey{policyJSON: trimmed, scope: scope}
	if cached, ok := c.compiled.Get(key); ok {
		return cached.expr, cached.ok
	}

	fp, err := c.ParseFilterPolicy(trimmed, scope)
	if err != nil || fp == nil || len(fp.root) == 0 {
		c.compiled.Put(key, compiledFilterEntry{})
		return "", false
	}

	expr, ok := compilePubSubFromPolicy(fp)
	c.compiled.Put(key, compiledFilterEntry{expr: expr, ok: ok})
	return expr, ok
}

func compilePubSubFromPolicy(fp *FilterPolicy) (string, bool) {
	keys := make([]string, 0, len(fp.root))
	for k := range fp.root {
		if k == "$or" {
			return "", false
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)

	clauses := make([]string, 0, len(keys))
	for _, k := range keys {
		if IsInternalSQSAttribute(k) {
			return "", false
		}
		matchers, ok := fp.root[k].([]any)
		if !ok || len(matchers) == 0 {
			return "", false
		}
		attrRef, hasAttrRef, okIdent := formatPubSubAttrRefs(k)
		if !okIdent {
			return "", false
		}

		subClauses := make([]string, 0, len(matchers)+1)
		needsStringArrayFallback := false
		for _, m := range matchers {
			switch v := m.(type) {
			case string:
				needsStringArrayFallback = true
				subClauses = append(subClauses, fmt.Sprintf(`%s = %q`, attrRef, v))
			case json.Number, float64:
				return "", false
			case map[string]any:
				if ex, ok := v["exists"].(bool); ok {
					if ex {
						subClauses = append(subClauses, hasAttrRef)
					} else {
						subClauses = append(subClauses, "NOT "+hasAttrRef)
					}
					continue
				}
				if pfx, ok := v["prefix"].(string); ok {
					needsStringArrayFallback = true
					subClauses = append(subClauses, fmt.Sprintf(`hasPrefix(%s, %q)`, attrRef, pfx))
					continue
				}
				if ab, ok := v["anything-but"].([]any); ok && len(ab) > 0 {
					needsStringArrayFallback = true
					parts := []string{hasAttrRef}
					for _, item := range ab {
						s, ok := item.(string)
						if !ok {
							return "", false
						}
						parts = append(parts, fmt.Sprintf(`%s != %q`, attrRef, s))
					}
					subClauses = append(subClauses, "("+strings.Join(parts, " AND ")+")")
					continue
				}
				return "", false
			default:
				return "", false
			}
		}
		if needsStringArrayFallback {
			subClauses = append(subClauses, fmt.Sprintf(`attributes.%q = "String.Array"`, "_t."+k))
		}
		if len(subClauses) == 1 {
			clauses = append(clauses, subClauses[0])
		} else {
			clauses = append(clauses, "("+strings.Join(subClauses, " OR ")+")")
		}
	}

	expr := strings.Join(clauses, " AND ")
	if len(expr) > MaxPubSubFilterBytes {
		return "", false
	}
	return expr, true
}

func formatPubSubAttrRefs(k string) (attrRef, hasAttrRef string, ok bool) {
	if isSimplePubSubIdent(k) {
		return "attributes." + k, "attributes:" + k, true
	}
	if !isQuotablePubSubKey(k) {
		return "", "", false
	}
	q := strconv.Quote(k)
	return "attributes." + q, "attributes:" + q, true
}

func isSimplePubSubIdent(s string) bool {
	if s == "" {
		return false
	}
	c0 := s[0]
	if !((c0 >= 'a' && c0 <= 'z') || (c0 >= 'A' && c0 <= 'Z') || c0 == '_') {
		return false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		isValid := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_'
		if !isValid {
			return false
		}
	}
	return true
}

func isQuotablePubSubKey(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x20 || c > 0x7e || c == '"' || c == '\\' {
			return false
		}
	}
	return true
}
