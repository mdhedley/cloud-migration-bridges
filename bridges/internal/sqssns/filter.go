package sqssns

import (
	"encoding/json"
	"fmt"
	"math"
	"net/netip"
	"sort"
	"strconv"
	"strings"
)

const maxPubSubFilterBytes = 256

// FilterPolicy represents a parsed SNS FilterPolicy JSON object.
type FilterPolicy struct {
	Raw   string
	Scope string // "MessageAttributes" (default) | "MessageBody"
	root  map[string]any
}

// ParseFilterPolicy parses an SNS FilterPolicy JSON string.
// Empty policyJSON returns a nil FilterPolicy (matches everything).
func ParseFilterPolicy(policyJSON, scope string) (*FilterPolicy, error) {
	trimmed := strings.TrimSpace(policyJSON)
	if trimmed == "" {
		return nil, nil
	}
	var root map[string]any
	if err := json.Unmarshal([]byte(trimmed), &root); err != nil {
		return nil, fmt.Errorf("invalid FilterPolicy JSON: %w", err)
	}
	if scope == "" {
		scope = "MessageAttributes"
	}
	if scope != "MessageAttributes" && scope != "MessageBody" {
		return nil, fmt.Errorf("invalid FilterPolicyScope %q", scope)
	}
	return &FilterPolicy{
		Raw:   trimmed,
		Scope: scope,
		root:  root,
	}, nil
}

// Match evaluates whether a published message matches this FilterPolicy.
func (fp *FilterPolicy) Match(body string, attrs map[string]MessageAttribute) bool {
	if fp == nil || len(fp.root) == 0 {
		return true
	}
	if fp.Scope == "MessageBody" {
		var bodyObj map[string]any
		if err := json.Unmarshal([]byte(body), &bodyObj); err != nil {
			return false
		}
		return evalPolicyMapBody(fp.root, bodyObj)
	}
	return evalPolicyMapAttrs(fp.root, attrs)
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

		// Check if ruleRaw is a list of matchers (standard SNS syntax)
		if matchers, ok := ruleRaw.([]any); ok {
			attr, exists := attrs[key]
			if !evalMatcherList(matchers, exists, attr) {
				return false
			}
			continue
		}
		return false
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
				return false
			}
			nestedMap, ok := val.(map[string]any)
			if !ok || !evalPolicyMapBody(nested, nestedMap) {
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

func evalBodyValueMatchers(matchers []any, exists bool, val any) bool {
	// If val is a JSON array (SNS MessageBody array matching), match if any element matches.
	if arr, isArr := val.([]any); exists && isArr {
		for _, elem := range arr {
			if evalBodyScalarMatchers(matchers, true, elem) {
				return true
			}
		}
		return false
	}
	return evalBodyScalarMatchers(matchers, exists, val)
}

func evalBodyScalarMatchers(matchers []any, exists bool, val any) bool {
	var attr MessageAttribute
	if exists {
		switch v := val.(type) {
		case string:
			attr = MessageAttribute{DataType: "String", StringValue: v}
		case float64:
			attr = MessageAttribute{DataType: "Number", StringValue: strconv.FormatFloat(v, 'f', -1, 64)}
		case bool:
			attr = MessageAttribute{DataType: "String", StringValue: strconv.FormatBool(v)}
		case nil:
			attr = MessageAttribute{DataType: "String", StringValue: ""}
		default:
			raw, _ := json.Marshal(v)
			attr = MessageAttribute{DataType: "String", StringValue: string(raw)}
		}
	}
	for _, m := range matchers {
		if m == nil && exists && val == nil {
			return true
		}
		if evalSingleMatcher(m, exists, attr) {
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
		var elems []any
		if err := json.Unmarshal([]byte(attr.StringValue), &elems); err == nil {
			for _, elem := range elems {
				if evalBodyScalarMatchers(matchers, true, elem) {
					return true
				}
			}
		}
	}
	for _, m := range matchers {
		if evalSingleMatcher(m, exists, attr) {
			return true
		}
	}
	return false
}

func evalSingleMatcher(m any, exists bool, attr MessageAttribute) bool {
	switch v := m.(type) {
	case string:
		return exists && attr.StringValue == v
	case float64:
		if !exists {
			return false
		}
		num, err := strconv.ParseFloat(strings.TrimSpace(attr.StringValue), 64)
		return err == nil && math.Abs(num-v) <= 1e-12
	case bool:
		return exists && strings.EqualFold(attr.StringValue, strconv.FormatBool(v))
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
	val, err := strconv.ParseFloat(strings.TrimSpace(rawVal), 64)
	if err != nil {
		return false
	}
	for i := 0; i < len(clauses); i += 2 {
		opStr, ok1 := clauses[i].(string)
		bound, ok2 := clauses[i+1].(float64)
		if !ok1 || !ok2 {
			return false
		}
		switch opStr {
		case "=":
			if math.Abs(val-bound) > 1e-12 {
				return false
			}
		case ">":
			if !(val > bound) {
				return false
			}
		case ">=":
			if !(val >= bound) {
				return false
			}
		case "<":
			if !(val < bound) {
				return false
			}
		case "<=":
			if !(val <= bound) {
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
	case float64:
		num, err := strconv.ParseFloat(strings.TrimSpace(attr.StringValue), 64)
		if err != nil {
			return true
		}
		return math.Abs(num-ab) > 1e-12
	case []any:
		for _, item := range ab {
			if evalSingleMatcher(item, true, attr) {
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

// CompilePubSubFilter translates supported SNS FilterPolicy clauses into a
// GCP Pub/Sub subscription filter expression (<= 256 bytes).
// Returns ("", false) when the policy uses unsupported operators (numeric,
// cidr, suffix, MessageBody, $or) or exceeds Pub/Sub's 256-byte limit so the
// bridge evaluates the full policy transparently.
func CompilePubSubFilter(policyJSON, scope string) (string, bool) {
	fp, err := ParseFilterPolicy(policyJSON, scope)
	if err != nil || fp == nil || fp.Scope == "MessageBody" || len(fp.root) == 0 {
		return "", false
	}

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
		matchers, ok := fp.root[k].([]any)
		if !ok || len(matchers) == 0 {
			return "", false
		}
		attrRef := "attributes." + k
		if !isSimplePubSubIdent(k) {
			attrRef = fmt.Sprintf(`attributes.%q`, k)
		}
		hasAttrRef := "attributes:" + k
		if !isSimplePubSubIdent(k) {
			return "", false
		}

		subClauses := make([]string, 0, len(matchers))
		for _, m := range matchers {
			switch v := m.(type) {
			case string:
				subClauses = append(subClauses, fmt.Sprintf(`%s = %q`, attrRef, v))
			case float64:
				subClauses = append(subClauses, fmt.Sprintf(`%s = %q`, attrRef, strconv.FormatFloat(v, 'f', -1, 64)))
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
					subClauses = append(subClauses, fmt.Sprintf(`hasPrefix(%s, %q)`, attrRef, pfx))
					continue
				}
				if ab, ok := v["anything-but"].([]any); ok && len(ab) > 0 {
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
		if len(subClauses) == 1 {
			clauses = append(clauses, subClauses[0])
		} else {
			clauses = append(clauses, "("+strings.Join(subClauses, " OR ")+")")
		}
	}

	expr := strings.Join(clauses, " AND ")
	if len(expr) > maxPubSubFilterBytes {
		return "", false
	}
	return expr, true
}

func isSimplePubSubIdent(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isValid := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-'
		if !isValid {
			return false
		}
	}
	return true
}
