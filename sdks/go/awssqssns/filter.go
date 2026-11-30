package awssqssns

import (
	"encoding/json"
	"fmt"
	"net/netip"
	"sort"
	"strconv"
	"strings"
)

const maxPubSubFilterBytes = 256

func MatchesFilterPolicy(policyJSON string, attrs map[string]MessageAttributeValue, body, scope string) bool {
	if strings.TrimSpace(policyJSON) == "" {
		return true
	}
	var policy map[string]any
	if err := json.Unmarshal([]byte(policyJSON), &policy); err != nil {
		return false
	}
	if policy == nil {
		return false
	}
	if len(policy) == 0 {
		return true
	}
	isBody := scope == "MessageBody"
	var bodyMap map[string]any
	if isBody {
		if err := json.Unmarshal([]byte(body), &bodyMap); err != nil {
			return false
		}
		if bodyMap == nil {
			return false
		}
	}
	return evalPolicyMap(policy, bodyMap, attrs, isBody)
}

func CompilePubSubFilter(policyJSON string) string {
	expr, ok := CompilePubSubFilterWithScope(policyJSON, "MessageAttributes")
	if !ok {
		return ""
	}
	return expr
}

func CompilePubSubFilterWithScope(policyJSON, scope string) (string, bool) {
	if strings.TrimSpace(policyJSON) == "" || scope == "MessageBody" {
		return "", false
	}
	var policy map[string]any
	if err := json.Unmarshal([]byte(policyJSON), &policy); err != nil || len(policy) == 0 {
		return "", false
	}
	keys := make([]string, 0, len(policy))
	for k := range policy {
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
		rules, ok := policy[k].([]any)
		if !ok || len(rules) == 0 {
			return "", false
		}
		attrRef, hasAttrRef, okIdent := formatPubSubAttrRefs(k)
		if !okIdent {
			return "", false
		}
		subClauses := make([]string, 0, len(rules)+1)
		needsStringArrayFallback := false
		for _, cl := range rules {
			switch v := cl.(type) {
			case string:
				needsStringArrayFallback = true
				subClauses = append(subClauses, fmt.Sprintf(`%s = %q`, attrRef, v))
			case map[string]any:
				if ex, ok := v["exists"].(bool); ok {
					if ex {
						subClauses = append(subClauses, hasAttrRef)
					} else {
						subClauses = append(subClauses, "NOT "+hasAttrRef)
					}
					continue
				}
				if p, ok := v["prefix"].(string); ok {
					needsStringArrayFallback = true
					subClauses = append(subClauses, fmt.Sprintf(`hasPrefix(%s, %q)`, attrRef, p))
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
	if len(expr) > maxPubSubFilterBytes {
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

func evalPolicyMap(policy, bodyMap map[string]any, attrs map[string]MessageAttributeValue, isBody bool) bool {
	for k, rule := range policy {
		if k == "$or" {
			branches, ok := rule.([]any)
			if !ok || len(branches) == 0 {
				return false
			}
			matched := false
			for _, b := range branches {
				if bm, ok := b.(map[string]any); ok && evalPolicyMap(bm, bodyMap, attrs, isBody) {
					matched = true
					break
				}
			}
			if !matched {
				return false
			}
			continue
		}
		if isBody {
			if subPolicy, ok := rule.(map[string]any); ok && !looksLikeOpMap(subPolicy) {
				subTarget, ok := bodyMap[k].(map[string]any)
				if !ok || !evalPolicyMap(subPolicy, subTarget, nil, true) {
					return false
				}
				continue
			}
		}
		rules, ok := rule.([]any)
		if !ok || !matchKeyRules(k, rules, bodyMap, attrs, isBody) {
			return false
		}
	}
	return true
}

func looksLikeOpMap(m map[string]any) bool {
	for _, op := range []string{"exists", "prefix", "suffix", "anything-but", "numeric", "cidr", "equals-ignore-case", "wildcard"} {
		if _, ok := m[op]; ok {
			return true
		}
	}
	return false
}

func matchKeyRules(key string, rules []any, bodyMap map[string]any, attrs map[string]MessageAttributeValue, isBody bool) bool {
	var present bool
	var values []any
	if isBody {
		raw, ok := bodyMap[key]
		present = ok
		if ok {
			if arr, ok := raw.([]any); ok {
				values = arr
			} else {
				values = []any{raw}
			}
		}
	} else {
		mav, ok := attrs[key]
		present = ok
		if ok {
			if mav.DataType == "String.Array" {
				var elems []any
				if err := json.Unmarshal([]byte(mav.StringValue), &elems); err == nil {
					values = elems
				} else {
					values = []any{mav.StringValue}
				}
			} else {
				values = []any{mav.StringValue}
			}
		}
	}
	for _, cl := range rules {
		if m, ok := cl.(map[string]any); ok {
			if want, hasExists := m["exists"].(bool); hasExists {
				if present == want {
					return true
				}
				continue
			}
		}
		if !present {
			continue
		}
		for _, v := range values {
			if matchClause(cl, v) {
				return true
			}
		}
	}
	return false
}

func matchClause(clause, actual any) bool {
	switch c := clause.(type) {
	case string:
		return fmt.Sprint(actual) == c
	case float64:
		f, err := strconv.ParseFloat(fmt.Sprint(actual), 64)
		return err == nil && f == c
	case bool:
		b, ok := actual.(bool)
		return ok && b == c
	case map[string]any:
		act := fmt.Sprint(actual)
		if p, ok := c["prefix"].(string); ok {
			return strings.HasPrefix(act, p)
		}
		if s, ok := c["suffix"].(string); ok {
			return strings.HasSuffix(act, s)
		}
		if e, ok := c["equals-ignore-case"].(string); ok {
			return strings.EqualFold(act, e)
		}
		if w, ok := c["wildcard"].(string); ok {
			return wildcardMatch(w, act)
		}
		if ab, ok := c["anything-but"]; ok {
			switch abVal := ab.(type) {
			case []any:
				for _, item := range abVal {
					if matchClause(item, actual) {
						return false
					}
				}
				return true
			case map[string]any:
				return !matchClause(abVal, actual)
			default:
				return act != fmt.Sprint(abVal)
			}
		}
		if spec, ok := c["numeric"].([]any); ok {
			num, err := strconv.ParseFloat(act, 64)
			if err != nil || len(spec) < 2 || len(spec)%2 != 0 {
				return false
			}
			for i := 0; i < len(spec); i += 2 {
				op := fmt.Sprint(spec[i])
				bound, ok := spec[i+1].(float64)
				if !ok {
					return false
				}
				switch op {
				case "=":
					if !(num == bound) {
						return false
					}
				case ">":
					if !(num > bound) {
						return false
					}
				case ">=":
					if !(num >= bound) {
						return false
					}
				case "<":
					if !(num < bound) {
						return false
					}
				case "<=":
					if !(num <= bound) {
						return false
					}
				default:
					return false
				}
			}
			return true
		}
		if cidrStr, ok := c["cidr"].(string); ok {
			pfx, err1 := netip.ParsePrefix(cidrStr)
			addr, err2 := netip.ParseAddr(act)
			return err1 == nil && err2 == nil && pfx.Contains(addr)
		}
	}
	return false
}

func wildcardMatch(pat, s string) bool {
	pi, si := 0, 0
	starIdx, matchIdx := -1, 0
	for si < len(s) {
		if pi < len(pat) && pat[pi] == s[si] {
			pi++
			si++
		} else if pi < len(pat) && pat[pi] == '*' {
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
	for pi < len(pat) && pat[pi] == '*' {
		pi++
	}
	return pi == len(pat)
}
