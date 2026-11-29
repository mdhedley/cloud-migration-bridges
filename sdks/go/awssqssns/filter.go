package awssqssns

import (
	"encoding/json"
	"fmt"
	"net/netip"
	"sort"
	"strconv"
	"strings"
)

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
	if strings.TrimSpace(policyJSON) == "" {
		return ""
	}
	var policy map[string]any
	if err := json.Unmarshal([]byte(policyJSON), &policy); err != nil || len(policy) == 0 {
		return ""
	}
	keys := make([]string, 0, len(policy))
	for k := range policy {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var parts []string
	for _, k := range keys {
		if k == "$or" {
			return ""
		}
		rules, ok := policy[k].([]any)
		if !ok {
			return ""
		}
		var orClauses []string
		for _, cl := range rules {
			switch v := cl.(type) {
			case string:
				escaped := strings.ReplaceAll(v, `"`, `\"`)
				orClauses = append(orClauses, fmt.Sprintf(`attributes.%s = "%s"`, k, escaped))
			case map[string]any:
				if p, ok := v["prefix"].(string); ok {
					escaped := strings.ReplaceAll(p, `"`, `\"`)
					orClauses = append(orClauses, fmt.Sprintf(`hasPrefix(attributes.%s, "%s")`, k, escaped))
				} else {
					return ""
				}
			default:
				return ""
			}
		}
		if len(orClauses) > 0 {
			joined := strings.Join(orClauses, " OR ")
			if len(orClauses) > 1 {
				joined = "(" + joined + ")"
			}
			parts = append(parts, joined)
		}
	}
	return strings.Join(parts, " AND ")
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
	for _, op := range []string{"exists", "prefix", "suffix", "anything-but", "numeric", "cidr", "equals-ignore-case"} {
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
			values = []any{mav.StringValue}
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
		if ab, ok := c["anything-but"]; ok {
			if list, ok := ab.([]any); ok {
				for _, item := range list {
					if act == fmt.Sprint(item) {
						return false
					}
				}
				return true
			}
			return act != fmt.Sprint(ab)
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
