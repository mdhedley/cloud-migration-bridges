package awseventbridge

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/netip"
	"strings"
)

func validateEventPattern(raw string) (map[string]any, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, &BridgeError{Code: "InvalidEventPatternException", Message: "EventPattern must not be empty", StatusCode: 400}
	}
	dec := json.NewDecoder(strings.NewReader(trimmed))
	var root any
	if err := dec.Decode(&root); err != nil {
		return nil, &BridgeError{Code: "InvalidEventPatternException", Message: fmt.Sprintf("invalid EventPattern JSON: %v", err), StatusCode: 400}
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, &BridgeError{Code: "InvalidEventPatternException", Message: "trailing tokens in EventPattern JSON", StatusCode: 400}
	}
	obj, ok := root.(map[string]any)
	if !ok || len(obj) == 0 {
		return nil, &BridgeError{Code: "InvalidEventPatternException", Message: "EventPattern must be a non-empty JSON object", StatusCode: 400}
	}
	if err := validatePatternObject(obj); err != nil {
		return nil, &BridgeError{Code: "InvalidEventPatternException", Message: err.Error(), StatusCode: 400}
	}
	return obj, nil
}

func validatePatternObject(obj map[string]any) error {
	if len(obj) == 0 {
		return fmt.Errorf("pattern object must not be empty")
	}
	for k, v := range obj {
		if k == "$or" {
			branches, ok := v.([]any)
			if !ok || len(branches) == 0 {
				return fmt.Errorf("$or must be a non-empty array")
			}
			for _, br := range branches {
				brObj, ok := br.(map[string]any)
				if !ok {
					return fmt.Errorf("$or entries must be objects")
				}
				if err := validatePatternObject(brObj); err != nil {
					return err
				}
			}
			continue
		}
		switch val := v.(type) {
		case map[string]any:
			if err := validatePatternObject(val); err != nil {
				return err
			}
		case []any:
			if len(val) == 0 {
				return fmt.Errorf("pattern array for %q must not be empty", k)
			}
			for _, m := range val {
				if err := validateMatcher(m); err != nil {
					return err
				}
			}
		default:
			return fmt.Errorf("pattern value for %q must be an array or object", k)
		}
	}
	return nil
}

func validateMatcher(item any) error {
	switch v := item.(type) {
	case string, float64, bool, nil:
		return nil
	case map[string]any:
		if len(v) != 1 {
			return fmt.Errorf("operator object must have 1 key")
		}
		for op, arg := range v {
			switch op {
			case "prefix", "suffix":
				if _, ok := arg.(string); ok {
					return nil
				}
				if sub, ok := arg.(map[string]any); ok && len(sub) == 1 {
					if _, ok2 := sub["equals-ignore-case"].(string); ok2 {
						return nil
					}
				}
				return fmt.Errorf("%s requires string operand", op)
			case "equals-ignore-case", "wildcard":
				if _, ok := arg.(string); !ok {
					return fmt.Errorf("%s requires string operand", op)
				}
				return nil
			case "exists":
				if _, ok := arg.(bool); !ok {
					return fmt.Errorf("exists requires bool operand")
				}
				return nil
			case "cidr":
				s, ok := arg.(string)
				if !ok {
					return fmt.Errorf("cidr requires string operand")
				}
				if _, err := netip.ParsePrefix(s); err != nil {
					return fmt.Errorf("invalid cidr %q: %w", s, err)
				}
				return nil
			case "anything-but":
				return validateAnythingBut(arg)
			case "numeric":
				return validateNumeric(arg)
			default:
				return fmt.Errorf("unknown operator %q", op)
			}
		}
	default:
		return fmt.Errorf("invalid matcher element")
	}
	return nil
}

func validateAnythingBut(arg any) error {
	switch a := arg.(type) {
	case string, float64:
		return nil
	case []any:
		if len(a) == 0 {
			return fmt.Errorf("anything-but list must not be empty")
		}
		for _, el := range a {
			switch el.(type) {
			case string, float64:
			default:
				return fmt.Errorf("anything-but list elements must be strings or numbers")
			}
		}
		return nil
	case map[string]any:
		if len(a) != 1 {
			return fmt.Errorf("anything-but object must have 1 operator")
		}
		for op, sub := range a {
			switch op {
			case "prefix", "suffix", "equals-ignore-case", "wildcard":
				if _, ok := sub.(string); !ok {
					return fmt.Errorf("anything-but.%s requires string", op)
				}
				return nil
			default:
				return fmt.Errorf("unsupported anything-but operator %q", op)
			}
		}
	default:
		return fmt.Errorf("invalid anything-but operand")
	}
	return nil
}

func validateNumeric(arg any) error {
	arr, ok := arg.([]any)
	if !ok {
		return fmt.Errorf("numeric requires an array")
	}
	switch len(arr) {
	case 2:
		op, ok1 := arr[0].(string)
		_, ok2 := asFiniteFloat(arr[1])
		if !ok1 || !ok2 {
			return fmt.Errorf("invalid numeric clause")
		}
		switch op {
		case "=", "!=", "<", "<=", ">", ">=":
			return nil
		default:
			return fmt.Errorf("invalid numeric operator %q", op)
		}
	case 4:
		op1, ok1 := arr[0].(string)
		n1, ok2 := asFiniteFloat(arr[1])
		op2, ok3 := arr[2].(string)
		n2, ok4 := asFiniteFloat(arr[3])
		if !ok1 || !ok2 || !ok3 || !ok4 {
			return fmt.Errorf("invalid numeric range")
		}
		if (op1 != ">" && op1 != ">=") || (op2 != "<" && op2 != "<=") {
			return fmt.Errorf("invalid numeric range operators")
		}
		if n1 > n2 || (n1 == n2 && (op1 != ">=" || op2 != "<=")) {
			return fmt.Errorf("numeric lower bound exceeds upper bound")
		}
		return nil
	default:
		return fmt.Errorf("numeric array must have 2 or 4 elements")
	}
}

func asFiniteFloat(v any) (float64, bool) {
	f, ok := v.(float64)
	if !ok || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	return f, true
}

func matchEventPattern(patternJSON, eventJSON string) (bool, error) {
	pat, err := validateEventPattern(patternJSON)
	if err != nil {
		return false, err
	}
	var ev any
	dec := json.NewDecoder(bytes.NewReader([]byte(strings.TrimSpace(eventJSON))))
	if err := dec.Decode(&ev); err != nil {
		return false, &BridgeError{Code: "ValidationException", Message: fmt.Sprintf("invalid Event JSON: %v", err), StatusCode: 400}
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return false, &BridgeError{Code: "ValidationException", Message: "trailing tokens in Event JSON", StatusCode: 400}
	}
	evObj, ok := ev.(map[string]any)
	if !ok {
		return false, &BridgeError{Code: "ValidationException", Message: "Event must be a JSON object", StatusCode: 400}
	}
	return matchObject(pat, evObj), nil
}

func matchObject(patObj, evObj map[string]any) bool {
	for k, pv := range patObj {
		if k == "$or" {
			branches, _ := pv.([]any)
			anyMatch := false
			for _, br := range branches {
				if brObj, ok := br.(map[string]any); ok && matchObject(brObj, evObj) {
					anyMatch = true
					break
				}
			}
			if !anyMatch {
				return false
			}
			continue
		}
		evVal, present := evObj[k]
		switch pTyped := pv.(type) {
		case map[string]any:
			if !present {
				if !matchObject(pTyped, map[string]any{}) {
					return false
				}
				continue
			}
			sub, ok := evVal.(map[string]any)
			if !ok || !matchObject(pTyped, sub) {
				return false
			}
		case []any:
			anyMatch := false
			for _, m := range pTyped {
				if matchSingle(m, evVal, present) {
					anyMatch = true
					break
				}
			}
			if !anyMatch {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func matchSingle(matcher, evVal any, present bool) bool {
	if opMap, ok := matcher.(map[string]any); ok {
		if ex, hasEx := opMap["exists"]; hasEx {
			want, _ := ex.(bool)
			return present == want
		}
		if !present {
			return false
		}
		if arr, isArr := evVal.([]any); isArr {
			if _, isAB := opMap["anything-but"]; isAB {
				for _, el := range arr {
					if !matchOperator(opMap, el) {
						return false
					}
				}
				return len(arr) > 0
			}
			for _, el := range arr {
				if matchOperator(opMap, el) {
					return true
				}
			}
			return false
		}
		return matchOperator(opMap, evVal)
	}
	if !present {
		return false
	}
	if arr, isArr := evVal.([]any); isArr {
		for _, el := range arr {
			if matchLiteral(matcher, el) {
				return true
			}
		}
		return false
	}
	return matchLiteral(matcher, evVal)
}

func matchLiteral(matcher, evVal any) bool {
	switch m := matcher.(type) {
	case nil:
		return evVal == nil
	case string:
		s, ok := evVal.(string)
		return ok && s == m
	case bool:
		b, ok := evVal.(bool)
		return ok && b == m
	case float64:
		f, ok := asFiniteFloat(evVal)
		return ok && f == m
	default:
		return false
	}
}

func matchOperator(opMap map[string]any, evVal any) bool {
	for op, arg := range opMap {
		switch op {
		case "prefix":
			s, ok := evVal.(string)
			if !ok {
				return false
			}
			if p, ok := arg.(string); ok {
				return strings.HasPrefix(s, p)
			}
			sub, _ := arg.(map[string]any)
			p, _ := sub["equals-ignore-case"].(string)
			return strings.HasPrefix(strings.ToLower(s), strings.ToLower(p))
		case "suffix":
			s, ok := evVal.(string)
			if !ok {
				return false
			}
			if p, ok := arg.(string); ok {
				return strings.HasSuffix(s, p)
			}
			sub, _ := arg.(map[string]any)
			p, _ := sub["equals-ignore-case"].(string)
			return strings.HasSuffix(strings.ToLower(s), strings.ToLower(p))
		case "equals-ignore-case":
			s, ok := evVal.(string)
			t, ok2 := arg.(string)
			return ok && ok2 && strings.EqualFold(s, t)
		case "wildcard":
			s, ok := evVal.(string)
			p, ok2 := arg.(string)
			return ok && ok2 && wildcardMatch(p, s)
		case "cidr":
			s, ok := evVal.(string)
			c, ok2 := arg.(string)
			if !ok || !ok2 {
				return false
			}
			pfx, err := netip.ParsePrefix(c)
			if err != nil {
				return false
			}
			addr, err := netip.ParseAddr(s)
			return err == nil && pfx.Contains(addr)
		case "numeric":
			num, ok := asFiniteFloat(evVal)
			if !ok {
				return false
			}
			arr, _ := arg.([]any)
			if len(arr) == 2 {
				nop, _ := arr[0].(string)
				b, _ := asFiniteFloat(arr[1])
				return evalNumCmp(num, nop, b)
			}
			op1, _ := arr[0].(string)
			b1, _ := asFiniteFloat(arr[1])
			op2, _ := arr[2].(string)
			b2, _ := asFiniteFloat(arr[3])
			return evalNumCmp(num, op1, b1) && evalNumCmp(num, op2, b2)
		case "anything-but":
			if evVal == nil {
				return false
			}
			switch a := arg.(type) {
			case string:
				s, ok := evVal.(string)
				return ok && s != a
			case float64:
				f, ok := asFiniteFloat(evVal)
				return ok && f != a
			case []any:
				for _, el := range a {
					if matchLiteral(el, evVal) {
						return false
					}
				}
				return true
			case map[string]any:
				s, ok := evVal.(string)
				if !ok {
					return false
				}
				for subOp, subArg := range a {
					p, _ := subArg.(string)
					switch subOp {
					case "prefix":
						return !strings.HasPrefix(s, p)
					case "suffix":
						return !strings.HasSuffix(s, p)
					case "equals-ignore-case":
						return !strings.EqualFold(s, p)
					case "wildcard":
						return !wildcardMatch(p, s)
					}
				}
			}
		}
	}
	return false
}

func evalNumCmp(v float64, op string, b float64) bool {
	switch op {
	case "=":
		return v == b
	case "!=":
		return v != b
	case "<":
		return v < b
	case "<=":
		return v <= b
	case ">":
		return v > b
	case ">=":
		return v >= b
	default:
		return false
	}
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
