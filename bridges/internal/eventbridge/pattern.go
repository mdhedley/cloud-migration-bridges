package eventbridge

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/netip"
	"sort"
	"strings"
)

// CompiledPattern is a validated, pre-parsed EventBridge Event Pattern.
type CompiledPattern struct {
	root map[string]any
}

// ParseAndValidatePattern parses and strictly validates an EventBridge EventPattern JSON string.
func ParseAndValidatePattern(raw string) (*CompiledPattern, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, fmt.Errorf("EventPattern must not be empty")
	}
	dec := json.NewDecoder(strings.NewReader(trimmed))
	var root any
	if err := dec.Decode(&root); err != nil {
		return nil, fmt.Errorf("invalid EventPattern JSON: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("trailing tokens in EventPattern JSON")
	}
	obj, ok := root.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("EventPattern must be a JSON object")
	}
	if len(obj) == 0 {
		return nil, fmt.Errorf("EventPattern must contain at least one field")
	}
	if err := validatePatternObject(obj); err != nil {
		return nil, err
	}
	return &CompiledPattern{root: obj}, nil
}

func validatePatternObject(obj map[string]any) error {
	if len(obj) == 0 {
		return fmt.Errorf("pattern object must not be empty")
	}
	for k, v := range obj {
		if k == "$or" {
			branches, ok := v.([]any)
			if !ok || len(branches) == 0 {
				return fmt.Errorf("$or must be a non-empty array of pattern objects")
			}
			for _, br := range branches {
				brObj, ok := br.(map[string]any)
				if !ok {
					return fmt.Errorf("$or entries must be JSON objects")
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
			for _, item := range val {
				if err := validateMatcherItem(item); err != nil {
					return fmt.Errorf("field %q: %w", k, err)
				}
			}
		default:
			return fmt.Errorf("pattern value for %q must be an array or nested object", k)
		}
	}
	return nil
}

func validateMatcherItem(item any) error {
	switch v := item.(type) {
	case string, float64, bool, nil:
		return nil
	case map[string]any:
		if len(v) != 1 {
			return fmt.Errorf("operator object must have exactly one key, got %d", len(v))
		}
		for op, arg := range v {
			switch op {
			case "prefix", "suffix":
				switch a := arg.(type) {
				case string:
					return nil
				case map[string]any:
					if len(a) != 1 {
						return fmt.Errorf("%s nested object must have 1 key", op)
					}
					if _, ok := a["equals-ignore-case"].(string); !ok {
						return fmt.Errorf("%s nested object only supports string equals-ignore-case", op)
					}
					return nil
				default:
					return fmt.Errorf("%s requires a string operand", op)
				}
			case "equals-ignore-case":
				if _, ok := arg.(string); !ok {
					return fmt.Errorf("equals-ignore-case requires a string operand")
				}
				return nil
			case "wildcard":
				if _, ok := arg.(string); !ok {
					return fmt.Errorf("wildcard requires a string operand")
				}
				return nil
			case "exists":
				if _, ok := arg.(bool); !ok {
					return fmt.Errorf("exists requires a boolean operand")
				}
				return nil
			case "cidr":
				s, ok := arg.(string)
				if !ok {
					return fmt.Errorf("cidr requires a string operand")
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
				return fmt.Errorf("unknown pattern operator %q", op)
			}
		}
	default:
		return fmt.Errorf("invalid pattern matcher element")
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
			return fmt.Errorf("anything-but object must have exactly one operator")
		}
		for op, sub := range a {
			switch op {
			case "prefix", "suffix", "equals-ignore-case", "wildcard":
				if _, ok := sub.(string); !ok {
					return fmt.Errorf("anything-but.%s requires a string", op)
				}
				return nil
			default:
				return fmt.Errorf("unsupported anything-but nested operator %q", op)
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
	const minNumericBound, maxNumericBound = -5e9, 5e9
	switch len(arr) {
	case 2:
		op, ok1 := arr[0].(string)
		num, ok2 := asFiniteFloat(arr[1])
		if !ok1 || !ok2 {
			return fmt.Errorf("numeric requires [operator, number]")
		}
		if num < minNumericBound || num > maxNumericBound {
			return fmt.Errorf("numeric operand %v out of range [%v, %v]", num, minNumericBound, maxNumericBound)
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
			return fmt.Errorf("numeric range requires [lowerOp, number, upperOp, number]")
		}
		if n1 < minNumericBound || n1 > maxNumericBound || n2 < minNumericBound || n2 > maxNumericBound {
			return fmt.Errorf("numeric range operand out of range [%v, %v]", minNumericBound, maxNumericBound)
		}
		if (op1 != ">" && op1 != ">=") || (op2 != "<" && op2 != "<=") {
			return fmt.Errorf("numeric range operators must be >/>= followed by </<=")
		}
		if n1 > n2 || (n1 == n2 && (op1 != ">=" || op2 != "<=")) {
			return fmt.Errorf("numeric range lower bound cannot exceed upper bound")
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

// MatchJSON parses eventJSON and evaluates whether it matches the compiled pattern.
func (p *CompiledPattern) MatchJSON(eventJSON string) (bool, error) {
	trimmed := strings.TrimSpace(eventJSON)
	if trimmed == "" {
		return false, fmt.Errorf("Event must not be empty")
	}
	var ev any
	dec := json.NewDecoder(bytes.NewReader([]byte(trimmed)))
	if err := dec.Decode(&ev); err != nil {
		return false, fmt.Errorf("invalid Event JSON: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return false, fmt.Errorf("trailing tokens in Event JSON")
	}
	evObj, ok := ev.(map[string]any)
	if !ok {
		return false, fmt.Errorf("Event must be a JSON object")
	}
	return p.MatchMap(evObj), nil
}

// MatchMap evaluates the compiled pattern against an already-decoded Event object.
func (p *CompiledPattern) MatchMap(ev map[string]any) bool {
	if p == nil {
		return true
	}
	return matchObject(p.root, ev)
}

func matchObject(patternObj map[string]any, evObj map[string]any) bool {
	for k, pVal := range patternObj {
		if k == "$or" {
			branches, _ := pVal.([]any)
			matchedAny := false
			for _, br := range branches {
				if brObj, ok := br.(map[string]any); ok && matchObject(brObj, evObj) {
					matchedAny = true
					break
				}
			}
			if !matchedAny {
				return false
			}
			continue
		}

		evVal, present := evObj[k]
		switch pv := pVal.(type) {
		case map[string]any:
			if !present {
				// Could still match if nested branch only checks exists:false, so evaluate against empty map.
				if !matchObject(pv, map[string]any{}) {
					return false
				}
				continue
			}
			if !matchNestedObjectOrArray(pv, evVal) {
				return false
			}
		case []any:
			if !matchFieldArray(pv, evVal, present) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func matchNestedObjectOrArray(pv map[string]any, evVal any) bool {
	switch tv := evVal.(type) {
	case map[string]any:
		return matchObject(pv, tv)
	case []any:
		for _, el := range tv {
			if matchNestedObjectOrArray(pv, el) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func matchFieldArray(matchers []any, evVal any, present bool) bool {
	for _, m := range matchers {
		if matchSingle(m, evVal, present) {
			return true
		}
	}
	return false
}

func matchSingle(matcher any, evVal any, present bool) bool {
	// Handle operator objects first (exists needs presence flag).
	if opMap, ok := matcher.(map[string]any); ok {
		if ex, hasExists := opMap["exists"]; hasExists {
			wantExists, _ := ex.(bool)
			effPresent := present
			if arr, isArr := evVal.([]any); isArr && len(arr) == 0 {
				effPresent = false
			}
			return effPresent == wantExists
		}
		if !present {
			return false
		}
		if arr, isArr := evVal.([]any); isArr {
			// EventBridge/event-ruler evaluates array elements existentially: matches if any element satisfies the operator.
			for _, el := range arr {
				if matchSingle(opMap, el, true) {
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

func matchLiteral(matcher any, evVal any) bool {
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
			if pStr, ok := arg.(string); ok {
				return strings.HasPrefix(s, pStr)
			}
			if subMap, ok := arg.(map[string]any); ok {
				if pStr, ok := subMap["equals-ignore-case"].(string); ok {
					return strings.HasPrefix(strings.ToLower(s), strings.ToLower(pStr))
				}
			}
			return false

		case "suffix":
			s, ok := evVal.(string)
			if !ok {
				return false
			}
			if pStr, ok := arg.(string); ok {
				return strings.HasSuffix(s, pStr)
			}
			if subMap, ok := arg.(map[string]any); ok {
				if pStr, ok := subMap["equals-ignore-case"].(string); ok {
					return strings.HasSuffix(strings.ToLower(s), strings.ToLower(pStr))
				}
			}
			return false

		case "equals-ignore-case":
			s, ok := evVal.(string)
			target, ok2 := arg.(string)
			return ok && ok2 && strings.EqualFold(s, target)

		case "wildcard":
			s, ok := evVal.(string)
			pat, ok2 := arg.(string)
			return ok && ok2 && wildcardMatch(pat, s)

		case "cidr":
			s, ok := evVal.(string)
			cidrStr, ok2 := arg.(string)
			if !ok || !ok2 {
				return false
			}
			prefix, err := netip.ParsePrefix(cidrStr)
			if err != nil {
				return false
			}
			addr, err := netip.ParseAddr(s)
			if err != nil {
				return false
			}
			return prefix.Contains(addr)

		case "numeric":
			num, ok := asFiniteFloat(evVal)
			if !ok {
				return false
			}
			arr, _ := arg.([]any)
			if len(arr) == 2 {
				nop, _ := arr[0].(string)
				bound, _ := asFiniteFloat(arr[1])
				return evalNumericCmp(num, nop, bound)
			}
			if len(arr) == 4 {
				op1, _ := arr[0].(string)
				b1, _ := asFiniteFloat(arr[1])
				op2, _ := arr[2].(string)
				b2, _ := asFiniteFloat(arr[3])
				return evalNumericCmp(num, op1, b1) && evalNumericCmp(num, op2, b2)
			}
			return false

		case "anything-but":
			return evalAnythingBut(arg, evVal)
		}
	}
	return false
}

func evalNumericCmp(v float64, op string, bound float64) bool {
	switch op {
	case "=":
		return v == bound
	case "!=":
		return v != bound
	case "<":
		return v < bound
	case "<=":
		return v <= bound
	case ">":
		return v > bound
	case ">=":
		return v >= bound
	default:
		return false
	}
}

func evalAnythingBut(arg any, evVal any) bool {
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
		for op, sub := range a {
			switch op {
			case "prefix":
				s, ok := evVal.(string)
				p, _ := sub.(string)
				return ok && !strings.HasPrefix(s, p)
			case "suffix":
				s, ok := evVal.(string)
				p, _ := sub.(string)
				return ok && !strings.HasSuffix(s, p)
			case "equals-ignore-case":
				s, ok := evVal.(string)
				p, _ := sub.(string)
				return ok && !strings.EqualFold(s, p)
			case "wildcard":
				s, ok := evVal.(string)
				p, _ := sub.(string)
				return ok && !wildcardMatch(p, s)
			}
		}
		return false
	default:
		return false
	}
}

// wildcardMatch matches s against pat where unescaped '*' matches any sequence of bytes
// and '\*' or '\\' match literal '*' or '\' (linear-time two-pointer algorithm, safe against ReDoS).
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

// sortedKeys returns sorted map keys for deterministic compilation.
func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
