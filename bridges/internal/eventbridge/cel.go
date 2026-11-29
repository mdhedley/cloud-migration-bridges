package eventbridge

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
)

// EventPatternToCEL deterministically compiles an EventBridge EventPattern JSON
// string into a Google Cloud Eventarc Advanced CEL expression.
func EventPatternToCEL(patternJSON string) (string, error) {
	cp, err := ParseAndValidatePattern(patternJSON)
	if err != nil {
		return "", err
	}
	return compileCELObject(cp.root, "")
}

func compileCELObject(obj map[string]any, pathPrefix string) (string, error) {
	keys := sortedKeys(obj)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		v := obj[k]
		if k == "$or" {
			branches, _ := v.([]any)
			brParts := make([]string, 0, len(branches))
			for _, br := range branches {
				brObj := br.(map[string]any)
				expr, err := compileCELObject(brObj, pathPrefix)
				if err != nil {
					return "", err
				}
				brParts = append(brParts, "("+expr+")")
			}
			parts = append(parts, "("+strings.Join(brParts, " || ")+")")
			continue
		}

		nextPath := k
		if pathPrefix != "" {
			nextPath = pathPrefix + "." + k
		}

		switch val := v.(type) {
		case map[string]any:
			sub, err := compileCELObject(val, nextPath)
			if err != nil {
				return "", err
			}
			parts = append(parts, sub)
		case []any:
			expr, err := compileCELMatchers(nextPath, val)
			if err != nil {
				return "", err
			}
			parts = append(parts, expr)
		}
	}
	return strings.Join(parts, " && "), nil
}

func celAccessor(path string) (parent string, field string, full string) {
	switch path {
	case "source":
		return "message", "source", "message.source"
	case "detail-type":
		return "message", "ebdetailtype", "message.ebdetailtype"
	case "id":
		return "message", "id", "message.id"
	case "resources":
		return "message", "ebresources", "message.ebresources"
	}
	if strings.HasPrefix(path, "detail.") {
		rest := strings.TrimPrefix(path, "detail.")
		segs := strings.Split(rest, ".")
		if len(segs) == 1 {
			return "Payload", segs[0], "Payload." + segs[0]
		}
		parentExpr := "Payload." + strings.Join(segs[:len(segs)-1], ".")
		leaf := segs[len(segs)-1]
		return parentExpr, leaf, parentExpr + "." + leaf
	}
	return "message.attributes", path, fmt.Sprintf("message.attributes[%s]", mustJSON(path))
}

func compileCELMatchers(path string, matchers []any) (string, error) {
	parent, leaf, full := celAccessor(path)
	clauses := make([]string, 0, len(matchers))
	for _, m := range matchers {
		switch item := m.(type) {
		case string:
			clauses = append(clauses, fmt.Sprintf("%s == %s", full, mustJSON(item)))
		case float64:
			clauses = append(clauses, fmt.Sprintf("double(%s) == %g", full, item))
		case bool:
			clauses = append(clauses, fmt.Sprintf("%s == %t", full, item))
		case nil:
			clauses = append(clauses, fmt.Sprintf("%s == null", full))
		case map[string]any:
			c, err := compileCELOperator(parent, leaf, full, item)
			if err != nil {
				return "", err
			}
			clauses = append(clauses, c)
		}
	}
	if len(clauses) == 1 {
		return clauses[0], nil
	}
	return "(" + strings.Join(clauses, " || ") + ")", nil
}

func compileCELOperator(parent, leaf, full string, opMap map[string]any) (string, error) {
	for op, arg := range opMap {
		switch op {
		case "prefix":
			if s, ok := arg.(string); ok {
				return fmt.Sprintf("%s.startsWith(%s)", full, mustJSON(s)), nil
			}
			if sub, ok := arg.(map[string]any); ok {
				s, _ := sub["equals-ignore-case"].(string)
				return fmt.Sprintf("%s.lowerAscii().startsWith(%s)", full, mustJSON(strings.ToLower(s))), nil
			}
		case "suffix":
			if s, ok := arg.(string); ok {
				return fmt.Sprintf("%s.endsWith(%s)", full, mustJSON(s)), nil
			}
			if sub, ok := arg.(map[string]any); ok {
				s, _ := sub["equals-ignore-case"].(string)
				return fmt.Sprintf("%s.lowerAscii().endsWith(%s)", full, mustJSON(strings.ToLower(s))), nil
			}
		case "equals-ignore-case":
			s, _ := arg.(string)
			return fmt.Sprintf("%s.lowerAscii() == %s", full, mustJSON(strings.ToLower(s))), nil
		case "wildcard":
			s, _ := arg.(string)
			rx := "^" + strings.ReplaceAll(regexp.QuoteMeta(s), "\\*", ".*") + "$"
			return fmt.Sprintf("%s.matches(%s)", full, mustJSON(rx)), nil
		case "exists":
			b, _ := arg.(bool)
			if b {
				return fmt.Sprintf("(%s in %s)", mustJSON(leaf), parent), nil
			}
			return fmt.Sprintf("!(%s in %s)", mustJSON(leaf), parent), nil
		case "cidr":
			s, _ := arg.(string)
			return fmt.Sprintf("cidrMatch(%s, %s)", full, mustJSON(s)), nil
		case "numeric":
			arr, _ := arg.([]any)
			if len(arr) == 2 {
				nop, _ := arr[0].(string)
				if nop == "=" {
					nop = "=="
				}
				b, _ := asFiniteFloat(arr[1])
				return fmt.Sprintf("double(%s) %s %g", full, nop, b), nil
			}
			if len(arr) == 4 {
				op1, _ := arr[0].(string)
				b1, _ := asFiniteFloat(arr[1])
				op2, _ := arr[2].(string)
				b2, _ := asFiniteFloat(arr[3])
				return fmt.Sprintf("(double(%s) %s %g && double(%s) %s %g)", full, op1, b1, full, op2, b2), nil
			}
		case "anything-but":
			switch a := arg.(type) {
			case string:
				return fmt.Sprintf("(%s in %s && %s != %s)", mustJSON(leaf), parent, full, mustJSON(a)), nil
			case float64:
				return fmt.Sprintf("(%s in %s && double(%s) != %g)", mustJSON(leaf), parent, full, a), nil
			case []any:
				return fmt.Sprintf("(%s in %s && !(%s in %s))", mustJSON(leaf), parent, full, mustJSON(a)), nil
			case map[string]any:
				for subOp, subArg := range a {
					s, _ := subArg.(string)
					switch subOp {
					case "prefix":
						return fmt.Sprintf("(%s in %s && !%s.startsWith(%s))", mustJSON(leaf), parent, full, mustJSON(s)), nil
					case "suffix":
						return fmt.Sprintf("(%s in %s && !%s.endsWith(%s))", mustJSON(leaf), parent, full, mustJSON(s)), nil
					case "equals-ignore-case":
						return fmt.Sprintf("(%s in %s && %s.lowerAscii() != %s)", mustJSON(leaf), parent, full, mustJSON(strings.ToLower(s))), nil
					case "wildcard":
						rx := "^" + strings.ReplaceAll(regexp.QuoteMeta(s), "\\*", ".*") + "$"
						return fmt.Sprintf("(%s in %s && !%s.matches(%s))", mustJSON(leaf), parent, full, mustJSON(rx)), nil
					}
				}
			}
		}
	}
	return "", fmt.Errorf("unsupported CEL operator")
}

func mustJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}
