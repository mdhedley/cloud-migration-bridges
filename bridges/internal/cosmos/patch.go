package cosmos

import (
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

type invalidPatchPathError struct {
	msg string
}

func (e *invalidPatchPathError) Error() string {
	return e.msg
}

func invalidPatchPathDomainErr(msg string, cause error) error {
	return &errmap.DomainError{
		Kind:       errmap.KindInvalidArgument,
		Origin:     errmap.OriginBridgeSemanticStrict,
		Code:       "BadRequest",
		HTTPStatus: http.StatusBadRequest,
		Message:    msg,
		ExtraHeaders: map[string]string{
			errmap.HeaderBridgeErrorOrigin: string(errmap.OriginBridgeSemanticStrict),
		},
		Cause: cause,
	}
}

const MaxPatchOperations = 10

// PatchOperation models one Cosmos DB partial document update operation.
type PatchOperation struct {
	Op    string `json:"op"`
	Path  string `json:"path"`
	From  string `json:"from,omitempty"`
	Value any    `json:"value,omitempty"`
}

// PatchRequest models the Cosmos DB PATCH payload.
type PatchRequest struct {
	Condition  string           `json:"condition,omitempty"`
	Operations []PatchOperation `json:"operations"`
}

// ValidatePatchRequest verifies operation count (1..10) and basic field validity.
func ValidatePatchRequest(req PatchRequest) error {
	if len(req.Operations) == 0 {
		return badRequestErr("Patch request must contain at least 1 operation")
	}
	if len(req.Operations) > MaxPatchOperations {
		return badRequestErr(fmt.Sprintf("Patch request exceeds maximum of %d operations (got %d)", MaxPatchOperations, len(req.Operations)))
	}
	for i, op := range req.Operations {
		if strings.TrimSpace(op.Op) == "" || strings.TrimSpace(op.Path) == "" {
			return badRequestErr(fmt.Sprintf("Patch operation[%d] requires 'op' and 'path'", i))
		}
	}
	return nil
}

// ApplyPatch applies condition evaluation (if present) and all patch operations
// in order against a cloned copy of doc.
func ApplyPatch(doc map[string]any, req PatchRequest) (map[string]any, error) {
	if err := ValidatePatchRequest(req); err != nil {
		return nil, err
	}
	if strings.TrimSpace(req.Condition) != "" {
		ok, err := EvaluatePatchCondition(req.Condition, doc)
		if err != nil {
			return nil, badRequestErr("Invalid patch condition: " + err.Error())
		}
		if !ok {
			return nil, preconditionFailedErr("Patch condition evaluated to false")
		}
	}

	cur := cloneMapAny(doc)
	for _, op := range req.Operations {
		kind := strings.ToLower(strings.TrimSpace(op.Op))
		segs, err := parsePatchPointer(op.Path)
		if err != nil {
			var pathErr *invalidPatchPathError
			if errors.As(err, &pathErr) {
				return nil, invalidPatchPathDomainErr(err.Error(), err)
			}
			return nil, badRequestErr(err.Error())
		}
		switch kind {
		case "add":
			if err := patchAdd(cur, segs, cloneValue(op.Value)); err != nil {
				return nil, err
			}
		case "set":
			if err := patchSet(cur, segs, cloneValue(op.Value)); err != nil {
				return nil, err
			}
		case "replace":
			if err := patchReplace(cur, segs, cloneValue(op.Value)); err != nil {
				return nil, err
			}
		case "remove":
			if err := patchRemove(cur, segs); err != nil {
				return nil, err
			}
		case "incr":
			if err := patchIncr(cur, segs, op.Value); err != nil {
				return nil, err
			}
		case "move":
			fromSegs, ferr := parsePatchPointer(op.From)
			if ferr != nil {
				var pathErr *invalidPatchPathError
				if errors.As(ferr, &pathErr) {
					return nil, invalidPatchPathDomainErr("Invalid patch 'from' path: "+ferr.Error(), ferr)
				}
				return nil, badRequestErr("Invalid patch 'from' path: " + ferr.Error())
			}
			val, ok := getAtPath(cur, fromSegs)
			if !ok {
				return nil, badRequestErr(fmt.Sprintf("Patch move source path %q not found", op.From))
			}
			if err := patchRemove(cur, fromSegs); err != nil {
				return nil, err
			}
			if err := patchAdd(cur, segs, cloneValue(val)); err != nil {
				return nil, err
			}
		default:
			return nil, badRequestErr(fmt.Sprintf("Unsupported patch operation %q", op.Op))
		}
	}
	return cur, nil
}

// EvaluatePatchCondition evaluates a Cosmos Patch condition predicate such as
// `from c where c.creditLimit >= 100` against doc.
func EvaluatePatchCondition(cond string, doc map[string]any) (bool, error) {
	trimmed := strings.TrimSpace(cond)
	lower := strings.ToLower(trimmed)
	alias := "c"
	whereExpr := trimmed

	if strings.HasPrefix(lower, "from ") {
		rest := strings.TrimSpace(trimmed[5:])
		// Parse alias before WHERE
		parts := strings.Fields(rest)
		if len(parts) < 3 {
			return false, fmt.Errorf("expected 'FROM <alias> WHERE <expr>'")
		}
		alias = parts[0]
		idx := strings.Index(strings.ToLower(rest), " where ")
		if idx < 0 {
			return false, fmt.Errorf("missing WHERE clause in patch condition")
		}
		whereExpr = strings.TrimSpace(rest[idx+len(" where "):])
	} else if strings.HasPrefix(lower, "where ") {
		whereExpr = strings.TrimSpace(trimmed[6:])
	}

	p := newSQLParser(whereExpr)
	expr, err := p.parseExpr()
	if err != nil {
		return false, err
	}
	if !p.atEOF() {
		return false, fmt.Errorf("unexpected token %q in patch condition", p.peek().lit)
	}
	env := evalEnv{
		bindings: map[string]any{alias: doc},
	}
	val := evalSQLExpr(expr, env)
	return isTruthy(val), nil
}

func parsePatchPointer(path string) ([]string, error) {
	if !strings.HasPrefix(path, "/") {
		return nil, &invalidPatchPathError{msg: fmt.Sprintf("patch path %q must start with '/'", path)}
	}
	rawSegs := strings.Split(path[1:], "/")
	if len(rawSegs) == 0 || (len(rawSegs) == 1 && rawSegs[0] == "") {
		return nil, fmt.Errorf("patch path %q cannot be root '/'", path)
	}
	segs := make([]string, len(rawSegs))
	for i, s := range rawSegs {
		segs[i] = strings.ReplaceAll(strings.ReplaceAll(s, "~1", "/"), "~0", "~")
	}
	return segs, nil
}

func getAtPath(root map[string]any, segs []string) (any, bool) {
	var cur any = root
	for _, seg := range segs {
		switch node := cur.(type) {
		case map[string]any:
			v, ok := node[seg]
			if !ok {
				return nil, false
			}
			cur = v
		case []any:
			idx, err := strconv.Atoi(seg)
			if err != nil || idx < 0 || idx >= len(node) {
				return nil, false
			}
			cur = node[idx]
		default:
			return nil, false
		}
	}
	return cur, true
}

func resolveParent(root map[string]any, segs []string) (any, string, error) {
	var cur any = root
	for i := 0; i < len(segs)-1; i++ {
		seg := segs[i]
		switch node := cur.(type) {
		case map[string]any:
			next, ok := node[seg]
			if !ok {
				return nil, "", badRequestErr(fmt.Sprintf("Target path segment %q does not exist", seg))
			}
			cur = next
		case []any:
			idx, err := strconv.Atoi(seg)
			if err != nil || idx < 0 || idx >= len(node) {
				return nil, "", badRequestErr(fmt.Sprintf("Invalid array index %q", seg))
			}
			cur = node[idx]
		default:
			return nil, "", badRequestErr(fmt.Sprintf("Cannot traverse non-container at %q", seg))
		}
	}
	return cur, segs[len(segs)-1], nil
}

func patchSet(root map[string]any, segs []string, val any) error {
	parent, leaf, err := resolveParent(root, segs)
	if err != nil {
		return err
	}
	switch p := parent.(type) {
	case map[string]any:
		p[leaf] = val
		return nil
	case []any:
		idx, err := strconv.Atoi(leaf)
		if err != nil || idx < 0 || idx >= len(p) {
			return badRequestErr(fmt.Sprintf("Invalid array index %q for set", leaf))
		}
		p[idx] = val
		return nil
	default:
		return badRequestErr("Parent is not an object or array")
	}
}

func patchAdd(root map[string]any, segs []string, val any) error {
	if len(segs) >= 2 && segs[len(segs)-1] == "-" {
		// Array append: /arr/-
		grand, arrField, err := resolveParent(root, segs[:len(segs)-1])
		if err != nil {
			return err
		}
		gm, ok := grand.(map[string]any)
		if !ok {
			return badRequestErr("Array parent must be an object")
		}
		existing, exists := gm[arrField]
		if !exists {
			gm[arrField] = []any{val}
			return nil
		}
		arr, ok := existing.([]any)
		if !ok {
			return badRequestErr(fmt.Sprintf("Field %q is not an array", arrField))
		}
		gm[arrField] = append(arr, val)
		return nil
	}

	parent, leaf, err := resolveParent(root, segs)
	if err != nil {
		return err
	}
	switch p := parent.(type) {
	case map[string]any:
		p[leaf] = val
		return nil
	case []any:
		// Array index insertion requires updating parent reference; handle 1-level parent.
		idx, err := strconv.Atoi(leaf)
		if err != nil || idx < 0 || idx > len(p) {
			return badRequestErr(fmt.Sprintf("Invalid array index %q for add", leaf))
		}
		grand, arrField, err := resolveParent(root, segs[:len(segs)-1])
		if err != nil {
			return err
		}
		updated := make([]any, 0, len(p)+1)
		updated = append(updated, p[:idx]...)
		updated = append(updated, val)
		updated = append(updated, p[idx:]...)
		if gm, ok := grand.(map[string]any); ok {
			gm[arrField] = updated
		}
		return nil
	default:
		return badRequestErr("Parent is not an object or array")
	}
}

func patchReplace(root map[string]any, segs []string, val any) error {
	parent, leaf, err := resolveParent(root, segs)
	if err != nil {
		return err
	}
	switch p := parent.(type) {
	case map[string]any:
		if _, exists := p[leaf]; !exists {
			return badRequestErr(fmt.Sprintf("Path %q does not exist for replace", "/"+strings.Join(segs, "/")))
		}
		p[leaf] = val
		return nil
	case []any:
		idx, err := strconv.Atoi(leaf)
		if err != nil || idx < 0 || idx >= len(p) {
			return badRequestErr(fmt.Sprintf("Invalid array index %q for replace", leaf))
		}
		p[idx] = val
		return nil
	default:
		return badRequestErr("Parent is not an object or array")
	}
}

func patchRemove(root map[string]any, segs []string) error {
	parent, leaf, err := resolveParent(root, segs)
	if err != nil {
		return err
	}
	switch p := parent.(type) {
	case map[string]any:
		if _, exists := p[leaf]; !exists {
			return badRequestErr(fmt.Sprintf("Path %q does not exist for remove", "/"+strings.Join(segs, "/")))
		}
		delete(p, leaf)
		return nil
	case []any:
		idx, err := strconv.Atoi(leaf)
		if err != nil || idx < 0 || idx >= len(p) {
			return badRequestErr(fmt.Sprintf("Invalid array index %q for remove", leaf))
		}
		grand, arrField, err := resolveParent(root, segs[:len(segs)-1])
		if err != nil {
			return err
		}
		updated := append([]any{}, p[:idx]...)
		updated = append(updated, p[idx+1:]...)
		if gm, ok := grand.(map[string]any); ok {
			gm[arrField] = updated
		}
		return nil
	default:
		return badRequestErr("Parent is not an object or array")
	}
}

func patchIncr(root map[string]any, segs []string, delta any) error {
	dNum, ok := toFloat64(delta)
	if !ok {
		return badRequestErr("Patch incr value must be numeric")
	}
	parent, leaf, err := resolveParent(root, segs)
	if err != nil {
		return err
	}
	pm, ok := parent.(map[string]any)
	if !ok {
		return badRequestErr("Patch incr parent must be an object")
	}
	curVal, exists := pm[leaf]
	if !exists {
		if math.Trunc(dNum) == dNum {
			pm[leaf] = int64(dNum)
		} else {
			pm[leaf] = dNum
		}
		return nil
	}
	curNum, ok := toFloat64(curVal)
	if !ok {
		return badRequestErr(fmt.Sprintf("Field %q is not numeric for incr", leaf))
	}
	sum := curNum + dNum
	if _, wasInt := curVal.(int64); wasInt && math.Trunc(sum) == sum {
		pm[leaf] = int64(sum)
	} else if math.Trunc(sum) == sum && math.Trunc(curNum) == curNum && math.Trunc(dNum) == dNum {
		pm[leaf] = int64(sum)
	} else {
		pm[leaf] = sum
	}
	return nil
}

func toFloat64(v any) (float64, bool) {
	switch n := v.(type) {
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case float64:
		return n, true
	case float32:
		return float64(n), true
	default:
		return 0, false
	}
}
