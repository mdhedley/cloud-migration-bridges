package cosmoscore

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/batchcodec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
)

const MaxPatchOperations = 10

type invalidPatchPathError struct {
	msg string
}

func (e *invalidPatchPathError) Error() string {
	return e.msg
}

func invalidPatchPathQueryErr(msg string, cause error) *coretypes.QueryError {
	return coretypes.NewStrictSemanticError("BadRequest", 0, msg, cause)
}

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
func ValidatePatchRequest(req PatchRequest) *coretypes.QueryError {
	if len(req.Operations) == 0 {
		return coretypes.NewBadRequestError("BadRequest", "Patch request must contain at least 1 operation")
	}
	if len(req.Operations) > MaxPatchOperations {
		return coretypes.NewBadRequestError("BadRequest", fmt.Sprintf("Patch request exceeds maximum of %d operations (got %d)", MaxPatchOperations, len(req.Operations)))
	}
	for i, op := range req.Operations {
		if strings.TrimSpace(op.Op) == "" || strings.TrimSpace(op.Path) == "" {
			return coretypes.NewBadRequestError("BadRequest", fmt.Sprintf("Patch operation[%d] requires 'op' and 'path'", i))
		}
	}
	return nil
}

// ApplyPatchValue applies req against a batchcodec.Value (including KindRawJSON)
// and returns the patched batchcodec.Value, preserving >2^53 integers.
func ApplyPatchValue(doc batchcodec.Value, req PatchRequest) (batchcodec.Value, *coretypes.QueryError) {
	mat, err := batchcodec.MaterializeValue(doc)
	if err != nil {
		return batchcodec.Value{}, coretypes.NewBadRequestError("BadRequest", "Invalid patch document payload: "+err.Error())
	}
	docMap, ok := mat.ToAny().(map[string]any)
	if !ok {
		return batchcodec.Value{}, coretypes.NewBadRequestError("BadRequest", "Patch document must be a JSON object")
	}
	normReq := PatchRequest{
		Condition:  req.Condition,
		Operations: make([]PatchOperation, len(req.Operations)),
	}
	for i, op := range req.Operations {
		normReq.Operations[i] = PatchOperation{
			Op:    op.Op,
			Path:  op.Path,
			From:  op.From,
			Value: normalizeAnyValue(op.Value),
		}
	}
	patched, qerr := ApplyPatch(docMap, normReq)
	if qerr != nil {
		return batchcodec.Value{}, qerr
	}
	outVal, err := valueFromSQLResult(patched)
	if err != nil {
		return batchcodec.Value{}, coretypes.NewInternalError("encode patched document", err)
	}
	return outVal, nil
}

// ApplyPatch applies condition evaluation (if present) and all patch operations
// in order against a cloned copy of doc.
func ApplyPatch(doc map[string]any, req PatchRequest) (map[string]any, *coretypes.QueryError) {
	if qerr := ValidatePatchRequest(req); qerr != nil {
		return nil, qerr
	}
	if strings.TrimSpace(req.Condition) != "" {
		ok, qerr := EvaluatePatchCondition(req.Condition, doc)
		if qerr != nil {
			return nil, coretypes.NewBadRequestError("BadRequest", "Invalid patch condition: "+qerr.Message)
		}
		if !ok {
			return nil, coretypes.NewPreconditionFailedError("PreconditionFailed", "Patch condition evaluated to false")
		}
	}

	cur := CloneMapAny(doc)
	for _, op := range req.Operations {
		kind := strings.ToLower(strings.TrimSpace(op.Op))
		segs, err := parsePatchPointer(op.Path)
		if err != nil {
			var pathErr *invalidPatchPathError
			if errors.As(err, &pathErr) {
				return nil, invalidPatchPathQueryErr(err.Error(), err)
			}
			return nil, coretypes.NewBadRequestError("BadRequest", err.Error())
		}
		switch kind {
		case "add":
			if qerr := patchAdd(cur, segs, CloneValue(op.Value)); qerr != nil {
				return nil, qerr
			}
		case "set":
			if qerr := patchSet(cur, segs, CloneValue(op.Value)); qerr != nil {
				return nil, qerr
			}
		case "replace":
			if qerr := patchReplace(cur, segs, CloneValue(op.Value)); qerr != nil {
				return nil, qerr
			}
		case "remove":
			if qerr := patchRemove(cur, segs); qerr != nil {
				return nil, qerr
			}
		case "incr":
			if qerr := patchIncr(cur, segs, op.Value); qerr != nil {
				return nil, qerr
			}
		case "move":
			fromSegs, ferr := parsePatchPointer(op.From)
			if ferr != nil {
				var pathErr *invalidPatchPathError
				if errors.As(ferr, &pathErr) {
					return nil, invalidPatchPathQueryErr("Invalid patch 'from' path: "+ferr.Error(), ferr)
				}
				return nil, coretypes.NewBadRequestError("BadRequest", "Invalid patch 'from' path: "+ferr.Error())
			}
			val, ok := getAtPath(cur, fromSegs)
			if !ok {
				return nil, coretypes.NewBadRequestError("BadRequest", fmt.Sprintf("Patch move source path %q not found", op.From))
			}
			if qerr := patchRemove(cur, fromSegs); qerr != nil {
				return nil, qerr
			}
			if qerr := patchAdd(cur, segs, CloneValue(val)); qerr != nil {
				return nil, qerr
			}
		default:
			return nil, coretypes.NewBadRequestError("BadRequest", fmt.Sprintf("Unsupported patch operation %q", op.Op))
		}
	}
	return cur, nil
}

// EvaluatePatchCondition evaluates a Cosmos Patch condition predicate such as
// `from c where c.creditLimit >= 100` against doc.
func EvaluatePatchCondition(cond string, doc map[string]any) (bool, *coretypes.QueryError) {
	trimmed := strings.TrimSpace(cond)
	lower := strings.ToLower(trimmed)
	alias := "c"
	whereExpr := trimmed

	if strings.HasPrefix(lower, "from ") {
		rest := strings.TrimSpace(trimmed[5:])
		parts := strings.Fields(rest)
		if len(parts) < 3 {
			return false, coretypes.NewBadRequestError("BadRequest", "expected 'FROM <alias> WHERE <expr>'")
		}
		alias = parts[0]
		idx := strings.Index(strings.ToLower(rest), " where ")
		if idx < 0 {
			return false, coretypes.NewBadRequestError("BadRequest", "missing WHERE clause in patch condition")
		}
		whereExpr = strings.TrimSpace(rest[idx+len(" where "):])
	} else if strings.HasPrefix(lower, "where ") {
		whereExpr = strings.TrimSpace(trimmed[6:])
	}

	p := newSQLParser(whereExpr)
	expr, err := p.parseExpr()
	if err != nil {
		return false, coretypes.NewBadRequestError("BadRequest", err.Error())
	}
	if !p.atEOF() {
		return false, coretypes.NewBadRequestError("BadRequest", fmt.Sprintf("unexpected token %q in patch condition", p.peek().lit))
	}
	env := evalEnv{
		bindings: map[string]any{alias: doc},
	}
	val := evalSQLExpr(expr, env)
	return IsTruthy(val), nil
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

func resolveParent(root map[string]any, segs []string) (any, string, *coretypes.QueryError) {
	var cur any = root
	for i := 0; i < len(segs)-1; i++ {
		seg := segs[i]
		switch node := cur.(type) {
		case map[string]any:
			next, ok := node[seg]
			if !ok {
				return nil, "", coretypes.NewBadRequestError("BadRequest", fmt.Sprintf("Target path segment %q does not exist", seg))
			}
			cur = next
		case []any:
			idx, err := strconv.Atoi(seg)
			if err != nil || idx < 0 || idx >= len(node) {
				return nil, "", coretypes.NewBadRequestError("BadRequest", fmt.Sprintf("Invalid array index %q", seg))
			}
			cur = node[idx]
		default:
			return nil, "", coretypes.NewBadRequestError("BadRequest", fmt.Sprintf("Cannot traverse non-container at %q", seg))
		}
	}
	return cur, segs[len(segs)-1], nil
}

func patchSet(root map[string]any, segs []string, val any) *coretypes.QueryError {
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
			return coretypes.NewBadRequestError("BadRequest", fmt.Sprintf("Invalid array index %q for set", leaf))
		}
		p[idx] = val
		return nil
	default:
		return coretypes.NewBadRequestError("BadRequest", "Parent is not an object or array")
	}
}

const maxPatchArrayLen = 1 << 20

func patchAdd(root map[string]any, segs []string, val any) *coretypes.QueryError {
	if len(segs) >= 2 && segs[len(segs)-1] == "-" {
		grand, arrField, qerr := resolveParent(root, segs[:len(segs)-1])
		if qerr != nil {
			return qerr
		}
		gm, ok := grand.(map[string]any)
		if !ok {
			return coretypes.NewBadRequestError("BadRequest", "Array parent must be an object")
		}
		existing, exists := gm[arrField]
		if !exists {
			gm[arrField] = []any{val}
			return nil
		}
		arr, ok := existing.([]any)
		if !ok {
			return coretypes.NewBadRequestError("BadRequest", fmt.Sprintf("Field %q is not an array", arrField))
		}
		if len(arr) >= maxPatchArrayLen {
			return coretypes.NewBadRequestError("BadRequest", "Array length exceeds maximum patch limit")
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
		idx, err := strconv.Atoi(leaf)
		if err != nil || idx < 0 || idx > len(p) {
			return coretypes.NewBadRequestError("BadRequest", fmt.Sprintf("Invalid array index %q for add", leaf))
		}
		grand, arrField, qerr := resolveParent(root, segs[:len(segs)-1])
		if qerr != nil {
			return qerr
		}
		if len(p) >= maxPatchArrayLen {
			return coretypes.NewBadRequestError("BadRequest", "Array length exceeds maximum patch limit")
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
		return coretypes.NewBadRequestError("BadRequest", "Parent is not an object or array")
	}
}

func patchReplace(root map[string]any, segs []string, val any) *coretypes.QueryError {
	parent, leaf, err := resolveParent(root, segs)
	if err != nil {
		return err
	}
	switch p := parent.(type) {
	case map[string]any:
		if _, exists := p[leaf]; !exists {
			return coretypes.NewBadRequestError("BadRequest", fmt.Sprintf("Path %q does not exist for replace", "/"+strings.Join(segs, "/")))
		}
		p[leaf] = val
		return nil
	case []any:
		idx, err := strconv.Atoi(leaf)
		if err != nil || idx < 0 || idx >= len(p) {
			return coretypes.NewBadRequestError("BadRequest", fmt.Sprintf("Invalid array index %q for replace", leaf))
		}
		p[idx] = val
		return nil
	default:
		return coretypes.NewBadRequestError("BadRequest", "Parent is not an object or array")
	}
}

func patchRemove(root map[string]any, segs []string) *coretypes.QueryError {
	parent, leaf, err := resolveParent(root, segs)
	if err != nil {
		return err
	}
	switch p := parent.(type) {
	case map[string]any:
		if _, exists := p[leaf]; !exists {
			return coretypes.NewBadRequestError("BadRequest", fmt.Sprintf("Path %q does not exist for remove", "/"+strings.Join(segs, "/")))
		}
		delete(p, leaf)
		return nil
	case []any:
		idx, err := strconv.Atoi(leaf)
		if err != nil || idx < 0 || idx >= len(p) {
			return coretypes.NewBadRequestError("BadRequest", fmt.Sprintf("Invalid array index %q for remove", leaf))
		}
		grand, arrField, qerr := resolveParent(root, segs[:len(segs)-1])
		if qerr != nil {
			return qerr
		}
		updated := append([]any{}, p[:idx]...)
		updated = append(updated, p[idx+1:]...)
		if gm, ok := grand.(map[string]any); ok {
			gm[arrField] = updated
		}
		return nil
	default:
		return coretypes.NewBadRequestError("BadRequest", "Parent is not an object or array")
	}
}

func patchIncr(root map[string]any, segs []string, delta any) *coretypes.QueryError {
	dNum, ok := ToFloat64(delta)
	if !ok {
		return coretypes.NewBadRequestError("BadRequest", "Patch incr value must be numeric")
	}
	parent, leaf, err := resolveParent(root, segs)
	if err != nil {
		return err
	}
	pm, ok := parent.(map[string]any)
	if !ok {
		return coretypes.NewBadRequestError("BadRequest", "Patch incr parent must be an object")
	}
	curVal, exists := pm[leaf]
	if !exists {
		if dInt, okDI := ToExactInt64(delta); okDI {
			pm[leaf] = dInt
		} else if math.Trunc(dNum) == dNum && dNum >= math.MinInt64 && dNum < float64(math.MaxInt64) {
			pm[leaf] = int64(dNum)
		} else {
			pm[leaf] = dNum
		}
		return nil
	}
	curNum, ok := ToFloat64(curVal)
	if !ok {
		return coretypes.NewBadRequestError("BadRequest", fmt.Sprintf("Field %q is not numeric for incr", leaf))
	}
	if curInt, okCI := ToExactInt64(curVal); okCI {
		if dInt, okDI := ToExactInt64(delta); okDI {
			sumInt := curInt + dInt
			if (dInt > 0 && sumInt > curInt) || (dInt < 0 && sumInt < curInt) || dInt == 0 {
				pm[leaf] = sumInt
				return nil
			}
		}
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
