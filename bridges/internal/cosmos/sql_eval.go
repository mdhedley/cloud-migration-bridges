package cosmos

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"net/http"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

type undefinedMarker struct{}

var undefinedVal = undefinedMarker{}

func isUndefined(v any) bool {
	_, ok := v.(undefinedMarker)
	return ok
}

type evalEnv struct {
	bindings map[string]any
	params   map[string]any
}

// SQLQueryRequest models the Cosmos SQL REST query payload.
type SQLQueryRequest struct {
	Query      string `json:"query"`
	Parameters []struct {
		Name  string `json:"name"`
		Value any    `json:"value"`
	} `json:"parameters"`
}

// UnsupportedSQLBuiltinError identifies an unsupported Cosmos SQL AST function
// or window clause rejected by guard cosmos.unsupported_sql_builtin (F34).
type UnsupportedSQLBuiltinError struct {
	Node   string
	Reason string
}

func (e *UnsupportedSQLBuiltinError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("unsupported Cosmos SQL AST node %s: %s", e.Node, e.Reason)
}

var supportedCosmosSQLBuiltins = map[string]bool{
	"COUNT": true, "SUM": true, "AVG": true, "MIN": true, "MAX": true,
	"IS_DEFINED": true, "IS_NULL": true, "IS_BOOL": true, "IS_NUMBER": true,
	"IS_STRING": true, "IS_ARRAY": true, "IS_OBJECT": true,
	"ARRAY_CONTAINS": true, "ARRAY_LENGTH": true, "ARRAY_SLICE": true, "ARRAY_CONCAT": true,
	"STARTSWITH": true, "ENDSWITH": true, "CONTAINS": true, "STRINGEQUALS": true,
	"LOWER": true, "UPPER": true, "TRIM": true, "LEFT": true, "RIGHT": true,
	"SUBSTRING": true, "CONCAT": true, "LENGTH": true, "REGEXMATCH": true,
	"ABS": true, "CEILING": true, "FLOOR": true, "ROUND": true,
	"GETCURRENTDATETIME": true, "GETCURRENTTIMESTAMP": true, "TOSTRING": true,
	"IIF":         true,
	"DATETIMEADD": true, "DATETIMEDIFF": true, "DATETIMEFROMPARTS": true,
	"DATETIMEPART": true, "DATETIMETOTICKS": true, "DATETIMETOTIMESTAMP": true,
}

// ValidateCosmosSQLAST walks q and rejects spatial (ST_*), UDF (udf.*),
// window clauses (OVER), or unknown built-in function CallExpr nodes.
func ValidateCosmosSQLAST(q *SelectQuery) error {
	if q == nil {
		return nil
	}
	var visit func(SQLExpr) error
	visit = func(expr SQLExpr) error {
		if expr == nil {
			return nil
		}
		switch e := expr.(type) {
		case SubqueryExpr:
			nodeName := e.Kind + "(SELECT ...)"
			if e.Kind == "" || e.Kind == "SCALAR" {
				nodeName = "(SELECT ...)"
			}
			return &UnsupportedSQLBuiltinError{
				Node:   nodeName,
				Reason: "correlated and nested SQL subqueries are not supported",
			}
		case WindowExpr:
			return &UnsupportedSQLBuiltinError{
				Node:   fmt.Sprintf("%s(...) OVER (%s)", e.Call.Name, e.Spec),
				Reason: "window functions (OVER) are not supported across partitions",
			}
		case CallExpr:
			up := strings.ToUpper(strings.TrimSpace(e.Name))
			switch {
			case strings.HasPrefix(up, "ST_"):
				return &UnsupportedSQLBuiltinError{
					Node:   e.Name + "(...)",
					Reason: "spatial built-in functions (ST_*) are not supported",
				}
			case strings.HasPrefix(up, "UDF."):
				return &UnsupportedSQLBuiltinError{
					Node:   e.Name + "(...)",
					Reason: "user-defined functions (udf.*) are not supported",
				}
			case !supportedCosmosSQLBuiltins[up]:
				return &UnsupportedSQLBuiltinError{
					Node:   e.Name + "(...)",
					Reason: "unknown or unsupported Cosmos SQL built-in function",
				}
			}
			for _, arg := range e.Args {
				if err := visit(arg); err != nil {
					return err
				}
			}
		case MemberExpr:
			return visit(e.Object)
		case IndexExpr:
			if err := visit(e.Object); err != nil {
				return err
			}
			return visit(e.Index)
		case UnaryExpr:
			return visit(e.Expr)
		case BinaryExpr:
			if err := visit(e.Left); err != nil {
				return err
			}
			return visit(e.Right)
		case InExpr:
			if err := visit(e.Left); err != nil {
				return err
			}
			for _, item := range e.List {
				if err := visit(item); err != nil {
					return err
				}
			}
		case BetweenExpr:
			if err := visit(e.Expr); err != nil {
				return err
			}
			if err := visit(e.Low); err != nil {
				return err
			}
			return visit(e.High)
		case ArrayLiteralExpr:
			for _, el := range e.Elements {
				if err := visit(el); err != nil {
					return err
				}
			}
		case ObjectLiteralExpr:
			for _, f := range e.Fields {
				if err := visit(f.Val); err != nil {
					return err
				}
			}
		}
		return nil
	}

	if q.IsSelectValue {
		if err := visit(q.ValueExpr); err != nil {
			return err
		}
	}
	for _, p := range q.Projections {
		if err := visit(p.Expr); err != nil {
			return err
		}
	}
	if err := visit(q.FromExpr); err != nil {
		return err
	}
	for _, j := range q.Joins {
		if err := visit(j.Path); err != nil {
			return err
		}
	}
	if err := visit(q.Where); err != nil {
		return err
	}
	for _, g := range q.GroupBy {
		if err := visit(g); err != nil {
			return err
		}
	}
	for _, ob := range q.OrderBy {
		if err := visit(ob.Expr); err != nil {
			return err
		}
	}
	return nil
}

func unsupportedSQLDomainErr(uerr *UnsupportedSQLBuiltinError) *errmap.DomainError {
	return &errmap.DomainError{
		Kind:         errmap.KindInvalidArgument,
		Origin:       errmap.OriginBridgeSemanticStrict,
		Code:         "BadRequest",
		HTTPStatus:   http.StatusBadRequest,
		SubStatus:    1001,
		HasSubStatus: true,
		Message:      uerr.Error(),
		ExtraHeaders: map[string]string{
			errmap.HeaderBridgeErrorOrigin: string(errmap.OriginBridgeSemanticStrict),
		},
		Cause: uerr,
	}
}

// BuildQueryPlanV2 constructs a PartitionedQueryExecutionInfo v2 response for SDK Gateway queries.
func BuildQueryPlanV2(rawQuery string) (map[string]any, error) {
	q, err := ParseCosmosSQL(rawQuery)
	if err != nil {
		return nil, badRequestErr("Invalid Cosmos SQL syntax: " + err.Error())
	}
	if err := ValidateCosmosSQLAST(q); err != nil {
		var uerr *UnsupportedSQLBuiltinError
		if errors.As(err, &uerr) {
			return nil, unsupportedSQLDomainErr(uerr)
		}
		return nil, badRequestErr(err.Error())
	}

	distinctType := "None"
	if q.Distinct {
		distinctType = "Unordered"
		if len(q.OrderBy) > 0 {
			distinctType = "Ordered"
		}
	}

	orderBy := make([]string, 0, len(q.OrderBy))
	orderByExprs := make([]string, 0, len(q.OrderBy))
	for _, ob := range q.OrderBy {
		if ob.Desc {
			orderBy = append(orderBy, "Descending")
		} else {
			orderBy = append(orderBy, "Ascending")
		}
		orderByExprs = append(orderByExprs, exprToSQL(ob.Expr))
	}

	aggs := collectAggregates(q)
	groupByExprs := make([]string, 0, len(q.GroupBy))
	for _, g := range q.GroupBy {
		groupByExprs = append(groupByExprs, exprToSQL(g))
	}

	return map[string]any{
		"partitionedQueryExecutionInfoVersion": 2,
		"queryExecutionInfoVersion":            2,
		"queryInfo": map[string]any{
			"distinctType":           distinctType,
			"top":                    q.Top,
			"offset":                 q.Offset,
			"limit":                  q.Limit,
			"orderBy":                orderBy,
			"orderByExpressions":     orderByExprs,
			"aggregates":             aggs,
			"groupByExpressions":     groupByExprs,
			"hasSelectValue":         q.IsSelectValue,
			"hasNonStreamingOrderBy": false,
			"rewrittenQuery":         rawQuery,
		},
		"queryRanges": []map[string]any{
			{"min": "", "max": "FF", "isMinInclusive": true, "isMaxInclusive": false},
		},
	}, nil
}

func collectAggregates(q *SelectQuery) []string {
	var aggs []string
	var walk func(SQLExpr)
	walk = func(e SQLExpr) {
		switch te := e.(type) {
		case CallExpr:
			up := strings.ToUpper(te.Name)
			switch up {
			case "COUNT", "SUM", "MIN", "MAX", "AVG":
				aggs = append(aggs, up)
			}
			for _, a := range te.Args {
				walk(a)
			}
		case UnaryExpr:
			walk(te.Expr)
		case BinaryExpr:
			walk(te.Left)
			walk(te.Right)
		case ArrayLiteralExpr:
			for _, el := range te.Elements {
				walk(el)
			}
		case ObjectLiteralExpr:
			for _, f := range te.Fields {
				walk(f.Val)
			}
		}
	}
	if q.IsSelectValue && q.ValueExpr != nil {
		walk(q.ValueExpr)
	}
	for _, p := range q.Projections {
		walk(p.Expr)
	}
	return aggs
}

func exprToSQL(e SQLExpr) string {
	switch te := e.(type) {
	case IdentExpr:
		return te.Name
	case MemberExpr:
		return exprToSQL(te.Object) + "." + te.Field
	case ParamExpr:
		return te.Name
	case LiteralExpr:
		b, _ := json.Marshal(te.Val)
		return string(b)
	default:
		return ""
	}
}

// ExecuteCosmosSQL evaluates a Cosmos SQL query over docs and applies pagination.
func ExecuteCosmosSQL(
	req SQLQueryRequest,
	docs []map[string]any,
	maxItemCount int,
	continuation string,
) (results []any, nextContinuation string, err error) {
	q, perr := ParseCosmosSQL(req.Query)
	if perr != nil {
		return nil, "", badRequestErr("Invalid Cosmos SQL syntax: " + perr.Error())
	}
	if verr := ValidateCosmosSQLAST(q); verr != nil {
		var uerr *UnsupportedSQLBuiltinError
		if errors.As(verr, &uerr) {
			return nil, "", unsupportedSQLDomainErr(uerr)
		}
		return nil, "", badRequestErr(verr.Error())
	}

	params := make(map[string]any, len(req.Parameters))
	for _, p := range req.Parameters {
		params[p.Name] = p.Value
	}

	// Build initial row environments and expand intra-document JOINs.
	var envs []evalEnv
	for _, d := range docs {
		baseEnv := evalEnv{
			bindings: map[string]any{q.RootAlias: d},
			params:   params,
		}
		if q.FromExpr != nil {
			sub := evalSQLExpr(q.FromExpr, baseEnv)
			arr, ok := sub.([]any)
			if !ok {
				continue
			}
			expanded := make([]evalEnv, 0, len(arr))
			for _, item := range arr {
				nb := cloneBindings(baseEnv.bindings)
				nb[q.RootAlias] = item
				expanded = append(expanded, evalEnv{bindings: nb, params: params})
			}
			envs = append(envs, expanded...)
			continue
		}
		rowEnvs := []evalEnv{baseEnv}
		for _, jc := range q.Joins {
			var nextEnvs []evalEnv
			for _, cur := range rowEnvs {
				arrVal := evalSQLExpr(jc.Path, cur)
				arr, ok := arrVal.([]any)
				if !ok {
					continue
				}
				for _, elem := range arr {
					nb := cloneBindings(cur.bindings)
					nb[jc.Alias] = elem
					nextEnvs = append(nextEnvs, evalEnv{bindings: nb, params: params})
				}
			}
			rowEnvs = nextEnvs
		}
		envs = append(envs, rowEnvs...)
	}

	// Filter WHERE.
	filtered := make([]evalEnv, 0, len(envs))
	for _, env := range envs {
		if q.Where != nil {
			if !isTruthy(evalSQLExpr(q.Where, env)) {
				continue
			}
		}
		filtered = append(filtered, env)
	}

	// Evaluate GROUP BY / aggregates or flat projections.
	hasAgg := len(q.GroupBy) > 0 || len(collectAggregates(q)) > 0
	var rows []any
	var orderKeys [][]any

	if hasAgg {
		rows, orderKeys = evalGroupedQuery(q, filtered)
	} else {
		if len(q.OrderBy) > 0 {
			sort.SliceStable(filtered, func(i, j int) bool {
				for _, ob := range q.OrderBy {
					vi := evalSQLExpr(ob.Expr, filtered[i])
					vj := evalSQLExpr(ob.Expr, filtered[j])
					cmp := compareSQLValues(vi, vj)
					if cmp != 0 {
						if ob.Desc {
							return cmp > 0
						}
						return cmp < 0
					}
				}
				return false
			})
		}

		for _, env := range filtered {
			val := projectRow(q, env)
			if isUndefined(val) {
				continue
			}
			rows = append(rows, val)
		}
	}
	_ = orderKeys

	if q.Distinct {
		rows = deduplicateValues(rows)
	}

	// Apply TOP and OFFSET / LIMIT.
	if q.Top != nil && *q.Top < len(rows) {
		rows = rows[:*q.Top]
	}
	if q.Offset != nil {
		off := *q.Offset
		if off >= len(rows) {
			rows = nil
		} else {
			rows = rows[off:]
		}
	}
	if q.Limit != nil && *q.Limit < len(rows) {
		rows = rows[:*q.Limit]
	}

	// Apply continuation pagination.
	startIdx := 0
	if continuation != "" {
		var cur struct {
			Offset int `json:"offset"`
		}
		if raw, decErr := base64.RawURLEncoding.DecodeString(continuation); decErr == nil {
			_ = json.Unmarshal(raw, &cur)
			if cur.Offset > 0 {
				startIdx = cur.Offset
			}
		}
	}
	if startIdx >= len(rows) {
		return []any{}, "", nil
	}
	endIdx := len(rows)
	if maxItemCount > 0 && startIdx+maxItemCount < endIdx {
		endIdx = startIdx + maxItemCount
		nextBytes, _ := json.Marshal(struct {
			Offset int `json:"offset"`
		}{Offset: endIdx})
		nextContinuation = base64.RawURLEncoding.EncodeToString(nextBytes)
	}

	page := rows[startIdx:endIdx]
	if page == nil {
		page = []any{}
	}
	return page, nextContinuation, nil
}

func evalGroupedQuery(q *SelectQuery, envs []evalEnv) ([]any, [][]any) {
	type groupBucket struct {
		keyVals []any
		envs    []evalEnv
	}
	var buckets []*groupBucket
	bucketIdx := make(map[string]int)

	if len(q.GroupBy) == 0 {
		buckets = []*groupBucket{{envs: envs}}
	} else {
		for _, env := range envs {
			kVals := make([]any, len(q.GroupBy))
			for i, ge := range q.GroupBy {
				kVals[i] = evalSQLExpr(ge, env)
			}
			kb, _ := json.Marshal(sanitizeUndefinedForKey(kVals))
			ks := string(kb)
			if idx, ok := bucketIdx[ks]; ok {
				buckets[idx].envs = append(buckets[idx].envs, env)
			} else {
				bucketIdx[ks] = len(buckets)
				buckets = append(buckets, &groupBucket{keyVals: kVals, envs: []evalEnv{env}})
			}
		}
	}

	if len(q.OrderBy) > 0 {
		sort.SliceStable(buckets, func(i, j int) bool {
			for _, ob := range q.OrderBy {
				vi := evalAggExpr(ob.Expr, buckets[i].envs)
				vj := evalAggExpr(ob.Expr, buckets[j].envs)
				cmp := compareSQLValues(vi, vj)
				if cmp != 0 {
					if ob.Desc {
						return cmp > 0
					}
					return cmp < 0
				}
			}
			return false
		})
	}

	rows := make([]any, 0, len(buckets))
	for _, b := range buckets {
		if q.IsSelectValue {
			v := evalAggExpr(q.ValueExpr, b.envs)
			if !isUndefined(v) {
				rows = append(rows, v)
			}
			continue
		}
		obj := make(map[string]any, len(q.Projections))
		for idx, proj := range q.Projections {
			val := evalAggExpr(proj.Expr, b.envs)
			if isUndefined(val) {
				continue
			}
			name := projectionName(proj, idx)
			obj[name] = val
		}
		rows = append(rows, obj)
	}
	return rows, nil
}

func evalAggExpr(expr SQLExpr, envs []evalEnv) any {
	switch te := expr.(type) {
	case CallExpr:
		switch strings.ToUpper(te.Name) {
		case "COUNT":
			if len(te.Args) == 0 {
				return int64(len(envs))
			}
			// COUNT(1) counts all rows; COUNT(c.field) counts defined values.
			if lit, ok := te.Args[0].(LiteralExpr); ok && !isUndefined(lit.Val) {
				return int64(len(envs))
			}
			cnt := int64(0)
			for _, env := range envs {
				v := evalSQLExpr(te.Args[0], env)
				if !isUndefined(v) {
					cnt++
				}
			}
			return cnt
		case "SUM":
			if len(te.Args) == 0 {
				return undefinedVal
			}
			sum := 0.0
			anyNum := false
			allInt := true
			for _, env := range envs {
				v := evalSQLExpr(te.Args[0], env)
				if n, ok := toFloat64(v); ok {
					sum += n
					anyNum = true
					if _, isI := v.(int64); !isI {
						if math.Trunc(n) != n {
							allInt = false
						}
					}
				}
			}
			if !anyNum {
				if len(envs) > 0 {
					return int64(0)
				}
				return undefinedVal
			}
			if allInt && math.Trunc(sum) == sum {
				return int64(sum)
			}
			return sum
		case "AVG":
			if len(te.Args) == 0 {
				return undefinedVal
			}
			sum := 0.0
			cnt := 0
			for _, env := range envs {
				v := evalSQLExpr(te.Args[0], env)
				if n, ok := toFloat64(v); ok {
					sum += n
					cnt++
				}
			}
			if cnt == 0 {
				return undefinedVal
			}
			return sum / float64(cnt)
		case "MIN":
			if len(te.Args) == 0 {
				return undefinedVal
			}
			var best any = undefinedVal
			for _, env := range envs {
				v := evalSQLExpr(te.Args[0], env)
				if isUndefined(v) || v == nil {
					continue
				}
				if isUndefined(best) || compareSQLValues(v, best) < 0 {
					best = v
				}
			}
			return best
		case "MAX":
			if len(te.Args) == 0 {
				return undefinedVal
			}
			var best any = undefinedVal
			for _, env := range envs {
				v := evalSQLExpr(te.Args[0], env)
				if isUndefined(v) || v == nil {
					continue
				}
				if isUndefined(best) || compareSQLValues(v, best) > 0 {
					best = v
				}
			}
			return best
		}
	}
	if len(envs) == 0 {
		return undefinedVal
	}
	return evalSQLExpr(expr, envs[0])
}

func projectRow(q *SelectQuery, env evalEnv) any {
	if q.IsSelectValue {
		return evalSQLExpr(q.ValueExpr, env)
	}
	if q.SelectStar {
		if rootDoc, ok := env.bindings[q.RootAlias]; ok {
			return cloneValue(rootDoc)
		}
		return map[string]any{}
	}
	obj := make(map[string]any, len(q.Projections))
	for idx, proj := range q.Projections {
		val := evalSQLExpr(proj.Expr, env)
		if isUndefined(val) {
			continue
		}
		obj[projectionName(proj, idx)] = cloneValue(val)
	}
	return obj
}

func projectionName(proj ProjectionItem, idx int) string {
	if proj.Alias != "" {
		return proj.Alias
	}
	switch e := proj.Expr.(type) {
	case MemberExpr:
		return e.Field
	case IdentExpr:
		return e.Name
	default:
		return fmt.Sprintf("$%d", idx+1)
	}
}

func evalSQLExpr(expr SQLExpr, env evalEnv) any {
	switch e := expr.(type) {
	case LiteralExpr:
		return e.Val
	case ParamExpr:
		if v, ok := env.params[e.Name]; ok {
			return v
		}
		return undefinedVal
	case IdentExpr:
		if v, ok := env.bindings[e.Name]; ok {
			return v
		}
		return undefinedVal
	case MemberExpr:
		obj := evalSQLExpr(e.Object, env)
		m, ok := obj.(map[string]any)
		if !ok {
			return undefinedVal
		}
		val, exists := m[e.Field]
		if !exists {
			return undefinedVal
		}
		return val
	case IndexExpr:
		obj := evalSQLExpr(e.Object, env)
		idxVal := evalSQLExpr(e.Index, env)
		switch container := obj.(type) {
		case map[string]any:
			k, ok := idxVal.(string)
			if !ok {
				return undefinedVal
			}
			v, exists := container[k]
			if !exists {
				return undefinedVal
			}
			return v
		case []any:
			idx, ok := toInt64(idxVal)
			if !ok || idx < 0 || int(idx) >= len(container) {
				return undefinedVal
			}
			return container[idx]
		default:
			return undefinedVal
		}
	case ArrayLiteralExpr:
		out := make([]any, 0, len(e.Elements))
		for _, el := range e.Elements {
			v := evalSQLExpr(el, env)
			if isUndefined(v) {
				out = append(out, nil)
			} else {
				out = append(out, v)
			}
		}
		return out
	case ObjectLiteralExpr:
		out := make(map[string]any, len(e.Fields))
		for _, f := range e.Fields {
			v := evalSQLExpr(f.Val, env)
			if !isUndefined(v) {
				out[f.Key] = v
			}
		}
		return out
	case UnaryExpr:
		v := evalSQLExpr(e.Expr, env)
		switch e.Op {
		case "NOT":
			if isUndefined(v) {
				return undefinedVal
			}
			return !isTruthy(v)
		case "-":
			if n, ok := toFloat64(v); ok {
				if _, isI := v.(int64); isI {
					return -v.(int64)
				}
				return -n
			}
			return undefinedVal
		case "+":
			return v
		}
	case BinaryExpr:
		return evalBinary(e, env)
	case InExpr:
		lv := evalSQLExpr(e.Left, env)
		if isUndefined(lv) {
			return false
		}
		matched := false
		for _, item := range e.List {
			rv := evalSQLExpr(item, env)
			if sqlValuesEqual(lv, rv) {
				matched = true
				break
			}
		}
		if e.Not {
			return !matched
		}
		return matched
	case BetweenExpr:
		ev := evalSQLExpr(e.Expr, env)
		lo := evalSQLExpr(e.Low, env)
		hi := evalSQLExpr(e.High, env)
		if isUndefined(ev) || isUndefined(lo) || isUndefined(hi) {
			return false
		}
		cLo, okLo := compareSQLComparable(ev, lo)
		cHi, okHi := compareSQLComparable(ev, hi)
		if !okLo || !okHi {
			return false
		}
		inRange := cLo >= 0 && cHi <= 0
		if e.Not {
			return !inRange
		}
		return inRange
	case CallExpr:
		return evalSQLFunction(e.Name, e.Args, env)
	}
	return undefinedVal
}

func evalBinary(e BinaryExpr, env evalEnv) any {
	switch e.Op {
	case "AND":
		if !isTruthy(evalSQLExpr(e.Left, env)) {
			return false
		}
		return isTruthy(evalSQLExpr(e.Right, env))
	case "OR":
		if isTruthy(evalSQLExpr(e.Left, env)) {
			return true
		}
		return isTruthy(evalSQLExpr(e.Right, env))
	case "??":
		lv := evalSQLExpr(e.Left, env)
		if !isUndefined(lv) {
			return lv
		}
		return evalSQLExpr(e.Right, env)
	}

	lv := evalSQLExpr(e.Left, env)
	rv := evalSQLExpr(e.Right, env)
	if isUndefined(lv) || isUndefined(rv) {
		return undefinedVal
	}

	switch e.Op {
	case "=":
		return sqlValuesEqual(lv, rv)
	case "!=":
		return !sqlValuesEqual(lv, rv)
	case "<", "<=", ">", ">=":
		cmp, ok := compareSQLComparable(lv, rv)
		if !ok {
			return undefinedVal
		}
		switch e.Op {
		case "<":
			return cmp < 0
		case "<=":
			return cmp <= 0
		case ">":
			return cmp > 0
		case ">=":
			return cmp >= 0
		}
	case "||":
		return fmt.Sprint(lv) + fmt.Sprint(rv)
	case "LIKE":
		ls, ok1 := lv.(string)
		rs, ok2 := rv.(string)
		if !ok1 || !ok2 {
			return false
		}
		return matchSQLLike(ls, rs)
	case "+", "-", "*", "/", "%":
		ln, ok1 := toFloat64(lv)
		rn, ok2 := toFloat64(rv)
		if !ok1 || !ok2 {
			return undefinedVal
		}
		switch e.Op {
		case "+":
			return ln + rn
		case "-":
			return ln - rn
		case "*":
			return ln * rn
		case "/":
			if rn == 0 {
				return undefinedVal
			}
			return ln / rn
		case "%":
			if rn == 0 {
				return undefinedVal
			}
			return math.Mod(ln, rn)
		}
	}
	return undefinedVal
}

func evalSQLFunction(name string, args []SQLExpr, env evalEnv) any {
	evalArg := func(i int) any {
		if i >= len(args) {
			return undefinedVal
		}
		return evalSQLExpr(args[i], env)
	}
	switch strings.ToUpper(name) {
	case "IS_DEFINED":
		if len(args) < 1 {
			return false
		}
		return !isUndefined(evalArg(0))
	case "IS_NULL":
		v := evalArg(0)
		return !isUndefined(v) && v == nil
	case "IS_BOOL":
		_, ok := evalArg(0).(bool)
		return ok
	case "IS_NUMBER":
		_, ok := toFloat64(evalArg(0))
		return ok
	case "IS_STRING":
		_, ok := evalArg(0).(string)
		return ok
	case "IS_ARRAY":
		_, ok := evalArg(0).([]any)
		return ok
	case "IS_OBJECT":
		_, ok := evalArg(0).(map[string]any)
		return ok
	case "ARRAY_CONTAINS":
		arr, ok := evalArg(0).([]any)
		if !ok {
			return false
		}
		target := evalArg(1)
		if isUndefined(target) {
			return false
		}
		partial := false
		if len(args) >= 3 {
			partial = isTruthy(evalArg(2))
		}
		for _, elem := range arr {
			if partial {
				if partialObjectMatch(elem, target) {
					return true
				}
			} else if sqlValuesEqual(elem, target) {
				return true
			}
		}
		return false
	case "ARRAY_LENGTH":
		arr, ok := evalArg(0).([]any)
		if !ok {
			return undefinedVal
		}
		return int64(len(arr))
	case "ARRAY_SLICE":
		arr, ok := evalArg(0).([]any)
		if !ok {
			return undefinedVal
		}
		start, ok := toInt64(evalArg(1))
		if !ok {
			return undefinedVal
		}
		if start < 0 {
			start = int64(len(arr)) + start
		}
		if start < 0 {
			start = 0
		}
		if int(start) >= len(arr) {
			return []any{}
		}
		end := len(arr)
		if len(args) >= 3 {
			if length, ok := toInt64(evalArg(2)); ok && int(start+length) < end {
				if length <= 0 {
					return []any{}
				}
				end = int(start + length)
			}
		}
		return append([]any{}, arr[start:end]...)
	case "ARRAY_CONCAT":
		var out []any
		for i := range args {
			if arr, ok := evalArg(i).([]any); ok {
				out = append(out, arr...)
			}
		}
		return out
	case "STARTSWITH":
		s, ok1 := evalArg(0).(string)
		p, ok2 := evalArg(1).(string)
		if !ok1 || !ok2 {
			return false
		}
		if len(args) >= 3 && isTruthy(evalArg(2)) {
			return strings.HasPrefix(strings.ToLower(s), strings.ToLower(p))
		}
		return strings.HasPrefix(s, p)
	case "ENDSWITH":
		s, ok1 := evalArg(0).(string)
		p, ok2 := evalArg(1).(string)
		if !ok1 || !ok2 {
			return false
		}
		if len(args) >= 3 && isTruthy(evalArg(2)) {
			return strings.HasSuffix(strings.ToLower(s), strings.ToLower(p))
		}
		return strings.HasSuffix(s, p)
	case "CONTAINS":
		s, ok1 := evalArg(0).(string)
		sub, ok2 := evalArg(1).(string)
		if !ok1 || !ok2 {
			return false
		}
		if len(args) >= 3 && isTruthy(evalArg(2)) {
			return strings.Contains(strings.ToLower(s), strings.ToLower(sub))
		}
		return strings.Contains(s, sub)
	case "STRINGEQUALS":
		s1, ok1 := evalArg(0).(string)
		s2, ok2 := evalArg(1).(string)
		if !ok1 || !ok2 {
			return false
		}
		if len(args) >= 3 && isTruthy(evalArg(2)) {
			return strings.EqualFold(s1, s2)
		}
		return s1 == s2
	case "LOWER":
		s, ok := evalArg(0).(string)
		if !ok {
			return undefinedVal
		}
		return strings.ToLower(s)
	case "UPPER":
		s, ok := evalArg(0).(string)
		if !ok {
			return undefinedVal
		}
		return strings.ToUpper(s)
	case "TRIM":
		s, ok := evalArg(0).(string)
		if !ok {
			return undefinedVal
		}
		return strings.TrimSpace(s)
	case "LEFT":
		s, ok := evalArg(0).(string)
		n, ok2 := toInt64(evalArg(1))
		if !ok || !ok2 || n < 0 {
			return undefinedVal
		}
		r := []rune(s)
		if int(n) >= len(r) {
			return s
		}
		return string(r[:n])
	case "RIGHT":
		s, ok := evalArg(0).(string)
		n, ok2 := toInt64(evalArg(1))
		if !ok || !ok2 || n < 0 {
			return undefinedVal
		}
		r := []rune(s)
		if int(n) >= len(r) {
			return s
		}
		return string(r[len(r)-int(n):])
	case "SUBSTRING":
		s, ok := evalArg(0).(string)
		start, ok2 := toInt64(evalArg(1))
		length, ok3 := toInt64(evalArg(2))
		if !ok || !ok2 || !ok3 || start < 0 || length < 0 {
			return undefinedVal
		}
		r := []rune(s)
		if int(start) >= len(r) {
			return ""
		}
		end := int(start + length)
		if end > len(r) {
			end = len(r)
		}
		return string(r[start:end])
	case "CONCAT":
		var sb strings.Builder
		for i := range args {
			v := evalArg(i)
			if isUndefined(v) || v == nil {
				return undefinedVal
			}
			sb.WriteString(fmt.Sprint(v))
		}
		return sb.String()
	case "LENGTH":
		if s, ok := evalArg(0).(string); ok {
			return int64(len([]rune(s)))
		}
		return undefinedVal
	case "REGEXMATCH":
		s, ok1 := evalArg(0).(string)
		pat, ok2 := evalArg(1).(string)
		if !ok1 || !ok2 {
			return false
		}
		re, err := regexp.Compile(pat)
		if err != nil {
			return false
		}
		return re.MatchString(s)
	case "ABS":
		if n, ok := toFloat64(evalArg(0)); ok {
			return math.Abs(n)
		}
	case "CEILING":
		if n, ok := toFloat64(evalArg(0)); ok {
			return math.Ceil(n)
		}
	case "FLOOR":
		if n, ok := toFloat64(evalArg(0)); ok {
			return math.Floor(n)
		}
	case "ROUND":
		if n, ok := toFloat64(evalArg(0)); ok {
			return math.Round(n)
		}
	case "GETCURRENTDATETIME":
		return time.Now().UTC().Format(time.RFC3339Nano)
	case "GETCURRENTTIMESTAMP":
		return time.Now().UTC().UnixMilli()
	case "TOSTRING":
		v := evalArg(0)
		if isUndefined(v) {
			return undefinedVal
		}
		return fmt.Sprint(v)
	case "IIF":
		if len(args) < 3 {
			return undefinedVal
		}
		if isTruthy(evalArg(0)) {
			return evalArg(1)
		}
		return evalArg(2)
	case "DATETIMEADD":
		partRaw, ok1 := evalArg(0).(string)
		delta, ok2 := toInt64(evalArg(1))
		dt, ok3 := parseCosmosDateTime(evalArg(2))
		if !ok1 || !ok2 || !ok3 {
			return undefinedVal
		}
		res, ok := addCosmosDateTime(partRaw, delta, dt)
		if !ok {
			return undefinedVal
		}
		return formatCosmosDateTime(res)
	case "DATETIMEDIFF":
		partRaw, ok1 := evalArg(0).(string)
		dtStart, ok2 := parseCosmosDateTime(evalArg(1))
		dtEnd, ok3 := parseCosmosDateTime(evalArg(2))
		if !ok1 || !ok2 || !ok3 {
			return undefinedVal
		}
		diff, ok := diffCosmosDateTime(partRaw, dtStart, dtEnd)
		if !ok {
			return undefinedVal
		}
		return diff
	case "DATETIMEFROMPARTS":
		if len(args) < 3 || len(args) > 7 {
			return undefinedVal
		}
		vals := make([]int64, 7)
		for i := 0; i < len(args); i++ {
			v, ok := toInt64(evalArg(i))
			if !ok {
				return undefinedVal
			}
			vals[i] = v
		}
		y, mo, d, hh, mi, ss, ns := vals[0], vals[1], vals[2], vals[3], vals[4], vals[5], vals[6]
		if y < 1 || y > 9999 || mo < 1 || mo > 12 || d < 1 || d > 31 ||
			hh < 0 || hh > 23 || mi < 0 || mi > 59 || ss < 0 || ss > 59 || ns < 0 || ns > 999999999 {
			return undefinedVal
		}
		t := time.Date(int(y), time.Month(mo), int(d), int(hh), int(mi), int(ss), int(ns), time.UTC)
		if t.Year() != int(y) || int(t.Month()) != int(mo) || t.Day() != int(d) {
			return undefinedVal
		}
		return formatCosmosDateTime(t)
	case "DATETIMEPART":
		partRaw, ok1 := evalArg(0).(string)
		dt, ok2 := parseCosmosDateTime(evalArg(1))
		if !ok1 || !ok2 {
			return undefinedVal
		}
		val, ok := extractCosmosDateTimePart(partRaw, dt)
		if !ok {
			return undefinedVal
		}
		return val
	case "DATETIMETOTICKS":
		dt, ok := parseCosmosDateTime(evalArg(0))
		if !ok {
			return undefinedVal
		}
		const unixEpochTicks int64 = 621355968000000000
		return unixEpochTicks + dt.Unix()*10000000 + int64(dt.Nanosecond())/100
	case "DATETIMETOTIMESTAMP":
		dt, ok := parseCosmosDateTime(evalArg(0))
		if !ok {
			return undefinedVal
		}
		return dt.UnixMilli()
	}
	return undefinedVal
}

func parseCosmosDateTime(v any) (time.Time, bool) {
	s, ok := v.(string)
	if !ok {
		return time.Time{}, false
	}
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, false
	}
	layouts := []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02T15:04:05.999999999",
		"2006-01-02T15:04:05",
		"2006-01-02",
	}
	for _, layout := range layouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}

func formatCosmosDateTime(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.0000000Z")
}

func normalizeDateTimePart(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "yyyy", "year", "yy":
		return "year"
	case "q", "quarter", "qq":
		return "quarter"
	case "mm", "month", "m":
		return "month"
	case "dayofyear", "dy", "y":
		return "dayofyear"
	case "dd", "day", "d":
		return "day"
	case "ww", "week", "wk":
		return "week"
	case "weekday", "dw":
		return "weekday"
	case "hh", "hour":
		return "hour"
	case "mi", "minute", "n":
		return "minute"
	case "ss", "second", "s":
		return "second"
	case "ms", "millisecond":
		return "millisecond"
	case "mcs", "microsecond":
		return "microsecond"
	case "ns", "nanosecond":
		return "nanosecond"
	default:
		return ""
	}
}

func addCosmosDateTime(partRaw string, delta int64, dt time.Time) (time.Time, bool) {
	switch normalizeDateTimePart(partRaw) {
	case "year":
		return dt.AddDate(int(delta), 0, 0), true
	case "quarter":
		return dt.AddDate(0, int(delta)*3, 0), true
	case "month":
		return dt.AddDate(0, int(delta), 0), true
	case "week":
		return dt.AddDate(0, 0, int(delta)*7), true
	case "day", "dayofyear", "weekday":
		return dt.AddDate(0, 0, int(delta)), true
	case "hour":
		return dt.Add(time.Duration(delta) * time.Hour), true
	case "minute":
		return dt.Add(time.Duration(delta) * time.Minute), true
	case "second":
		return dt.Add(time.Duration(delta) * time.Second), true
	case "millisecond":
		return dt.Add(time.Duration(delta) * time.Millisecond), true
	case "microsecond":
		return dt.Add(time.Duration(delta) * time.Microsecond), true
	case "nanosecond":
		return dt.Add(time.Duration(delta) * time.Nanosecond), true
	default:
		return time.Time{}, false
	}
}

func diffCosmosDateTime(partRaw string, start, end time.Time) (int64, bool) {
	switch normalizeDateTimePart(partRaw) {
	case "year":
		return int64(end.Year() - start.Year()), true
	case "quarter":
		return int64((end.Year()-start.Year())*4 + (int(end.Month())-1)/3 - (int(start.Month())-1)/3), true
	case "month":
		return int64((end.Year()-start.Year())*12 + int(end.Month()) - int(start.Month())), true
	case "day":
		sDay := time.Date(start.Year(), start.Month(), start.Day(), 0, 0, 0, 0, time.UTC)
		eDay := time.Date(end.Year(), end.Month(), end.Day(), 0, 0, 0, 0, time.UTC)
		return int64(eDay.Sub(sDay) / (24 * time.Hour)), true
	case "week":
		sDay := time.Date(start.Year(), start.Month(), start.Day(), 0, 0, 0, 0, time.UTC)
		eDay := time.Date(end.Year(), end.Month(), end.Day(), 0, 0, 0, 0, time.UTC)
		return int64(eDay.Sub(sDay)/(24*time.Hour)) / 7, true
	case "hour":
		return int64(end.Truncate(time.Hour).Sub(start.Truncate(time.Hour)) / time.Hour), true
	case "minute":
		return int64(end.Truncate(time.Minute).Sub(start.Truncate(time.Minute)) / time.Minute), true
	case "second":
		return end.Unix() - start.Unix(), true
	case "millisecond":
		return (end.Unix()-start.Unix())*1000 + int64(end.Nanosecond()/1e6) - int64(start.Nanosecond()/1e6), true
	case "microsecond":
		return (end.Unix()-start.Unix())*1000000 + int64(end.Nanosecond()/1e3) - int64(start.Nanosecond()/1e3), true
	case "nanosecond":
		return (end.Unix()-start.Unix())*1000000000 + int64(end.Nanosecond()) - int64(start.Nanosecond()), true
	default:
		return 0, false
	}
}

func extractCosmosDateTimePart(partRaw string, dt time.Time) (int64, bool) {
	switch normalizeDateTimePart(partRaw) {
	case "year":
		return int64(dt.Year()), true
	case "quarter":
		return int64((int(dt.Month())-1)/3 + 1), true
	case "month":
		return int64(dt.Month()), true
	case "dayofyear":
		return int64(dt.YearDay()), true
	case "day":
		return int64(dt.Day()), true
	case "week":
		return int64((dt.YearDay()-1)/7 + 1), true
	case "weekday":
		return int64(dt.Weekday()) + 1, true
	case "hour":
		return int64(dt.Hour()), true
	case "minute":
		return int64(dt.Minute()), true
	case "second":
		return int64(dt.Second()), true
	case "millisecond":
		return int64(dt.Nanosecond() / 1e6), true
	case "microsecond":
		return int64(dt.Nanosecond() / 1e3), true
	case "nanosecond":
		return int64(dt.Nanosecond()), true
	default:
		return 0, false
	}
}

func partialObjectMatch(candidate, pattern any) bool {
	cm, ok1 := candidate.(map[string]any)
	pm, ok2 := pattern.(map[string]any)
	if !ok1 || !ok2 {
		return sqlValuesEqual(candidate, pattern)
	}
	for k, pv := range pm {
		cv, exists := cm[k]
		if !exists {
			return false
		}
		if !partialObjectMatch(cv, pv) {
			return false
		}
	}
	return true
}

func matchSQLLike(s, pattern string) bool {
	var rb strings.Builder
	rb.WriteString("^")
	for i := 0; i < len(pattern); i++ {
		switch pattern[i] {
		case '%':
			rb.WriteString(".*")
		case '_':
			rb.WriteString(".")
		default:
			rb.WriteString(regexp.QuoteMeta(pattern[i : i+1]))
		}
	}
	rb.WriteString("$")
	re, err := regexp.Compile(rb.String())
	if err != nil {
		return false
	}
	return re.MatchString(s)
}

func isTruthy(v any) bool {
	if isUndefined(v) || v == nil {
		return false
	}
	switch tv := v.(type) {
	case bool:
		return tv
	case int:
		return tv != 0
	case int64:
		return tv != 0
	case float64:
		return tv != 0
	case string:
		return tv != ""
	default:
		return true
	}
}

func sqlValuesEqual(a, b any) bool {
	if isUndefined(a) || isUndefined(b) {
		return false
	}
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if _, ok1 := toFloat64(a); ok1 {
		if _, ok2 := toFloat64(b); ok2 {
			cmp, ok := compareSQLNumbers(a, b)
			return ok && cmp == 0
		}
		return false
	}
	return reflect.DeepEqual(a, b)
}

func toExactInt64(v any) (int64, bool) {
	switch tv := v.(type) {
	case int:
		return int64(tv), true
	case int64:
		return tv, true
	default:
		return 0, false
	}
}

func compareSQLNumbers(a, b any) (int, bool) {
	if ia, oka := toExactInt64(a); oka {
		if ib, okb := toExactInt64(b); okb {
			switch {
			case ia < ib:
				return -1, true
			case ia > ib:
				return 1, true
			default:
				return 0, true
			}
		}
	}
	fa, oka := toFloat64(a)
	fb, okb := toFloat64(b)
	if !oka || !okb || math.IsNaN(fa) || math.IsNaN(fb) {
		return 0, false
	}
	if ia, okIntA := toExactInt64(a); okIntA {
		if math.IsInf(fb, 1) {
			return -1, true
		}
		if math.IsInf(fb, -1) {
			return 1, true
		}
		ra := new(big.Rat).SetInt64(ia)
		rb := new(big.Rat).SetFloat64(fb)
		return ra.Cmp(rb), true
	}
	if ib, okIntB := toExactInt64(b); okIntB {
		if math.IsInf(fa, 1) {
			return 1, true
		}
		if math.IsInf(fa, -1) {
			return -1, true
		}
		ra := new(big.Rat).SetFloat64(fa)
		rb := new(big.Rat).SetInt64(ib)
		return ra.Cmp(rb), true
	}
	switch {
	case fa < fb:
		return -1, true
	case fa > fb:
		return 1, true
	default:
		return 0, true
	}
}

func compareSQLComparable(a, b any) (int, bool) {
	if isUndefined(a) || isUndefined(b) || a == nil || b == nil {
		return 0, false
	}
	if _, okA := toFloat64(a); okA {
		if _, okB := toFloat64(b); okB {
			return compareSQLNumbers(a, b)
		}
		return 0, false
	}
	switch va := a.(type) {
	case string:
		if vb, ok := b.(string); ok {
			return strings.Compare(va, vb), true
		}
	case bool:
		if vb, ok := b.(bool); ok {
			if va == vb {
				return 0, true
			}
			if !va && vb {
				return -1, true
			}
			return 1, true
		}
	}
	return 0, false
}

func compareSQLValues(a, b any) int {
	ta := typeRank(a)
	tb := typeRank(b)
	if ta != tb {
		if ta < tb {
			return -1
		}
		return 1
	}
	switch ta {
	case 0, 1:
		return 0
	case 2:
		ab, _ := a.(bool)
		bb, _ := b.(bool)
		if ab == bb {
			return 0
		}
		if !ab && bb {
			return -1
		}
		return 1
	case 3:
		if cmp, ok := compareSQLNumbers(a, b); ok {
			return cmp
		}
		return 0
	case 4:
		as, _ := a.(string)
		bs, _ := b.(string)
		return strings.Compare(as, bs)
	default:
		ab, _ := json.Marshal(a)
		bb, _ := json.Marshal(b)
		return strings.Compare(string(ab), string(bb))
	}
}

func typeRank(v any) int {
	if isUndefined(v) {
		return 0
	}
	if v == nil {
		return 1
	}
	switch v.(type) {
	case bool:
		return 2
	case int, int64, float64, float32:
		return 3
	case string:
		return 4
	case []any:
		return 5
	case map[string]any:
		return 6
	default:
		return 7
	}
}

func deduplicateValues(vals []any) []any {
	seen := make(map[string]struct{}, len(vals))
	out := make([]any, 0, len(vals))
	for _, v := range vals {
		b, _ := json.Marshal(v)
		k := string(b)
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, v)
	}
	return out
}

func cloneBindings(b map[string]any) map[string]any {
	cp := make(map[string]any, len(b))
	for k, v := range b {
		cp[k] = v
	}
	return cp
}

func sanitizeUndefinedForKey(vals []any) []any {
	out := make([]any, len(vals))
	for i, v := range vals {
		if isUndefined(v) {
			out[i] = "__undefined__"
		} else {
			out[i] = v
		}
	}
	return out
}

// ParseMaxItemCount parses x-ms-max-item-count header (-1 or empty means default).
func ParseMaxItemCount(raw string) int {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0
	}
	n, err := strconv.Atoi(s)
	if err != nil || n <= 0 {
		return 0
	}
	return n
}

// ParseCosmosETagOrStar checks If-Match header against doc.UpdateTime.
func CheckIfMatch(ifMatch string, existing *nosqlstore.Document) (nosqlstore.Precondition, error) {
	im := strings.TrimSpace(ifMatch)
	if im == "" {
		return nosqlstore.Precondition{MustExist: true}, nil
	}
	if im == "*" {
		if existing == nil {
			return nosqlstore.Precondition{}, preconditionFailedErr("Precondition failed: document does not exist for If-Match: *")
		}
		return nosqlstore.Precondition{MustExist: true}, nil
	}
	ts, err := ParseCosmosETag(im)
	if err != nil {
		return nosqlstore.Precondition{}, preconditionFailedErr("Precondition failed: invalid or stale ETag")
	}
	if existing != nil && !existing.UpdateTime.Equal(ts) {
		return nosqlstore.Precondition{}, preconditionFailedErr("Precondition failed: ETag mismatch")
	}
	return nosqlstore.Precondition{MustExist: true, ExpectedUpdTime: &ts}, nil
}

var _ = strconv.Itoa
