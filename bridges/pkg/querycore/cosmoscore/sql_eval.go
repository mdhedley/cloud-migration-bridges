package cosmoscore

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/batchcodec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
)

type undefinedMarker struct{}

var undefinedVal = undefinedMarker{}

// UndefinedVal returns the Cosmos SQL `undefined` sentinel value.
func UndefinedVal() any {
	return undefinedVal
}

// IsUndefined reports whether v is the Cosmos SQL `undefined` sentinel.
func IsUndefined(v any) bool {
	_, ok := v.(undefinedMarker)
	return ok
}

type evalEnv struct {
	bindings map[string]any
	params   map[string]any
	origIdx  int32
	reCache  *regexEvalCache
}

const maxCachedRegexes = 1024

type regexCacheKey struct {
	kind string
	pat  string
	mods string
}

type cachedRegex struct {
	re  *regexp.Regexp
	err error
}

type regexEvalCache struct {
	entries  map[regexCacheKey]cachedRegex
	compiles int
}

func newRegexEvalCache() *regexEvalCache {
	return &regexEvalCache{
		entries: make(map[regexCacheKey]cachedRegex),
	}
}

func (c *regexEvalCache) getOrCompile(key regexCacheKey, compileFn func() (*regexp.Regexp, error)) (*regexp.Regexp, error) {
	if c == nil {
		return compileFn()
	}
	if hit, ok := c.entries[key]; ok {
		return hit.re, hit.err
	}
	c.compiles++
	re, err := compileFn()
	if len(c.entries) < maxCachedRegexes {
		c.entries[key] = cachedRegex{re: re, err: err}
	}
	return re, err
}

func (c *regexEvalCache) precompileQuery(q *SelectQuery, params map[string]any) {
	if c == nil || q == nil {
		return
	}
	resolveStaticString := func(expr SQLExpr) (string, bool) {
		switch ex := expr.(type) {
		case LiteralExpr:
			s, ok := ex.Val.(string)
			return s, ok
		case ParamExpr:
			if params != nil {
				if v, ok := params[ex.Name]; ok {
					s, isStr := v.(string)
					return s, isStr
				}
			}
			return "", false
		default:
			return "", false
		}
	}
	var visit func(SQLExpr)
	visit = func(expr SQLExpr) {
		if expr == nil {
			return
		}
		switch e := expr.(type) {
		case CallExpr:
			if strings.EqualFold(e.Name, "REGEXMATCH") && (len(e.Args) == 2 || len(e.Args) == 3) {
				if pat, ok := resolveStaticString(e.Args[1]); ok {
					mods := ""
					modsOK := true
					if len(e.Args) == 3 {
						mods, modsOK = resolveStaticString(e.Args[2])
					}
					if modsOK {
						_, _ = c.getOrCompile(regexCacheKey{kind: "regex", pat: pat, mods: mods}, func() (*regexp.Regexp, error) {
							return compileCosmosRegex(pat, mods)
						})
					}
				}
			}
			for _, arg := range e.Args {
				visit(arg)
			}
		case BinaryExpr:
			if e.Op == "LIKE" {
				if pat, ok := resolveStaticString(e.Right); ok {
					_, _ = c.getOrCompile(regexCacheKey{kind: "like", pat: pat}, func() (*regexp.Regexp, error) {
						return compileSQLLikeRegex(pat)
					})
				}
			}
			visit(e.Left)
			visit(e.Right)
		case UnaryExpr:
			visit(e.Expr)
		case MemberExpr:
			visit(e.Object)
		case IndexExpr:
			visit(e.Object)
			visit(e.Index)
		case InExpr:
			visit(e.Left)
			for _, item := range e.List {
				visit(item)
			}
		case BetweenExpr:
			visit(e.Expr)
			visit(e.Low)
			visit(e.High)
		case ArrayLiteralExpr:
			for _, el := range e.Elements {
				visit(el)
			}
		case ObjectLiteralExpr:
			for _, f := range e.Fields {
				visit(f.Val)
			}
		}
	}
	visit(q.Where)
	visit(q.FromExpr)
	visit(q.ValueExpr)
	for _, item := range q.Projections {
		visit(item.Expr)
	}
	for _, g := range q.GroupBy {
		visit(g)
	}
	for _, ob := range q.OrderBy {
		visit(ob.Expr)
	}
	for _, jc := range q.Joins {
		visit(jc.Path)
	}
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

// ResidualBatchResult holds the output of EvalResidualBatch or EvalODataBatch.
type ResidualBatchResult struct {
	SelectKind     coretypes.SelectKind
	MatchedIndices []int32
	HasIndices     bool
	Items          []batchcodec.Value
}

// ResidualBatchMapResult holds Go-native output for map-based callers.
type ResidualBatchMapResult struct {
	SelectKind     coretypes.SelectKind
	MatchedIndices []int32
	HasIndices     bool
	Items          []any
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
// window clauses (OVER), subqueries, or unknown built-in function CallExpr nodes.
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

func unsupportedSQLQueryErr(uerr *UnsupportedSQLBuiltinError) *coretypes.QueryError {
	return coretypes.NewStrictSemanticError("BadRequest", 1001, uerr.Error(), uerr)
}

func parseAndValidateSQL(rawQuery string) (*SelectQuery, *coretypes.QueryError) {
	q, err := ParseCosmosSQL(rawQuery)
	if err != nil {
		return nil, coretypes.NewBadRequestError("BadRequest", "Invalid Cosmos SQL syntax: "+err.Error())
	}
	if verr := ValidateCosmosSQLAST(q); verr != nil {
		var uerr *UnsupportedSQLBuiltinError
		if errors.As(verr, &uerr) {
			return nil, unsupportedSQLQueryErr(uerr)
		}
		return nil, coretypes.NewBadRequestError("BadRequest", verr.Error())
	}
	return q, nil
}

// BuildQueryPlanV2 constructs a PartitionedQueryExecutionInfo v2 response for SDK Gateway queries.
func BuildQueryPlanV2(rawQuery string) (map[string]any, *coretypes.QueryError) {
	q, qerr := parseAndValidateSQL(rawQuery)
	if qerr != nil {
		return nil, qerr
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

	aggs := CollectAggregates(q)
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

// CollectAggregates returns the aggregate function names referenced in q's SELECT list.
func CollectAggregates(q *SelectQuery) []string {
	var aggs []string
	if q == nil {
		return aggs
	}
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

func exprHasAnyFieldIdent(e SQLExpr) bool {
	if e == nil {
		return false
	}
	switch te := e.(type) {
	case IdentExpr:
		return true
	case MemberExpr:
		return exprHasAnyFieldIdent(te.Object)
	case IndexExpr:
		return exprHasAnyFieldIdent(te.Object) || exprHasAnyFieldIdent(te.Index)
	case CallExpr:
		for _, a := range te.Args {
			if exprHasAnyFieldIdent(a) {
				return true
			}
		}
		return false
	case WindowExpr:
		return true
	case UnaryExpr:
		return exprHasAnyFieldIdent(te.Expr)
	case BinaryExpr:
		return exprHasAnyFieldIdent(te.Left) || exprHasAnyFieldIdent(te.Right)
	case InExpr:
		if exprHasAnyFieldIdent(te.Left) {
			return true
		}
		for _, item := range te.List {
			if exprHasAnyFieldIdent(item) {
				return true
			}
		}
		return false
	case BetweenExpr:
		return exprHasAnyFieldIdent(te.Expr) || exprHasAnyFieldIdent(te.Low) || exprHasAnyFieldIdent(te.High)
	case ArrayLiteralExpr:
		for _, el := range te.Elements {
			if exprHasAnyFieldIdent(el) {
				return true
			}
		}
		return false
	case ObjectLiteralExpr:
		for _, f := range te.Fields {
			if exprHasAnyFieldIdent(f.Val) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

// ClassifySelectKind classifies q into one of coretypes.SelectKind values (Speedup #1).
func ClassifySelectKind(q *SelectQuery) coretypes.SelectKind {
	if q == nil {
		return coretypes.SelectKindFullDoc
	}
	if q.SelectStar && !q.IsSelectValue {
		return coretypes.SelectKindFullDoc
	}
	if len(q.GroupBy) > 0 || len(CollectAggregates(q)) > 0 {
		return coretypes.SelectKindAggregate
	}
	if q.IsSelectValue {
		return coretypes.SelectKindValue
	}
	hasField := false
	for _, p := range q.Projections {
		if exprHasAnyFieldIdent(p.Expr) {
			hasField = true
			break
		}
	}
	if !hasField && len(q.Projections) > 0 {
		return coretypes.SelectKindScalar
	}
	return coretypes.SelectKindProjected
}

// CompileQuery parses & validates query (via the bounded LRU cache), computes its
// PushdownPlan, extracts minimal ReferencedFields, classifies SelectKind, and
// produces a deterministic ASTKey (Speedup #1 + #2).
func CompileQuery(query string, params map[string]any, mode coretypes.SchemaMode, maxScanDocs int) coretypes.CompileResult {
	return CompileQueryWithPlanOptions(query, params, PlanOptions{
		SchemaMode:  mode,
		MaxScanDocs: maxScanDocs,
	})
}

// CompileQueryWithPlanOptions compiles query with explicit container/partition/pagination options.
func CompileQueryWithPlanOptions(query string, params map[string]any, opts PlanOptions) coretypes.CompileResult {
	astKey := CanonicalASTKey(cosmosSQLDialect, query)
	q, qerr := parseAndValidateSQL(query)
	if qerr != nil {
		return coretypes.CompileResult{
			ASTKey: astKey,
			Error:  qerr,
		}
	}

	normParams := normalizeParamsMap(params)
	plan := PlanCosmosPushdown(q, opts, normParams)
	refFields := ExtractReferencedFields(q, normParams)
	selectKind := ClassifySelectKind(q)

	hasLimitOrTop := q.Top != nil || q.Limit != nil
	hasResidual := plan.HasResidual ||
		!q.SelectStar ||
		q.IsSelectValue ||
		q.Distinct ||
		len(q.Joins) > 0 ||
		len(q.GroupBy) > 0 ||
		len(CollectAggregates(q)) > 0 ||
		q.Offset != nil ||
		(hasLimitOrTop && !plan.CanPushLimit)

	return coretypes.CompileResult{
		PushdownPlan:     plan,
		HasResidual:      hasResidual,
		ReferencedFields: refFields,
		SelectKind:       selectKind,
		ASTKey:           astKey,
	}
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
) (results []any, nextContinuation string, err *coretypes.QueryError) {
	params := make(map[string]any, len(req.Parameters))
	for _, p := range req.Parameters {
		params[p.Name] = p.Value
	}
	return ExecuteCosmosSQLWithParams(req.Query, docs, params, maxItemCount, continuation)
}

// ExecuteCosmosSQLWithParams evaluates query over docs with a map of parameters.
func ExecuteCosmosSQLWithParams(
	query string,
	docs []map[string]any,
	params map[string]any,
	maxItemCount int,
	continuation string,
) (results []any, nextContinuation string, qerr *coretypes.QueryError) {
	q, qerr := parseAndValidateSQL(query)
	if qerr != nil {
		return nil, "", qerr
	}
	normParams := normalizeParamsMap(params)
	rows, _, _, nextCont := executeParsedCosmosSQL(q, docs, normParams, maxItemCount, continuation)
	return rows, nextCont, nil
}

// EvalResidualBatch evaluates a Cosmos SQL query over a batch of batchcodec.Value
// documents (supporting KindRawJSON and preserving >2^53 integers), returning
// matched int32[] indices when SelectKind.SupportsMatchedIndices() and no
// structural transformation prevents index-only return.
func EvalResidualBatch(
	query string,
	docs []batchcodec.Value,
	params map[string]any,
	mode coretypes.SchemaMode,
) (ResidualBatchResult, *coretypes.QueryError) {
	res, _, qerr := EvalResidualBatchWithPagination(query, docs, params, mode, 0, "")
	return res, qerr
}

// EvalResidualBatchWithPagination evaluates query over batchcodec.Value docs with optional pagination.
func EvalResidualBatchWithPagination(
	query string,
	docs []batchcodec.Value,
	params map[string]any,
	mode coretypes.SchemaMode,
	maxItemCount int,
	continuation string,
) (ResidualBatchResult, string, *coretypes.QueryError) {
	q, qerr := parseAndValidateSQL(query)
	if qerr != nil {
		return ResidualBatchResult{}, "", qerr
	}

	docMaps := make([]map[string]any, len(docs))
	for i, dv := range docs {
		m, err := materializeDocToMap(dv, mode)
		if err != nil {
			return ResidualBatchResult{}, "", coretypes.NewBadRequestError("BadRequest", "Invalid batch document payload: "+err.Error())
		}
		docMaps[i] = m
	}

	normParams := normalizeParamsMap(params)
	selectKind := ClassifySelectKind(q)
	canReturnIndices := selectKind.SupportsMatchedIndices() &&
		q.FromExpr == nil &&
		len(q.Joins) == 0 &&
		len(q.GroupBy) == 0 &&
		len(CollectAggregates(q)) == 0 &&
		!q.Distinct

	rows, indices, hasIndices, nextCont := executeParsedCosmosSQL(q, docMaps, normParams, maxItemCount, continuation)
	if canReturnIndices && hasIndices {
		items := make([]batchcodec.Value, len(indices))
		for i, idx := range indices {
			items[i] = docs[idx]
		}
		return ResidualBatchResult{
			SelectKind:     selectKind,
			MatchedIndices: indices,
			HasIndices:     true,
			Items:          items,
		}, nextCont, nil
	}

	items := make([]batchcodec.Value, len(rows))
	for i, r := range rows {
		val, verr := valueFromSQLResult(r)
		if verr != nil {
			return ResidualBatchResult{}, "", coretypes.NewInternalError("encode query result row", verr)
		}
		items[i] = val
	}
	return ResidualBatchResult{
		SelectKind: selectKind,
		Items:      items,
	}, nextCont, nil
}

// EvalResidualBatchMaps is a Go-native convenience wrapper over EvalResidualBatch.
func EvalResidualBatchMaps(
	query string,
	docs []map[string]any,
	params map[string]any,
	mode coretypes.SchemaMode,
) (ResidualBatchMapResult, *coretypes.QueryError) {
	q, qerr := parseAndValidateSQL(query)
	if qerr != nil {
		return ResidualBatchMapResult{}, qerr
	}

	docMaps := docs
	if mode.IsStrictEnvelope() {
		docMaps = make([]map[string]any, len(docs))
		for i, d := range docs {
			docMaps[i] = unwrapStrictDocMap(d)
		}
	}
	normParams := normalizeParamsMap(params)
	selectKind := ClassifySelectKind(q)
	rows, indices, hasIndices, _ := executeParsedCosmosSQL(q, docMaps, normParams, 0, "")
	return ResidualBatchMapResult{
		SelectKind:     selectKind,
		MatchedIndices: indices,
		HasIndices:     hasIndices,
		Items:          rows,
	}, nil
}

// EvalResidualBatchRawJSON evaluates query over raw UTF-8 JSON document slices,
// preserving >2^53 integers without float64 truncation.
func EvalResidualBatchRawJSON(
	query string,
	rawDocs [][]byte,
	params map[string]any,
	mode coretypes.SchemaMode,
) (ResidualBatchResult, *coretypes.QueryError) {
	vals := make([]batchcodec.Value, len(rawDocs))
	for i, raw := range rawDocs {
		vals[i] = batchcodec.RawJSONValue(raw)
	}
	return EvalResidualBatch(query, vals, params, mode)
}

func materializeDocToMap(v batchcodec.Value, mode coretypes.SchemaMode) (map[string]any, error) {
	mat, err := batchcodec.MaterializeValue(v)
	if err != nil {
		return nil, err
	}
	if mat.Kind != batchcodec.KindObject {
		return nil, fmt.Errorf("expected document object, got %s", mat.Kind)
	}
	m, ok := mat.ToAny().(map[string]any)
	if !ok {
		return map[string]any{}, nil
	}
	if mode.IsStrictEnvelope() {
		m = unwrapStrictDocMap(m)
	}
	return m, nil
}

func unwrapStrictDocMap(m map[string]any) map[string]any {
	if m == nil {
		return map[string]any{}
	}
	rawStr, ok := m[StrictRawField].(string)
	if !ok || rawStr == "" {
		return m
	}
	dv, err := batchcodec.DecodeJSONValue([]byte(rawStr))
	if err != nil {
		return m
	}
	unwrapped, ok := dv.ToAny().(map[string]any)
	if !ok {
		return m
	}
	if _, hasID := unwrapped["id"]; !hasID {
		if id, ok := m["id"].(string); ok && id != "" {
			unwrapped["id"] = id
		}
	}
	return unwrapped
}

func normalizeParamsMap(params map[string]any) map[string]any {
	if len(params) == 0 {
		return nil
	}
	out := make(map[string]any, len(params))
	for k, v := range params {
		out[k] = normalizeAnyValue(v)
	}
	return out
}

func normalizeAnyValue(v any) any {
	switch tv := v.(type) {
	case batchcodec.Value:
		mat, err := batchcodec.MaterializeValue(tv)
		if err != nil {
			return tv.ToAny()
		}
		return mat.ToAny()
	case *batchcodec.Value:
		if tv == nil {
			return nil
		}
		return normalizeAnyValue(*tv)
	case json.RawMessage:
		dv, err := batchcodec.DecodeJSONValue(tv)
		if err != nil {
			return tv
		}
		return dv.ToAny()
	case json.Number:
		return NormalizeJSONNumbers(tv)
	case map[string]any:
		out := make(map[string]any, len(tv))
		for k, val := range tv {
			out[k] = normalizeAnyValue(val)
		}
		return out
	case []any:
		out := make([]any, len(tv))
		for i, val := range tv {
			out[i] = normalizeAnyValue(val)
		}
		return out
	default:
		return v
	}
}

func valueFromSQLResult(v any) (batchcodec.Value, error) {
	if IsUndefined(v) {
		return batchcodec.NullValue(), nil
	}
	switch tv := v.(type) {
	case map[string]string:
		fields := make([]batchcodec.Field, 0, len(tv))
		keys := make([]string, 0, len(tv))
		for k := range tv {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			fields = append(fields, batchcodec.Field{Key: k, Value: batchcodec.StringValue(tv[k])})
		}
		return batchcodec.ObjectValue(fields), nil
	case []map[string]any:
		arr := make([]batchcodec.Value, len(tv))
		for i, item := range tv {
			ev, err := valueFromSQLResult(item)
			if err != nil {
				return batchcodec.Value{}, err
			}
			arr[i] = ev
		}
		return batchcodec.ArrayValue(arr), nil
	case map[string]any:
		keys := make([]string, 0, len(tv))
		for k := range tv {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		fields := make([]batchcodec.Field, len(keys))
		for i, k := range keys {
			ev, err := valueFromSQLResult(tv[k])
			if err != nil {
				return batchcodec.Value{}, err
			}
			fields[i] = batchcodec.Field{Key: k, Value: ev}
		}
		return batchcodec.ObjectValue(fields), nil
	case []any:
		arr := make([]batchcodec.Value, len(tv))
		for i, item := range tv {
			ev, err := valueFromSQLResult(item)
			if err != nil {
				return batchcodec.Value{}, err
			}
			arr[i] = ev
		}
		return batchcodec.ArrayValue(arr), nil
	default:
		return batchcodec.ValueFromAny(v)
	}
}

func executeParsedCosmosSQL(
	q *SelectQuery,
	docs []map[string]any,
	params map[string]any,
	maxItemCount int,
	continuation string,
) (results []any, matchedIndices []int32, hasIndices bool, nextContinuation string) {
	reCache := newRegexEvalCache()
	reCache.precompileQuery(q, params)
	return executeParsedCosmosSQLWithCache(q, docs, params, maxItemCount, continuation, reCache)
}

func executeParsedCosmosSQLWithCache(
	q *SelectQuery,
	docs []map[string]any,
	params map[string]any,
	maxItemCount int,
	continuation string,
	reCache *regexEvalCache,
) (results []any, matchedIndices []int32, hasIndices bool, nextContinuation string) {
	var envs []evalEnv
	for i, d := range docs {
		baseEnv := evalEnv{
			bindings: map[string]any{q.RootAlias: d},
			params:   params,
			origIdx:  int32(i),
			reCache:  reCache,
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
				expanded = append(expanded, evalEnv{bindings: nb, params: params, origIdx: int32(i), reCache: reCache})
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
					nextEnvs = append(nextEnvs, evalEnv{bindings: nb, params: params, origIdx: int32(i), reCache: reCache})
				}
			}
			rowEnvs = nextEnvs
		}
		envs = append(envs, rowEnvs...)
	}

	filtered := make([]evalEnv, 0, len(envs))
	for _, env := range envs {
		if q.Where != nil {
			if !IsTruthy(evalSQLExpr(q.Where, env)) {
				continue
			}
		}
		filtered = append(filtered, env)
	}

	hasAgg := len(q.GroupBy) > 0 || len(CollectAggregates(q)) > 0
	var rows []any
	var rowIndices []int32
	canTrackIndices := q.SelectStar && !q.IsSelectValue && q.FromExpr == nil && len(q.Joins) == 0 && !hasAgg && !q.Distinct

	if hasAgg {
		rows = evalGroupedQuery(q, filtered)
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

		if canTrackIndices {
			rowIndices = make([]int32, 0, len(filtered))
			rows = make([]any, 0, len(filtered))
			for _, env := range filtered {
				val := projectRow(q, env)
				if IsUndefined(val) {
					continue
				}
				rows = append(rows, val)
				rowIndices = append(rowIndices, env.origIdx)
			}
		} else {
			for _, env := range filtered {
				val := projectRow(q, env)
				if IsUndefined(val) {
					continue
				}
				rows = append(rows, val)
			}
		}
	}

	if q.Distinct {
		rows = deduplicateValues(rows)
	}

	if q.Top != nil && *q.Top < len(rows) {
		rows = rows[:*q.Top]
		if canTrackIndices && *q.Top < len(rowIndices) {
			rowIndices = rowIndices[:*q.Top]
		}
	}
	if q.Offset != nil {
		off := *q.Offset
		if off >= len(rows) {
			rows = nil
			if canTrackIndices {
				rowIndices = nil
			}
		} else {
			rows = rows[off:]
			if canTrackIndices {
				rowIndices = rowIndices[off:]
			}
		}
	}
	if q.Limit != nil && *q.Limit < len(rows) {
		rows = rows[:*q.Limit]
		if canTrackIndices && *q.Limit < len(rowIndices) {
			rowIndices = rowIndices[:*q.Limit]
		}
	}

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
		if canTrackIndices {
			return []any{}, []int32{}, true, ""
		}
		return []any{}, nil, false, ""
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
	if canTrackIndices {
		idxPage := rowIndices[startIdx:endIdx]
		if idxPage == nil {
			idxPage = []int32{}
		}
		return page, idxPage, true, nextContinuation
	}
	return page, nil, false, nextContinuation
}

func evalGroupedQuery(q *SelectQuery, envs []evalEnv) []any {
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
			if !IsUndefined(v) {
				rows = append(rows, v)
			}
			continue
		}
		obj := make(map[string]any, len(q.Projections))
		for idx, proj := range q.Projections {
			val := evalAggExpr(proj.Expr, b.envs)
			if IsUndefined(val) {
				continue
			}
			name := projectionName(proj, idx)
			obj[name] = val
		}
		rows = append(rows, obj)
	}
	return rows
}

func evalAggExpr(expr SQLExpr, envs []evalEnv) any {
	switch te := expr.(type) {
	case CallExpr:
		switch strings.ToUpper(te.Name) {
		case "COUNT":
			if len(te.Args) == 0 {
				return int64(len(envs))
			}
			if lit, ok := te.Args[0].(LiteralExpr); ok && !IsUndefined(lit.Val) {
				return int64(len(envs))
			}
			cnt := int64(0)
			for _, env := range envs {
				v := evalSQLExpr(te.Args[0], env)
				if !IsUndefined(v) {
					cnt++
				}
			}
			return cnt
		case "SUM":
			if len(te.Args) == 0 {
				return undefinedVal
			}
			var intSum int64
			sum := 0.0
			anyNum := false
			allInt := true
			for _, env := range envs {
				v := evalSQLExpr(te.Args[0], env)
				if n, ok := ToFloat64(v); ok {
					anyNum = true
					if iv, isI := ToExactInt64(v); isI && allInt {
						next := intSum + iv
						if (iv > 0 && next < intSum) || (iv < 0 && next > intSum) {
							allInt = false
							sum = float64(intSum) + n
						} else {
							intSum = next
						}
					} else {
						if allInt {
							sum = float64(intSum)
							allInt = false
						}
						sum += n
					}
				}
			}
			if !anyNum {
				if len(envs) > 0 {
					return int64(0)
				}
				return undefinedVal
			}
			if allInt {
				return intSum
			}
			if math.Trunc(sum) == sum && sum >= math.MinInt64 && sum <= math.MaxInt64 {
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
				if n, ok := ToFloat64(v); ok {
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
				if IsUndefined(v) || v == nil {
					continue
				}
				if IsUndefined(best) || compareSQLValues(v, best) < 0 {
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
				if IsUndefined(v) || v == nil {
					continue
				}
				if IsUndefined(best) || compareSQLValues(v, best) > 0 {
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
			return CloneValue(rootDoc)
		}
		return map[string]any{}
	}
	obj := make(map[string]any, len(q.Projections))
	for idx, proj := range q.Projections {
		val := evalSQLExpr(proj.Expr, env)
		if IsUndefined(val) {
			continue
		}
		obj[projectionName(proj, idx)] = CloneValue(val)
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

// EvalSQLExpr evaluates expr against variable bindings and query parameters.
func EvalSQLExpr(expr SQLExpr, bindings map[string]any, params map[string]any) any {
	return evalSQLExpr(expr, evalEnv{bindings: bindings, params: params})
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
			idx, ok := ToInt64(idxVal)
			if !ok || idx < 0 || idx > math.MaxInt32 {
				return undefinedVal
			}
			i := int(idx)
			if i >= len(container) {
				return undefinedVal
			}
			return container[i]
		default:
			return undefinedVal
		}
	case ArrayLiteralExpr:
		out := make([]any, 0, len(e.Elements))
		for _, el := range e.Elements {
			v := evalSQLExpr(el, env)
			if IsUndefined(v) {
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
			if !IsUndefined(v) {
				out[f.Key] = v
			}
		}
		return out
	case UnaryExpr:
		v := evalSQLExpr(e.Expr, env)
		switch e.Op {
		case "NOT":
			if IsUndefined(v) {
				return undefinedVal
			}
			return !IsTruthy(v)
		case "-":
			if iv, ok := ToExactInt64(v); ok && iv != math.MinInt64 {
				return -iv
			}
			if n, ok := ToFloat64(v); ok {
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
		if IsUndefined(lv) {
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
		if IsUndefined(ev) || IsUndefined(lo) || IsUndefined(hi) {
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
		if !IsTruthy(evalSQLExpr(e.Left, env)) {
			return false
		}
		return IsTruthy(evalSQLExpr(e.Right, env))
	case "OR":
		if IsTruthy(evalSQLExpr(e.Left, env)) {
			return true
		}
		return IsTruthy(evalSQLExpr(e.Right, env))
	case "??":
		lv := evalSQLExpr(e.Left, env)
		if !IsUndefined(lv) {
			return lv
		}
		return evalSQLExpr(e.Right, env)
	}

	lv := evalSQLExpr(e.Left, env)
	rv := evalSQLExpr(e.Right, env)
	if IsUndefined(lv) || IsUndefined(rv) {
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
		return matchSQLLikeWithCache(ls, rs, env.reCache)
	case "+", "-", "*", "/", "%":
		if li, ok1 := ToExactInt64(lv); ok1 {
			if ri, ok2 := ToExactInt64(rv); ok2 {
				switch e.Op {
				case "+":
					if res, ok := addInt64Checked(li, ri); ok {
						return float64OrExactInt(res)
					}
				case "-":
					if res, ok := subInt64Checked(li, ri); ok {
						return float64OrExactInt(res)
					}
				case "*":
					if res, ok := mulInt64Checked(li, ri); ok {
						return float64OrExactInt(res)
					}
				}
			}
		}
		ln, ok1 := ToFloat64(lv)
		rn, ok2 := ToFloat64(rv)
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

func float64OrExactInt(v int64) any {
	return v
}

func addInt64Checked(a, b int64) (int64, bool) {
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return 0, false
	}
	return a + b, true
}

func subInt64Checked(a, b int64) (int64, bool) {
	if (b < 0 && a > math.MaxInt64+b) || (b > 0 && a < math.MinInt64+b) {
		return 0, false
	}
	return a - b, true
}

func mulInt64Checked(a, b int64) (int64, bool) {
	if a == 0 || b == 0 {
		return 0, true
	}
	res := a * b
	if (a == -1 && b == math.MinInt64) || (b == -1 && a == math.MinInt64) || res/b != a {
		return 0, false
	}
	return res, true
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
		return !IsUndefined(evalArg(0))
	case "IS_NULL":
		v := evalArg(0)
		return !IsUndefined(v) && v == nil
	case "IS_BOOL":
		_, ok := evalArg(0).(bool)
		return ok
	case "IS_NUMBER":
		_, ok := ToFloat64(evalArg(0))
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
		if IsUndefined(target) {
			return false
		}
		partial := false
		if len(args) >= 3 {
			partial = IsTruthy(evalArg(2))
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
		start, ok := ToInt64(evalArg(1))
		if !ok {
			return undefinedVal
		}
		if start < 0 {
			start = int64(len(arr)) + start
		}
		if start < 0 {
			start = 0
		}
		if start > math.MaxInt32 {
			return []any{}
		}
		startIdx := int(start)
		if startIdx >= len(arr) {
			return []any{}
		}
		end := len(arr)
		if len(args) >= 3 {
			if length, ok := ToInt64(evalArg(2)); ok {
				if length <= 0 {
					return []any{}
				}
				rem := end - startIdx
				if length <= math.MaxInt32 {
					l := int(length)
					if l < rem {
						end = startIdx + l
					}
				}
			}
		}
		return append([]any{}, arr[startIdx:end]...)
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
		if len(args) >= 3 && IsTruthy(evalArg(2)) {
			return strings.HasPrefix(strings.ToLower(s), strings.ToLower(p))
		}
		return strings.HasPrefix(s, p)
	case "ENDSWITH":
		s, ok1 := evalArg(0).(string)
		p, ok2 := evalArg(1).(string)
		if !ok1 || !ok2 {
			return false
		}
		if len(args) >= 3 && IsTruthy(evalArg(2)) {
			return strings.HasSuffix(strings.ToLower(s), strings.ToLower(p))
		}
		return strings.HasSuffix(s, p)
	case "CONTAINS":
		s, ok1 := evalArg(0).(string)
		sub, ok2 := evalArg(1).(string)
		if !ok1 || !ok2 {
			return false
		}
		if len(args) >= 3 && IsTruthy(evalArg(2)) {
			return strings.Contains(strings.ToLower(s), strings.ToLower(sub))
		}
		return strings.Contains(s, sub)
	case "STRINGEQUALS":
		s1, ok1 := evalArg(0).(string)
		s2, ok2 := evalArg(1).(string)
		if !ok1 || !ok2 {
			return false
		}
		if len(args) >= 3 && IsTruthy(evalArg(2)) {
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
		n, ok2 := ToInt64(evalArg(1))
		if !ok || !ok2 || n < 0 {
			return undefinedVal
		}
		r := []rune(s)
		if n > math.MaxInt32 {
			return s
		}
		cnt := int(n)
		if cnt >= len(r) {
			return s
		}
		return string(r[:cnt])
	case "RIGHT":
		s, ok := evalArg(0).(string)
		n, ok2 := ToInt64(evalArg(1))
		if !ok || !ok2 || n < 0 {
			return undefinedVal
		}
		r := []rune(s)
		if n > math.MaxInt32 {
			return s
		}
		cnt := int(n)
		if cnt >= len(r) {
			return s
		}
		return string(r[len(r)-cnt:])
	case "SUBSTRING":
		s, ok := evalArg(0).(string)
		start, ok2 := ToInt64(evalArg(1))
		length, ok3 := ToInt64(evalArg(2))
		if !ok || !ok2 || !ok3 || start < 0 || length < 0 {
			return undefinedVal
		}
		r := []rune(s)
		if start > math.MaxInt32 {
			return ""
		}
		startIdx := int(start)
		if startIdx >= len(r) {
			return ""
		}
		rem := len(r) - startIdx
		end := len(r)
		if length <= math.MaxInt32 {
			l := int(length)
			if l < rem {
				end = startIdx + l
			}
		}
		return string(r[startIdx:end])
	case "CONCAT":
		var sb strings.Builder
		for i := range args {
			v := evalArg(i)
			if IsUndefined(v) || v == nil {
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
		if len(args) < 2 || len(args) > 3 {
			return false
		}
		s, ok1 := evalArg(0).(string)
		pat, ok2 := evalArg(1).(string)
		if !ok1 || !ok2 {
			return false
		}
		mods := ""
		if len(args) == 3 {
			m, ok3 := evalArg(2).(string)
			if !ok3 {
				return false
			}
			mods = m
		}
		re, err := env.reCache.getOrCompile(regexCacheKey{kind: "regex", pat: pat, mods: mods}, func() (*regexp.Regexp, error) {
			return compileCosmosRegex(pat, mods)
		})
		if err != nil {
			return false
		}
		return re.MatchString(s)
	case "ABS":
		if n, ok := ToFloat64(evalArg(0)); ok {
			return math.Abs(n)
		}
	case "CEILING":
		if n, ok := ToFloat64(evalArg(0)); ok {
			return math.Ceil(n)
		}
	case "FLOOR":
		if n, ok := ToFloat64(evalArg(0)); ok {
			return math.Floor(n)
		}
	case "ROUND":
		if n, ok := ToFloat64(evalArg(0)); ok {
			return math.Round(n)
		}
	case "GETCURRENTDATETIME":
		return time.Now().UTC().Format(time.RFC3339Nano)
	case "GETCURRENTTIMESTAMP":
		return time.Now().UTC().UnixMilli()
	case "TOSTRING":
		v := evalArg(0)
		if IsUndefined(v) {
			return undefinedVal
		}
		return fmt.Sprint(v)
	case "IIF":
		if len(args) < 3 {
			return undefinedVal
		}
		if IsTruthy(evalArg(0)) {
			return evalArg(1)
		}
		return evalArg(2)
	case "DATETIMEADD":
		partRaw, ok1 := evalArg(0).(string)
		delta, ok2 := ToInt64(evalArg(1))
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
			v, ok := ToInt64(evalArg(i))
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
		if delta < math.MinInt32 || delta > math.MaxInt32 {
			return time.Time{}, false
		}
		return dt.AddDate(int(delta), 0, 0), true
	case "quarter":
		if delta < math.MinInt32/3 || delta > math.MaxInt32/3 {
			return time.Time{}, false
		}
		return dt.AddDate(0, int(delta)*3, 0), true
	case "month":
		if delta < math.MinInt32 || delta > math.MaxInt32 {
			return time.Time{}, false
		}
		return dt.AddDate(0, int(delta), 0), true
	case "week":
		if delta < math.MinInt32/7 || delta > math.MaxInt32/7 {
			return time.Time{}, false
		}
		return dt.AddDate(0, 0, int(delta)*7), true
	case "day", "dayofyear", "weekday":
		if delta < math.MinInt32 || delta > math.MaxInt32 {
			return time.Time{}, false
		}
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

func stripExtendedRegexWhitespace(pat string) string {
	var sb strings.Builder
	sb.Grow(len(pat))
	inClass := false
	classStart := false
	escaped := false
	inComment := false
	for i := 0; i < len(pat); i++ {
		ch := pat[i]
		if inComment {
			if ch == '\n' {
				inComment = false
			}
			continue
		}
		if escaped {
			sb.WriteByte(ch)
			escaped = false
			classStart = false
			continue
		}
		if ch == '\\' {
			sb.WriteByte(ch)
			escaped = true
			classStart = false
			continue
		}
		if inClass {
			sb.WriteByte(ch)
			if ch == ']' && !classStart {
				inClass = false
			} else if ch == '^' && classStart {
				// Keep classStart true so [^]...] treats ']' right after '^' as literal.
				continue
			} else {
				classStart = false
			}
			continue
		}
		switch ch {
		case '[':
			inClass = true
			classStart = true
			sb.WriteByte(ch)
		case '#':
			inComment = true
		case ' ', '\t', '\n', '\r', '\f', '\v':
			// Ignore unescaped whitespace outside character classes in 'x' mode.
		default:
			sb.WriteByte(ch)
		}
	}
	return sb.String()
}

func compileCosmosRegex(pat, mods string) (*regexp.Regexp, error) {
	var flagI, flagM, flagS, flagX bool
	for _, r := range mods {
		switch r {
		case 'i':
			flagI = true
		case 'm':
			flagM = true
		case 's':
			flagS = true
		case 'x':
			flagX = true
		default:
			return nil, fmt.Errorf("cosmoscore: unsupported REGEXMATCH modifier %q", r)
		}
	}
	if flagX {
		pat = stripExtendedRegexWhitespace(pat)
	}
	var flags strings.Builder
	if flagI {
		flags.WriteByte('i')
	}
	if flagM {
		flags.WriteByte('m')
	}
	if flagS {
		flags.WriteByte('s')
	}
	if flags.Len() > 0 {
		pat = "(?" + flags.String() + ")" + pat
	}
	return regexp.Compile(pat)
}

func compileSQLLikeRegex(pattern string) (*regexp.Regexp, error) {
	var rb strings.Builder
	rb.WriteString("(?s)^")
	for _, ch := range pattern {
		switch ch {
		case '%':
			rb.WriteString(".*")
		case '_':
			rb.WriteString(".")
		default:
			rb.WriteString(regexp.QuoteMeta(string(ch)))
		}
	}
	rb.WriteString("$")
	return regexp.Compile(rb.String())
}

func matchSQLLikeWithCache(s, pattern string, cache *regexEvalCache) bool {
	re, err := cache.getOrCompile(regexCacheKey{kind: "like", pat: pattern}, func() (*regexp.Regexp, error) {
		return compileSQLLikeRegex(pattern)
	})
	if err != nil {
		return false
	}
	return re.MatchString(s)
}

func matchSQLLike(s, pattern string) bool {
	return matchSQLLikeWithCache(s, pattern, nil)
}

// IsTruthy evaluates Cosmos SQL boolean truthiness.
func IsTruthy(v any) bool {
	if IsUndefined(v) || v == nil {
		return false
	}
	switch tv := v.(type) {
	case bool:
		return tv
	case int:
		return tv != 0
	case int32:
		return tv != 0
	case int64:
		return tv != 0
	case uint64:
		return tv != 0
	case float32:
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
	if IsUndefined(a) || IsUndefined(b) {
		return false
	}
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if _, ok1 := ToFloat64(a); ok1 {
		if _, ok2 := ToFloat64(b); ok2 {
			cmp, ok := compareSQLNumbers(a, b)
			return ok && cmp == 0
		}
		return false
	}
	return sqlDeepEqual(a, b)
}

func sqlDeepEqual(a, b any) bool {
	switch va := a.(type) {
	case string:
		vb, ok := b.(string)
		return ok && va == vb
	case bool:
		vb, ok := b.(bool)
		return ok && va == vb
	case []byte:
		vb, ok := b.([]byte)
		return ok && bytes.Equal(va, vb)
	case []any:
		vb, ok := b.([]any)
		if !ok || len(va) != len(vb) {
			return false
		}
		for i := range va {
			if !sqlValuesEqual(va[i], vb[i]) {
				return false
			}
		}
		return true
	case map[string]any:
		vb, ok := b.(map[string]any)
		if !ok || len(va) != len(vb) {
			return false
		}
		for k, valA := range va {
			valB, exists := vb[k]
			if !exists || !sqlValuesEqual(valA, valB) {
				return false
			}
		}
		return true
	default:
		ab, errA := json.Marshal(a)
		bb, errB := json.Marshal(b)
		if errA != nil || errB != nil {
			return false
		}
		return string(ab) == string(bb)
	}
}

func compareSQLNumbers(a, b any) (int, bool) {
	if ia, oka := ToExactInt64(a); oka {
		if ib, okb := ToExactInt64(b); okb {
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
	if ua, oka := a.(uint64); oka {
		if ub, okb := b.(uint64); okb {
			switch {
			case ua < ub:
				return -1, true
			case ua > ub:
				return 1, true
			default:
				return 0, true
			}
		}
		if ib, okb := ToExactInt64(b); okb {
			if ib < 0 {
				return 1, true
			}
			ub := uint64(ib)
			switch {
			case ua < ub:
				return -1, true
			case ua > ub:
				return 1, true
			default:
				return 0, true
			}
		}
	}
	if ub, okb := b.(uint64); okb {
		if ia, oka := ToExactInt64(a); oka {
			if ia < 0 {
				return -1, true
			}
			ua := uint64(ia)
			switch {
			case ua < ub:
				return -1, true
			case ua > ub:
				return 1, true
			default:
				return 0, true
			}
		}
	}

	fa, oka := ToFloat64(a)
	fb, okb := ToFloat64(b)
	if !oka || !okb || math.IsNaN(fa) || math.IsNaN(fb) {
		return 0, false
	}
	if ia, okIntA := ToExactInt64(a); okIntA {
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
	if ua, okU64A := a.(uint64); okU64A {
		if math.IsInf(fb, 1) {
			return -1, true
		}
		if math.IsInf(fb, -1) {
			return 1, true
		}
		ra := new(big.Rat).SetInt(new(big.Int).SetUint64(ua))
		rb := new(big.Rat).SetFloat64(fb)
		return ra.Cmp(rb), true
	}
	if ib, okIntB := ToExactInt64(b); okIntB {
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
	if ub, okU64B := b.(uint64); okU64B {
		if math.IsInf(fa, 1) {
			return 1, true
		}
		if math.IsInf(fa, -1) {
			return -1, true
		}
		ra := new(big.Rat).SetFloat64(fa)
		rb := new(big.Rat).SetInt(new(big.Int).SetUint64(ub))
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
	if IsUndefined(a) || IsUndefined(b) || a == nil || b == nil {
		return 0, false
	}
	if _, okA := ToFloat64(a); okA {
		if _, okB := ToFloat64(b); okB {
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
	if IsUndefined(v) {
		return 0
	}
	if v == nil {
		return 1
	}
	switch v.(type) {
	case bool:
		return 2
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float64, float32:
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
		if IsUndefined(v) {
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
