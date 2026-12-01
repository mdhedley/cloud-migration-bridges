package cosmoscore

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"unicode"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/batchcodec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
)

type odataCacheEntry struct {
	expr ODataExpr
	err  error
}

var odataFilterCache = coretypes.NewLRUCache[string, odataCacheEntry](512)

// ODataFilterCacheLen returns the number of cached OData $filter ASTs.
func ODataFilterCacheLen() int {
	return odataFilterCache.Len()
}

// ODataFilterCacheCap returns the bounded capacity of the OData $filter LRU cache.
func ODataFilterCacheCap() int {
	return odataFilterCache.Cap()
}

// ClearODataFilterCache clears all cached OData $filter ASTs.
func ClearODataFilterCache() {
	odataFilterCache.Clear()
}

func stripTablePrefix(path string) string {
	if strings.HasPrefix(path, "/bridge/") {
		return strings.TrimPrefix(path, "/bridge")
	}
	if path == "/bridge" {
		return "/"
	}
	return path
}

// ParseTablePath splits an Azure Table OData path into:
// - isBatch: true for /$batch
// - isTablesMeta: true for /Tables or /Tables('...')
// - tableName, partitionKey, rowKey, hasKey, ok
func ParseTablePath(rawPath string) (isBatch bool, isTablesMeta bool, tableName string, pk string, rk string, hasKey bool, ok bool) {
	p := stripTablePrefix(rawPath)
	if p == "/$batch" {
		return true, false, "", "", "", false, true
	}
	trimmed := strings.TrimPrefix(p, "/")
	if trimmed == "" {
		return false, false, "", "", "", false, false
	}

	if trimmed == "Tables" || trimmed == "Tables()" {
		return false, true, "", "", "", false, true
	}
	if strings.HasPrefix(trimmed, "Tables(") && strings.HasSuffix(trimmed, ")") {
		inner := strings.TrimSuffix(strings.TrimPrefix(trimmed, "Tables("), ")")
		inner = strings.TrimSpace(inner)
		if strings.HasPrefix(inner, "'") && strings.HasSuffix(inner, "'") && len(inner) >= 2 {
			tbl := strings.ReplaceAll(inner[1:len(inner)-1], "''", "'")
			return false, true, tbl, "", "", false, true
		}
		return false, true, inner, "", "", false, true
	}

	if idx := strings.IndexByte(trimmed, '('); idx >= 0 && strings.HasSuffix(trimmed, ")") {
		tbl := trimmed[:idx]
		inner := strings.TrimSpace(trimmed[idx+1 : len(trimmed)-1])
		if inner == "" {
			return false, false, tbl, "", "", false, true
		}
		pkVal, rkVal, err := ParseODataEntityKeys(inner)
		if err != nil {
			return false, false, tbl, "", "", false, false
		}
		return false, false, tbl, pkVal, rkVal, true, true
	}

	if !strings.Contains(trimmed, "/") {
		return false, false, trimmed, "", "", false, true
	}
	return false, false, "", "", "", false, false
}

// ParseODataEntityKeys parses `PartitionKey='...',RowKey='...'` inside table entity URLs.
func ParseODataEntityKeys(inner string) (pk, rk string, err error) {
	var parts []string
	var cur strings.Builder
	inQuote := false
	for i := 0; i < len(inner); i++ {
		c := inner[i]
		if c == '\'' {
			if inQuote && i+1 < len(inner) && inner[i+1] == '\'' {
				cur.WriteString("''")
				i++
				continue
			}
			inQuote = !inQuote
			cur.WriteByte(c)
			continue
		}
		if c == ',' && !inQuote {
			parts = append(parts, cur.String())
			cur.Reset()
			continue
		}
		cur.WriteByte(c)
	}
	parts = append(parts, cur.String())

	for _, part := range parts {
		k, v, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		keyName := strings.TrimSpace(k)
		valRaw := strings.TrimSpace(v)
		if strings.HasPrefix(valRaw, "'") && strings.HasSuffix(valRaw, "'") && len(valRaw) >= 2 {
			valRaw = strings.ReplaceAll(valRaw[1:len(valRaw)-1], "''", "'")
		}
		switch strings.ToLower(keyName) {
		case "partitionkey":
			pk = valRaw
		case "rowkey":
			rk = valRaw
		}
	}
	if pk == "" && rk == "" {
		return "", "", fmt.Errorf("missing PartitionKey/RowKey")
	}
	return pk, rk, nil
}

// TableEntityDocID builds the deterministic storage ID for an Azure Table entity.
func TableEntityDocID(pk, rk string) string {
	return coretypes.CompositeDocID(
		coretypes.EncodeDocKeyComponent(pk),
		coretypes.EncodeOrderedStringKey(rk),
	)
}

// ApplyODataSelect projects only the comma-separated fields in sel from fields.
func ApplyODataSelect(fields map[string]any, sel string) map[string]any {
	cols := strings.Split(sel, ",")
	return ApplyODataSelectList(fields, cols)
}

// ApplyODataSelectList projects only the named columns from fields.
func ApplyODataSelectList(fields map[string]any, cols []string) map[string]any {
	out := make(map[string]any, len(cols))
	for _, col := range cols {
		k := strings.TrimSpace(col)
		if k == "" {
			continue
		}
		if v, ok := fields[k]; ok {
			out[k] = CloneValue(v)
		}
	}
	return out
}

// --- OData $filter AST ---

type ODataExpr interface {
	isODataExpr()
}

type ODataLit struct{ Val any }

func (ODataLit) isODataExpr() {}

type ODataBinaryLit []byte

type ODataIdent struct{ Name string }

func (ODataIdent) isODataExpr() {}

type ODataUnary struct {
	Op   string
	Expr ODataExpr
}

func (ODataUnary) isODataExpr() {}

type ODataBinary struct {
	Op    string
	Left  ODataExpr
	Right ODataExpr
}

func (ODataBinary) isODataExpr() {}

type odataTok struct {
	kind string
	lit  string
}

type odataParser struct {
	toks []odataTok
	pos  int
}

// ParseODataFilter parses an OData $filter expression using the bounded LRU cache.
func ParseODataFilter(raw string) (ODataExpr, *coretypes.QueryError) {
	if entry, ok := odataFilterCache.Get(raw); ok {
		if entry.err != nil {
			return nil, coretypes.NewStrictSemanticError("InvalidInput", 0, "Invalid $filter expression: "+entry.err.Error(), entry.err)
		}
		return entry.expr, nil
	}
	expr, err := ParseODataFilterRaw(raw)
	odataFilterCache.Put(raw, odataCacheEntry{expr: expr, err: err})
	if err != nil {
		return nil, coretypes.NewStrictSemanticError("InvalidInput", 0, "Invalid $filter expression: "+err.Error(), err)
	}
	return expr, nil
}

// ParseODataFilterRaw parses an OData $filter expression without consulting the LRU cache.
func ParseODataFilterRaw(raw string) (ODataExpr, error) {
	toks, err := tokenizeOData(raw)
	if err != nil {
		return nil, err
	}
	p := &odataParser{toks: toks}
	expr, err := p.parseOr()
	if err != nil {
		return nil, err
	}
	if p.peek().kind != "EOF" {
		return nil, fmt.Errorf("unexpected token %q", p.peek().lit)
	}
	return expr, nil
}

func tokenizeOData(s string) ([]odataTok, error) {
	var out []odataTok
	i := 0
	n := len(s)
	for i < n {
		c := s[i]
		if unicode.IsSpace(rune(c)) {
			i++
			continue
		}
		if c == '(' || c == ')' {
			out = append(out, odataTok{string(c), string(c)})
			i++
			continue
		}
		if c == '\'' {
			i++
			var sb strings.Builder
			closed := false
			for i < n {
				if s[i] == '\'' {
					if i+1 < n && s[i+1] == '\'' {
						sb.WriteByte('\'')
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				sb.WriteByte(s[i])
				i++
			}
			if !closed {
				return nil, fmt.Errorf("unterminated string literal")
			}
			out = append(out, odataTok{"STR", sb.String()})
			continue
		}
		if strings.HasPrefix(s[i:], "datetime'") || strings.HasPrefix(s[i:], "guid'") {
			q1 := strings.IndexByte(s[i:], '\'')
			rest := s[i+q1+1:]
			q2 := strings.IndexByte(rest, '\'')
			if q2 < 0 {
				return nil, fmt.Errorf("unterminated typed literal")
			}
			out = append(out, odataTok{"STR", rest[:q2]})
			i += q1 + 1 + q2 + 1
			continue
		}
		if strings.HasPrefix(s[i:], "X'") || strings.HasPrefix(s[i:], "x'") || strings.HasPrefix(s[i:], "binary'") {
			q1 := strings.IndexByte(s[i:], '\'')
			rest := s[i+q1+1:]
			q2 := strings.IndexByte(rest, '\'')
			if q2 < 0 {
				return nil, fmt.Errorf("unterminated binary literal")
			}
			out = append(out, odataTok{"BIN", rest[:q2]})
			i += q1 + 1 + q2 + 1
			continue
		}
		if (c >= '0' && c <= '9') || (c == '-' && i+1 < n && s[i+1] >= '0' && s[i+1] <= '9') {
			start := i
			if c == '-' {
				i++
			}
			for i < n && s[i] >= '0' && s[i] <= '9' {
				i++
			}
			if i < n && s[i] == '.' && i+1 < n && s[i+1] >= '0' && s[i+1] <= '9' {
				i++
				for i < n && s[i] >= '0' && s[i] <= '9' {
					i++
				}
			}
			if i < n && (s[i] == 'L' || s[i] == 'l') {
				i++
			}
			out = append(out, odataTok{"NUM", s[start:i]})
			continue
		}
		if isIdentStart(c) {
			start := i
			i++
			for i < n && isIdentChar(s[i]) {
				i++
			}
			out = append(out, odataTok{"ID", s[start:i]})
			continue
		}
		return nil, fmt.Errorf("unexpected character %q", c)
	}
	out = append(out, odataTok{"EOF", ""})
	return out, nil
}

func (p *odataParser) peek() odataTok {
	if p.pos >= len(p.toks) {
		return odataTok{"EOF", ""}
	}
	return p.toks[p.pos]
}

func (p *odataParser) next() odataTok {
	t := p.peek()
	if p.pos < len(p.toks) {
		p.pos++
	}
	return t
}

func (p *odataParser) matchID(kw string) bool {
	t := p.peek()
	if t.kind == "ID" && strings.EqualFold(t.lit, kw) {
		p.pos++
		return true
	}
	return false
}

func (p *odataParser) parseOr() (ODataExpr, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.matchID("or") {
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = ODataBinary{"or", left, right}
	}
	return left, nil
}

func (p *odataParser) parseAnd() (ODataExpr, error) {
	left, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for p.matchID("and") {
		right, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		left = ODataBinary{"and", left, right}
	}
	return left, nil
}

func (p *odataParser) parseNot() (ODataExpr, error) {
	if p.matchID("not") {
		e, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return ODataUnary{"not", e}, nil
	}
	return p.parseRel()
}

func (p *odataParser) parseRel() (ODataExpr, error) {
	left, err := p.parsePrimary()
	if err != nil {
		return nil, err
	}
	for _, op := range []string{"eq", "ne", "gt", "ge", "lt", "le"} {
		if p.matchID(op) {
			right, err := p.parsePrimary()
			if err != nil {
				return nil, err
			}
			return ODataBinary{op, left, right}, nil
		}
	}
	return left, nil
}

func (p *odataParser) parsePrimary() (ODataExpr, error) {
	t := p.next()
	switch t.kind {
	case "(":
		e, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		if p.next().kind != ")" {
			return nil, fmt.Errorf("expected ')'")
		}
		return e, nil
	case "STR":
		return ODataLit{t.lit}, nil
	case "BIN":
		raw, err := hex.DecodeString(strings.TrimSpace(t.lit))
		if err != nil {
			return nil, fmt.Errorf("invalid binary literal %q: %w", t.lit, err)
		}
		return ODataLit{ODataBinaryLit(raw)}, nil
	case "NUM":
		s := strings.TrimRight(t.lit, "Ll")
		if !strings.Contains(s, ".") {
			if iv, err := strconv.ParseInt(s, 10, 64); err == nil {
				return ODataLit{iv}, nil
			}
			if uv, err := strconv.ParseUint(s, 10, 64); err == nil {
				return ODataLit{uv}, nil
			}
		}
		fv, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return nil, err
		}
		return ODataLit{fv}, nil
	case "ID":
		switch strings.ToLower(t.lit) {
		case "true":
			return ODataLit{true}, nil
		case "false":
			return ODataLit{false}, nil
		case "null":
			return ODataLit{nil}, nil
		default:
			return ODataIdent{t.lit}, nil
		}
	default:
		return nil, fmt.Errorf("unexpected token %q in $filter", t.lit)
	}
}

// EvalODataFilter evaluates expr against entity fields.
func EvalODataFilter(expr ODataExpr, fields map[string]any) any {
	switch e := expr.(type) {
	case ODataLit:
		return e.Val
	case ODataIdent:
		if v, ok := fields[e.Name]; ok {
			return v
		}
		return undefinedVal
	case ODataUnary:
		if e.Op == "not" {
			return !IsTruthy(EvalODataFilter(e.Expr, fields))
		}
	case ODataBinary:
		switch e.Op {
		case "and":
			return IsTruthy(EvalODataFilter(e.Left, fields)) && IsTruthy(EvalODataFilter(e.Right, fields))
		case "or":
			return IsTruthy(EvalODataFilter(e.Left, fields)) || IsTruthy(EvalODataFilter(e.Right, fields))
		}
		lv := EvalODataFilter(e.Left, fields)
		rv := EvalODataFilter(e.Right, fields)
		if IsUndefined(lv) || IsUndefined(rv) {
			return false
		}
		switch e.Op {
		case "eq":
			return odataValuesEqual(lv, rv)
		case "ne":
			return !odataValuesEqual(lv, rv)
		case "lt", "le", "gt", "ge":
			cmp, ok := compareSQLComparable(lv, rv)
			if !ok {
				return false
			}
			switch e.Op {
			case "lt":
				return cmp < 0
			case "le":
				return cmp <= 0
			case "gt":
				return cmp > 0
			case "ge":
				return cmp >= 0
			}
		}
	}
	return false
}

func odataValuesEqual(lv, rv any) bool {
	if lb, ok := lv.(ODataBinaryLit); ok {
		rb, okR := asODataBytes(rv)
		return okR && bytes.Equal(lb, rb)
	}
	if rb, ok := rv.(ODataBinaryLit); ok {
		lb, okL := asODataBytes(lv)
		return okL && bytes.Equal(lb, rb)
	}
	return sqlValuesEqual(lv, rv)
}

func asODataBytes(v any) ([]byte, bool) {
	switch tv := v.(type) {
	case ODataBinaryLit:
		return tv, true
	case []byte:
		return tv, true
	case string:
		b, err := base64.StdEncoding.DecodeString(tv)
		if err != nil {
			return nil, false
		}
		return b, true
	default:
		return nil, false
	}
}

// ExtractODataReferencedFields returns the sorted, deduplicated list of entity
// field names referenced by an OData $filter expression and optional $select fields.
func ExtractODataReferencedFields(expr ODataExpr, selectFields []string) []string {
	set := make(map[string]struct{}, len(selectFields))
	for _, f := range selectFields {
		trimmed := strings.TrimSpace(f)
		if trimmed != "" {
			set[trimmed] = struct{}{}
		}
	}
	var walk func(ODataExpr)
	walk = func(e ODataExpr) {
		switch te := e.(type) {
		case ODataIdent:
			if te.Name != "" {
				set[te.Name] = struct{}{}
			}
		case ODataUnary:
			walk(te.Expr)
		case ODataBinary:
			walk(te.Left)
			walk(te.Right)
		}
	}
	if expr != nil {
		walk(expr)
	}
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// CompileODataFilter parses an OData $filter (using the bounded LRU cache),
// computes its PushdownPlan, ReferencedFields, SelectKind, and deterministic ASTKey.
func CompileODataFilter(filter string, selectFields []string) coretypes.CompileResult {
	return CompileODataFilterWithOptions("", filter, selectFields, "", "", 0)
}

// CompileODataFilterWithOptions compiles an OData $filter with table/pagination/scan-cap options.
func CompileODataFilterWithOptions(table, filter string, selectFields []string, nextPK, nextRK string, maxScanDocs int) coretypes.CompileResult {
	trimmedFilter := strings.TrimSpace(filter)
	var cleanSelect []string
	for _, s := range selectFields {
		if t := strings.TrimSpace(s); t != "" {
			cleanSelect = append(cleanSelect, t)
		}
	}
	astKey := CanonicalASTKey("table-odata", trimmedFilter+"|"+strings.Join(cleanSelect, ","))

	var expr ODataExpr
	if trimmedFilter != "" {
		var qerr *coretypes.QueryError
		expr, qerr = ParseODataFilter(trimmedFilter)
		if qerr != nil {
			return coretypes.CompileResult{
				ASTKey: astKey,
				Error:  qerr,
			}
		}
	}

	plan := PlanTableODataPushdown(table, expr, nextPK, nextRK, maxScanDocs)
	refFields := ExtractODataReferencedFields(expr, cleanSelect)
	selectKind := coretypes.SelectKindFullDoc
	if len(cleanSelect) > 0 {
		selectKind = coretypes.SelectKindProjected
	}
	hasResidual := plan.HasResidual || len(cleanSelect) > 0

	return coretypes.CompileResult{
		PushdownPlan:     plan,
		HasResidual:      hasResidual,
		ReferencedFields: refFields,
		SelectKind:       selectKind,
		ASTKey:           astKey,
	}
}

// EvalODataBatch evaluates an OData $filter and optional $select projection over
// a batch of batchcodec.Value entities (supporting KindRawJSON and >2^53 ints).
func EvalODataBatch(filter string, selectFields []string, docs []batchcodec.Value) (ResidualBatchResult, *coretypes.QueryError) {
	trimmedFilter := strings.TrimSpace(filter)
	var expr ODataExpr
	if trimmedFilter != "" {
		var qerr *coretypes.QueryError
		expr, qerr = ParseODataFilter(trimmedFilter)
		if qerr != nil {
			return ResidualBatchResult{}, qerr
		}
	}
	var cleanSelect []string
	for _, s := range selectFields {
		if t := strings.TrimSpace(s); t != "" {
			cleanSelect = append(cleanSelect, t)
		}
	}

	selectKind := coretypes.SelectKindFullDoc
	if len(cleanSelect) > 0 {
		selectKind = coretypes.SelectKindProjected
	}
	canReturnIndices := selectKind.SupportsMatchedIndices()

	res := ResidualBatchResult{
		SelectKind: selectKind,
		HasIndices: canReturnIndices,
	}
	if canReturnIndices {
		res.MatchedIndices = make([]int32, 0, len(docs))
	}
	res.Items = make([]batchcodec.Value, 0, len(docs))

	for i, doc := range docs {
		m, err := materializeDocToMap(doc, coretypes.SchemaModeBilingualNative)
		if err != nil {
			return ResidualBatchResult{}, coretypes.NewBadRequestError("InvalidInput", "Invalid entity payload: "+err.Error())
		}
		if expr != nil && !IsTruthy(EvalODataFilter(expr, m)) {
			continue
		}
		if canReturnIndices {
			res.MatchedIndices = append(res.MatchedIndices, int32(i))
			res.Items = append(res.Items, doc)
			continue
		}
		proj := ApplyODataSelectList(m, cleanSelect)
		pv, verr := valueFromSQLResult(proj)
		if verr != nil {
			return ResidualBatchResult{}, coretypes.NewInternalError("encode projected OData entity", verr)
		}
		res.Items = append(res.Items, pv)
	}
	return res, nil
}
