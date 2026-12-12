package sbcore

import (
	"fmt"
	"maps"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
)

const (
	// DefaultRuleCacheCapacity is the bounded LRU cache capacity for parsed
	// Service Bus SQL-92 filter ASTs and rule action ASTs (Speedup #2: 256-512 entries).
	DefaultRuleCacheCapacity = 512
)

type ruleCacheKey struct {
	sqlFilter string
	action    string
}

type compiledRule struct {
	filter *sqlFilterNode
	action *compiledAction
}

// RuleEngine evaluates Service Bus SQL-92 filters and rule actions backed by a
// bounded goroutine-safe LRU AST cache (Speedup #2).
type RuleEngine struct {
	cache *coretypes.LRUCache[ruleCacheKey, *compiledRule]
}

// NewRuleEngine creates a RuleEngine with a bounded LRU AST cache.
// If capacity <= 0, DefaultRuleCacheCapacity (512) is used.
func NewRuleEngine(capacity int) *RuleEngine {
	if capacity <= 0 {
		capacity = DefaultRuleCacheCapacity
	}
	return &RuleEngine{
		cache: coretypes.NewLRUCache[ruleCacheKey, *compiledRule](capacity),
	}
}

var defaultRuleEngine = NewRuleEngine(DefaultRuleCacheCapacity)

// CacheLen returns the current number of cached AST entries in the engine.
func (e *RuleEngine) CacheLen() int {
	return e.cache.Len()
}

// CacheCap returns the maximum capacity of the engine's bounded LRU cache.
func (e *RuleEngine) CacheCap() int {
	return e.cache.Cap()
}

// ClearCache clears all cached AST entries in the engine.
func (e *RuleEngine) ClearCache() {
	e.cache.Clear()
}

func (e *RuleEngine) getOrCompileFilter(expr string) *sqlFilterNode {
	key := ruleCacheKey{sqlFilter: expr}
	if entry, ok := e.cache.Get(key); ok && entry.filter != nil {
		return entry.filter
	}
	node := parseSQLFilterNode(expr)
	e.cache.Put(key, &compiledRule{filter: node})
	return node
}

func (e *RuleEngine) getOrCompileAction(action string) *compiledAction {
	key := ruleCacheKey{action: action}
	if entry, ok := e.cache.Get(key); ok && entry.action != nil {
		return entry.action
	}
	act := parseSQLRuleAction(action)
	e.cache.Put(key, &compiledRule{action: act})
	return act
}

func (e *RuleEngine) getOrCompileRulePair(sqlFilter, action string) *compiledRule {
	key := ruleCacheKey{sqlFilter: sqlFilter, action: action}
	if entry, ok := e.cache.Get(key); ok && entry.filter != nil && entry.action != nil {
		return entry
	}
	var fNode *sqlFilterNode
	if entry, ok := e.cache.Get(ruleCacheKey{sqlFilter: sqlFilter}); ok && entry.filter != nil {
		fNode = entry.filter
	} else {
		fNode = parseSQLFilterNode(sqlFilter)
	}
	var aNode *compiledAction
	if entry, ok := e.cache.Get(ruleCacheKey{action: action}); ok && entry.action != nil {
		aNode = entry.action
	} else {
		aNode = parseSQLRuleAction(action)
	}
	pair := &compiledRule{filter: fNode, action: aNode}
	e.cache.Put(key, pair)
	return pair
}

// CompileCorrelationFilter compiles a Service Bus CorrelationFilter into a
// GCP Pub/Sub subscription filter string (max 256 bytes, or "" if unsupported/too long).
func CompileCorrelationFilter(cf *CorrelationFilter) string {
	if cf == nil {
		return ""
	}
	var parts []string
	if cf.Subject != "" {
		parts = append(parts, fmt.Sprintf("attributes._sb_subject = %s", strconv.Quote(cf.Subject)))
	}
	if cf.CorrelationId != "" {
		parts = append(parts, fmt.Sprintf(`attributes."correlation-id" = %s`, strconv.Quote(cf.CorrelationId)))
	}
	if cf.MessageId != "" {
		parts = append(parts, fmt.Sprintf("attributes._sb_id = %s", strconv.Quote(cf.MessageId)))
	}
	if cf.ContentType != "" {
		parts = append(parts, fmt.Sprintf(`attributes."content-type" = %s`, strconv.Quote(cf.ContentType)))
	}
	if cf.ReplyTo != "" {
		parts = append(parts, fmt.Sprintf("attributes._sb_reply_to = %s", strconv.Quote(cf.ReplyTo)))
	}
	if cf.To != "" {
		parts = append(parts, fmt.Sprintf("attributes._sb_to = %s", strconv.Quote(cf.To)))
	}
	if len(cf.Properties) > 0 {
		keys := make([]string, 0, len(cf.Properties))
		for k := range cf.Properties {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if !isPubSubSafeIdent(k) {
				return ""
			}
			parts = append(parts, fmt.Sprintf("attributes.%s = %s", k, strconv.Quote(fmt.Sprint(cf.Properties[k]))))
		}
	}
	if len(parts) == 0 {
		return ""
	}
	compiled := strings.Join(parts, " AND ")
	if len(compiled) > 256 {
		return ""
	}
	return compiled
}

// CompileSQLFilterToPubSub best-effort compiles simple Service Bus SQL filter predicates
// (`1=1`, `1=0`, `sys.Subject = '...'`, `key = '...'`, `key IN (...)`, `key IS NOT NULL`, `AND`)
// into Pub/Sub subscription filter syntax (<= 256 bytes), returning "" when bridge-side evaluation is needed.
func CompileSQLFilterToPubSub(expr string) string {
	trimmed := strings.TrimSpace(expr)
	if trimmed == "" || trimmed == "1=1" || strings.EqualFold(trimmed, "TRUE") {
		return ""
	}
	if trimmed == "1=0" || strings.EqualFold(trimmed, "FALSE") {
		return `attributes._never_match = "true"`
	}
	if len(splitTopLevelKeyword(trimmed, "OR")) > 1 {
		return ""
	}
	clauses := splitTopLevelAND(trimmed)
	if len(clauses) == 0 {
		return ""
	}
	var out []string
	for _, cl := range clauses {
		compiled, ok := compileSQLAtom(cl)
		if !ok {
			return ""
		}
		out = append(out, compiled)
	}
	res := strings.Join(out, " AND ")
	if len(res) > 256 {
		return ""
	}
	return res
}

// MatchesRule reports whether msg satisfies rule (CorrelationFilter, SqlFilter, TrueFilter, FalseFilter).
func MatchesRule(rule RuleMeta, msg Message) bool {
	return defaultRuleEngine.MatchesRule(rule, msg)
}

// MatchesRule reports whether msg satisfies rule using e's bounded LRU AST cache.
func (e *RuleEngine) MatchesRule(rule RuleMeta, msg Message) bool {
	switch rule.FilterType {
	case RuleFilterFalse:
		return false
	case RuleFilterTrue, "":
		if rule.SqlFilter == "" && rule.Correlation == nil {
			return true
		}
		if rule.Correlation != nil {
			return matchesCorrelationFilter(rule.Correlation, msg)
		}
		return e.EvalSQLFilter(rule.SqlFilter, msg)
	case RuleFilterCorrelation:
		return matchesCorrelationFilter(rule.Correlation, msg)
	case RuleFilterSql:
		return e.EvalSQLFilter(rule.SqlFilter, msg)
	default:
		return true
	}
}

// EvalSQLFilter evaluates a Service Bus SQL-92 filter expression against msg
// using the bounded LRU AST cache.
func EvalSQLFilter(expr string, msg Message) bool {
	return defaultRuleEngine.EvalSQLFilter(expr, msg)
}

// EvalSQLFilter evaluates a Service Bus SQL-92 filter expression against msg.
func (e *RuleEngine) EvalSQLFilter(expr string, msg Message) bool {
	return e.getOrCompileFilter(expr).eval(msg)
}

// EvalSQLFilterBatch evaluates a Service Bus SQL-92 filter expression across msgs
// (compiling and caching the AST once) and returns the 0-based indices of matched messages.
func EvalSQLFilterBatch(expr string, msgs []Message) []int32 {
	return defaultRuleEngine.EvalSQLFilterBatch(expr, msgs)
}

// EvalSQLFilterBatch evaluates expr across msgs and returns the 0-based matched indices.
func (e *RuleEngine) EvalSQLFilterBatch(expr string, msgs []Message) []int32 {
	if len(msgs) == 0 {
		return nil
	}
	ast := e.getOrCompileFilter(expr)
	var matched []int32
	for i := range msgs {
		if ast.eval(msgs[i]) {
			matched = append(matched, int32(i))
		}
	}
	return matched
}

// EvalRuleBatch evaluates rule across msgs and returns the 0-based matched indices.
func EvalRuleBatch(rule RuleMeta, msgs []Message) []int32 {
	return defaultRuleEngine.EvalRuleBatch(rule, msgs)
}

// EvalRuleBatch evaluates rule across msgs using e's cache and returns matched indices.
func (e *RuleEngine) EvalRuleBatch(rule RuleMeta, msgs []Message) []int32 {
	if len(msgs) == 0 {
		return nil
	}
	switch rule.FilterType {
	case RuleFilterFalse:
		return nil
	case RuleFilterTrue, "":
		if rule.SqlFilter == "" && rule.Correlation == nil {
			matched := make([]int32, len(msgs))
			for i := range msgs {
				matched[i] = int32(i)
			}
			return matched
		}
		if rule.Correlation != nil {
			var matched []int32
			for i := range msgs {
				if matchesCorrelationFilter(rule.Correlation, msgs[i]) {
					matched = append(matched, int32(i))
				}
			}
			return matched
		}
		return e.EvalSQLFilterBatch(rule.SqlFilter, msgs)
	case RuleFilterCorrelation:
		var matched []int32
		for i := range msgs {
			if matchesCorrelationFilter(rule.Correlation, msgs[i]) {
				matched = append(matched, int32(i))
			}
		}
		return matched
	case RuleFilterSql:
		return e.EvalSQLFilterBatch(rule.SqlFilter, msgs)
	default:
		matched := make([]int32, len(msgs))
		for i := range msgs {
			matched[i] = int32(i)
		}
		return matched
	}
}

// EvalRuleWithAction evaluates a (sqlFilter, action) pair against msg, caching
// both ASTs together under the (sqlFilter, action) key.
func (e *RuleEngine) EvalRuleWithAction(sqlFilter, action string, msg Message) (bool, Message, error) {
	pair := e.getOrCompileRulePair(sqlFilter, action)
	if !pair.filter.eval(msg) {
		return false, msg, nil
	}
	updated, err := pair.action.apply(msg)
	return true, updated, err
}

func matchesCorrelationFilter(cf *CorrelationFilter, msg Message) bool {
	if cf == nil {
		return true
	}
	if cf.Subject != "" && msg.Properties.Label != cf.Subject && msg.Properties.Subject != cf.Subject {
		return false
	}
	if cf.CorrelationId != "" && msg.Properties.CorrelationId != cf.CorrelationId {
		return false
	}
	if cf.MessageId != "" && msg.MessageID != cf.MessageId && msg.Properties.MessageId != cf.MessageId {
		return false
	}
	if cf.SessionId != "" && msg.Properties.SessionId != cf.SessionId {
		return false
	}
	if cf.ReplyTo != "" && msg.Properties.ReplyTo != cf.ReplyTo {
		return false
	}
	if cf.To != "" && msg.Properties.To != cf.To {
		return false
	}
	if cf.ContentType != "" && msg.ContentType != cf.ContentType && msg.Properties.ContentType != cf.ContentType {
		return false
	}
	for k, want := range cf.Properties {
		got, ok := lookupMessageProp(msg, k)
		if !ok || fmt.Sprint(got) != fmt.Sprint(want) {
			return false
		}
	}
	return true
}

func lookupMessageProp(msg Message, key string) (any, bool) {
	lower := strings.ToLower(strings.TrimSpace(key))
	switch lower {
	case "sys.label", "sys.subject", "label", "subject":
		v := msg.Properties.Label
		if v == "" {
			v = msg.Properties.Subject
		}
		if v == "" {
			return nil, false
		}
		return v, true
	case "sys.correlationid", "correlationid":
		if msg.Properties.CorrelationId == "" {
			return nil, false
		}
		return msg.Properties.CorrelationId, true
	case "sys.messageid", "messageid":
		v := msg.MessageID
		if v == "" {
			v = msg.Properties.MessageId
		}
		if v == "" {
			return nil, false
		}
		return v, true
	case "sys.sessionid", "sessionid":
		if msg.Properties.SessionId == "" {
			return nil, false
		}
		return msg.Properties.SessionId, true
	case "sys.to", "to":
		if msg.Properties.To == "" {
			return nil, false
		}
		return msg.Properties.To, true
	case "sys.replyto", "replyto":
		if msg.Properties.ReplyTo == "" {
			return nil, false
		}
		return msg.Properties.ReplyTo, true
	case "sys.contenttype", "contenttype":
		v := msg.ContentType
		if v == "" {
			v = msg.Properties.ContentType
		}
		if v == "" {
			return nil, false
		}
		return v, true
	}

	k := strings.TrimPrefix(key, "user.")
	if msg.AppProperties != nil {
		if v, ok := msg.AppProperties[k]; ok {
			return v, true
		}
	}
	if msg.Attributes != nil {
		if v, ok := msg.Attributes[k]; ok {
			return v, true
		}
	}
	return nil, false
}

// --- Compiled SQL-92 Filter AST ---

type sqlFilterKind uint8

const (
	sqlNodeConst sqlFilterKind = iota
	sqlNodeOr
	sqlNodeAnd
	sqlNodeNot
	sqlNodeIsNull
	sqlNodeIn
	sqlNodeLike
	sqlNodeCmp
)

type sqlFilterNode struct {
	kind     sqlFilterKind
	constVal bool
	children []*sqlFilterNode
	key      string
	negate   bool
	inValues []string
	likePat  string
	hasEsc   bool
	likeToks []likeTok
	cmpOp    string
	rhs      string
	rhsFloat float64
	rhsIsNum bool
}

func parseSQLFilterNode(expr string) *sqlFilterNode {
	trimmed := strings.TrimSpace(expr)
	if trimmed == "" || trimmed == "1=1" || strings.EqualFold(trimmed, "TRUE") {
		return &sqlFilterNode{kind: sqlNodeConst, constVal: true}
	}
	if trimmed == "1=0" || strings.EqualFold(trimmed, "FALSE") {
		return &sqlFilterNode{kind: sqlNodeConst, constVal: false}
	}
	// Strip outer matching parens if present.
	for strings.HasPrefix(trimmed, "(") && strings.HasSuffix(trimmed, ")") && matchingOuterParens(trimmed) {
		trimmed = strings.TrimSpace(trimmed[1 : len(trimmed)-1])
	}
	if trimmed == "" || trimmed == "1=1" || strings.EqualFold(trimmed, "TRUE") {
		return &sqlFilterNode{kind: sqlNodeConst, constVal: true}
	}
	if trimmed == "1=0" || strings.EqualFold(trimmed, "FALSE") {
		return &sqlFilterNode{kind: sqlNodeConst, constVal: false}
	}

	// Split OR at top level.
	orParts := splitTopLevelKeyword(trimmed, "OR")
	if len(orParts) > 1 {
		children := make([]*sqlFilterNode, len(orParts))
		for i, p := range orParts {
			children[i] = parseSQLFilterNode(p)
		}
		return &sqlFilterNode{kind: sqlNodeOr, children: children}
	}

	// Split AND at top level.
	andParts := splitTopLevelKeyword(trimmed, "AND")
	if len(andParts) > 1 {
		children := make([]*sqlFilterNode, len(andParts))
		for i, p := range andParts {
			children[i] = parseSQLFilterNode(p)
		}
		return &sqlFilterNode{kind: sqlNodeAnd, children: children}
	}

	// Leading NOT (supports both `NOT expr` and `NOT(expr)`).
	if len(trimmed) > 3 && strings.EqualFold(trimmed[:3], "NOT") && (trimmed[3] == ' ' || trimmed[3] == '\t' || trimmed[3] == '(') {
		return &sqlFilterNode{
			kind:     sqlNodeNot,
			children: []*sqlFilterNode{parseSQLFilterNode(strings.TrimSpace(trimmed[3:]))},
		}
	}

	// IS NOT NULL / IS NULL.
	if hasFoldSuffix(trimmed, " IS NOT NULL") {
		key := strings.TrimSpace(trimmed[:len(trimmed)-len(" IS NOT NULL")])
		return &sqlFilterNode{kind: sqlNodeIsNull, key: key, negate: true}
	}
	if hasFoldSuffix(trimmed, " IS NULL") {
		key := strings.TrimSpace(trimmed[:len(trimmed)-len(" IS NULL")])
		return &sqlFilterNode{kind: sqlNodeIsNull, key: key, negate: false}
	}

	// NOT IN (...) / IN (...)
	if idx := indexKeyword(trimmed, " NOT IN "); idx > 0 {
		key := strings.TrimSpace(trimmed[:idx])
		rest := strings.TrimSpace(trimmed[idx+8:])
		if strings.HasPrefix(rest, "(") && strings.HasSuffix(rest, ")") {
			rawItems := splitCommaQuoted(rest[1 : len(rest)-1])
			vals := make([]string, len(rawItems))
			for i, it := range rawItems {
				vals[i] = unquoteSQL(it)
			}
			return &sqlFilterNode{kind: sqlNodeIn, key: key, inValues: vals, negate: true}
		}
		return &sqlFilterNode{kind: sqlNodeConst, constVal: false}
	}
	if idx := indexKeyword(trimmed, " IN "); idx > 0 {
		key := strings.TrimSpace(trimmed[:idx])
		rest := strings.TrimSpace(trimmed[idx+4:])
		if strings.HasPrefix(rest, "(") && strings.HasSuffix(rest, ")") {
			rawItems := splitCommaQuoted(rest[1 : len(rest)-1])
			vals := make([]string, len(rawItems))
			for i, it := range rawItems {
				vals[i] = unquoteSQL(it)
			}
			return &sqlFilterNode{kind: sqlNodeIn, key: key, inValues: vals, negate: false}
		}
		return &sqlFilterNode{kind: sqlNodeConst, constVal: false}
	}

	// NOT LIKE '...' [ESCAPE '...'] / LIKE '...' [ESCAPE '...']
	if idx := indexKeyword(trimmed, " NOT LIKE "); idx > 0 {
		key := strings.TrimSpace(trimmed[:idx])
		rest := strings.TrimSpace(trimmed[idx+10:])
		return buildSQLLikeNode(key, rest, true)
	}
	if idx := indexKeyword(trimmed, " LIKE "); idx > 0 {
		key := strings.TrimSpace(trimmed[:idx])
		rest := strings.TrimSpace(trimmed[idx+6:])
		return buildSQLLikeNode(key, rest, false)
	}

	// Binary comparisons: >=, <=, <>, !=, =, >, <
	for _, op := range []string{">=", "<=", "<>", "!=", "=", ">", "<"} {
		if idx := indexOutsideQuotes(trimmed, op); idx > 0 {
			lhs := strings.TrimSpace(trimmed[:idx])
			rhs := unquoteSQL(strings.TrimSpace(trimmed[idx+len(op):]))
			rf, rerr := strconv.ParseFloat(rhs, 64)
			return &sqlFilterNode{
				kind:     sqlNodeCmp,
				key:      lhs,
				cmpOp:    op,
				rhs:      rhs,
				rhsFloat: rf,
				rhsIsNum: rerr == nil,
			}
		}
	}

	return &sqlFilterNode{kind: sqlNodeConst, constVal: false}
}

func buildSQLLikeNode(key, rest string, negate bool) *sqlFilterNode {
	if escIdx := indexKeyword(rest, " ESCAPE "); escIdx > 0 {
		patRaw := strings.TrimSpace(rest[:escIdx])
		escRaw := strings.TrimSpace(rest[escIdx+8:])
		pat := unquoteSQL(patRaw)
		escStr := unquoteSQL(escRaw)
		escRunes := []rune(escStr)
		if len(escRunes) != 1 {
			return &sqlFilterNode{kind: sqlNodeConst, constVal: false}
		}
		toks, ok := compileLikeEscapeTokens(pat, escRunes[0])
		if !ok {
			return &sqlFilterNode{kind: sqlNodeConst, constVal: false}
		}
		return &sqlFilterNode{
			kind:     sqlNodeLike,
			key:      key,
			negate:   negate,
			hasEsc:   true,
			likeToks: toks,
		}
	}
	return &sqlFilterNode{
		kind:    sqlNodeLike,
		key:     key,
		negate:  negate,
		likePat: unquoteSQL(rest),
	}
}

type sqlTri uint8

const (
	triFalse sqlTri = iota
	triTrue
	triUnknown
)

func boolToTri(b bool) sqlTri {
	if b {
		return triTrue
	}
	return triFalse
}

func (n *sqlFilterNode) eval(msg Message) bool {
	return n.evalTri(msg) == triTrue
}

// evalTri evaluates SQL-92 3-valued logic (TRUE / FALSE / UNKNOWN) per Azure Service Bus SQL filter semantics.
func (n *sqlFilterNode) evalTri(msg Message) sqlTri {
	switch n.kind {
	case sqlNodeConst:
		return boolToTri(n.constVal)
	case sqlNodeOr:
		hasUnknown := false
		for _, c := range n.children {
			switch c.evalTri(msg) {
			case triTrue:
				return triTrue
			case triUnknown:
				hasUnknown = true
			}
		}
		if hasUnknown {
			return triUnknown
		}
		return triFalse
	case sqlNodeAnd:
		hasUnknown := false
		for _, c := range n.children {
			switch c.evalTri(msg) {
			case triFalse:
				return triFalse
			case triUnknown:
				hasUnknown = true
			}
		}
		if hasUnknown {
			return triUnknown
		}
		return triTrue
	case sqlNodeNot:
		switch n.children[0].evalTri(msg) {
		case triTrue:
			return triFalse
		case triFalse:
			return triTrue
		default:
			return triUnknown
		}
	case sqlNodeIsNull:
		v, ok := lookupMessageProp(msg, n.key)
		if n.negate {
			return boolToTri(ok && v != nil)
		}
		return boolToTri(!ok || v == nil)
	case sqlNodeIn:
		val, ok := lookupMessageProp(msg, n.key)
		if !ok || val == nil {
			return triUnknown
		}
		valStr := anyToString(val)
		for _, item := range n.inValues {
			if item == valStr {
				return boolToTri(!n.negate)
			}
		}
		return boolToTri(n.negate)
	case sqlNodeLike:
		val, ok := lookupMessageProp(msg, n.key)
		if !ok || val == nil {
			return triUnknown
		}
		valStr := anyToString(val)
		var matched bool
		if n.hasEsc {
			matched = evalCompiledLikeTokens(valStr, n.likeToks)
		} else {
			matched = matchSQLLike(valStr, n.likePat)
		}
		if n.negate {
			return boolToTri(!matched)
		}
		return boolToTri(matched)
	case sqlNodeCmp:
		val, ok := lookupMessageProp(msg, n.key)
		if !ok || val == nil {
			return triUnknown
		}
		return boolToTri(compareSQLCompiled(val, n.cmpOp, n.rhs, n.rhsFloat, n.rhsIsNum))
	default:
		return triFalse
	}
}

func anyToString(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprint(v)
}

func anyToFloat64(v any) (float64, bool) {
	switch tv := v.(type) {
	case float64:
		return tv, true
	case float32:
		return float64(tv), true
	case int:
		return float64(tv), true
	case int64:
		return float64(tv), true
	case int32:
		return float64(tv), true
	case uint64:
		return float64(tv), true
	case uint:
		return float64(tv), true
	case string:
		f, err := strconv.ParseFloat(tv, 64)
		return f, err == nil
	default:
		f, err := strconv.ParseFloat(fmt.Sprint(v), 64)
		return f, err == nil
	}
}

func compareSQLCompiled(lhs any, op, rhs string, rf float64, rIsNum bool) bool {
	if rIsNum {
		if lf, ok := anyToFloat64(lhs); ok {
			switch op {
			case "=":
				return lf == rf
			case "!=", "<>":
				return lf != rf
			case ">=":
				return lf >= rf
			case "<=":
				return lf <= rf
			case ">":
				return lf > rf
			case "<":
				return lf < rf
			}
		}
	}
	ls := anyToString(lhs)
	switch op {
	case "=":
		return ls == rhs
	case "!=", "<>":
		return ls != rhs
	case ">=":
		return ls >= rhs
	case "<=":
		return ls <= rhs
	case ">":
		return ls > rhs
	case "<":
		return ls < rhs
	}
	return false
}

func matchSQLLike(s, pat string) bool {
	// Support % and _ wildcards cleanly without regex pitfalls.
	if pat == "%" {
		return true
	}
	if strings.HasPrefix(pat, "%") && strings.HasSuffix(pat, "%") && len(pat) >= 2 && !strings.ContainsAny(pat[1:len(pat)-1], "%_") {
		return strings.Contains(s, pat[1:len(pat)-1])
	}
	if strings.HasPrefix(pat, "%") && !strings.ContainsAny(pat[1:], "%_") {
		return strings.HasSuffix(s, pat[1:])
	}
	if strings.HasSuffix(pat, "%") && !strings.ContainsAny(pat[:len(pat)-1], "%_") {
		return strings.HasPrefix(s, pat[:len(pat)-1])
	}
	return matchLikeLinear(s, pat)
}

type likeTokKind uint8

const (
	likeTokLit likeTokKind = iota
	likeTokPct
	likeTokUnder
)

type likeTok struct {
	kind likeTokKind
	ch   rune
}

func compileLikeEscapeTokens(pat string, esc rune) ([]likeTok, bool) {
	toks := make([]likeTok, 0, len(pat))
	for i := 0; i < len(pat); {
		r, w := utf8.DecodeRuneInString(pat[i:])
		if r == esc {
			if i+w >= len(pat) {
				return nil, false
			}
			nr, nw := utf8.DecodeRuneInString(pat[i+w:])
			toks = append(toks, likeTok{kind: likeTokLit, ch: nr})
			i += w + nw
			continue
		}
		if r == '%' {
			if len(toks) == 0 || toks[len(toks)-1].kind != likeTokPct {
				toks = append(toks, likeTok{kind: likeTokPct})
			}
			i += w
			continue
		}
		if r == '_' {
			toks = append(toks, likeTok{kind: likeTokUnder})
			i += w
			continue
		}
		toks = append(toks, likeTok{kind: likeTokLit, ch: r})
		i += w
	}
	return toks, true
}

func evalCompiledLikeTokens(s string, toks []likeTok) bool {
	sRunes := []rune(s)
	si, pi := 0, 0
	starPi, matchSi := -1, 0
	for si < len(sRunes) {
		if pi < len(toks) && toks[pi].kind == likeTokPct {
			starPi = pi
			matchSi = si
			pi++
			continue
		}
		if pi < len(toks) && (toks[pi].kind == likeTokUnder || toks[pi].ch == sRunes[si]) {
			pi++
			si++
			continue
		}
		if starPi != -1 {
			matchSi++
			si = matchSi
			pi = starPi + 1
			continue
		}
		return false
	}
	for pi < len(toks) && toks[pi].kind == likeTokPct {
		pi++
	}
	return pi == len(toks)
}

// matchLikeLinear evaluates SQL LIKE patterns ('%' and '_') in O(n*m) worst-case
// bounded iterative time with two-pointer backtracking and consecutive '%' collapsing,
// preventing exponential CPU DoS on patterns with many '%' wildcards.
func matchLikeLinear(s, p string) bool {
	si, pi := 0, 0
	starPi, matchSi := -1, 0
	for si < len(s) {
		if pi < len(p) && p[pi] == '%' {
			for pi < len(p) && p[pi] == '%' {
				pi++
			}
			if pi == len(p) {
				return true
			}
			starPi = pi - 1
			matchSi = si
			continue
		}
		if pi < len(p) {
			if p[pi] == '_' {
				_, si = nextRune(s, si)
				pi++
				continue
			}
			if p[pi] < utf8.RuneSelf && s[si] < utf8.RuneSelf {
				if p[pi] == s[si] {
					pi++
					si++
					continue
				}
			} else if p[pi] >= utf8.RuneSelf && s[si] >= utf8.RuneSelf {
				pr, pw := utf8.DecodeRuneInString(p[pi:])
				sr, sw := utf8.DecodeRuneInString(s[si:])
				if pr == sr && (pr != utf8.RuneError || p[pi:pi+pw] == s[si:si+sw]) {
					pi += pw
					si += sw
					continue
				}
			}
		}
		if starPi != -1 {
			_, matchSi = nextRune(s, matchSi)
			si = matchSi
			pi = starPi + 1
			continue
		}
		return false
	}
	for pi < len(p) && p[pi] == '%' {
		pi++
	}
	return pi == len(p)
}

func nextRune(s string, i int) (rune, int) {
	if s[i] < utf8.RuneSelf {
		return rune(s[i]), i + 1
	}
	r, w := utf8.DecodeRuneInString(s[i:])
	return r, i + w
}

func compileSQLAtom(clause string) (string, bool) {
	c := strings.TrimSpace(clause)
	if c == "" {
		return "", false
	}
	if hasFoldPrefix(c, "NOT ") || hasFoldPrefix(c, "NOT(") ||
		len(splitTopLevelKeyword(c, "OR")) > 1 ||
		indexKeyword(c, " OR ") >= 0 ||
		indexKeyword(c, " AND ") >= 0 ||
		indexKeyword(c, " LIKE ") >= 0 ||
		indexOutsideQuotes(c, "<>") >= 0 ||
		indexOutsideQuotes(c, "!=") >= 0 ||
		indexOutsideQuotes(c, "<") >= 0 ||
		indexOutsideQuotes(c, ">") >= 0 {
		return "", false
	}
	if hasFoldSuffix(c, " IS NOT NULL") {
		key := strings.TrimSpace(c[:len(c)-len(" IS NOT NULL")])
		if strings.ContainsAny(key, "()") {
			return "", false
		}
		attr, _, ok := mapSQLKeyToPubSubAttr(key)
		if !ok {
			return "", false
		}
		return "attributes:" + attr, true
	}
	if indexKeyword(c, " NOT ") >= 0 {
		return "", false
	}
	if hasFoldSuffix(c, " IS NULL") {
		key := strings.TrimSpace(c[:len(c)-len(" IS NULL")])
		if strings.ContainsAny(key, "()") {
			return "", false
		}
		attr, isSys, ok := mapSQLKeyToPubSubAttr(key)
		if !ok {
			return "", false
		}
		if isSys {
			return "NOT attributes:" + attr, true
		}
		return fmt.Sprintf(`(NOT attributes:%s OR attributes.%s = "<nil>")`, attr, attr), true
	}
	if idx := indexKeyword(c, " IN "); idx > 0 {
		key := strings.TrimSpace(c[:idx])
		if strings.ContainsAny(key, "()") || hasFoldSuffix(key, " NOT") {
			return "", false
		}
		attr, _, ok := mapSQLKeyToPubSubAttr(key)
		if !ok {
			return "", false
		}
		rest := strings.TrimSpace(c[idx+4:])
		if !strings.HasPrefix(rest, "(") || !strings.HasSuffix(rest, ")") {
			return "", false
		}
		inner := rest[1 : len(rest)-1]
		if indexOutsideQuotes(inner, "(") >= 0 || indexOutsideQuotes(inner, ")") >= 0 {
			return "", false
		}
		items := splitCommaQuoted(inner)
		if len(items) == 0 {
			return "", false
		}
		var ors []string
		for _, it := range items {
			if !isSingleQuotedSQLLit(it) {
				return "", false
			}
			ors = append(ors, fmt.Sprintf("attributes.%s = %s", attr, strconv.Quote(unquoteSQL(it))))
		}
		if len(ors) == 1 {
			return ors[0], true
		}
		return "(" + strings.Join(ors, " OR ") + ")", true
	}
	if indexOutsideQuotes(c, "(") >= 0 || indexOutsideQuotes(c, ")") >= 0 {
		return "", false
	}
	if idx := indexOutsideQuotes(c, "="); idx > 0 {
		if indexOutsideQuotes(c[idx+1:], "=") >= 0 {
			return "", false
		}
		lhs := strings.TrimSpace(c[:idx])
		rhs := strings.TrimSpace(c[idx+1:])
		if !isSingleQuotedSQLLit(rhs) {
			return "", false
		}
		val := unquoteSQL(rhs)
		if _, err := strconv.ParseFloat(strings.TrimSpace(val), 64); err == nil {
			return "", false
		}
		attr, _, ok := mapSQLKeyToPubSubAttr(lhs)
		if !ok {
			return "", false
		}
		return fmt.Sprintf("attributes.%s = %s", attr, strconv.Quote(val)), true
	}
	return "", false
}

func isSingleQuotedSQLLit(s string) bool {
	t := strings.TrimSpace(s)
	if len(t) < 2 || t[0] != '\'' || t[len(t)-1] != '\'' {
		return false
	}
	inner := t[1 : len(t)-1]
	for i := 0; i < len(inner); i++ {
		if inner[i] == '\'' {
			if i+1 >= len(inner) || inner[i+1] != '\'' {
				return false
			}
			i++
		}
	}
	return true
}

func mapSQLKeyToPubSubAttr(key string) (attr string, isSys bool, ok bool) {
	k := strings.TrimSpace(key)
	lower := strings.ToLower(k)
	switch lower {
	case "sys.subject", "sys.label", "subject", "label":
		return "_sb_subject", true, true
	case "sys.messageid", "messageid":
		return "_sb_id", true, true
	case "sys.correlationid", "correlationid":
		return `"correlation-id"`, true, true
	case "sys.contenttype", "contenttype":
		return `"content-type"`, true, true
	}
	if strings.HasPrefix(lower, "sys.") {
		return "", false, false
	}
	k = strings.TrimPrefix(k, "user.")
	if !isPubSubSafeIdentStrict(k) || IsInternalSBAttribute(k) || k == "DeadLetterReason" || k == "DeadLetterErrorDescription" {
		return "", false, false
	}
	return k, false, true
}

func isPubSubSafeIdentStrict(s string) bool {
	if s == "" {
		return false
	}
	c0 := s[0]
	if !((c0 >= 'a' && c0 <= 'z') || (c0 >= 'A' && c0 <= 'Z') || c0 == '_') {
		return false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_') {
			return false
		}
	}
	return true
}

func isPubSubSafeIdent(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

func splitTopLevelAND(s string) []string {
	return splitTopLevelKeyword(s, "AND")
}

func hasFoldPrefix(s, pfx string) bool {
	return len(s) >= len(pfx) && strings.EqualFold(s[:len(pfx)], pfx)
}

func hasFoldSuffix(s, suf string) bool {
	return len(s) >= len(suf) && strings.EqualFold(s[len(s)-len(suf):], suf)
}

func splitTopLevelKeyword(s, kw string) []string {
	var parts []string
	depth := 0
	inQuote := false
	start := 0
	needle := " " + kw + " "
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '\'' {
			inQuote = !inQuote
			continue
		}
		if inQuote {
			continue
		}
		if c == '(' {
			depth++
		} else if c == ')' && depth > 0 {
			depth--
		}
		if depth == 0 && i+len(needle) <= len(s) && strings.EqualFold(s[i:i+len(needle)], needle) {
			parts = append(parts, strings.TrimSpace(s[start:i]))
			start = i + len(needle)
			i += len(needle) - 1
		}
	}
	parts = append(parts, strings.TrimSpace(s[start:]))
	return parts
}

func matchingOuterParens(s string) bool {
	depth := 0
	inQuote := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '\'' {
			inQuote = !inQuote
			continue
		}
		if inQuote {
			continue
		}
		if c == '(' {
			depth++
		} else if c == ')' {
			depth--
			if depth == 0 && i < len(s)-1 {
				return false
			}
		}
	}
	return depth == 0
}

func indexKeyword(s, kw string) int {
	inQuote := false
	depth := 0
	for i := 0; i <= len(s)-len(kw); i++ {
		c := s[i]
		if c == '\'' {
			inQuote = !inQuote
			continue
		}
		if inQuote {
			continue
		}
		if c == '(' {
			depth++
		} else if c == ')' && depth > 0 {
			depth--
		}
		if depth == 0 && strings.EqualFold(s[i:i+len(kw)], kw) {
			return i
		}
	}
	return -1
}

func indexOutsideQuotes(s, sep string) int {
	inQuote := false
	for i := 0; i <= len(s)-len(sep); i++ {
		if s[i] == '\'' {
			inQuote = !inQuote
			continue
		}
		if !inQuote && s[i:i+len(sep)] == sep {
			return i
		}
	}
	return -1
}

func splitCommaQuoted(s string) []string {
	var out []string
	inQuote := false
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == '\'' {
			inQuote = !inQuote
			continue
		}
		if !inQuote && s[i] == ',' {
			out = append(out, strings.TrimSpace(s[start:i]))
			start = i + 1
		}
	}
	if tail := strings.TrimSpace(s[start:]); tail != "" {
		out = append(out, tail)
	}
	return out
}

func unquoteSQL(s string) string {
	t := strings.TrimSpace(s)
	if len(t) >= 2 && t[0] == '\'' && t[len(t)-1] == '\'' {
		return strings.ReplaceAll(t[1:len(t)-1], "''", "'")
	}
	if len(t) >= 2 && t[0] == '"' && t[len(t)-1] == '"' {
		return t[1 : len(t)-1]
	}
	return t
}

// --- Compiled SQL-92 Rule Action AST ---

type actionStmtKind uint8

const (
	actionStmtRemove actionStmtKind = iota
	actionStmtSet
)

type actionExprKind uint8

const (
	actionExprLit actionExprKind = iota
	actionExprProp
	actionExprAdd
	actionExprSub
)

type actionExprNode struct {
	kind  actionExprKind
	lit   any
	prop  string
	raw   string
	left  *actionExprNode
	right *actionExprNode
}

type actionStmt struct {
	kind       actionStmtKind
	removeKey  string
	lhs        string
	lhsLower   string
	lhsUserKey string
	expr       *actionExprNode
}

type compiledAction struct {
	stmts []actionStmt
	err   error
}

// ApplySQLRuleAction evaluates a Service Bus SqlRuleAction (`SET ...`, `REMOVE ...`)
// against a copy of msg and returns the modified Message using the bounded LRU AST cache.
func ApplySQLRuleAction(action string, msg Message) (Message, error) {
	return defaultRuleEngine.ApplySQLRuleAction(action, msg)
}

// ApplyRuleAction is an alias for ApplySQLRuleAction for Wasm ABI callers.
func ApplyRuleAction(action string, msg Message) (Message, error) {
	return defaultRuleEngine.ApplySQLRuleAction(action, msg)
}

// ApplySQLRuleAction evaluates a Service Bus SqlRuleAction against a copy of msg.
func (e *RuleEngine) ApplySQLRuleAction(action string, msg Message) (Message, error) {
	return e.getOrCompileAction(action).apply(msg)
}

func parseSQLRuleAction(action string) *compiledAction {
	trimmed := strings.TrimSpace(action)
	if trimmed == "" {
		return &compiledAction{}
	}

	rawStmts := splitSQLActionStatements(trimmed)
	stmts := make([]actionStmt, 0, len(rawStmts))
	for _, stmt := range rawStmts {
		s := strings.TrimSpace(stmt)
		if s == "" {
			continue
		}
		switch {
		case hasFoldPrefix(s, "REMOVE "):
			prop := strings.TrimSpace(s[len("REMOVE "):])
			if prop == "" {
				return &compiledAction{err: fmt.Errorf("servicebus: REMOVE action requires a property name")}
			}
			stmts = append(stmts, actionStmt{
				kind:      actionStmtRemove,
				removeKey: strings.TrimPrefix(prop, "user."),
			})
		case hasFoldPrefix(s, "SET "):
			rest := strings.TrimSpace(s[len("SET "):])
			eqIdx := indexOutsideQuotes(rest, "=")
			if eqIdx <= 0 {
				return &compiledAction{err: fmt.Errorf("servicebus: invalid SET action %q", s)}
			}
			lhs := strings.TrimSpace(rest[:eqIdx])
			rhs := strings.TrimSpace(rest[eqIdx+1:])
			exprNode, err := parseSQLActionExpr(rhs)
			if err != nil {
				return &compiledAction{err: err}
			}
			stmts = append(stmts, actionStmt{
				kind:       actionStmtSet,
				lhs:        lhs,
				lhsLower:   strings.ToLower(lhs),
				lhsUserKey: strings.TrimPrefix(lhs, "user."),
				expr:       exprNode,
			})
		default:
			return &compiledAction{err: fmt.Errorf("servicebus: unsupported SqlRuleAction statement %q", s)}
		}
	}
	return &compiledAction{stmts: stmts}
}

func parseSQLActionExpr(expr string) (*actionExprNode, error) {
	t := strings.TrimSpace(expr)
	if t == "" {
		return nil, fmt.Errorf("servicebus: empty SET expression")
	}
	if opIdx, opChar := lastBinaryAdditiveOpOutsideQuotes(t); opIdx > 0 {
		ln, err := parseSQLActionExpr(t[:opIdx])
		if err != nil {
			return nil, err
		}
		rn, err := parseSQLActionExpr(t[opIdx+1:])
		if err != nil {
			return nil, err
		}
		kind := actionExprAdd
		if opChar == '-' {
			kind = actionExprSub
		}
		return &actionExprNode{kind: kind, raw: t, left: ln, right: rn}, nil
	}
	if isSingleQuotedSQLLit(t) {
		return &actionExprNode{kind: actionExprLit, lit: unquoteSQL(t)}, nil
	}
	if strings.EqualFold(t, "NULL") {
		return &actionExprNode{kind: actionExprLit, lit: nil}, nil
	}
	if strings.EqualFold(t, "TRUE") {
		return &actionExprNode{kind: actionExprLit, lit: true}, nil
	}
	if strings.EqualFold(t, "FALSE") {
		return &actionExprNode{kind: actionExprLit, lit: false}, nil
	}
	if iv, err := strconv.ParseInt(t, 10, 64); err == nil {
		return &actionExprNode{kind: actionExprLit, lit: iv}, nil
	}
	if fv, err := strconv.ParseFloat(t, 64); err == nil {
		return &actionExprNode{kind: actionExprLit, lit: fv}, nil
	}
	return &actionExprNode{kind: actionExprProp, prop: t}, nil
}

func (a *compiledAction) apply(msg Message) (Message, error) {
	out := msg
	if msg.AppProperties != nil {
		out.AppProperties = make(map[string]any, len(msg.AppProperties))
		maps.Copy(out.AppProperties, msg.AppProperties)
	} else {
		out.AppProperties = make(map[string]any)
	}
	if msg.Attributes != nil {
		out.Attributes = make(map[string]string, len(msg.Attributes))
		maps.Copy(out.Attributes, msg.Attributes)
	}

	if a.err != nil {
		return out, a.err
	}
	for _, stmt := range a.stmts {
		switch stmt.kind {
		case actionStmtRemove:
			delete(out.AppProperties, stmt.removeKey)
			if out.Attributes != nil {
				delete(out.Attributes, stmt.removeKey)
			}
		case actionStmtSet:
			val, err := stmt.expr.eval(out)
			if err != nil {
				return out, err
			}
			assignSQLActionPropParsed(&out, stmt.lhsLower, stmt.lhsUserKey, val)
		}
	}
	return out, nil
}

func (n *actionExprNode) eval(msg Message) (any, error) {
	switch n.kind {
	case actionExprLit:
		return n.lit, nil
	case actionExprProp:
		if v, ok := lookupMessageProp(msg, n.prop); ok {
			return v, nil
		}
		return nil, nil
	case actionExprAdd:
		lv, err := n.left.eval(msg)
		if err != nil {
			return nil, err
		}
		rv, err := n.right.eval(msg)
		if err != nil {
			return nil, err
		}
		if ls, ok := lv.(string); ok {
			return ls + anyToString(rv), nil
		}
		if rs, ok := rv.(string); ok {
			return anyToString(lv) + rs, nil
		}
		lf, err1 := anyToFloat64(lv)
		rf, err2 := anyToFloat64(rv)
		if err1 && err2 {
			sum := lf + rf
			if _, isIntL := lv.(int64); isIntL {
				if _, isIntR := rv.(int64); isIntR {
					return int64(sum), nil
				}
			}
			return sum, nil
		}
		return anyToString(lv) + anyToString(rv), nil
	case actionExprSub:
		lv, err := n.left.eval(msg)
		if err != nil {
			return nil, err
		}
		rv, err := n.right.eval(msg)
		if err != nil {
			return nil, err
		}
		lf, ok1 := anyToFloat64(lv)
		rf, ok2 := anyToFloat64(rv)
		if ok1 && ok2 {
			diff := lf - rf
			if _, isIntL := lv.(int64); isIntL {
				if _, isIntR := rv.(int64); isIntR {
					return int64(diff), nil
				}
			}
			return diff, nil
		}
		return nil, fmt.Errorf("servicebus: non-numeric operands in '-' action expression %q", n.raw)
	default:
		return nil, nil
	}
}

func splitSQLActionStatements(s string) []string {
	var out []string
	inQuote := false
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == '\'' {
			inQuote = !inQuote
			continue
		}
		if !inQuote && s[i] == ';' {
			out = append(out, s[start:i])
			start = i + 1
		}
	}
	out = append(out, s[start:])
	return out
}

func assignSQLActionPropParsed(msg *Message, lower, userKey string, val any) {
	strVal := ""
	if val != nil {
		strVal = anyToString(val)
	}
	switch lower {
	case "sys.label", "sys.subject", "label", "subject":
		msg.Properties.Label = strVal
		msg.Properties.Subject = strVal
	case "sys.correlationid", "correlationid":
		msg.Properties.CorrelationId = strVal
	case "sys.messageid", "messageid":
		msg.MessageID = strVal
		msg.Properties.MessageId = strVal
	case "sys.sessionid", "sessionid":
		msg.Properties.SessionId = strVal
	case "sys.to", "to":
		msg.Properties.To = strVal
	case "sys.replyto", "replyto":
		msg.Properties.ReplyTo = strVal
	case "sys.contenttype", "contenttype":
		msg.ContentType = strVal
		msg.Properties.ContentType = strVal
	default:
		msg.AppProperties[userKey] = val
	}
}

// lastBinaryAdditiveOpOutsideQuotes scans left-to-right to track single-quoted SQL strings
// accurately and returns the rightmost binary '+' or '-' index for left-associative evaluation.
func lastBinaryAdditiveOpOutsideQuotes(s string) (int, byte) {
	inQuote := false
	lastIdx := -1
	var lastOp byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '\'' {
			if inQuote && i+1 < len(s) && s[i+1] == '\'' {
				i++
				continue
			}
			inQuote = !inQuote
			continue
		}
		if inQuote || (c != '+' && c != '-') {
			continue
		}
		// Binary iff preceded by a non-whitespace character other than '+' or '-'.
		j := i - 1
		for j >= 0 && (s[j] == ' ' || s[j] == '\t') {
			j--
		}
		if j >= 0 && s[j] != '+' && s[j] != '-' {
			lastIdx = i
			lastOp = c
		}
	}
	return lastIdx, lastOp
}
