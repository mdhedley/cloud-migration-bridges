package servicebus

import (
	"fmt"
	"maps"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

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
		return evalSQLFilter(rule.SqlFilter, msg)
	case RuleFilterCorrelation:
		return matchesCorrelationFilter(rule.Correlation, msg)
	case RuleFilterSql:
		return evalSQLFilter(rule.SqlFilter, msg)
	default:
		return true
	}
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

func evalSQLFilter(expr string, msg Message) bool {
	trimmed := strings.TrimSpace(expr)
	if trimmed == "" || trimmed == "1=1" || strings.EqualFold(trimmed, "TRUE") {
		return true
	}
	if trimmed == "1=0" || strings.EqualFold(trimmed, "FALSE") {
		return false
	}
	// Strip outer matching parens if present.
	if strings.HasPrefix(trimmed, "(") && strings.HasSuffix(trimmed, ")") && matchingOuterParens(trimmed) {
		trimmed = strings.TrimSpace(trimmed[1 : len(trimmed)-1])
	}
	// Split OR at top level.
	orParts := splitTopLevelKeyword(trimmed, "OR")
	if len(orParts) > 1 {
		for _, p := range orParts {
			if evalSQLFilter(p, msg) {
				return true
			}
		}
		return false
	}
	// Split AND at top level.
	andParts := splitTopLevelKeyword(trimmed, "AND")
	if len(andParts) > 1 {
		for _, p := range andParts {
			if !evalSQLFilter(p, msg) {
				return false
			}
		}
		return true
	}
	// Leading NOT.
	if len(trimmed) > 4 && strings.EqualFold(trimmed[:4], "NOT ") {
		return !evalSQLFilter(trimmed[4:], msg)
	}
	// IS NOT NULL / IS NULL.
	if hasFoldSuffix(trimmed, " IS NOT NULL") {
		key := strings.TrimSpace(trimmed[:len(trimmed)-len(" IS NOT NULL")])
		v, ok := lookupMessageProp(msg, key)
		return ok && v != nil
	}
	if hasFoldSuffix(trimmed, " IS NULL") {
		key := strings.TrimSpace(trimmed[:len(trimmed)-len(" IS NULL")])
		v, ok := lookupMessageProp(msg, key)
		return !ok || v == nil
	}
	// NOT IN (...) / IN (...)
	if idx := indexKeyword(trimmed, " NOT IN "); idx > 0 {
		key := strings.TrimSpace(trimmed[:idx])
		rest := strings.TrimSpace(trimmed[idx+8:])
		if strings.HasPrefix(rest, "(") && strings.HasSuffix(rest, ")") {
			val, ok := lookupMessageProp(msg, key)
			if !ok {
				return false
			}
			valStr := fmt.Sprint(val)
			for _, item := range splitCommaQuoted(rest[1 : len(rest)-1]) {
				if unquoteSQL(item) == valStr {
					return false
				}
			}
			return true
		}
		return false
	}
	if idx := indexKeyword(trimmed, " IN "); idx > 0 {
		key := strings.TrimSpace(trimmed[:idx])
		rest := strings.TrimSpace(trimmed[idx+4:])
		if strings.HasPrefix(rest, "(") && strings.HasSuffix(rest, ")") {
			val, ok := lookupMessageProp(msg, key)
			if !ok {
				return false
			}
			valStr := fmt.Sprint(val)
			for _, item := range splitCommaQuoted(rest[1 : len(rest)-1]) {
				if unquoteSQL(item) == valStr {
					return true
				}
			}
		}
		return false
	}
	// NOT LIKE '...' [ESCAPE '...'] / LIKE '...' [ESCAPE '...']
	if idx := indexKeyword(trimmed, " NOT LIKE "); idx > 0 {
		key := strings.TrimSpace(trimmed[:idx])
		rest := strings.TrimSpace(trimmed[idx+10:])
		val, ok := lookupMessageProp(msg, key)
		if !ok {
			return false
		}
		matched, valid := evalSQLLikeExpr(fmt.Sprint(val), rest)
		return valid && !matched
	}
	if idx := indexKeyword(trimmed, " LIKE "); idx > 0 {
		key := strings.TrimSpace(trimmed[:idx])
		rest := strings.TrimSpace(trimmed[idx+6:])
		val, ok := lookupMessageProp(msg, key)
		if !ok {
			return false
		}
		matched, valid := evalSQLLikeExpr(fmt.Sprint(val), rest)
		return valid && matched
	}
	// Binary comparisons: >=, <=, <>, !=, =, >, <
	for _, op := range []string{">=", "<=", "<>", "!=", "=", ">", "<"} {
		if idx := indexOutsideQuotes(trimmed, op); idx > 0 {
			lhs := strings.TrimSpace(trimmed[:idx])
			rhs := strings.TrimSpace(trimmed[idx+len(op):])
			val, ok := lookupMessageProp(msg, lhs)
			if !ok {
				return false
			}
			return compareSQL(val, op, unquoteSQL(rhs))
		}
	}
	return false
}

func compareSQL(lhs any, op, rhs string) bool {
	ls := fmt.Sprint(lhs)
	lf, lerr := strconv.ParseFloat(ls, 64)
	rf, rerr := strconv.ParseFloat(rhs, 64)
	if lerr == nil && rerr == nil {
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

func evalSQLLikeExpr(valStr, rest string) (bool, bool) {
	if escIdx := indexKeyword(rest, " ESCAPE "); escIdx > 0 {
		patRaw := strings.TrimSpace(rest[:escIdx])
		escRaw := strings.TrimSpace(rest[escIdx+8:])
		pat := unquoteSQL(patRaw)
		escStr := unquoteSQL(escRaw)
		escRunes := []rune(escStr)
		if len(escRunes) != 1 {
			return false, false
		}
		return matchSQLLikeEscape(valStr, pat, true, escRunes[0]), true
	}
	return matchSQLLike(valStr, unquoteSQL(rest)), true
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

func matchSQLLikeEscape(s, pat string, hasEsc bool, esc rune) bool {
	if !hasEsc {
		return matchSQLLike(s, pat)
	}
	toks := make([]likeTok, 0, len(pat))
	for i := 0; i < len(pat); {
		r, w := utf8.DecodeRuneInString(pat[i:])
		if r == esc {
			if i+w >= len(pat) {
				return false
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
		indexKeyword(c, " NOT ") >= 0 ||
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
	if !isPubSubSafeIdentStrict(k) || isInternalSBAttr(k) || k == "DeadLetterReason" || k == "DeadLetterErrorDescription" {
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

// ApplySQLRuleAction evaluates a Service Bus SqlRuleAction (`SET ...`, `REMOVE ...`)
// against a copy of msg and returns the modified Message.
func ApplySQLRuleAction(action string, msg Message) (Message, error) {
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

	trimmed := strings.TrimSpace(action)
	if trimmed == "" {
		return out, nil
	}

	stmts := splitSQLActionStatements(trimmed)
	for _, stmt := range stmts {
		s := strings.TrimSpace(stmt)
		if s == "" {
			continue
		}
		switch {
		case hasFoldPrefix(s, "REMOVE "):
			prop := strings.TrimSpace(s[len("REMOVE "):])
			if prop == "" {
				return out, fmt.Errorf("servicebus: REMOVE action requires a property name")
			}
			k := strings.TrimPrefix(prop, "user.")
			delete(out.AppProperties, k)
			if out.Attributes != nil {
				delete(out.Attributes, k)
			}
		case hasFoldPrefix(s, "SET "):
			rest := strings.TrimSpace(s[len("SET "):])
			eqIdx := indexOutsideQuotes(rest, "=")
			if eqIdx <= 0 {
				return out, fmt.Errorf("servicebus: invalid SET action %q", s)
			}
			lhs := strings.TrimSpace(rest[:eqIdx])
			rhs := strings.TrimSpace(rest[eqIdx+1:])
			val, err := evalSQLActionExpr(rhs, out)
			if err != nil {
				return out, err
			}
			assignSQLActionProp(&out, lhs, val)
		default:
			return out, fmt.Errorf("servicebus: unsupported SqlRuleAction statement %q", s)
		}
	}
	return out, nil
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

func evalSQLActionExpr(expr string, msg Message) (any, error) {
	t := strings.TrimSpace(expr)
	if t == "" {
		return nil, fmt.Errorf("servicebus: empty SET expression")
	}
	if plusIdx := indexOutsideQuotes(t, "+"); plusIdx > 0 {
		lv, err := evalSQLActionExpr(t[:plusIdx], msg)
		if err != nil {
			return nil, err
		}
		rv, err := evalSQLActionExpr(t[plusIdx+1:], msg)
		if err != nil {
			return nil, err
		}
		if ls, ok := lv.(string); ok {
			return ls + fmt.Sprint(rv), nil
		}
		if rs, ok := rv.(string); ok {
			return fmt.Sprint(lv) + rs, nil
		}
		lf, err1 := strconv.ParseFloat(fmt.Sprint(lv), 64)
		rf, err2 := strconv.ParseFloat(fmt.Sprint(rv), 64)
		if err1 == nil && err2 == nil {
			sum := lf + rf
			if _, isIntL := lv.(int64); isIntL {
				if _, isIntR := rv.(int64); isIntR {
					return int64(sum), nil
				}
			}
			return sum, nil
		}
		return fmt.Sprint(lv) + fmt.Sprint(rv), nil
	}
	if minusIdx := indexOutsideQuotes(t, "-"); minusIdx > 0 {
		lv, err := evalSQLActionExpr(t[:minusIdx], msg)
		if err != nil {
			return nil, err
		}
		rv, err := evalSQLActionExpr(t[minusIdx+1:], msg)
		if err != nil {
			return nil, err
		}
		lf, err1 := strconv.ParseFloat(fmt.Sprint(lv), 64)
		rf, err2 := strconv.ParseFloat(fmt.Sprint(rv), 64)
		if err1 == nil && err2 == nil {
			diff := lf - rf
			if _, isIntL := lv.(int64); isIntL {
				if _, isIntR := rv.(int64); isIntR {
					return int64(diff), nil
				}
			}
			return diff, nil
		}
		return nil, fmt.Errorf("servicebus: non-numeric operands in '-' action expression %q", t)
	}
	if isSingleQuotedSQLLit(t) {
		return unquoteSQL(t), nil
	}
	if strings.EqualFold(t, "NULL") {
		return nil, nil
	}
	if strings.EqualFold(t, "TRUE") {
		return true, nil
	}
	if strings.EqualFold(t, "FALSE") {
		return false, nil
	}
	if iv, err := strconv.ParseInt(t, 10, 64); err == nil {
		return iv, nil
	}
	if fv, err := strconv.ParseFloat(t, 64); err == nil {
		return fv, nil
	}
	if v, ok := lookupMessageProp(msg, t); ok {
		return v, nil
	}
	return nil, nil
}

func assignSQLActionProp(msg *Message, lhs string, val any) {
	lower := strings.ToLower(strings.TrimSpace(lhs))
	strVal := ""
	if val != nil {
		strVal = fmt.Sprint(val)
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
		k := strings.TrimPrefix(strings.TrimSpace(lhs), "user.")
		msg.AppProperties[k] = val
	}
}
