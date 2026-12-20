package cosmoscore

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"unicode"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
)

const cosmosSQLDialect = "cosmos-sql"

type sqlCacheKey struct {
	Dialect string
	SQL     string
}

type sqlCacheEntry struct {
	query *SelectQuery
	err   error
}

var sqlASTCache = coretypes.NewLRUCache[sqlCacheKey, sqlCacheEntry](512)

// SQLASTCacheLen returns the number of entries currently in the bounded SQL AST LRU cache.
func SQLASTCacheLen() int {
	return sqlASTCache.Len()
}

// SQLASTCacheCap returns the maximum capacity of the bounded SQL AST LRU cache.
func SQLASTCacheCap() int {
	return sqlASTCache.Cap()
}

// ClearSQLASTCache clears all entries from the bounded SQL AST LRU cache.
func ClearSQLASTCache() {
	sqlASTCache.Clear()
}

// SelectQuery represents a parsed Cosmos SQL query AST.
type SelectQuery struct {
	Distinct      bool
	Top           *int
	IsSelectValue bool
	SelectStar    bool
	Projections   []ProjectionItem
	ValueExpr     SQLExpr
	RootAlias     string
	FromExpr      SQLExpr // optional collection/sub-path
	Joins         []JoinClause
	Where         SQLExpr
	GroupBy       []SQLExpr
	OrderBy       []OrderByClause
	Offset        *int
	Limit         *int
}

type ProjectionItem struct {
	Expr  SQLExpr
	Alias string
}

type JoinClause struct {
	Alias string
	Path  SQLExpr
}

type OrderByClause struct {
	Expr SQLExpr
	Desc bool
}

type SQLExpr interface {
	isSQLExpr()
}

type LiteralExpr struct {
	Val any
}

func (LiteralExpr) isSQLExpr() {}

type ParamExpr struct {
	Name string
}

func (ParamExpr) isSQLExpr() {}

type IdentExpr struct {
	Name string
}

func (IdentExpr) isSQLExpr() {}

type MemberExpr struct {
	Object SQLExpr
	Field  string
}

func (MemberExpr) isSQLExpr() {}

type IndexExpr struct {
	Object SQLExpr
	Index  SQLExpr
}

func (IndexExpr) isSQLExpr() {}

type CallExpr struct {
	Name string
	Args []SQLExpr
}

func (CallExpr) isSQLExpr() {}

type WindowExpr struct {
	Call CallExpr
	Spec string
}

func (WindowExpr) isSQLExpr() {}

type UnaryExpr struct {
	Op   string
	Expr SQLExpr
}

func (UnaryExpr) isSQLExpr() {}

type BinaryExpr struct {
	Op    string
	Left  SQLExpr
	Right SQLExpr
}

func (BinaryExpr) isSQLExpr() {}

type InExpr struct {
	Left SQLExpr
	List []SQLExpr
	Not  bool
}

func (InExpr) isSQLExpr() {}

type BetweenExpr struct {
	Expr SQLExpr
	Low  SQLExpr
	High SQLExpr
	Not  bool
}

func (BetweenExpr) isSQLExpr() {}

type ArrayLiteralExpr struct {
	Elements []SQLExpr
}

func (ArrayLiteralExpr) isSQLExpr() {}

type ObjectLiteralExpr struct {
	Fields []ObjectField
}

type ObjectField struct {
	Key string
	Val SQLExpr
}

func (ObjectLiteralExpr) isSQLExpr() {}

type SubqueryExpr struct {
	Kind string // "EXISTS", "ARRAY", or "SCALAR"
	Raw  string
}

func (SubqueryExpr) isSQLExpr() {}

// --- Lexer ---

type sqlTokKind int

const (
	tokEOF sqlTokKind = iota
	tokIdent
	tokParam
	tokString
	tokNumber
	tokLParen
	tokRParen
	tokLBracket
	tokRBracket
	tokLBrace
	tokRBrace
	tokComma
	tokDot
	tokColon
	tokStar
	tokPlus
	tokMinus
	tokSlash
	tokPercent
	tokEq
	tokNEq
	tokLT
	tokLE
	tokGT
	tokGE
	tokConcat
	tokCoalesce
	tokError
)

type sqlToken struct {
	kind sqlTokKind
	lit  string
}

type sqlParser struct {
	tokens []sqlToken
	pos    int
}

func newSQLParser(input string) *sqlParser {
	return &sqlParser{tokens: tokenizeSQL(input)}
}

func tokenizeSQL(s string) []sqlToken {
	var out []sqlToken
	i := 0
	n := len(s)
	for i < n {
		c := s[i]
		if unicode.IsSpace(rune(c)) {
			i++
			continue
		}
		if c == '-' && i+1 < n && s[i+1] == '-' {
			for i < n && s[i] != '\n' {
				i++
			}
			continue
		}
		switch c {
		case '(':
			out = append(out, sqlToken{tokLParen, "("})
			i++
		case ')':
			out = append(out, sqlToken{tokRParen, ")"})
			i++
		case '[':
			out = append(out, sqlToken{tokLBracket, "["})
			i++
		case ']':
			out = append(out, sqlToken{tokRBracket, "]"})
			i++
		case '{':
			out = append(out, sqlToken{tokLBrace, "{"})
			i++
		case '}':
			out = append(out, sqlToken{tokRBrace, "}"})
			i++
		case ',':
			out = append(out, sqlToken{tokComma, ","})
			i++
		case '.':
			out = append(out, sqlToken{tokDot, "."})
			i++
		case ':':
			out = append(out, sqlToken{tokColon, ":"})
			i++
		case '*':
			out = append(out, sqlToken{tokStar, "*"})
			i++
		case '+':
			out = append(out, sqlToken{tokPlus, "+"})
			i++
		case '-':
			out = append(out, sqlToken{tokMinus, "-"})
			i++
		case '/':
			out = append(out, sqlToken{tokSlash, "/"})
			i++
		case '%':
			out = append(out, sqlToken{tokPercent, "%"})
			i++
		case '=':
			out = append(out, sqlToken{tokEq, "="})
			i++
		case '!':
			if i+1 < n && s[i+1] == '=' {
				out = append(out, sqlToken{tokNEq, "!="})
				i += 2
			} else {
				out = append(out, sqlToken{tokError, "unexpected token '!'"})
				i++
			}
		case '<':
			if i+1 < n && s[i+1] == '=' {
				out = append(out, sqlToken{tokLE, "<="})
				i += 2
			} else if i+1 < n && s[i+1] == '>' {
				out = append(out, sqlToken{tokNEq, "<>"})
				i += 2
			} else {
				out = append(out, sqlToken{tokLT, "<"})
				i++
			}
		case '>':
			if i+1 < n && s[i+1] == '=' {
				out = append(out, sqlToken{tokGE, ">="})
				i += 2
			} else {
				out = append(out, sqlToken{tokGT, ">"})
				i++
			}
		case '|':
			if i+1 < n && s[i+1] == '|' {
				out = append(out, sqlToken{tokConcat, "||"})
				i += 2
			} else {
				out = append(out, sqlToken{tokError, "unexpected token '|'"})
				i++
			}
		case '?':
			if i+1 < n && s[i+1] == '?' {
				out = append(out, sqlToken{tokCoalesce, "??"})
				i += 2
			} else {
				out = append(out, sqlToken{tokError, "unexpected token '?'"})
				i++
			}
		case '\'', '"':
			quote := c
			i++
			var sb strings.Builder
			closed := false
			for i < n {
				ch := s[i]
				if ch == '\\' && i+1 < n {
					next := s[i+1]
					switch next {
					case 'n':
						sb.WriteByte('\n')
					case 't':
						sb.WriteByte('\t')
					case 'r':
						sb.WriteByte('\r')
					default:
						sb.WriteByte(next)
					}
					i += 2
					continue
				}
				if ch == quote {
					i++
					closed = true
					break
				}
				sb.WriteByte(ch)
				i++
			}
			if !closed {
				out = append(out, sqlToken{tokError, "unterminated string literal"})
			} else {
				out = append(out, sqlToken{tokString, sb.String()})
			}
		case '@':
			start := i
			i++
			for i < n && (isIdentChar(s[i])) {
				i++
			}
			out = append(out, sqlToken{tokParam, s[start:i]})
		default:
			if c >= '0' && c <= '9' {
				start := i
				for i < n && (s[i] >= '0' && s[i] <= '9') {
					i++
				}
				if i < n && s[i] == '.' && i+1 < n && s[i+1] >= '0' && s[i+1] <= '9' {
					i++
					for i < n && s[i] >= '0' && s[i] <= '9' {
						i++
					}
				}
				if i < n && (s[i] == 'e' || s[i] == 'E') {
					i++
					if i < n && (s[i] == '+' || s[i] == '-') {
						i++
					}
					for i < n && s[i] >= '0' && s[i] <= '9' {
						i++
					}
				}
				out = append(out, sqlToken{tokNumber, s[start:i]})
			} else if isIdentStart(c) {
				start := i
				i++
				for i < n && isIdentChar(s[i]) {
					i++
				}
				out = append(out, sqlToken{tokIdent, s[start:i]})
			} else {
				i++
			}
		}
	}
	out = append(out, sqlToken{tokEOF, ""})
	return out
}

func isIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c == '$'
}

func isIdentChar(c byte) bool {
	return isIdentStart(c) || (c >= '0' && c <= '9')
}

func (p *sqlParser) peek() sqlToken {
	if p.pos >= len(p.tokens) {
		return sqlToken{tokEOF, ""}
	}
	return p.tokens[p.pos]
}

func (p *sqlParser) next() sqlToken {
	t := p.peek()
	if p.pos < len(p.tokens) {
		p.pos++
	}
	return t
}

func (p *sqlParser) atEOF() bool {
	return p.peek().kind == tokEOF
}

func (p *sqlParser) peekKeyword(kw string) bool {
	t := p.peek()
	return t.kind == tokIdent && strings.EqualFold(t.lit, kw)
}

func (p *sqlParser) matchKeyword(kw string) bool {
	if p.peekKeyword(kw) {
		p.pos++
		return true
	}
	return false
}

// ParseCosmosSQL parses a Cosmos SQL SELECT statement using the bounded AST LRU cache.
// Callers must treat the returned *SelectQuery as immutable.
func ParseCosmosSQL(query string) (*SelectQuery, error) {
	key := sqlCacheKey{Dialect: cosmosSQLDialect, SQL: query}
	if entry, ok := sqlASTCache.Get(key); ok {
		return entry.query, entry.err
	}
	q, err := ParseCosmosSQLRaw(query)
	sqlASTCache.Put(key, sqlCacheEntry{query: q, err: err})
	return q, err
}

// ParseCosmosSQLRaw parses a Cosmos SQL SELECT statement without consulting the cache.
func ParseCosmosSQLRaw(query string) (*SelectQuery, error) {
	p := newSQLParser(query)
	for _, tok := range p.tokens {
		if tok.kind == tokError {
			return nil, fmt.Errorf("syntax error: %s", tok.lit)
		}
	}
	if !p.matchKeyword("SELECT") {
		return nil, fmt.Errorf("expected SELECT")
	}
	q := &SelectQuery{RootAlias: "c"}

	if p.matchKeyword("DISTINCT") {
		q.Distinct = true
	}
	if p.matchKeyword("TOP") {
		tok := p.next()
		if tok.kind != tokNumber {
			return nil, fmt.Errorf("expected integer after TOP, got %q", tok.lit)
		}
		n, ok := parseNonNegativeInt32Literal(tok.lit)
		if !ok {
			return nil, fmt.Errorf("invalid TOP value %q", tok.lit)
		}
		q.Top = &n
	}

	if p.matchKeyword("VALUE") {
		q.IsSelectValue = true
		expr, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		q.ValueExpr = expr
	} else if p.peek().kind == tokStar {
		p.next()
		q.SelectStar = true
	} else {
		for {
			expr, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			alias := ""
			if p.matchKeyword("AS") {
				tok := p.next()
				if tok.kind != tokIdent {
					return nil, fmt.Errorf("expected alias after AS, got %q", tok.lit)
				}
				alias = tok.lit
			} else if p.peek().kind == tokIdent && !p.peekKeyword("FROM") && !p.peekKeyword("WHERE") && !p.peekKeyword("ORDER") && !p.peekKeyword("GROUP") && !p.peekKeyword("OFFSET") {
				alias = p.next().lit
			}
			q.Projections = append(q.Projections, ProjectionItem{Expr: expr, Alias: alias})
			if p.peek().kind == tokComma {
				p.next()
				continue
			}
			break
		}
	}

	if p.matchKeyword("FROM") {
		tok := p.next()
		if tok.kind != tokIdent {
			return nil, fmt.Errorf("expected root identifier after FROM, got %q", tok.lit)
		}
		q.RootAlias = tok.lit
		if p.matchKeyword("IN") {
			fe, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			q.FromExpr = fe
		} else if p.peek().kind == tokDot {
			// Handle FROM root.subpath
			var base SQLExpr = IdentExpr{Name: tok.lit}
			for p.peek().kind == tokDot {
				p.next()
				fld := p.next()
				base = MemberExpr{Object: base, Field: fld.lit}
			}
			q.FromExpr = base
		} else if p.peek().kind == tokIdent && !p.peekKeyword("JOIN") && !p.peekKeyword("WHERE") && !p.peekKeyword("GROUP") && !p.peekKeyword("ORDER") && !p.peekKeyword("OFFSET") {
			// Handle FROM collection alias
			q.RootAlias = p.next().lit
		}
	}

	for p.matchKeyword("JOIN") {
		aliasTok := p.next()
		if aliasTok.kind != tokIdent {
			return nil, fmt.Errorf("expected alias after JOIN, got %q", aliasTok.lit)
		}
		if !p.matchKeyword("IN") {
			return nil, fmt.Errorf("expected IN after JOIN %s", aliasTok.lit)
		}
		pathExpr, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		q.Joins = append(q.Joins, JoinClause{Alias: aliasTok.lit, Path: pathExpr})
	}

	if p.matchKeyword("WHERE") {
		whereExpr, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		q.Where = whereExpr
	}

	if p.matchKeyword("GROUP") {
		if !p.matchKeyword("BY") {
			return nil, fmt.Errorf("expected BY after GROUP")
		}
		for {
			ge, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			q.GroupBy = append(q.GroupBy, ge)
			if p.peek().kind == tokComma {
				p.next()
				continue
			}
			break
		}
	}

	if p.matchKeyword("ORDER") {
		if !p.matchKeyword("BY") {
			return nil, fmt.Errorf("expected BY after ORDER")
		}
		for {
			oe, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			desc := false
			if p.matchKeyword("DESC") {
				desc = true
			} else {
				_ = p.matchKeyword("ASC")
			}
			q.OrderBy = append(q.OrderBy, OrderByClause{Expr: oe, Desc: desc})
			if p.peek().kind == tokComma {
				p.next()
				continue
			}
			break
		}
	}

	if p.matchKeyword("OFFSET") {
		tok := p.next()
		if tok.kind != tokNumber {
			return nil, fmt.Errorf("expected integer after OFFSET, got %q", tok.lit)
		}
		off, ok := parseNonNegativeInt32Literal(tok.lit)
		if !ok {
			return nil, fmt.Errorf("invalid OFFSET %q", tok.lit)
		}
		q.Offset = &off
		if p.matchKeyword("LIMIT") {
			ltok := p.next()
			if ltok.kind != tokNumber {
				return nil, fmt.Errorf("expected integer after LIMIT, got %q", ltok.lit)
			}
			lim, ok := parseNonNegativeInt32Literal(ltok.lit)
			if !ok {
				return nil, fmt.Errorf("invalid LIMIT %q", ltok.lit)
			}
			q.Limit = &lim
		}
	}

	if !p.atEOF() {
		return nil, fmt.Errorf("unexpected token %q", p.peek().lit)
	}
	return q, nil
}

func (p *sqlParser) parseExpr() (SQLExpr, error) {
	return p.parseOr()
}

func (p *sqlParser) parseOr() (SQLExpr, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.matchKeyword("OR") {
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = BinaryExpr{Op: "OR", Left: left, Right: right}
	}
	return left, nil
}

func (p *sqlParser) parseAnd() (SQLExpr, error) {
	left, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for p.matchKeyword("AND") {
		right, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		left = BinaryExpr{Op: "AND", Left: left, Right: right}
	}
	return left, nil
}

func (p *sqlParser) parseNot() (SQLExpr, error) {
	if p.matchKeyword("NOT") {
		e, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return UnaryExpr{Op: "NOT", Expr: e}, nil
	}
	return p.parseComparison()
}

func (p *sqlParser) parseComparison() (SQLExpr, error) {
	left, err := p.parseCoalesce()
	if err != nil {
		return nil, err
	}
	for {
		if p.peekKeyword("NOT") && p.pos+1 < len(p.tokens) {
			nextKW := strings.ToUpper(p.tokens[p.pos+1].lit)
			if nextKW == "IN" || nextKW == "BETWEEN" || nextKW == "LIKE" {
				p.next() // consume NOT
				if p.matchKeyword("IN") {
					list, err := p.parseInList()
					if err != nil {
						return nil, err
					}
					left = InExpr{Left: left, List: list, Not: true}
					continue
				}
				if p.matchKeyword("BETWEEN") {
					low, err := p.parseCoalesce()
					if err != nil {
						return nil, err
					}
					if !p.matchKeyword("AND") {
						return nil, fmt.Errorf("expected AND in BETWEEN")
					}
					high, err := p.parseCoalesce()
					if err != nil {
						return nil, err
					}
					left = BetweenExpr{Expr: left, Low: low, High: high, Not: true}
					continue
				}
				if p.matchKeyword("LIKE") {
					right, err := p.parseCoalesce()
					if err != nil {
						return nil, err
					}
					left = UnaryExpr{Op: "NOT", Expr: BinaryExpr{Op: "LIKE", Left: left, Right: right}}
					continue
				}
			}
		}
		if p.matchKeyword("IN") {
			list, err := p.parseInList()
			if err != nil {
				return nil, err
			}
			left = InExpr{Left: left, List: list}
			continue
		}
		if p.matchKeyword("BETWEEN") {
			low, err := p.parseCoalesce()
			if err != nil {
				return nil, err
			}
			if !p.matchKeyword("AND") {
				return nil, fmt.Errorf("expected AND in BETWEEN")
			}
			high, err := p.parseCoalesce()
			if err != nil {
				return nil, err
			}
			left = BetweenExpr{Expr: left, Low: low, High: high}
			continue
		}
		if p.matchKeyword("LIKE") {
			right, err := p.parseCoalesce()
			if err != nil {
				return nil, err
			}
			left = BinaryExpr{Op: "LIKE", Left: left, Right: right}
			continue
		}

		t := p.peek()
		var op string
		switch t.kind {
		case tokEq:
			op = "="
		case tokNEq:
			op = "!="
		case tokLT:
			op = "<"
		case tokLE:
			op = "<="
		case tokGT:
			op = ">"
		case tokGE:
			op = ">="
		}
		if op == "" {
			break
		}
		p.next()
		right, err := p.parseCoalesce()
		if err != nil {
			return nil, err
		}
		left = BinaryExpr{Op: op, Left: left, Right: right}
	}
	return left, nil
}

func (p *sqlParser) parseInList() ([]SQLExpr, error) {
	if p.next().kind != tokLParen {
		return nil, fmt.Errorf("expected '(' after IN")
	}
	if p.peekKeyword("SELECT") {
		raw, err := p.consumeBalancedParens(true)
		if err != nil {
			return nil, err
		}
		return []SQLExpr{SubqueryExpr{Kind: "SCALAR", Raw: raw}}, nil
	}
	var list []SQLExpr
	if p.peek().kind == tokRParen {
		p.next()
		return list, nil
	}
	for {
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		list = append(list, e)
		if p.peek().kind == tokComma {
			p.next()
			continue
		}
		break
	}
	if p.next().kind != tokRParen {
		return nil, fmt.Errorf("expected ')' after IN list")
	}
	return list, nil
}

func (p *sqlParser) parseCoalesce() (SQLExpr, error) {
	left, err := p.parseAdd()
	if err != nil {
		return nil, err
	}
	for p.peek().kind == tokCoalesce {
		p.next()
		right, err := p.parseAdd()
		if err != nil {
			return nil, err
		}
		left = BinaryExpr{Op: "??", Left: left, Right: right}
	}
	return left, nil
}

func (p *sqlParser) parseAdd() (SQLExpr, error) {
	left, err := p.parseMul()
	if err != nil {
		return nil, err
	}
	for p.peek().kind == tokPlus || p.peek().kind == tokMinus || p.peek().kind == tokConcat {
		op := p.next().lit
		right, err := p.parseMul()
		if err != nil {
			return nil, err
		}
		left = BinaryExpr{Op: op, Left: left, Right: right}
	}
	return left, nil
}

func (p *sqlParser) parseMul() (SQLExpr, error) {
	left, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	for p.peek().kind == tokStar || p.peek().kind == tokSlash || p.peek().kind == tokPercent {
		op := p.next().lit
		right, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		left = BinaryExpr{Op: op, Left: left, Right: right}
	}
	return left, nil
}

func (p *sqlParser) parseUnary() (SQLExpr, error) {
	if p.peek().kind == tokMinus || p.peek().kind == tokPlus {
		op := p.next().lit
		e, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return UnaryExpr{Op: op, Expr: e}, nil
	}
	return p.parsePostfix()
}

func (p *sqlParser) parsePostfix() (SQLExpr, error) {
	expr, err := p.parsePrimary()
	if err != nil {
		return nil, err
	}
	for {
		switch p.peek().kind {
		case tokDot:
			p.next()
			fld := p.next()
			if fld.kind != tokIdent {
				return nil, fmt.Errorf("expected field name after '.', got %q", fld.lit)
			}
			if isCosmosReservedKeyword(fld.lit) {
				return nil, fmt.Errorf("reserved keyword %q after '.' must be bracket-quoted", fld.lit)
			}
			expr = MemberExpr{Object: expr, Field: fld.lit}
		case tokLParen:
			name, ok := dottedCallName(expr)
			if !ok {
				return nil, fmt.Errorf("unexpected '('")
			}
			p.next()
			var args []SQLExpr
			if p.peek().kind != tokRParen {
				for {
					a, err := p.parseExpr()
					if err != nil {
						return nil, err
					}
					args = append(args, a)
					if p.peek().kind == tokComma {
						p.next()
						continue
					}
					break
				}
			}
			if p.next().kind != tokRParen {
				return nil, fmt.Errorf("expected ')' after function %s arguments", name)
			}
			expr = CallExpr{Name: name, Args: args}
		case tokLBracket:
			p.next()
			idxExpr, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			if p.next().kind != tokRBracket {
				return nil, fmt.Errorf("expected ']'")
			}
			expr = IndexExpr{Object: expr, Index: idxExpr}
		default:
			if call, isCall := expr.(CallExpr); isCall && p.peekKeyword("OVER") {
				p.next() // consume OVER
				if p.next().kind != tokLParen {
					return nil, fmt.Errorf("expected '(' after OVER")
				}
				var parts []string
				depth := 1
				for depth > 0 {
					tok := p.next()
					if tok.kind == tokEOF {
						return nil, fmt.Errorf("expected ')' closing OVER clause")
					}
					switch tok.kind {
					case tokLParen:
						depth++
						parts = append(parts, tok.lit)
					case tokRParen:
						depth--
						if depth > 0 {
							parts = append(parts, tok.lit)
						}
					default:
						parts = append(parts, tok.lit)
					}
				}
				expr = WindowExpr{Call: call, Spec: strings.Join(parts, " ")}
				continue
			}
			return expr, nil
		}
	}
}

func dottedCallName(e SQLExpr) (string, bool) {
	switch te := e.(type) {
	case IdentExpr:
		return te.Name, true
	case MemberExpr:
		prefix, ok := dottedCallName(te.Object)
		if !ok {
			return "", false
		}
		return prefix + "." + te.Field, true
	default:
		return "", false
	}
}

func (p *sqlParser) consumeBalancedParens(openAlreadyConsumed bool) (string, error) {
	depth := 0
	if openAlreadyConsumed {
		depth = 1
	} else {
		if p.next().kind != tokLParen {
			return "", fmt.Errorf("expected '('")
		}
		depth = 1
	}
	var parts []string
	for depth > 0 {
		tok := p.next()
		if tok.kind == tokEOF {
			return "", fmt.Errorf("expected ')' closing subquery")
		}
		switch tok.kind {
		case tokLParen:
			depth++
			parts = append(parts, tok.lit)
		case tokRParen:
			depth--
			if depth > 0 {
				parts = append(parts, tok.lit)
			}
		default:
			parts = append(parts, tok.lit)
		}
	}
	return strings.Join(parts, " "), nil
}

func (p *sqlParser) parsePrimary() (SQLExpr, error) {
	t := p.peek()
	switch t.kind {
	case tokLParen:
		p.next()
		if p.peekKeyword("SELECT") {
			raw, err := p.consumeBalancedParens(true)
			if err != nil {
				return nil, err
			}
			return SubqueryExpr{Kind: "SCALAR", Raw: raw}, nil
		}
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if p.next().kind != tokRParen {
			return nil, fmt.Errorf("expected ')'")
		}
		return e, nil
	case tokLBracket:
		p.next()
		var elems []SQLExpr
		if p.peek().kind != tokRBracket {
			for {
				e, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				elems = append(elems, e)
				if p.peek().kind == tokComma {
					p.next()
					continue
				}
				break
			}
		}
		if p.next().kind != tokRBracket {
			return nil, fmt.Errorf("expected ']'")
		}
		return ArrayLiteralExpr{Elements: elems}, nil
	case tokLBrace:
		p.next()
		var fields []ObjectField
		if p.peek().kind != tokRBrace {
			for {
				kt := p.next()
				if kt.kind != tokIdent && kt.kind != tokString {
					return nil, fmt.Errorf("expected object key, got %q", kt.lit)
				}
				if p.next().kind != tokColon {
					return nil, fmt.Errorf("expected ':' after object key %q", kt.lit)
				}
				val, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				fields = append(fields, ObjectField{Key: kt.lit, Val: val})
				if p.peek().kind == tokComma {
					p.next()
					continue
				}
				break
			}
		}
		if p.next().kind != tokRBrace {
			return nil, fmt.Errorf("expected '}'")
		}
		return ObjectLiteralExpr{Fields: fields}, nil
	case tokParam:
		p.next()
		return ParamExpr{Name: t.lit}, nil
	case tokString:
		p.next()
		return LiteralExpr{Val: t.lit}, nil
	case tokNumber:
		p.next()
		if !strings.ContainsAny(t.lit, ".eE") {
			if iv, err := strconv.ParseInt(t.lit, 10, 64); err == nil {
				return LiteralExpr{Val: iv}, nil
			}
			if uv, err := strconv.ParseUint(t.lit, 10, 64); err == nil {
				return LiteralExpr{Val: uv}, nil
			}
		}
		fv, err := strconv.ParseFloat(t.lit, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid number %q", t.lit)
		}
		return LiteralExpr{Val: fv}, nil
	case tokStar:
		p.next()
		return LiteralExpr{Val: int64(1)}, nil
	case tokIdent:
		p.next()
		low := strings.ToLower(t.lit)
		switch low {
		case "true":
			return LiteralExpr{Val: true}, nil
		case "false":
			return LiteralExpr{Val: false}, nil
		case "null":
			return LiteralExpr{Val: nil}, nil
		case "undefined":
			return LiteralExpr{Val: undefinedVal}, nil
		}
		if p.peek().kind == tokLParen {
			if (low == "exists" || low == "array") && p.pos+1 < len(p.tokens) && p.tokens[p.pos+1].kind == tokIdent && strings.EqualFold(p.tokens[p.pos+1].lit, "SELECT") {
				p.next() // consume '('
				raw, err := p.consumeBalancedParens(true)
				if err != nil {
					return nil, err
				}
				return SubqueryExpr{Kind: strings.ToUpper(t.lit), Raw: raw}, nil
			}
			p.next()
			var args []SQLExpr
			if p.peek().kind != tokRParen {
				for {
					a, err := p.parseExpr()
					if err != nil {
						return nil, err
					}
					args = append(args, a)
					if p.peek().kind == tokComma {
						p.next()
						continue
					}
					break
				}
			}
			if p.next().kind != tokRParen {
				return nil, fmt.Errorf("expected ')' after function %s arguments", t.lit)
			}
			return CallExpr{Name: t.lit, Args: args}, nil
		}
		return IdentExpr{Name: t.lit}, nil
	default:
		return nil, fmt.Errorf("unexpected token %q", t.lit)
	}
}

func parseNonNegativeInt32Literal(lit string) (int, bool) {
	if !strings.ContainsAny(lit, ".eE") {
		v, err := strconv.ParseInt(lit, 10, 64)
		if err != nil || v < 0 || v > math.MaxInt32 {
			return 0, false
		}
		return int(v), true
	}
	fv, err := strconv.ParseFloat(lit, 64)
	if err != nil || math.IsNaN(fv) || math.IsInf(fv, 0) || fv < 0 || fv > math.MaxInt32 || math.Trunc(fv) != fv {
		return 0, false
	}
	return int(fv), true
}

func isCosmosReservedKeyword(lit string) bool {
	switch strings.ToUpper(lit) {
	case "AND", "AS", "ASC", "BETWEEN", "BY", "DESC", "DISTINCT", "EXISTS",
		"FALSE", "FROM", "GROUP", "IN", "JOIN", "LIKE", "LIMIT", "NOT", "NULL",
		"OFFSET", "OR", "ORDER", "SELECT", "TOP", "TRUE", "UDF", "UNDEFINED",
		"VALUE", "WHERE":
		return true
	default:
		return false
	}
}

// CanonicalASTKey returns a deterministic hash key for (dialect, sqlText).
func CanonicalASTKey(dialect, sqlText string) string {
	h := sha256.Sum256([]byte(dialect + "\x00" + strings.TrimSpace(sqlText)))
	return hex.EncodeToString(h[:16])
}

// ExtractReferencedFields returns the sorted, deduplicated minimal list of
// top-level document field names referenced by q across SELECT (when not SELECT *),
// FROM subpath, JOIN, WHERE, GROUP BY, and ORDER BY (Speedup #1).
// If the query requires the entire root document (e.g., SELECT VALUE c or
// SELECT DISTINCT * or dynamic root indexing), ["*"] is returned.
func ExtractReferencedFields(q *SelectQuery, params map[string]any) []string {
	if q == nil {
		return []string{}
	}
	if q.SelectStar && q.Distinct {
		return []string{"*"}
	}

	rootAlias := q.RootAlias
	if rootAlias == "" {
		rootAlias = "c"
	}

	fields := make(map[string]struct{})
	needsAll := false

	var visit func(SQLExpr)
	// extractChain returns (topFieldName, isRootChain, okStatic).
	// It also visits any non-root index sub-expressions along the chain.
	var extractChain func(SQLExpr) (string, bool, bool)
	extractChain = func(expr SQLExpr) (string, bool, bool) {
		switch e := expr.(type) {
		case IdentExpr:
			if e.Name == rootAlias {
				return "", true, true
			}
			return "", false, false
		case MemberExpr:
			top, isRoot, okStatic := extractChain(e.Object)
			if !isRoot {
				visit(e.Object)
				return "", false, false
			}
			if !okStatic {
				return "", true, false
			}
			if top != "" {
				return top, true, true
			}
			return e.Field, true, true
		case IndexExpr:
			visit(e.Index)
			top, isRoot, okStatic := extractChain(e.Object)
			if !isRoot {
				visit(e.Object)
				return "", false, false
			}
			if !okStatic {
				return "", true, false
			}
			if top != "" {
				return top, true, true
			}
			switch idx := e.Index.(type) {
			case LiteralExpr:
				if s, ok := idx.Val.(string); ok {
					return s, true, true
				}
			case ParamExpr:
				if params != nil {
					if s, ok := params[idx.Name].(string); ok {
						return s, true, true
					}
				}
			}
			return "", true, false
		default:
			return "", false, false
		}
	}

	visit = func(expr SQLExpr) {
		if expr == nil || needsAll {
			return
		}
		switch e := expr.(type) {
		case IdentExpr:
			if e.Name == rootAlias {
				needsAll = true
			}
		case MemberExpr:
			top, isRoot, okStatic := extractChain(e)
			if isRoot {
				if !okStatic || top == "" {
					needsAll = true
				} else {
					fields[top] = struct{}{}
				}
			}
		case IndexExpr:
			top, isRoot, okStatic := extractChain(e)
			if isRoot {
				if !okStatic || top == "" {
					needsAll = true
				} else {
					fields[top] = struct{}{}
				}
			}
		case CallExpr:
			for _, a := range e.Args {
				visit(a)
			}
		case WindowExpr:
			for _, a := range e.Call.Args {
				visit(a)
			}
		case UnaryExpr:
			visit(e.Expr)
		case BinaryExpr:
			visit(e.Left)
			visit(e.Right)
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

	if !q.SelectStar {
		if q.IsSelectValue {
			visit(q.ValueExpr)
		} else {
			for _, p := range q.Projections {
				visit(p.Expr)
			}
		}
	}
	visit(q.FromExpr)
	for _, j := range q.Joins {
		visit(j.Path)
	}
	visit(q.Where)
	for _, g := range q.GroupBy {
		visit(g)
	}
	for _, ob := range q.OrderBy {
		visit(ob.Expr)
	}

	if needsAll {
		return []string{"*"}
	}
	out := make([]string, 0, len(fields))
	for f := range fields {
		out = append(out, f)
	}
	sort.Strings(out)
	return out
}
