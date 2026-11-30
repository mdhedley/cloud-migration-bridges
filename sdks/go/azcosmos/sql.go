package azcosmos

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode"
)

type sqlUndefinedType struct{}

var sqlUndefined = sqlUndefinedType{}

func isSQLUndefined(v any) bool {
	_, ok := v.(sqlUndefinedType)
	return ok
}

type sqlTokKind int

const (
	sqlTokEOF sqlTokKind = iota
	sqlTokIdent
	sqlTokParam
	sqlTokString
	sqlTokNumber
	sqlTokLParen
	sqlTokRParen
	sqlTokLBracket
	sqlTokRBracket
	sqlTokComma
	sqlTokDot
	sqlTokStar
	sqlTokOp
)

type sqlToken struct {
	kind sqlTokKind
	lit  string
}

type sqlExpr interface {
	isSQLExpr()
}

type sqlLitExpr struct{ val any }
type sqlParamExpr struct{ name string }
type sqlIdentExpr struct{ name string }
type sqlMemberExpr struct {
	obj   sqlExpr
	field string
}
type sqlIndexExpr struct {
	obj sqlExpr
	idx sqlExpr
}
type sqlUnaryExpr struct {
	op   string
	expr sqlExpr
}
type sqlBinExpr struct {
	op    string
	left  sqlExpr
	right sqlExpr
}
type sqlInExpr struct {
	left sqlExpr
	list []sqlExpr
	not  bool
}
type sqlBetweenExpr struct {
	expr sqlExpr
	low  sqlExpr
	high sqlExpr
	not  bool
}
type sqlCallExpr struct {
	name string
	args []sqlExpr
}

func (sqlLitExpr) isSQLExpr()     {}
func (sqlParamExpr) isSQLExpr()   {}
func (sqlIdentExpr) isSQLExpr()   {}
func (sqlMemberExpr) isSQLExpr()  {}
func (sqlIndexExpr) isSQLExpr()   {}
func (sqlUnaryExpr) isSQLExpr()   {}
func (sqlBinExpr) isSQLExpr()     {}
func (sqlInExpr) isSQLExpr()      {}
func (sqlBetweenExpr) isSQLExpr() {}
func (sqlCallExpr) isSQLExpr()    {}

var supportedSQLFuncs = map[string]struct{}{
	"IS_DEFINED":     {},
	"IS_NULL":        {},
	"IS_BOOL":        {},
	"IS_NUMBER":      {},
	"IS_STRING":      {},
	"IS_ARRAY":       {},
	"IS_OBJECT":      {},
	"ARRAY_CONTAINS": {},
	"ARRAY_LENGTH":   {},
	"STARTSWITH":     {},
	"ENDSWITH":       {},
	"CONTAINS":       {},
	"STRINGEQUALS":   {},
	"LOWER":          {},
	"UPPER":          {},
	"TRIM":           {},
	"LENGTH":         {},
}

func tokenizeCosmosSQL(s string) ([]sqlToken, error) {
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
		if i+1 < n {
			two := s[i : i+2]
			if two == "!=" || two == "<>" || two == "<=" || two == ">=" || two == "||" || two == "??" {
				out = append(out, sqlToken{kind: sqlTokOp, lit: two})
				i += 2
				continue
			}
		}
		switch c {
		case '(':
			out = append(out, sqlToken{sqlTokLParen, "("})
			i++
			continue
		case ')':
			out = append(out, sqlToken{sqlTokRParen, ")"})
			i++
			continue
		case '[':
			out = append(out, sqlToken{sqlTokLBracket, "["})
			i++
			continue
		case ']':
			out = append(out, sqlToken{sqlTokRBracket, "]"})
			i++
			continue
		case ',':
			out = append(out, sqlToken{sqlTokComma, ","})
			i++
			continue
		case '.':
			out = append(out, sqlToken{sqlTokDot, "."})
			i++
			continue
		case '*':
			out = append(out, sqlToken{sqlTokStar, "*"})
			i++
			continue
		case '+', '-', '/', '%', '=', '<', '>':
			out = append(out, sqlToken{sqlTokOp, string(c)})
			i++
			continue
		}
		if c == '\'' || c == '"' {
			q := c
			i++
			var sb strings.Builder
			closed := false
			for i < n {
				ch := s[i]
				if ch == '\\' && i+1 < n {
					nxt := s[i+1]
					switch nxt {
					case 'n':
						sb.WriteByte('\n')
					case 't':
						sb.WriteByte('\t')
					case 'r':
						sb.WriteByte('\r')
					default:
						sb.WriteByte(nxt)
					}
					i += 2
					continue
				}
				if ch == q {
					i++
					closed = true
					break
				}
				sb.WriteByte(ch)
				i++
			}
			if !closed {
				return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "unterminated string literal in SQL query"}
			}
			out = append(out, sqlToken{sqlTokString, sb.String()})
			continue
		}
		if c == '@' {
			start := i
			i++
			for i < n && isSQLIdentChar(s[i]) {
				i++
			}
			if i == start+1 {
				return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "invalid parameter '@'"}
			}
			out = append(out, sqlToken{sqlTokParam, s[start:i]})
			continue
		}
		if c >= '0' && c <= '9' {
			start := i
			for i < n && s[i] >= '0' && s[i] <= '9' {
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
				if i >= n || s[i] < '0' || s[i] > '9' {
					return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "malformed scientific number in SQL"}
				}
				for i < n && s[i] >= '0' && s[i] <= '9' {
					i++
				}
			}
			out = append(out, sqlToken{sqlTokNumber, s[start:i]})
			continue
		}
		if isSQLIdentStart(c) {
			start := i
			i++
			for i < n && isSQLIdentChar(s[i]) {
				i++
			}
			out = append(out, sqlToken{sqlTokIdent, s[start:i]})
			continue
		}
		return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: fmt.Sprintf("unexpected character %q in SQL query", c)}
	}
	out = append(out, sqlToken{kind: sqlTokEOF})
	return out, nil
}

func isSQLIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c == '$'
}

func isSQLIdentChar(c byte) bool {
	return isSQLIdentStart(c) || (c >= '0' && c <= '9')
}

type sqlParser struct {
	toks []sqlToken
	pos  int
}

func (p *sqlParser) peek() sqlToken {
	if p.pos >= len(p.toks) {
		return sqlToken{kind: sqlTokEOF}
	}
	return p.toks[p.pos]
}

func (p *sqlParser) next() sqlToken {
	t := p.peek()
	if p.pos < len(p.toks)-1 {
		p.pos++
	}
	return t
}

func (p *sqlParser) peekKw(kw string) bool {
	t := p.peek()
	return t.kind == sqlTokIdent && strings.EqualFold(t.lit, kw)
}

func (p *sqlParser) matchKw(kw string) bool {
	if p.peekKw(kw) {
		p.pos++
		return true
	}
	return false
}

func (p *sqlParser) parseExpr() (sqlExpr, error) {
	return p.parseOr()
}

func (p *sqlParser) parseOr() (sqlExpr, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.matchKw("OR") {
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = sqlBinExpr{op: "OR", left: left, right: right}
	}
	return left, nil
}

func (p *sqlParser) parseAnd() (sqlExpr, error) {
	left, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for p.matchKw("AND") {
		right, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		left = sqlBinExpr{op: "AND", left: left, right: right}
	}
	return left, nil
}

func (p *sqlParser) parseNot() (sqlExpr, error) {
	if p.matchKw("NOT") {
		e, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return sqlUnaryExpr{op: "NOT", expr: e}, nil
	}
	return p.parseCmp()
}

func (p *sqlParser) parseCmp() (sqlExpr, error) {
	left, err := p.parseAdd()
	if err != nil {
		return nil, err
	}
	for {
		if p.peekKw("NOT") && p.pos+1 < len(p.toks) {
			nxt := p.toks[p.pos+1]
			if nxt.kind == sqlTokIdent && (strings.EqualFold(nxt.lit, "IN") || strings.EqualFold(nxt.lit, "BETWEEN") || strings.EqualFold(nxt.lit, "LIKE")) {
				p.next()
				if p.matchKw("IN") {
					list, err := p.parseInList()
					if err != nil {
						return nil, err
					}
					left = sqlInExpr{left: left, list: list, not: true}
					continue
				}
				if p.matchKw("BETWEEN") {
					lo, err := p.parseAdd()
					if err != nil {
						return nil, err
					}
					if !p.matchKw("AND") {
						return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "expected AND in BETWEEN"}
					}
					hi, err := p.parseAdd()
					if err != nil {
						return nil, err
					}
					left = sqlBetweenExpr{expr: left, low: lo, high: hi, not: true}
					continue
				}
				if p.matchKw("LIKE") {
					right, err := p.parseAdd()
					if err != nil {
						return nil, err
					}
					left = sqlUnaryExpr{op: "NOT", expr: sqlBinExpr{op: "LIKE", left: left, right: right}}
					continue
				}
			}
		}
		if p.matchKw("IN") {
			list, err := p.parseInList()
			if err != nil {
				return nil, err
			}
			left = sqlInExpr{left: left, list: list}
			continue
		}
		if p.matchKw("BETWEEN") {
			lo, err := p.parseAdd()
			if err != nil {
				return nil, err
			}
			if !p.matchKw("AND") {
				return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "expected AND in BETWEEN"}
			}
			hi, err := p.parseAdd()
			if err != nil {
				return nil, err
			}
			left = sqlBetweenExpr{expr: left, low: lo, high: hi}
			continue
		}
		if p.matchKw("LIKE") {
			right, err := p.parseAdd()
			if err != nil {
				return nil, err
			}
			left = sqlBinExpr{op: "LIKE", left: left, right: right}
			continue
		}
		t := p.peek()
		if t.kind == sqlTokOp && (t.lit == "=" || t.lit == "!=" || t.lit == "<>" || t.lit == "<" || t.lit == "<=" || t.lit == ">" || t.lit == ">=") {
			p.next()
			op := t.lit
			if op == "<>" {
				op = "!="
			}
			right, err := p.parseAdd()
			if err != nil {
				return nil, err
			}
			left = sqlBinExpr{op: op, left: left, right: right}
			continue
		}
		break
	}
	return left, nil
}

func (p *sqlParser) parseInList() ([]sqlExpr, error) {
	if p.next().kind != sqlTokLParen {
		return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "expected '(' after IN"}
	}
	var list []sqlExpr
	if p.peek().kind == sqlTokRParen {
		p.next()
		return list, nil
	}
	for {
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		list = append(list, e)
		if p.peek().kind == sqlTokComma {
			p.next()
			continue
		}
		break
	}
	if p.next().kind != sqlTokRParen {
		return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "expected ')' after IN list"}
	}
	return list, nil
}

func (p *sqlParser) parseAdd() (sqlExpr, error) {
	left, err := p.parseMul()
	if err != nil {
		return nil, err
	}
	for p.peek().kind == sqlTokOp && (p.peek().lit == "+" || p.peek().lit == "-" || p.peek().lit == "||" || p.peek().lit == "??") {
		op := p.next().lit
		right, err := p.parseMul()
		if err != nil {
			return nil, err
		}
		left = sqlBinExpr{op: op, left: left, right: right}
	}
	return left, nil
}

func (p *sqlParser) parseMul() (sqlExpr, error) {
	left, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	for p.peek().kind == sqlTokStar || (p.peek().kind == sqlTokOp && (p.peek().lit == "/" || p.peek().lit == "%")) {
		op := p.next().lit
		right, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		left = sqlBinExpr{op: op, left: left, right: right}
	}
	return left, nil
}

func (p *sqlParser) parseUnary() (sqlExpr, error) {
	if p.peek().kind == sqlTokOp && (p.peek().lit == "-" || p.peek().lit == "+") {
		op := p.next().lit
		e, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return sqlUnaryExpr{op: op, expr: e}, nil
	}
	return p.parsePrimary()
}

func (p *sqlParser) parsePrimary() (sqlExpr, error) {
	t := p.peek()
	var expr sqlExpr
	switch t.kind {
	case sqlTokLParen:
		p.next()
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if p.next().kind != sqlTokRParen {
			return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "expected ')' in SQL expression"}
		}
		expr = e
	case sqlTokString:
		p.next()
		expr = sqlLitExpr{val: t.lit}
	case sqlTokNumber:
		p.next()
		if strings.ContainsAny(t.lit, ".eE") {
			f, err := strconv.ParseFloat(t.lit, 64)
			if err != nil || math.IsInf(f, 0) || math.IsNaN(f) {
				return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "invalid number"}
			}
			expr = sqlLitExpr{val: f}
		} else {
			iv, err := strconv.ParseInt(t.lit, 10, 64)
			if err != nil {
				if errors.Is(err, strconv.ErrRange) {
					f, ferr := strconv.ParseFloat(t.lit, 64)
					if ferr == nil && !math.IsInf(f, 0) && !math.IsNaN(f) {
						expr = sqlLitExpr{val: f}
						break
					}
				}
				return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "invalid integer"}
			}
			expr = sqlLitExpr{val: iv}
		}
	case sqlTokParam:
		p.next()
		expr = sqlParamExpr{name: t.lit}
	case sqlTokIdent:
		p.next()
		up := strings.ToUpper(t.lit)
		switch up {
		case "TRUE":
			expr = sqlLitExpr{val: true}
		case "FALSE":
			expr = sqlLitExpr{val: false}
		case "NULL":
			expr = sqlLitExpr{val: nil}
		default:
			if p.peek().kind == sqlTokLParen {
				p.next()
				var args []sqlExpr
				if p.peek().kind != sqlTokRParen {
					for {
						a, err := p.parseExpr()
						if err != nil {
							return nil, err
						}
						args = append(args, a)
						if p.peek().kind == sqlTokComma {
							p.next()
							continue
						}
						break
					}
				}
				if p.next().kind != sqlTokRParen {
					return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "expected ')' after function call"}
				}
				expr = sqlCallExpr{name: up, args: args}
			} else {
				expr = sqlIdentExpr{name: t.lit}
			}
		}
	default:
		return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: fmt.Sprintf("unexpected token %q in SQL expression", t.lit)}
	}

	for {
		if p.peek().kind == sqlTokDot {
			p.next()
			ft := p.next()
			if ft.kind != sqlTokIdent {
				return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "expected field name after '.'"}
			}
			if isCosmosReservedKeyword(ft.lit) {
				return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: fmt.Sprintf("reserved keyword %q after '.' must be bracket-quoted", ft.lit)}
			}
			expr = sqlMemberExpr{obj: expr, field: ft.lit}
		} else if p.peek().kind == sqlTokLBracket {
			p.next()
			idx, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			if p.next().kind != sqlTokRBracket {
				return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "expected ']'"}
			}
			expr = sqlIndexExpr{obj: expr, idx: idx}
		} else {
			break
		}
	}
	return expr, nil
}

func validateSQLAst(e sqlExpr) error {
	switch te := e.(type) {
	case sqlCallExpr:
		if _, ok := supportedSQLFuncs[te.name]; !ok {
			return &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "unsupported Cosmos SQL function: " + te.name}
		}
		for _, a := range te.args {
			if err := validateSQLAst(a); err != nil {
				return err
			}
		}
	case sqlBinExpr:
		if err := validateSQLAst(te.left); err != nil {
			return err
		}
		return validateSQLAst(te.right)
	case sqlUnaryExpr:
		return validateSQLAst(te.expr)
	case sqlMemberExpr:
		return validateSQLAst(te.obj)
	case sqlIndexExpr:
		if err := validateSQLAst(te.obj); err != nil {
			return err
		}
		return validateSQLAst(te.idx)
	case sqlInExpr:
		if err := validateSQLAst(te.left); err != nil {
			return err
		}
		for _, el := range te.list {
			if err := validateSQLAst(el); err != nil {
				return err
			}
		}
	case sqlBetweenExpr:
		if err := validateSQLAst(te.expr); err != nil {
			return err
		}
		if err := validateSQLAst(te.low); err != nil {
			return err
		}
		return validateSQLAst(te.high)
	}
	return nil
}

func evalSQLPredicate(exprStr string, env map[string]any, params map[string]any) (bool, error) {
	toks, err := tokenizeCosmosSQL(exprStr)
	if err != nil {
		return false, err
	}
	p := &sqlParser{toks: toks}
	ast, err := p.parseExpr()
	if err != nil {
		return false, err
	}
	if p.peek().kind != sqlTokEOF {
		return false, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: fmt.Sprintf("unexpected token %q in SQL WHERE", p.peek().lit)}
	}
	if err := validateSQLAst(ast); err != nil {
		return false, err
	}
	return isSQLTruthy(evalSQLNode(ast, env, params)), nil
}

type sqlProjItem struct {
	expr  sqlExpr
	alias string
}

type sqlJoinClause struct {
	alias string
	path  sqlExpr
}

type sqlOrderBy struct {
	expr sqlExpr
	desc bool
}

func ExecuteCosmosSQL(query string, docs []map[string]any, params map[string]any) ([]any, error) {
	toks, err := tokenizeCosmosSQL(query)
	if err != nil {
		return nil, err
	}
	p := &sqlParser{toks: toks}
	if !p.matchKw("SELECT") {
		return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "unsupported sql query (expected SELECT)"}
	}
	var topN *int
	if p.matchKw("TOP") {
		v, err := parseSQLNonNegativeInt(p.next(), "TOP")
		if err != nil {
			return nil, err
		}
		topN = &v
	}

	isValue := false
	selectStar := false
	var valueExpr sqlExpr
	var projections []sqlProjItem

	if p.matchKw("VALUE") {
		isValue = true
		valueExpr, err = p.parseExpr()
		if err != nil {
			return nil, err
		}
		if err := validateSQLAst(valueExpr); err != nil {
			return nil, err
		}
	} else if p.peek().kind == sqlTokStar {
		p.next()
		selectStar = true
	} else {
		for {
			pe, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			if err := validateSQLAst(pe); err != nil {
				return nil, err
			}
			alias := ""
			if p.matchKw("AS") {
				ak := p.next()
				if ak.kind != sqlTokIdent {
					return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "expected alias after AS"}
				}
				alias = ak.lit
			} else if p.peek().kind == sqlTokIdent && !p.peekKw("FROM") && !p.peekKw("WHERE") && !p.peekKw("ORDER") && !p.peekKw("GROUP") && !p.peekKw("OFFSET") && !p.peekKw("JOIN") {
				alias = p.next().lit
			}
			projections = append(projections, sqlProjItem{expr: pe, alias: alias})
			if p.peek().kind == sqlTokComma {
				p.next()
				continue
			}
			break
		}
	}

	rootAlias := "c"
	if p.matchKw("FROM") {
		rt := p.next()
		if rt.kind != sqlTokIdent {
			return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "expected root alias after FROM"}
		}
		rootAlias = rt.lit
		if p.peek().kind == sqlTokIdent && !p.peekKw("JOIN") && !p.peekKw("WHERE") && !p.peekKw("ORDER") && !p.peekKw("GROUP") && !p.peekKw("OFFSET") {
			rootAlias = p.next().lit
		}
	}

	var joins []sqlJoinClause
	for p.matchKw("JOIN") {
		jt := p.next()
		if jt.kind != sqlTokIdent || !p.matchKw("IN") {
			return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "expected JOIN <alias> IN <path>"}
		}
		jp, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if err := validateSQLAst(jp); err != nil {
			return nil, err
		}
		joins = append(joins, sqlJoinClause{alias: jt.lit, path: jp})
	}

	var whereAst sqlExpr
	if p.matchKw("WHERE") {
		whereAst, err = p.parseExpr()
		if err != nil {
			return nil, err
		}
		if err := validateSQLAst(whereAst); err != nil {
			return nil, err
		}
	}

	var orderBy []sqlOrderBy
	if p.matchKw("ORDER") {
		if !p.matchKw("BY") {
			return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "expected BY after ORDER"}
		}
		for {
			oe, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			if err := validateSQLAst(oe); err != nil {
				return nil, err
			}
			desc := false
			if p.matchKw("DESC") {
				desc = true
			} else {
				_ = p.matchKw("ASC")
			}
			orderBy = append(orderBy, sqlOrderBy{expr: oe, desc: desc})
			if p.peek().kind == sqlTokComma {
				p.next()
				continue
			}
			break
		}
	}

	var offsetN, limitN *int
	if p.matchKw("OFFSET") {
		ov, err := parseSQLNonNegativeInt(p.next(), "OFFSET")
		if err != nil {
			return nil, err
		}
		offsetN = &ov
		if p.matchKw("LIMIT") {
			lv, err := parseSQLNonNegativeInt(p.next(), "LIMIT")
			if err != nil {
				return nil, err
			}
			limitN = &lv
		}
	}

	if p.peek().kind != sqlTokEOF {
		return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: fmt.Sprintf("unexpected token %q in SQL query", p.peek().lit)}
	}

	var envs []map[string]any
	for _, d := range docs {
		rowEnvs := []map[string]any{{rootAlias: d}}
		for _, jc := range joins {
			var nextEnvs []map[string]any
			for _, cur := range rowEnvs {
				arrVal := evalSQLNode(jc.path, cur, params)
				if arr, ok := arrVal.([]any); ok {
					for _, el := range arr {
						nb := make(map[string]any, len(cur)+1)
						for k, v := range cur {
							nb[k] = v
						}
						nb[jc.alias] = el
						nextEnvs = append(nextEnvs, nb)
					}
				}
			}
			rowEnvs = nextEnvs
		}
		envs = append(envs, rowEnvs...)
	}

	var filtered []map[string]any
	for _, env := range envs {
		if whereAst == nil || isSQLTruthy(evalSQLNode(whereAst, env, params)) {
			filtered = append(filtered, env)
		}
	}

	if len(orderBy) > 0 {
		sort.SliceStable(filtered, func(i, j int) bool {
			for _, ob := range orderBy {
				cmp := compareSQLVals(evalSQLNode(ob.expr, filtered[i], params), evalSQLNode(ob.expr, filtered[j], params))
				if cmp != 0 {
					if ob.desc {
						return cmp > 0
					}
					return cmp < 0
				}
			}
			return false
		})
	}

	var out []any
	for _, env := range filtered {
		if isValue && valueExpr != nil {
			v := evalSQLNode(valueExpr, env, params)
			if !isSQLUndefined(v) {
				out = append(out, cloneValue(v))
			}
		} else if selectStar {
			out = append(out, cloneValue(env[rootAlias]))
		} else {
			row := make(map[string]any, len(projections))
			for idx, proj := range projections {
				v := evalSQLNode(proj.expr, env, params)
				if !isSQLUndefined(v) {
					row[sqlProjectionName(proj, idx)] = cloneValue(v)
				}
			}
			out = append(out, row)
		}
	}

	if topN != nil && *topN < len(out) {
		out = out[:*topN]
	}
	if offsetN != nil {
		if *offsetN >= len(out) {
			return []any{}, nil
		}
		out = out[*offsetN:]
	}
	if limitN != nil && *limitN < len(out) {
		out = out[:*limitN]
	}
	return out, nil
}

func isASCIIDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func parseSQLNonNegativeInt(t sqlToken, clause string) (int, error) {
	if t.kind != sqlTokNumber {
		return 0, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "expected non-negative integer after " + clause}
	}
	if isASCIIDigits(t.lit) {
		v, err := strconv.ParseInt(t.lit, 10, 32)
		if err != nil || v < 0 {
			return 0, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "integer out of range after " + clause}
		}
		return int(v), nil
	}
	fv, err := strconv.ParseFloat(t.lit, 64)
	if err != nil || math.IsNaN(fv) || math.IsInf(fv, 0) || fv < 0 || fv > math.MaxInt32 || math.Trunc(fv) != fv {
		return 0, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "expected non-negative integer after " + clause}
	}
	return int(fv), nil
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

func sqlProjectionName(proj sqlProjItem, idx int) string {
	if proj.alias != "" {
		return proj.alias
	}
	switch e := proj.expr.(type) {
	case sqlMemberExpr:
		return e.field
	case sqlIdentExpr:
		return e.name
	default:
		return fmt.Sprintf("$%d", idx+1)
	}
}

func evalSQLNode(expr sqlExpr, env map[string]any, params map[string]any) any {
	switch e := expr.(type) {
	case sqlLitExpr:
		return e.val
	case sqlParamExpr:
		if params != nil {
			if v, ok := params[e.name]; ok {
				return v
			}
		}
		return sqlUndefined
	case sqlIdentExpr:
		if v, ok := env[e.name]; ok {
			return v
		}
		return sqlUndefined
	case sqlMemberExpr:
		obj := evalSQLNode(e.obj, env, params)
		m, ok := obj.(map[string]any)
		if !ok {
			return sqlUndefined
		}
		v, exists := m[e.field]
		if !exists {
			return sqlUndefined
		}
		return v
	case sqlIndexExpr:
		obj := evalSQLNode(e.obj, env, params)
		idx := evalSQLNode(e.idx, env, params)
		if arr, ok := obj.([]any); ok {
			if n, ok2 := toInt64(idx); ok2 && n >= 0 && int(n) < len(arr) {
				return arr[n]
			}
		}
		if m, ok := obj.(map[string]any); ok {
			if k, ok2 := idx.(string); ok2 {
				if v, exists := m[k]; exists {
					return v
				}
			}
		}
		return sqlUndefined
	case sqlUnaryExpr:
		v := evalSQLNode(e.expr, env, params)
		if e.op == "NOT" {
			if isSQLUndefined(v) {
				return sqlUndefined
			}
			return !isSQLTruthy(v)
		}
		if e.op == "-" {
			if n, ok := toFloat64(v); ok {
				return -n
			}
			return sqlUndefined
		}
		return v
	case sqlBinExpr:
		switch e.op {
		case "AND":
			return isSQLTruthy(evalSQLNode(e.left, env, params)) && isSQLTruthy(evalSQLNode(e.right, env, params))
		case "OR":
			return isSQLTruthy(evalSQLNode(e.left, env, params)) || isSQLTruthy(evalSQLNode(e.right, env, params))
		case "??":
			lv := evalSQLNode(e.left, env, params)
			if !isSQLUndefined(lv) {
				return lv
			}
			return evalSQLNode(e.right, env, params)
		}
		lv := evalSQLNode(e.left, env, params)
		rv := evalSQLNode(e.right, env, params)
		if isSQLUndefined(lv) || isSQLUndefined(rv) {
			return sqlUndefined
		}
		switch e.op {
		case "=":
			return sqlValsEqual(lv, rv)
		case "!=":
			return !sqlValsEqual(lv, rv)
		case "<":
			return compareSQLVals(lv, rv) < 0
		case "<=":
			return compareSQLVals(lv, rv) <= 0
		case ">":
			return compareSQLVals(lv, rv) > 0
		case ">=":
			return compareSQLVals(lv, rv) >= 0
		case "||":
			return fmt.Sprint(lv) + fmt.Sprint(rv)
		case "LIKE":
			ls, ok1 := lv.(string)
			rs, ok2 := rv.(string)
			if !ok1 || !ok2 {
				return false
			}
			return matchCosmosLike(ls, rs)
		case "+", "-", "*", "/", "%":
			ln, ok1 := toFloat64(lv)
			rn, ok2 := toFloat64(rv)
			if !ok1 || !ok2 {
				return sqlUndefined
			}
			switch e.op {
			case "+":
				return ln + rn
			case "-":
				return ln - rn
			case "*":
				return ln * rn
			case "/":
				if rn == 0 {
					return sqlUndefined
				}
				return ln / rn
			case "%":
				if rn == 0 {
					return sqlUndefined
				}
				return math.Mod(ln, rn)
			}
		}
	case sqlInExpr:
		lv := evalSQLNode(e.left, env, params)
		if isSQLUndefined(lv) {
			return false
		}
		matched := false
		for _, el := range e.list {
			if sqlValsEqual(lv, evalSQLNode(el, env, params)) {
				matched = true
				break
			}
		}
		if e.not {
			return !matched
		}
		return matched
	case sqlBetweenExpr:
		ev := evalSQLNode(e.expr, env, params)
		lo := evalSQLNode(e.low, env, params)
		hi := evalSQLNode(e.high, env, params)
		if isSQLUndefined(ev) || isSQLUndefined(lo) || isSQLUndefined(hi) {
			return false
		}
		inR := compareSQLVals(ev, lo) >= 0 && compareSQLVals(ev, hi) <= 0
		if e.not {
			return !inR
		}
		return inR
	case sqlCallExpr:
		arg := func(i int) any {
			if i >= len(e.args) {
				return sqlUndefined
			}
			return evalSQLNode(e.args[i], env, params)
		}
		switch e.name {
		case "IS_DEFINED":
			return len(e.args) >= 1 && !isSQLUndefined(arg(0))
		case "IS_NULL":
			v := arg(0)
			return !isSQLUndefined(v) && v == nil
		case "IS_BOOL":
			_, ok := arg(0).(bool)
			return ok
		case "IS_NUMBER":
			_, ok := toFloat64(arg(0))
			return ok
		case "IS_STRING":
			_, ok := arg(0).(string)
			return ok
		case "IS_ARRAY":
			_, ok := arg(0).([]any)
			return ok
		case "IS_OBJECT":
			_, ok := arg(0).(map[string]any)
			return ok
		case "ARRAY_CONTAINS":
			arr, ok := arg(0).([]any)
			if !ok {
				return false
			}
			tgt := arg(1)
			if isSQLUndefined(tgt) {
				return false
			}
			partial := len(e.args) >= 3 && isSQLTruthy(arg(2))
			for _, elem := range arr {
				if partial {
					if cm, ok1 := elem.(map[string]any); ok1 {
						if tm, ok2 := tgt.(map[string]any); ok2 {
							match := true
							for k, pv := range tm {
								if cv, ex := cm[k]; !ex || !sqlValsEqual(cv, pv) {
									match = false
									break
								}
							}
							if match {
								return true
							}
							continue
						}
					}
				}
				if sqlValsEqual(elem, tgt) {
					return true
				}
			}
			return false
		case "ARRAY_LENGTH":
			if arr, ok := arg(0).([]any); ok {
				return int64(len(arr))
			}
			return sqlUndefined
		case "LENGTH":
			if s, ok := arg(0).(string); ok {
				return int64(len([]rune(s)))
			}
			return sqlUndefined
		case "STARTSWITH", "ENDSWITH", "CONTAINS", "STRINGEQUALS":
			s1, ok1 := arg(0).(string)
			s2, ok2 := arg(1).(string)
			if !ok1 || !ok2 {
				return false
			}
			ic := len(e.args) >= 3 && isSQLTruthy(arg(2))
			if ic {
				s1 = strings.ToLower(s1)
				s2 = strings.ToLower(s2)
			}
			switch e.name {
			case "STARTSWITH":
				return strings.HasPrefix(s1, s2)
			case "ENDSWITH":
				return strings.HasSuffix(s1, s2)
			case "CONTAINS":
				return strings.Contains(s1, s2)
			default:
				return s1 == s2
			}
		case "LOWER":
			if s, ok := arg(0).(string); ok {
				return strings.ToLower(s)
			}
			return sqlUndefined
		case "UPPER":
			if s, ok := arg(0).(string); ok {
				return strings.ToUpper(s)
			}
			return sqlUndefined
		case "TRIM":
			if s, ok := arg(0).(string); ok {
				return strings.TrimSpace(s)
			}
			return sqlUndefined
		}
	}
	return sqlUndefined
}

func matchCosmosLike(s, pattern string) bool {
	var rb strings.Builder
	rb.WriteByte('^')
	for i := 0; i < len(pattern); i++ {
		switch pattern[i] {
		case '%':
			rb.WriteString(".*")
		case '_':
			rb.WriteByte('.')
		default:
			rb.WriteString(regexp.QuoteMeta(pattern[i : i+1]))
		}
	}
	rb.WriteByte('$')
	re, err := regexp.Compile(rb.String())
	if err != nil {
		return false
	}
	return re.MatchString(s)
}

func isSQLTruthy(v any) bool {
	if isSQLUndefined(v) || v == nil {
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

func asExactInt64(v any) (int64, bool) {
	switch tv := v.(type) {
	case int:
		return int64(tv), true
	case int32:
		return int64(tv), true
	case int64:
		return tv, true
	default:
		return 0, false
	}
}

func sqlValsEqual(a, b any) bool {
	if isSQLUndefined(a) || isSQLUndefined(b) {
		return false
	}
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if ia, ok1 := asExactInt64(a); ok1 {
		if ib, ok2 := asExactInt64(b); ok2 {
			return ia == ib
		}
	}
	if na, ok1 := toFloat64(a); ok1 {
		if nb, ok2 := toFloat64(b); ok2 {
			return na == nb
		}
		return false
	}
	ab, _ := json.Marshal(a)
	bb, _ := json.Marshal(b)
	return string(ab) == string(bb)
}

func compareSQLVals(a, b any) int {
	if isSQLUndefined(a) || isSQLUndefined(b) {
		if isSQLUndefined(a) && isSQLUndefined(b) {
			return 0
		}
		if isSQLUndefined(a) {
			return -1
		}
		return 1
	}
	if a == nil || b == nil {
		if a == nil && b == nil {
			return 0
		}
		if a == nil {
			return -1
		}
		return 1
	}
	if ia, ok1 := asExactInt64(a); ok1 {
		if ib, ok2 := asExactInt64(b); ok2 {
			if ia < ib {
				return -1
			}
			if ia > ib {
				return 1
			}
			return 0
		}
	}
	if af, ok1 := toFloat64(a); ok1 {
		if bf, ok2 := toFloat64(b); ok2 {
			if af < bf {
				return -1
			}
			if af > bf {
				return 1
			}
			return 0
		}
	}
	if as, ok1 := a.(string); ok1 {
		if bs, ok2 := b.(string); ok2 {
			return strings.Compare(as, bs)
		}
	}
	ab, _ := json.Marshal(a)
	bb, _ := json.Marshal(b)
	return strings.Compare(string(ab), string(bb))
}
