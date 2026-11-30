package ddb

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"unicode"
)

type pqlTokKind int

const (
	pqlEOF pqlTokKind = iota
	pqlIdent
	pqlDoubleQuoted
	pqlSingleQuoted
	pqlNumber
	pqlParam // ?
	pqlComma
	pqlDot
	pqlColon
	pqlStar
	pqlLBrace
	pqlRBrace
	pqlLBracket
	pqlRBracket
	pqlLParen
	pqlRParen
	pqlEq
	pqlNe // <> or !=
	pqlLt
	pqlLe
	pqlGt
	pqlGe
	pqlPlus
	pqlMinus
)

type pqlTok struct {
	kind pqlTokKind
	val  string
	pos  int
}

func tokenizePartiQL(input string) ([]pqlTok, error) {
	var toks []pqlTok
	i := 0
	n := len(input)
	for i < n {
		c := input[i]
		if unicode.IsSpace(rune(c)) {
			i++
			continue
		}
		start := i
		switch c {
		case '?':
			toks = append(toks, pqlTok{pqlParam, "?", start})
			i++
		case ',':
			toks = append(toks, pqlTok{pqlComma, ",", start})
			i++
		case '.':
			toks = append(toks, pqlTok{pqlDot, ".", start})
			i++
		case ':':
			toks = append(toks, pqlTok{pqlColon, ":", start})
			i++
		case '*':
			toks = append(toks, pqlTok{pqlStar, "*", start})
			i++
		case '{':
			toks = append(toks, pqlTok{pqlLBrace, "{", start})
			i++
		case '}':
			toks = append(toks, pqlTok{pqlRBrace, "}", start})
			i++
		case '[':
			toks = append(toks, pqlTok{pqlLBracket, "[", start})
			i++
		case ']':
			toks = append(toks, pqlTok{pqlRBracket, "]", start})
			i++
		case '(':
			toks = append(toks, pqlTok{pqlLParen, "(", start})
			i++
		case ')':
			toks = append(toks, pqlTok{pqlRParen, ")", start})
			i++
		case '=':
			toks = append(toks, pqlTok{pqlEq, "=", start})
			i++
		case '+':
			toks = append(toks, pqlTok{pqlPlus, "+", start})
			i++
		case '!':
			if i+1 < n && input[i+1] == '=' {
				toks = append(toks, pqlTok{pqlNe, "!=", start})
				i += 2
			} else {
				return nil, validationErr(fmt.Sprintf("Unexpected '!' at position %d", start))
			}
		case '<':
			if i+1 < n && input[i+1] == '>' {
				toks = append(toks, pqlTok{pqlNe, "<>", start})
				i += 2
			} else if i+1 < n && input[i+1] == '=' {
				toks = append(toks, pqlTok{pqlLe, "<=", start})
				i += 2
			} else {
				toks = append(toks, pqlTok{pqlLt, "<", start})
				i++
			}
		case '>':
			if i+1 < n && input[i+1] == '=' {
				toks = append(toks, pqlTok{pqlGe, ">=", start})
				i += 2
			} else {
				toks = append(toks, pqlTok{pqlGt, ">", start})
				i++
			}
		case '"':
			i++
			var sb strings.Builder
			closed := false
			for i < n {
				if input[i] == '"' {
					if i+1 < n && input[i+1] == '"' {
						sb.WriteByte('"')
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				sb.WriteByte(input[i])
				i++
			}
			if !closed {
				return nil, validationErr("Unterminated double-quoted identifier in PartiQL")
			}
			toks = append(toks, pqlTok{pqlDoubleQuoted, sb.String(), start})
		case '\'':
			i++
			var sb strings.Builder
			closed := false
			for i < n {
				if input[i] == '\'' {
					if i+1 < n && input[i+1] == '\'' {
						sb.WriteByte('\'')
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				sb.WriteByte(input[i])
				i++
			}
			if !closed {
				return nil, validationErr("Unterminated string literal in PartiQL")
			}
			toks = append(toks, pqlTok{pqlSingleQuoted, sb.String(), start})
		default:
			unaryMinusAllowed := len(toks) == 0
			if !unaryMinusAllowed {
				prev := toks[len(toks)-1]
				switch prev.kind {
				case pqlNumber, pqlParam, pqlDoubleQuoted, pqlSingleQuoted, pqlRParen, pqlRBracket, pqlRBrace:
					unaryMinusAllowed = false
				case pqlIdent:
					unaryMinusAllowed = isPartiQLUnaryPrefixKW(prev.val)
				default:
					unaryMinusAllowed = true
				}
			}
			if (c >= '0' && c <= '9') || (c == '-' && unaryMinusAllowed && i+1 < n && input[i+1] >= '0' && input[i+1] <= '9') {
				if c == '-' {
					i++
				}
				for i < n && input[i] >= '0' && input[i] <= '9' {
					i++
				}
				if i < n && input[i] == '.' {
					i++
					for i < n && input[i] >= '0' && input[i] <= '9' {
						i++
					}
				}
				if i < n && (input[i] == 'e' || input[i] == 'E') {
					save := i
					i++
					if i < n && (input[i] == '+' || input[i] == '-') {
						i++
					}
					expStart := i
					for i < n && input[i] >= '0' && input[i] <= '9' {
						i++
					}
					if i == expStart {
						i = save
					}
				}
				toks = append(toks, pqlTok{pqlNumber, input[start:i], start})
			} else if c == '-' {
				toks = append(toks, pqlTok{pqlMinus, "-", start})
				i++
			} else if isIdentStart(c) {
				for i < n && isIdentCont(input[i]) {
					i++
				}
				toks = append(toks, pqlTok{pqlIdent, input[start:i], start})
			} else {
				return nil, validationErr(fmt.Sprintf("Unexpected character %q in PartiQL at position %d", c, start))
			}
		}
	}
	toks = append(toks, pqlTok{pqlEOF, "", n})
	return toks, nil
}

type pqlKind int

const (
	pqlSelect pqlKind = iota
	pqlInsert
	pqlUpdate
	pqlDelete
)

type pqlSelectTarget struct {
	path  DocPath
	alias string
}

type pqlOrderClause struct {
	path DocPath
	desc bool
}

type pqlSetAssign struct {
	path DocPath
	rhs  SetRHS
}

func isPartiQLUnaryPrefixKW(s string) bool {
	switch strings.ToUpper(s) {
	case "AND", "OR", "NOT", "BETWEEN", "IN", "SET", "VALUE", "VALUES", "WHERE", "FROM", "SELECT", "RETURNING", "ORDER", "BY":
		return true
	default:
		return false
	}
}

type parsedPartiQL struct {
	kind       pqlKind
	table      string
	index      string
	selectAll  bool
	selectCols []pqlSelectTarget
	insertItem Item
	sets       []pqlSetAssign
	removes    []DocPath
	where      pqlCond
	orderBy    []pqlOrderClause
	usesExists bool
}

// triVal implements PartiQL 3-valued logic (FALSE < UNKNOWN < TRUE).
type triVal int

const (
	triFalse triVal = iota
	triUnknown
	triTrue
)

type pqlCond interface {
	EvalTri(item Item) (triVal, error)
}

type pqlOperand interface {
	EvalOp(item Item) (AttributeValue, bool, error)
}

type pqlOpPath struct{ path DocPath }
type pqlOpVal struct{ val AttributeValue }
type pqlOpSize struct{ path DocPath }

func (o *pqlOpPath) EvalOp(item Item) (AttributeValue, bool, error) {
	v, ok := getPath(item, o.path)
	return v, ok, nil
}

func (o *pqlOpVal) EvalOp(_ Item) (AttributeValue, bool, error) {
	return o.val, true, nil
}

func (o *pqlOpSize) EvalOp(item Item) (AttributeValue, bool, error) {
	return (&opSize{path: o.path}).EvalOp(item)
}

type pqlOr struct{ left, right pqlCond }
type pqlAnd struct{ left, right pqlCond }
type pqlNot struct{ inner pqlCond }

func (c *pqlOr) EvalTri(item Item) (triVal, error) {
	l, err := c.left.EvalTri(item)
	if err != nil {
		return triFalse, err
	}
	if l == triTrue {
		return triTrue, nil
	}
	r, err := c.right.EvalTri(item)
	if err != nil {
		return triFalse, err
	}
	if r == triTrue {
		return triTrue, nil
	}
	if l == triUnknown || r == triUnknown {
		return triUnknown, nil
	}
	return triFalse, nil
}

func (c *pqlAnd) EvalTri(item Item) (triVal, error) {
	l, err := c.left.EvalTri(item)
	if err != nil {
		return triFalse, err
	}
	if l == triFalse {
		return triFalse, nil
	}
	r, err := c.right.EvalTri(item)
	if err != nil {
		return triFalse, err
	}
	if r == triFalse {
		return triFalse, nil
	}
	if l == triUnknown || r == triUnknown {
		return triUnknown, nil
	}
	return triTrue, nil
}

func (c *pqlNot) EvalTri(item Item) (triVal, error) {
	v, err := c.inner.EvalTri(item)
	if err != nil {
		return triFalse, err
	}
	switch v {
	case triTrue:
		return triFalse, nil
	case triFalse:
		return triTrue, nil
	default:
		return triUnknown, nil
	}
}

type pqlCmp struct {
	op          string
	left, right pqlOperand
}

func evalTriCmp(op string, left, right pqlOperand, item Item) (triVal, error) {
	lv, lok, err := left.EvalOp(item)
	if err != nil {
		return triFalse, err
	}
	rv, rok, err := right.EvalOp(item)
	if err != nil {
		return triFalse, err
	}
	switch op {
	case "=":
		if !lok || !rok {
			return triUnknown, nil
		}
		if AttributeValuesEqual(lv, rv) {
			return triTrue, nil
		}
		return triFalse, nil
	case "<>":
		if !lok && !rok {
			return triFalse, nil
		}
		if !lok || !rok {
			return triTrue, nil
		}
		if !AttributeValuesEqual(lv, rv) {
			return triTrue, nil
		}
		return triFalse, nil
	}
	if !lok || !rok || lv.NULL != nil || rv.NULL != nil {
		return triUnknown, nil
	}
	cmp, ok := compareScalarAV(lv, rv)
	if !ok {
		return triUnknown, nil
	}
	var matched bool
	switch op {
	case "<":
		matched = cmp < 0
	case "<=":
		matched = cmp <= 0
	case ">":
		matched = cmp > 0
	case ">=":
		matched = cmp >= 0
	}
	if matched {
		return triTrue, nil
	}
	return triFalse, nil
}

func (c *pqlCmp) EvalTri(item Item) (triVal, error) {
	return evalTriCmp(c.op, c.left, c.right, item)
}

type pqlBetween struct {
	val, lo, hi pqlOperand
	negated     bool
}

func (c *pqlBetween) EvalTri(item Item) (triVal, error) {
	geLo, err := evalTriCmp(">=", c.val, c.lo, item)
	if err != nil {
		return triFalse, err
	}
	var res triVal
	if geLo == triFalse {
		res = triFalse
	} else {
		leHi, err := evalTriCmp("<=", c.val, c.hi, item)
		if err != nil {
			return triFalse, err
		}
		if leHi == triFalse {
			res = triFalse
		} else if geLo == triUnknown || leHi == triUnknown {
			res = triUnknown
		} else {
			res = triTrue
		}
	}
	if c.negated {
		switch res {
		case triTrue:
			return triFalse, nil
		case triFalse:
			return triTrue, nil
		default:
			return triUnknown, nil
		}
	}
	return res, nil
}

type pqlIn struct {
	val     pqlOperand
	list    []pqlOperand
	negated bool
}

func (c *pqlIn) EvalTri(item Item) (triVal, error) {
	v, vok, err := c.val.EvalOp(item)
	if err != nil {
		return triFalse, err
	}
	if len(c.list) == 0 {
		if c.negated {
			return triTrue, nil
		}
		return triFalse, nil
	}
	if !vok || v.NULL != nil {
		return triUnknown, nil
	}
	hasUnknown := false
	res := triFalse
	for _, elem := range c.list {
		ev, eok, err := elem.EvalOp(item)
		if err != nil {
			return triFalse, err
		}
		if !eok || ev.NULL != nil {
			hasUnknown = true
			continue
		}
		if AttributeValuesEqual(v, ev) {
			res = triTrue
			break
		}
	}
	if res != triTrue && hasUnknown {
		res = triUnknown
	}
	if c.negated {
		switch res {
		case triTrue:
			return triFalse, nil
		case triFalse:
			return triTrue, nil
		default:
			return triUnknown, nil
		}
	}
	return res, nil
}

type pqlIsNull struct {
	path    DocPath
	negated bool
}

func (c *pqlIsNull) EvalTri(item Item) (triVal, error) {
	av, ok := getPath(item, c.path)
	isNull := ok && av.NULL != nil && *av.NULL
	if c.negated {
		isNull = !isNull
	}
	if isNull {
		return triTrue, nil
	}
	return triFalse, nil
}

type pqlIsMissing struct {
	path    DocPath
	negated bool
}

func (c *pqlIsMissing) EvalTri(item Item) (triVal, error) {
	_, ok := getPath(item, c.path)
	isMissing := !ok
	if c.negated {
		isMissing = !isMissing
	}
	if isMissing {
		return triTrue, nil
	}
	return triFalse, nil
}

type pqlWrappedCond struct {
	inner CondNode
}

func (c *pqlWrappedCond) EvalTri(item Item) (triVal, error) {
	ok, err := c.inner.Eval(item)
	if err != nil {
		return triFalse, err
	}
	if ok {
		return triTrue, nil
	}
	return triFalse, nil
}

func evalPartiQLWhere(cond pqlCond, item Item) (bool, error) {
	if cond == nil {
		return true, nil
	}
	tv, err := cond.EvalTri(item)
	if err != nil {
		return false, err
	}
	return tv == triTrue, nil
}

type pqlParser struct {
	toks       []pqlTok
	pos        int
	params     []AttributeValue
	paramIdx   int
	usesExists bool
}

func (p *pqlParser) peek() pqlTok {
	if p.pos >= len(p.toks) {
		return pqlTok{kind: pqlEOF}
	}
	return p.toks[p.pos]
}

func (p *pqlParser) peekAt(offset int) pqlTok {
	idx := p.pos + offset
	if idx < 0 || idx >= len(p.toks) {
		return pqlTok{kind: pqlEOF}
	}
	return p.toks[idx]
}

func (p *pqlParser) next() pqlTok {
	t := p.peek()
	if p.pos < len(p.toks) {
		p.pos++
	}
	return t
}

func (p *pqlParser) isKW(kw string) bool {
	t := p.peek()
	return t.kind == pqlIdent && strings.EqualFold(t.val, kw)
}

func (p *pqlParser) consumeKW(kw string) bool {
	if p.isKW(kw) {
		p.pos++
		return true
	}
	return false
}

func (p *pqlParser) nextParam() (AttributeValue, error) {
	if p.paramIdx >= len(p.params) {
		return AttributeValue{}, validationErr("PartiQL statement has more '?' placeholders than Parameters")
	}
	v, err := ValidateAndNormalize(p.params[p.paramIdx])
	if err != nil {
		return AttributeValue{}, err
	}
	p.paramIdx++
	return v, nil
}

var partiqlReservedKeywords = map[string]struct{}{
	"ALL": {}, "AND": {}, "ANY": {}, "AS": {}, "ASC": {}, "AVG": {},
	"BETWEEN": {}, "BIGINT": {}, "BIT": {}, "BOOL": {}, "BOOLEAN": {}, "BY": {},
	"CAST": {}, "CHAR": {}, "COALESCE": {}, "COUNT": {}, "CROSS": {},
	"DATE": {}, "DEC": {}, "DECIMAL": {}, "DEFAULT": {}, "DELETE": {}, "DESC": {}, "DISTINCT": {}, "DOUBLE": {},
	"ELSE": {}, "END": {}, "EXCEPT": {}, "EXISTS": {}, "EXTRACT": {},
	"FALSE": {}, "FLOAT": {}, "FOR": {}, "FROM": {}, "FULL": {},
	"GROUP": {}, "HAVING": {}, "IN": {}, "INNER": {}, "INSERT": {}, "INT": {}, "INTEGER": {},
	"INTERSECT": {}, "INTERVAL": {}, "INTO": {}, "IS": {}, "JOIN": {},
	"LEFT": {}, "LIKE": {}, "LIMIT": {}, "MAX": {}, "MIN": {}, "MISSING": {},
	"NATURAL": {}, "NOT": {}, "NULL": {}, "NULLIF": {}, "NUMERIC": {},
	"OFFSET": {}, "ON": {}, "OR": {}, "ORDER": {}, "OUTER": {},
	"PRECISION": {}, "REAL": {}, "REMOVE": {}, "RIGHT": {},
	"SELECT": {}, "SET": {}, "SMALLINT": {}, "SOME": {}, "STRING": {}, "SUM": {},
	"TABLE": {}, "THEN": {}, "TIME": {}, "TIMESTAMP": {}, "TRUE": {}, "TUPLE": {},
	"UNION": {}, "UNKNOWN": {}, "UPDATE": {}, "USING": {},
	"VALUE": {}, "VALUES": {}, "VARCHAR": {}, "WHEN": {}, "WHERE": {}, "WITH": {},
}

func isPartiQLReservedKeyword(s string) bool {
	_, ok := partiqlReservedKeywords[strings.ToUpper(s)]
	return ok
}

func (p *pqlParser) parseIdentOrQuoted() (string, error) {
	t := p.next()
	switch t.kind {
	case pqlIdent, pqlDoubleQuoted:
		return t.val, nil
	default:
		return "", validationErr(fmt.Sprintf("Expected identifier at position %d, got %q", t.pos, t.val))
	}
}

func (p *pqlParser) parsePathIdent() (string, error) {
	t := p.next()
	switch t.kind {
	case pqlDoubleQuoted:
		return t.val, nil
	case pqlIdent:
		if isPartiQLReservedKeyword(t.val) {
			return "", validationErr(fmt.Sprintf("Statement wasn't well formed, reserved keyword %q must be double-quoted", t.val))
		}
		return t.val, nil
	default:
		return "", validationErr(fmt.Sprintf("Expected identifier at position %d, got %q", t.pos, t.val))
	}
}

func (p *pqlParser) parsePath() (DocPath, error) {
	first, err := p.parsePathIdent()
	if err != nil {
		return nil, err
	}
	segs := DocPath{{Attr: first}}
	for {
		switch p.peek().kind {
		case pqlDot:
			p.next()
			attr, err := p.parsePathIdent()
			if err != nil {
				return nil, err
			}
			segs = append(segs, PathSeg{Attr: attr})
		case pqlLBracket:
			p.next()
			idxTok := p.next()
			if idxTok.kind != pqlNumber {
				return nil, validationErr(fmt.Sprintf("Expected list index number at position %d", idxTok.pos))
			}
			idx, err := strconv.Atoi(idxTok.val)
			if err != nil || idx < 0 {
				return nil, validationErr(fmt.Sprintf("Invalid list index %q", idxTok.val))
			}
			if rp := p.next(); rp.kind != pqlRBracket {
				return nil, validationErr(fmt.Sprintf("Expected ']' at position %d", rp.pos))
			}
			segs = append(segs, PathSeg{IsIndex: true, Index: idx})
		default:
			return segs, nil
		}
	}
}

func (p *pqlParser) parseValue() (AttributeValue, error) {
	t := p.next()
	switch t.kind {
	case pqlParam:
		return p.nextParam()
	case pqlSingleQuoted:
		return StringAV(t.val), nil
	case pqlNumber:
		return ValidateAndNormalize(NumAV(t.val))
	case pqlIdent:
		switch strings.ToUpper(t.val) {
		case "TRUE":
			return BoolAV(true), nil
		case "FALSE":
			return BoolAV(false), nil
		case "NULL":
			return NullAV(), nil
		default:
			return AttributeValue{}, validationErr(fmt.Sprintf("Unexpected identifier %q as PartiQL value", t.val))
		}
	case pqlLBracket:
		var list []AttributeValue
		if p.peek().kind != pqlRBracket {
			for {
				v, err := p.parseValue()
				if err != nil {
					return AttributeValue{}, err
				}
				list = append(list, v)
				if p.peek().kind == pqlComma {
					p.next()
					continue
				}
				break
			}
		}
		if rp := p.next(); rp.kind != pqlRBracket {
			return AttributeValue{}, validationErr("Expected ']' closing PartiQL list")
		}
		return ListAV(list), nil
	case pqlLBrace:
		m := make(map[string]AttributeValue)
		if p.peek().kind != pqlRBrace {
			for {
				kt := p.next()
				var key string
				switch kt.kind {
				case pqlSingleQuoted, pqlDoubleQuoted, pqlIdent:
					key = kt.val
				default:
					return AttributeValue{}, validationErr("Expected map key in PartiQL struct")
				}
				if col := p.next(); col.kind != pqlColon {
					return AttributeValue{}, validationErr("Expected ':' in PartiQL struct")
				}
				val, err := p.parseValue()
				if err != nil {
					return AttributeValue{}, err
				}
				m[key] = val
				if p.peek().kind == pqlComma {
					p.next()
					continue
				}
				break
			}
		}
		if rb := p.next(); rb.kind != pqlRBrace {
			return AttributeValue{}, validationErr("Expected '}' closing PartiQL struct")
		}
		return MapAV(m), nil
	default:
		return AttributeValue{}, validationErr(fmt.Sprintf("Unexpected token %q in PartiQL value", t.val))
	}
}

func (p *pqlParser) parseSetRHS() (SetRHS, error) {
	left, err := p.parseSetOperand()
	if err != nil {
		return nil, err
	}
	for p.peek().kind == pqlPlus || p.peek().kind == pqlMinus {
		op := p.next().val
		right, err := p.parseSetOperand()
		if err != nil {
			return nil, err
		}
		left = &setArith{op: op, left: left, right: right}
	}
	return left, nil
}

func (p *pqlParser) parseSetOperand() (SetRHS, error) {
	t := p.peek()
	switch t.kind {
	case pqlParam, pqlSingleQuoted, pqlNumber, pqlLBracket, pqlLBrace:
		val, err := p.parseValue()
		if err != nil {
			return nil, err
		}
		return &setVal{val: val}, nil
	case pqlDoubleQuoted:
		path, err := p.parsePath()
		if err != nil {
			return nil, err
		}
		return &setPath{path: path}, nil
	case pqlIdent:
		upper := strings.ToUpper(t.val)
		if upper == "TRUE" || upper == "FALSE" || upper == "NULL" {
			val, err := p.parseValue()
			if err != nil {
				return nil, err
			}
			return &setVal{val: val}, nil
		}
		if p.pos+1 < len(p.toks) && p.toks[p.pos+1].kind == pqlLParen {
			fnName := upper
			p.next() // fnName
			p.next() // '('
			switch fnName {
			case "LIST_APPEND":
				a, err := p.parseSetRHS()
				if err != nil {
					return nil, err
				}
				if comma := p.next(); comma.kind != pqlComma {
					return nil, validationErr("Expected ',' in list_append")
				}
				b, err := p.parseSetRHS()
				if err != nil {
					return nil, err
				}
				if rp := p.next(); rp.kind != pqlRParen {
					return nil, validationErr("Expected ')' closing list_append")
				}
				return &setListAppend{first: a, second: b}, nil
			case "IF_NOT_EXISTS":
				path, err := p.parsePath()
				if err != nil {
					return nil, err
				}
				if comma := p.next(); comma.kind != pqlComma {
					return nil, validationErr("Expected ',' in if_not_exists")
				}
				def, err := p.parseSetRHS()
				if err != nil {
					return nil, err
				}
				if rp := p.next(); rp.kind != pqlRParen {
					return nil, validationErr("Expected ')' closing if_not_exists")
				}
				return &setIfNotExists{path: path, def: def}, nil
			default:
				return nil, validationErr(fmt.Sprintf("Unsupported PartiQL SET function %q", t.val))
			}
		}
		path, err := p.parsePath()
		if err != nil {
			return nil, err
		}
		return &setPath{path: path}, nil
	default:
		return nil, validationErr(fmt.Sprintf("Unexpected token %q in PartiQL SET expression", t.val))
	}
}

func parsePartiQLStatement(stmt string, params []AttributeValue) (*parsedPartiQL, error) {
	toks, err := tokenizePartiQL(stmt)
	if err != nil {
		return nil, err
	}
	p := &pqlParser{toks: toks, params: params}
	kwTok := p.next()
	if kwTok.kind != pqlIdent {
		return nil, validationErr("Expected SELECT, INSERT, UPDATE, or DELETE in PartiQL statement")
	}

	switch strings.ToUpper(kwTok.val) {
	case "SELECT":
		res := &parsedPartiQL{kind: pqlSelect}
		if p.peek().kind == pqlStar {
			p.next()
			res.selectAll = true
		} else {
			for {
				path, err := p.parsePath()
				if err != nil {
					return nil, err
				}
				var alias string
				if p.consumeKW("AS") {
					return nil, validationErr("Aliasing is not supported in DynamoDB PartiQL")
				}
				res.selectCols = append(res.selectCols, pqlSelectTarget{path: path, alias: alias})
				if p.peek().kind == pqlComma {
					p.next()
					continue
				}
				break
			}
		}
		if !p.consumeKW("FROM") {
			return nil, validationErr("Expected FROM in PartiQL SELECT")
		}
		tbl, err := p.parseIdentOrQuoted()
		if err != nil {
			return nil, err
		}
		res.table = tbl
		if p.peek().kind == pqlDot {
			p.next()
			idxName, err := p.parseIdentOrQuoted()
			if err != nil {
				return nil, err
			}
			res.index = idxName
		}
		if p.consumeKW("WHERE") {
			cond, err := p.parseWhereOr()
			if err != nil {
				return nil, err
			}
			res.where = cond
		}
		if p.consumeKW("ORDER") {
			if !p.consumeKW("BY") {
				return nil, validationErr("Expected BY after ORDER in PartiQL SELECT")
			}
			for {
				path, err := p.parsePath()
				if err != nil {
					return nil, err
				}
				desc := false
				if p.consumeKW("DESC") {
					desc = true
				} else {
					p.consumeKW("ASC")
				}
				res.orderBy = append(res.orderBy, pqlOrderClause{path: path, desc: desc})
				if p.peek().kind == pqlComma {
					p.next()
					continue
				}
				break
			}
		}
		if p.peek().kind != pqlEOF {
			return nil, validationErr("Unexpected trailing tokens in PartiQL SELECT")
		}
		if p.paramIdx != len(p.params) {
			return nil, validationErr("Number of parameters in request and statement don't match.")
		}
		res.usesExists = p.usesExists
		return res, nil

	case "INSERT":
		if !p.consumeKW("INTO") {
			return nil, validationErr("Expected INTO after INSERT")
		}
		tbl, err := p.parseIdentOrQuoted()
		if err != nil {
			return nil, err
		}
		if !p.consumeKW("VALUE") {
			return nil, validationErr("Expected VALUE in PartiQL INSERT")
		}
		val, err := p.parseValue()
		if err != nil {
			return nil, err
		}
		if !val.HasM() {
			return nil, validationErr("PartiQL INSERT VALUE must be a struct/map")
		}
		if p.peek().kind != pqlEOF {
			return nil, validationErr("Unexpected trailing tokens in PartiQL INSERT")
		}
		if p.paramIdx != len(p.params) {
			return nil, validationErr("Number of parameters in request and statement don't match.")
		}
		return &parsedPartiQL{kind: pqlInsert, table: tbl, insertItem: val.M}, nil

	case "UPDATE":
		tbl, err := p.parseIdentOrQuoted()
		if err != nil {
			return nil, err
		}
		res := &parsedPartiQL{kind: pqlUpdate, table: tbl}
		for p.isKW("SET") || p.isKW("REMOVE") {
			if p.consumeKW("SET") {
				for {
					path, err := p.parsePath()
					if err != nil {
						return nil, err
					}
					if eq := p.next(); eq.kind != pqlEq {
						return nil, validationErr("Expected '=' in PartiQL UPDATE SET")
					}
					rhs, err := p.parseSetRHS()
					if err != nil {
						return nil, err
					}
					res.sets = append(res.sets, pqlSetAssign{path: path, rhs: rhs})
					if p.peek().kind == pqlComma {
						p.next()
						continue
					}
					break
				}
			} else if p.consumeKW("REMOVE") {
				for {
					path, err := p.parsePath()
					if err != nil {
						return nil, err
					}
					res.removes = append(res.removes, path)
					if p.peek().kind == pqlComma {
						p.next()
						continue
					}
					break
				}
			}
		}
		if len(res.sets) == 0 && len(res.removes) == 0 {
			return nil, validationErr("PartiQL UPDATE requires SET or REMOVE clause")
		}
		if p.consumeKW("WHERE") {
			cond, err := p.parseWhereOr()
			if err != nil {
				return nil, err
			}
			res.where = cond
		}
		if p.peek().kind != pqlEOF {
			return nil, validationErr("Unexpected trailing tokens in PartiQL UPDATE")
		}
		if p.paramIdx != len(p.params) {
			return nil, validationErr("Number of parameters in request and statement don't match.")
		}
		res.usesExists = p.usesExists
		return res, nil

	case "DELETE":
		if !p.consumeKW("FROM") {
			return nil, validationErr("Expected FROM after DELETE")
		}
		tbl, err := p.parseIdentOrQuoted()
		if err != nil {
			return nil, err
		}
		res := &parsedPartiQL{kind: pqlDelete, table: tbl}
		if p.consumeKW("WHERE") {
			cond, err := p.parseWhereOr()
			if err != nil {
				return nil, err
			}
			res.where = cond
		}
		if p.peek().kind != pqlEOF {
			return nil, validationErr("Unexpected trailing tokens in PartiQL DELETE")
		}
		if p.paramIdx != len(p.params) {
			return nil, validationErr("Number of parameters in request and statement don't match.")
		}
		res.usesExists = p.usesExists
		return res, nil

	default:
		return nil, validationErr("Unsupported PartiQL statement: " + kwTok.val)
	}
}

func (p *pqlParser) parseWhereOr() (pqlCond, error) {
	left, err := p.parseWhereAnd()
	if err != nil {
		return nil, err
	}
	for p.consumeKW("OR") {
		right, err := p.parseWhereAnd()
		if err != nil {
			return nil, err
		}
		left = &pqlOr{left: left, right: right}
	}
	return left, nil
}

func (p *pqlParser) parseWhereAnd() (pqlCond, error) {
	left, err := p.parseWhereNot()
	if err != nil {
		return nil, err
	}
	for p.consumeKW("AND") {
		right, err := p.parseWhereNot()
		if err != nil {
			return nil, err
		}
		left = &pqlAnd{left: left, right: right}
	}
	return left, nil
}

func (p *pqlParser) parseWhereNot() (pqlCond, error) {
	if p.consumeKW("NOT") {
		inner, err := p.parseWhereNot()
		if err != nil {
			return nil, err
		}
		return &pqlNot{inner: inner}, nil
	}
	return p.parseWherePrimary()
}

func (p *pqlParser) parseWherePrimary() (pqlCond, error) {
	if p.peek().kind == pqlLParen {
		p.next()
		inner, err := p.parseWhereOr()
		if err != nil {
			return nil, err
		}
		if rp := p.next(); rp.kind != pqlRParen {
			return nil, validationErr("Expected ')' in PartiQL WHERE")
		}
		return inner, nil
	}

	// Boolean functions: EXISTS(...), attribute_exists(...), attribute_not_exists(...),
	// attribute_type(...), begins_with(...), contains(...)
	if p.peek().kind == pqlIdent && p.peekAt(1).kind == pqlLParen {
		fnName := strings.ToLower(p.peek().val)
		switch fnName {
		case "exists", "attribute_exists", "attribute_not_exists", "attribute_type", "begins_with", "contains":
			p.next() // fn
			p.next() // (
			if fnName == "exists" && p.isKW("SELECT") {
				return nil, validationErr("Subqueries inside EXISTS(...) are not supported in DynamoDB PartiQL")
			}
			path, err := p.parsePath()
			if err != nil {
				return nil, err
			}
			switch fnName {
			case "exists":
				if rp := p.next(); rp.kind != pqlRParen {
					return nil, validationErr("Expected ')' after exists()")
				}
				p.usesExists = true
				return &pqlWrappedCond{inner: &condAttrExists{path: path}}, nil
			case "attribute_exists":
				if rp := p.next(); rp.kind != pqlRParen {
					return nil, validationErr("Expected ')' after attribute_exists()")
				}
				return &pqlWrappedCond{inner: &condAttrExists{path: path}}, nil
			case "attribute_not_exists":
				if rp := p.next(); rp.kind != pqlRParen {
					return nil, validationErr("Expected ')' after attribute_not_exists()")
				}
				return &pqlWrappedCond{inner: &condAttrNotExists{path: path}}, nil
			default:
				if comma := p.next(); comma.kind != pqlComma {
					return nil, validationErr(fmt.Sprintf("Expected ',' in %s()", fnName))
				}
				argOp, err := p.parseWhereOperand()
				if err != nil {
					return nil, err
				}
				if rp := p.next(); rp.kind != pqlRParen {
					return nil, validationErr(fmt.Sprintf("Expected ')' after %s()", fnName))
				}
				ddbArg := pqlOpToDDBOp(argOp)
				switch fnName {
				case "attribute_type":
					return &pqlWrappedCond{inner: &condAttrType{path: path, wantType: ddbArg}}, nil
				case "begins_with":
					return &pqlWrappedCond{inner: &condBeginsWith{path: path, prefix: ddbArg}}, nil
				case "contains":
					return &pqlWrappedCond{inner: &condContains{path: path, operand: ddbArg}}, nil
				}
			}
		}
	}

	left, err := p.parseWhereOperand()
	if err != nil {
		return nil, err
	}

	// IS [NOT] NULL / IS [NOT] MISSING
	if p.consumeKW("IS") {
		neg := p.consumeKW("NOT")
		pathOp, ok := left.(*pqlOpPath)
		if !ok {
			return nil, validationErr("IS NULL / IS MISSING requires an attribute path")
		}
		if p.consumeKW("NULL") {
			return &pqlIsNull{path: pathOp.path, negated: neg}, nil
		}
		if p.consumeKW("MISSING") {
			return &pqlIsMissing{path: pathOp.path, negated: neg}, nil
		}
		return nil, validationErr("Expected NULL or MISSING after IS in PartiQL WHERE")
	}

	// [NOT] BETWEEN ... AND ... / [NOT] IN (...)
	negated := p.consumeKW("NOT")
	if p.consumeKW("BETWEEN") {
		lo, err := p.parseWhereOperand()
		if err != nil {
			return nil, err
		}
		if !p.consumeKW("AND") {
			return nil, validationErr("Expected AND in PartiQL BETWEEN expression")
		}
		hi, err := p.parseWhereOperand()
		if err != nil {
			return nil, err
		}
		return &pqlBetween{val: left, lo: lo, hi: hi, negated: negated}, nil
	}

	if p.consumeKW("IN") {
		list, err := p.parseInList()
		if err != nil {
			return nil, err
		}
		return &pqlIn{val: left, list: list, negated: negated}, nil
	}
	if negated {
		return nil, validationErr("Expected BETWEEN or IN after NOT in PartiQL predicate")
	}

	opTok := p.next()
	var cmpOp string
	switch opTok.kind {
	case pqlEq:
		cmpOp = "="
	case pqlNe:
		cmpOp = "<>"
	case pqlLt:
		cmpOp = "<"
	case pqlLe:
		cmpOp = "<="
	case pqlGt:
		cmpOp = ">"
	case pqlGe:
		cmpOp = ">="
	default:
		return nil, validationErr("Expected comparison operator in PartiQL WHERE")
	}
	right, err := p.parseWhereOperand()
	if err != nil {
		return nil, err
	}
	return &pqlCmp{op: cmpOp, left: left, right: right}, nil
}

func (p *pqlParser) parseInList() ([]pqlOperand, error) {
	t := p.peek()
	if t.kind == pqlParam {
		p.next()
		av, err := p.nextParam()
		if err != nil {
			return nil, err
		}
		if !av.HasL() {
			return nil, validationErr("PartiQL IN parameter must be a List AttributeValue")
		}
		out := make([]pqlOperand, len(av.L))
		for i, elem := range av.L {
			out[i] = &pqlOpVal{val: elem}
		}
		return out, nil
	}
	var closeKind pqlTokKind
	switch t.kind {
	case pqlLParen:
		closeKind = pqlRParen
	case pqlLBracket:
		closeKind = pqlRBracket
	default:
		return nil, validationErr("Expected '(', '[', or '?' after IN in PartiQL WHERE")
	}
	p.next()
	var list []pqlOperand
	if p.peek().kind != closeKind {
		for {
			op, err := p.parseWhereOperand()
			if err != nil {
				return nil, err
			}
			list = append(list, op)
			if p.peek().kind == pqlComma {
				p.next()
				continue
			}
			break
		}
	}
	if closeTok := p.next(); closeTok.kind != closeKind {
		return nil, validationErr("Expected closing delimiter after IN list in PartiQL")
	}
	return list, nil
}

func (p *pqlParser) parseWhereOperand() (pqlOperand, error) {
	t := p.peek()
	switch t.kind {
	case pqlParam, pqlSingleQuoted, pqlNumber, pqlLBracket, pqlLBrace:
		v, err := p.parseValue()
		if err != nil {
			return nil, err
		}
		return &pqlOpVal{val: v}, nil
	case pqlIdent:
		upper := strings.ToUpper(t.val)
		if upper == "TRUE" || upper == "FALSE" || upper == "NULL" {
			v, err := p.parseValue()
			if err != nil {
				return nil, err
			}
			return &pqlOpVal{val: v}, nil
		}
		if strings.EqualFold(t.val, "size") && p.peekAt(1).kind == pqlLParen {
			p.next() // size
			p.next() // (
			path, err := p.parsePath()
			if err != nil {
				return nil, err
			}
			if rp := p.next(); rp.kind != pqlRParen {
				return nil, validationErr("Expected ')' after size()")
			}
			return &pqlOpSize{path: path}, nil
		}
		fallthrough
	case pqlDoubleQuoted:
		path, err := p.parsePath()
		if err != nil {
			return nil, err
		}
		return &pqlOpPath{path: path}, nil
	default:
		return nil, validationErr(fmt.Sprintf("Unexpected token %q in PartiQL WHERE operand", t.val))
	}
}

func pqlOpToDDBOp(op pqlOperand) Operand {
	switch tv := op.(type) {
	case *pqlOpPath:
		return &opPath{path: tv.path}
	case *pqlOpVal:
		return &opVal{val: tv.val}
	case *pqlOpSize:
		return &opSize{path: tv.path}
	default:
		return &opVal{}
	}
}

type partiqlKeyPlan struct {
	hasPK  bool
	pkVal  AttributeValue
	hasSK  bool
	skOp   string // "=", "<", "<=", ">", ">=", "BETWEEN", "begins_with"
	skVal1 AttributeValue
	skVal2 AttributeValue
}

func extractPartiQLKeyPlan(ts TableSchema, indexName string, where pqlCond) (partiqlKeyPlan, error) {
	if where == nil {
		return partiqlKeyPlan{}, nil
	}
	pkAttr := ts.PK
	skAttr := ts.SK
	if indexName != "" {
		idx, ok := lookupTableIndex(ts, indexName)
		if !ok {
			return partiqlKeyPlan{}, validationErr("The table does not have the specified index: " + indexName)
		}
		pkAttr = idx.PK
		skAttr = idx.SK
	}
	skName := ""
	if skAttr != nil {
		skName = skAttr.Name
	}

	var clauses []pqlCond
	flattenPqlAnd(where, &clauses)

	var plan partiqlKeyPlan
	for _, cl := range clauses {
		switch node := cl.(type) {
		case *pqlCmp:
			var name string
			var val AttributeValue
			op := node.op
			if lp, ok := node.left.(*pqlOpPath); ok && len(lp.path) == 1 && !lp.path[0].IsIndex {
				if rv, ok2 := node.right.(*pqlOpVal); ok2 {
					name = lp.path[0].Attr
					val = rv.val
				}
			} else if rp, ok := node.right.(*pqlOpPath); ok && len(rp.path) == 1 && !rp.path[0].IsIndex {
				if lv, ok2 := node.left.(*pqlOpVal); ok2 {
					name = rp.path[0].Attr
					val = lv.val
					op = flipCmpOp(op)
				}
			}
			if name == "" {
				continue
			}
			if name == pkAttr.Name && op == "=" && avMatchesKeyType(val, pkAttr.Type) {
				if !plan.hasPK {
					plan.hasPK = true
					plan.pkVal = val
				}
			} else if skName != "" && name == skName && op != "<>" && avMatchesKeyType(val, skAttr.Type) {
				if !plan.hasSK || op == "=" {
					plan.hasSK = true
					plan.skOp = op
					plan.skVal1 = val
					plan.skVal2 = AttributeValue{}
				}
			}
		case *pqlBetween:
			if node.negated || skName == "" {
				continue
			}
			lp, ok := node.val.(*pqlOpPath)
			if !ok || len(lp.path) != 1 || lp.path[0].IsIndex || lp.path[0].Attr != skName {
				continue
			}
			lo, ok1 := node.lo.(*pqlOpVal)
			hi, ok2 := node.hi.(*pqlOpVal)
			if !ok1 || !ok2 || !avMatchesKeyType(lo.val, skAttr.Type) || !avMatchesKeyType(hi.val, skAttr.Type) {
				continue
			}
			if !plan.hasSK {
				plan.hasSK = true
				plan.skOp = "BETWEEN"
				plan.skVal1 = lo.val
				plan.skVal2 = hi.val
			}
		case *pqlIn:
			if node.negated || len(node.list) != 1 {
				continue
			}
			lp, ok := node.val.(*pqlOpPath)
			if !ok || len(lp.path) != 1 || lp.path[0].IsIndex || lp.path[0].Attr != pkAttr.Name {
				continue
			}
			if ev, ok := node.list[0].(*pqlOpVal); ok && avMatchesKeyType(ev.val, pkAttr.Type) {
				if !plan.hasPK {
					plan.hasPK = true
					plan.pkVal = ev.val
				}
			}
		case *pqlWrappedCond:
			if bw, ok := node.inner.(*condBeginsWith); ok && skName != "" {
				if len(bw.path) == 1 && !bw.path[0].IsIndex && bw.path[0].Attr == skName {
					if pv, ok2 := bw.prefix.(*opVal); ok2 && avMatchesKeyType(pv.val, skAttr.Type) {
						if !plan.hasSK {
							plan.hasSK = true
							plan.skOp = "begins_with"
							plan.skVal1 = pv.val
						}
					}
				}
			}
		}
	}
	return plan, nil
}

func flattenPqlAnd(c pqlCond, out *[]pqlCond) {
	if a, ok := c.(*pqlAnd); ok {
		flattenPqlAnd(a.left, out)
		flattenPqlAnd(a.right, out)
		return
	}
	*out = append(*out, c)
}

func sortPartiQLResults(entries []partiqlRow, orderBy []pqlOrderClause) {
	if len(orderBy) == 0 || len(entries) <= 1 {
		return
	}
	sort.SliceStable(entries, func(i, j int) bool {
		a, b := entries[i], entries[j]
		for _, cl := range orderBy {
			va, okA := getPath(a.item, cl.path)
			vb, okB := getPath(b.item, cl.path)
			var cmp int
			switch {
			case !okA && !okB:
				cmp = 0
			case !okA:
				cmp = -1
			case !okB:
				cmp = 1
			default:
				var comparable bool
				cmp, comparable = compareScalarAV(va, vb)
				if !comparable {
					ra, rb := avTypeRank(va), avTypeRank(vb)
					if ra < rb {
						cmp = -1
					} else if ra > rb {
						cmp = 1
					} else {
						cmp = strings.Compare(va.TypeCode(), vb.TypeCode())
					}
				}
			}
			if cmp != 0 {
				if cl.desc {
					return cmp > 0
				}
				return cmp < 0
			}
		}
		return a.docID < b.docID
	})
}

func avTypeRank(av AttributeValue) int {
	switch av.TypeCode() {
	case "NULL":
		return 0
	case "BOOL":
		return 1
	case "N":
		return 2
	case "S":
		return 3
	case "B":
		return 4
	case "L":
		return 5
	case "M":
		return 6
	default:
		return 7
	}
}

type partiqlRow struct {
	docID string
	item  Item
}
