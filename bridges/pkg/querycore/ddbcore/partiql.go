package ddbcore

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

// PQLKind identifies the statement kind in a parsed PartiQL statement.
type PQLKind int

const (
	PQLSelect PQLKind = iota
	PQLInsert
	PQLUpdate
	PQLDelete
)

// PQLSelectTarget represents a column projection target in PartiQL SELECT.
type PQLSelectTarget struct {
	Path  DocPath
	Alias string
}

// PQLOrderClause represents an ORDER BY element in PartiQL SELECT.
type PQLOrderClause struct {
	Path DocPath
	Desc bool
}

// PQLSetAssign represents a SET assignment in PartiQL UPDATE.
type PQLSetAssign struct {
	Path DocPath
	RHS  SetRHS
}

func isPartiQLUnaryPrefixKW(s string) bool {
	switch strings.ToUpper(s) {
	case "AND", "OR", "NOT", "BETWEEN", "IN", "SET", "VALUE", "VALUES", "WHERE", "FROM", "SELECT", "RETURNING", "ORDER", "BY":
		return true
	default:
		return false
	}
}

// ParsedPartiQL represents a bound PartiQL statement ready for execution or planning.
type ParsedPartiQL struct {
	Kind       PQLKind
	Table      string
	Index      string
	SelectAll  bool
	SelectCols []PQLSelectTarget
	InsertItem Item
	Sets       []PQLSetAssign
	Removes    []DocPath
	Where      PQLCond
	OrderBy    []PQLOrderClause
	UsesExists bool
}

type pqlTemplate struct {
	kind       PQLKind
	table      string
	index      string
	selectAll  bool
	selectCols []PQLSelectTarget
	insertVal  pqlValExpr
	sets       []PQLSetAssign
	removes    []DocPath
	where      PQLCond
	orderBy    []PQLOrderClause
	usesExists bool
	paramCount int
}

// pqlValExpr is a deferred PartiQL value template (literal, '?', list, or struct)
// resolved against Parameters at bind time so templates stay immutable in the LRU cache.
type pqlValExpr interface {
	resolve(binder *pqlBinder) (AttributeValue, error)
}

type pqlValLit struct{ val AttributeValue }
type pqlValParam struct{}
type pqlValList struct{ elems []pqlValExpr }
type pqlValMapEntry struct {
	key string
	val pqlValExpr
}
type pqlValMap struct{ entries []pqlValMapEntry }

func (v pqlValLit) resolve(_ *pqlBinder) (AttributeValue, error) {
	return CloneAV(v.val), nil
}

func (v pqlValParam) resolve(b *pqlBinder) (AttributeValue, error) {
	return b.nextParam()
}

func (v pqlValList) resolve(b *pqlBinder) (AttributeValue, error) {
	out := make([]AttributeValue, len(v.elems))
	for i, el := range v.elems {
		av, err := el.resolve(b)
		if err != nil {
			return AttributeValue{}, err
		}
		out[i] = av
	}
	return ListAV(out), nil
}

func (v pqlValMap) resolve(b *pqlBinder) (AttributeValue, error) {
	m := make(map[string]AttributeValue, len(v.entries))
	for _, e := range v.entries {
		av, err := e.val.resolve(b)
		if err != nil {
			return AttributeValue{}, err
		}
		m[e.key] = av
	}
	return MapAV(m), nil
}

type pqlBinder struct {
	params   []AttributeValue
	paramIdx int
}

func (b *pqlBinder) nextParam() (AttributeValue, error) {
	if b.paramIdx >= len(b.params) {
		return AttributeValue{}, validationErr("PartiQL statement has more '?' placeholders than Parameters")
	}
	v, err := ValidateAndNormalize(b.params[b.paramIdx])
	if err != nil {
		return AttributeValue{}, err
	}
	b.paramIdx++
	return v, nil
}

// triVal implements PartiQL 3-valued logic (FALSE < UNKNOWN < TRUE).
type triVal int

const (
	triFalse triVal = iota
	triUnknown
	triTrue
)

// PQLCond evaluates a PartiQL WHERE predicate under 3-valued logic.
type PQLCond interface {
	EvalTri(item Item) (triVal, error)
}

type pqlOperand interface {
	EvalOp(item Item) (AttributeValue, bool, error)
}

type pqlOpPath struct{ path DocPath }
type pqlOpVal struct{ val AttributeValue }
type pqlOpValExpr struct{ expr pqlValExpr }
type pqlOpSize struct{ path DocPath }

func (o *pqlOpPath) EvalOp(item Item) (AttributeValue, bool, error) {
	v, ok := GetPath(item, o.path)
	return v, ok, nil
}

func (o *pqlOpVal) EvalOp(_ Item) (AttributeValue, bool, error) {
	return o.val, true, nil
}

func (o *pqlOpValExpr) EvalOp(_ Item) (AttributeValue, bool, error) {
	return AttributeValue{}, false, validationErr("Unbound PartiQL parameter")
}

func (o *pqlOpSize) EvalOp(item Item) (AttributeValue, bool, error) {
	return (&opSize{path: o.path}).EvalOp(item)
}

type pqlOr struct{ left, right PQLCond }
type pqlAnd struct{ left, right PQLCond }
type pqlNot struct{ inner PQLCond }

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
	cmp, ok := CompareScalarAV(lv, rv)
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
	val       pqlOperand
	list      []pqlOperand
	paramList bool
	negated   bool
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
	av, ok := GetPath(item, c.path)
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
	_, ok := GetPath(item, c.path)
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

type pqlTemplateFnCond struct {
	fnName string
	path   DocPath
	arg    pqlOperand
}

func (c *pqlTemplateFnCond) EvalTri(_ Item) (triVal, error) {
	return triFalse, validationErr("Unbound PartiQL function condition")
}

// EvalPartiQLWhere evaluates a PartiQL WHERE condition against item.
func EvalPartiQLWhere(cond PQLCond, item Item) (bool, error) {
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
	usesExists bool
	paramCount int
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

func (p *pqlParser) parseValueExpr() (pqlValExpr, error) {
	t := p.next()
	switch t.kind {
	case pqlParam:
		p.paramCount++
		return pqlValParam{}, nil
	case pqlSingleQuoted:
		return pqlValLit{val: StringAV(t.val)}, nil
	case pqlNumber:
		av, err := ValidateAndNormalize(NumAV(t.val))
		if err != nil {
			return nil, err
		}
		return pqlValLit{val: av}, nil
	case pqlIdent:
		switch strings.ToUpper(t.val) {
		case "TRUE":
			return pqlValLit{val: BoolAV(true)}, nil
		case "FALSE":
			return pqlValLit{val: BoolAV(false)}, nil
		case "NULL":
			return pqlValLit{val: NullAV()}, nil
		default:
			return nil, validationErr(fmt.Sprintf("Unexpected identifier %q as PartiQL value", t.val))
		}
	case pqlLBracket:
		var elems []pqlValExpr
		if p.peek().kind != pqlRBracket {
			for {
				v, err := p.parseValueExpr()
				if err != nil {
					return nil, err
				}
				elems = append(elems, v)
				if p.peek().kind == pqlComma {
					p.next()
					continue
				}
				break
			}
		}
		if rp := p.next(); rp.kind != pqlRBracket {
			return nil, validationErr("Expected ']' closing PartiQL list")
		}
		return pqlValList{elems: elems}, nil
	case pqlLBrace:
		var entries []pqlValMapEntry
		if p.peek().kind != pqlRBrace {
			for {
				kt := p.next()
				var key string
				switch kt.kind {
				case pqlSingleQuoted, pqlDoubleQuoted, pqlIdent:
					key = kt.val
				default:
					return nil, validationErr("Expected map key in PartiQL struct")
				}
				if col := p.next(); col.kind != pqlColon {
					return nil, validationErr("Expected ':' in PartiQL struct")
				}
				val, err := p.parseValueExpr()
				if err != nil {
					return nil, err
				}
				entries = append(entries, pqlValMapEntry{key: key, val: val})
				if p.peek().kind == pqlComma {
					p.next()
					continue
				}
				break
			}
		}
		if rb := p.next(); rb.kind != pqlRBrace {
			return nil, validationErr("Expected '}' closing PartiQL struct")
		}
		return pqlValMap{entries: entries}, nil
	default:
		return nil, validationErr(fmt.Sprintf("Unexpected token %q in PartiQL value", t.val))
	}
}

type setValExpr struct{ expr pqlValExpr }

func (s *setValExpr) EvalSet(_ Item) (AttributeValue, error) {
	return AttributeValue{}, validationErr("Unbound PartiQL SET value")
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
		val, err := p.parseValueExpr()
		if err != nil {
			return nil, err
		}
		return &setValExpr{expr: val}, nil
	case pqlDoubleQuoted:
		path, err := p.parsePath()
		if err != nil {
			return nil, err
		}
		return &setPath{path: path}, nil
	case pqlIdent:
		upper := strings.ToUpper(t.val)
		if upper == "TRUE" || upper == "FALSE" || upper == "NULL" {
			val, err := p.parseValueExpr()
			if err != nil {
				return nil, err
			}
			return &setValExpr{expr: val}, nil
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

// ParsePartiQLStatement parses a DynamoDB PartiQL statement using the default bounded LRU cache
// and binds params.
func ParsePartiQLStatement(stmt string, params []AttributeValue) (*ParsedPartiQL, error) {
	return defaultCaches.ParsePartiQLStatement(stmt, params)
}

// ParsePartiQLStatement parses a DynamoDB PartiQL statement using c's bounded LRU cache.
func (c *ParserCaches) ParsePartiQLStatement(stmt string, params []AttributeValue) (*ParsedPartiQL, error) {
	tmpl, ok := c.partiql.Get(stmt)
	if !ok {
		var err error
		tmpl, err = parsePartiQLTemplate(stmt)
		if err != nil {
			return nil, err
		}
		c.partiql.Put(stmt, tmpl)
	}
	return bindPartiQLTemplate(tmpl, params)
}

func parsePartiQLTemplate(stmt string) (*pqlTemplate, error) {
	toks, err := tokenizePartiQL(stmt)
	if err != nil {
		return nil, err
	}
	p := &pqlParser{toks: toks}
	kwTok := p.next()
	if kwTok.kind != pqlIdent {
		return nil, validationErr("Expected SELECT, INSERT, UPDATE, or DELETE in PartiQL statement")
	}

	switch strings.ToUpper(kwTok.val) {
	case "SELECT":
		res := &pqlTemplate{kind: PQLSelect}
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
				res.selectCols = append(res.selectCols, PQLSelectTarget{Path: path, Alias: alias})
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
				res.orderBy = append(res.orderBy, PQLOrderClause{Path: path, Desc: desc})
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
		res.usesExists = p.usesExists
		res.paramCount = p.paramCount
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
		valExpr, err := p.parseValueExpr()
		if err != nil {
			return nil, err
		}
		if lit, ok := valExpr.(pqlValLit); ok && !lit.val.HasM() {
			return nil, validationErr("PartiQL INSERT VALUE must be a struct/map")
		}
		if _, isList := valExpr.(pqlValList); isList {
			return nil, validationErr("PartiQL INSERT VALUE must be a struct/map")
		}
		if p.peek().kind != pqlEOF {
			return nil, validationErr("Unexpected trailing tokens in PartiQL INSERT")
		}
		return &pqlTemplate{kind: PQLInsert, table: tbl, insertVal: valExpr, paramCount: p.paramCount}, nil

	case "UPDATE":
		tbl, err := p.parseIdentOrQuoted()
		if err != nil {
			return nil, err
		}
		res := &pqlTemplate{kind: PQLUpdate, table: tbl}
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
					res.sets = append(res.sets, PQLSetAssign{Path: path, RHS: rhs})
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
		res.usesExists = p.usesExists
		res.paramCount = p.paramCount
		return res, nil

	case "DELETE":
		if !p.consumeKW("FROM") {
			return nil, validationErr("Expected FROM after DELETE")
		}
		tbl, err := p.parseIdentOrQuoted()
		if err != nil {
			return nil, err
		}
		res := &pqlTemplate{kind: PQLDelete, table: tbl}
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
		res.usesExists = p.usesExists
		res.paramCount = p.paramCount
		return res, nil

	default:
		return nil, validationErr("Unsupported PartiQL statement: " + kwTok.val)
	}
}

func bindPartiQLTemplate(tmpl *pqlTemplate, params []AttributeValue) (*ParsedPartiQL, error) {
	binder := &pqlBinder{params: params}
	out := &ParsedPartiQL{
		Kind:       tmpl.kind,
		Table:      tmpl.table,
		Index:      tmpl.index,
		SelectAll:  tmpl.selectAll,
		SelectCols: tmpl.selectCols,
		Removes:    tmpl.removes,
		OrderBy:    tmpl.orderBy,
		UsesExists: tmpl.usesExists,
	}

	if tmpl.kind == PQLInsert {
		val, err := tmpl.insertVal.resolve(binder)
		if err != nil {
			return nil, err
		}
		if !val.HasM() {
			return nil, validationErr("PartiQL INSERT VALUE must be a struct/map")
		}
		out.InsertItem = val.M
	}

	if len(tmpl.sets) > 0 {
		out.Sets = make([]PQLSetAssign, len(tmpl.sets))
		for i, sa := range tmpl.sets {
			boundRHS, err := bindPQLSetRHS(sa.RHS, binder)
			if err != nil {
				return nil, err
			}
			out.Sets[i] = PQLSetAssign{Path: sa.Path, RHS: boundRHS}
		}
	}

	if tmpl.where != nil {
		boundWhere, err := bindPQLCond(tmpl.where, binder)
		if err != nil {
			return nil, err
		}
		out.Where = boundWhere
	}

	if binder.paramIdx != len(params) {
		return nil, validationErr("Number of parameters in request and statement don't match.")
	}
	return out, nil
}

func bindPQLSetRHS(rhs SetRHS, binder *pqlBinder) (SetRHS, error) {
	switch s := rhs.(type) {
	case *setValExpr:
		av, err := s.expr.resolve(binder)
		if err != nil {
			return nil, err
		}
		return &setVal{val: av}, nil
	case *setArith:
		l, err := bindPQLSetRHS(s.left, binder)
		if err != nil {
			return nil, err
		}
		r, err := bindPQLSetRHS(s.right, binder)
		if err != nil {
			return nil, err
		}
		return &setArith{op: s.op, left: l, right: r}, nil
	case *setIfNotExists:
		def, err := bindPQLSetRHS(s.def, binder)
		if err != nil {
			return nil, err
		}
		return &setIfNotExists{path: s.path, def: def}, nil
	case *setListAppend:
		f, err := bindPQLSetRHS(s.first, binder)
		if err != nil {
			return nil, err
		}
		sec, err := bindPQLSetRHS(s.second, binder)
		if err != nil {
			return nil, err
		}
		return &setListAppend{first: f, second: sec}, nil
	default:
		return rhs, nil
	}
}

func bindPQLCond(cond PQLCond, binder *pqlBinder) (PQLCond, error) {
	switch c := cond.(type) {
	case *pqlOr:
		l, err := bindPQLCond(c.left, binder)
		if err != nil {
			return nil, err
		}
		r, err := bindPQLCond(c.right, binder)
		if err != nil {
			return nil, err
		}
		return &pqlOr{left: l, right: r}, nil
	case *pqlAnd:
		l, err := bindPQLCond(c.left, binder)
		if err != nil {
			return nil, err
		}
		r, err := bindPQLCond(c.right, binder)
		if err != nil {
			return nil, err
		}
		return &pqlAnd{left: l, right: r}, nil
	case *pqlNot:
		inner, err := bindPQLCond(c.inner, binder)
		if err != nil {
			return nil, err
		}
		return &pqlNot{inner: inner}, nil
	case *pqlCmp:
		l, err := bindPQLOperand(c.left, binder)
		if err != nil {
			return nil, err
		}
		r, err := bindPQLOperand(c.right, binder)
		if err != nil {
			return nil, err
		}
		return &pqlCmp{op: c.op, left: l, right: r}, nil
	case *pqlBetween:
		v, err := bindPQLOperand(c.val, binder)
		if err != nil {
			return nil, err
		}
		lo, err := bindPQLOperand(c.lo, binder)
		if err != nil {
			return nil, err
		}
		hi, err := bindPQLOperand(c.hi, binder)
		if err != nil {
			return nil, err
		}
		return &pqlBetween{val: v, lo: lo, hi: hi, negated: c.negated}, nil
	case *pqlIn:
		v, err := bindPQLOperand(c.val, binder)
		if err != nil {
			return nil, err
		}
		if c.paramList {
			av, err := binder.nextParam()
			if err != nil {
				return nil, err
			}
			if !av.HasL() {
				return nil, validationErr("PartiQL IN parameter must be a List AttributeValue")
			}
			list := make([]pqlOperand, len(av.L))
			for i, elem := range av.L {
				list[i] = &pqlOpVal{val: elem}
			}
			return &pqlIn{val: v, list: list, negated: c.negated}, nil
		}
		list := make([]pqlOperand, len(c.list))
		for i, item := range c.list {
			list[i], err = bindPQLOperand(item, binder)
			if err != nil {
				return nil, err
			}
		}
		return &pqlIn{val: v, list: list, negated: c.negated}, nil
	case *pqlTemplateFnCond:
		argOp, err := bindPQLOperand(c.arg, binder)
		if err != nil {
			return nil, err
		}
		ddbArg := pqlOpToDDBOp(argOp)
		switch c.fnName {
		case "attribute_type":
			return &pqlWrappedCond{inner: &condAttrType{path: c.path, wantType: ddbArg}}, nil
		case "begins_with":
			return &pqlWrappedCond{inner: &condBeginsWith{path: c.path, prefix: ddbArg}}, nil
		case "contains":
			return &pqlWrappedCond{inner: &condContains{path: c.path, operand: ddbArg}}, nil
		}
		return c, nil
	default:
		return cond, nil
	}
}

func bindPQLOperand(op pqlOperand, binder *pqlBinder) (pqlOperand, error) {
	switch o := op.(type) {
	case *pqlOpValExpr:
		av, err := o.expr.resolve(binder)
		if err != nil {
			return nil, err
		}
		return &pqlOpVal{val: av}, nil
	default:
		return op, nil
	}
}

func (p *pqlParser) parseWhereOr() (PQLCond, error) {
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

func (p *pqlParser) parseWhereAnd() (PQLCond, error) {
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

func (p *pqlParser) parseWhereNot() (PQLCond, error) {
	if p.consumeKW("NOT") {
		inner, err := p.parseWhereNot()
		if err != nil {
			return nil, err
		}
		return &pqlNot{inner: inner}, nil
	}
	return p.parseWherePrimary()
}

func (p *pqlParser) parseWherePrimary() (PQLCond, error) {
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
				return &pqlTemplateFnCond{fnName: fnName, path: path, arg: argOp}, nil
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
		list, paramList, err := p.parseInListTemplate()
		if err != nil {
			return nil, err
		}
		return &pqlIn{val: left, list: list, paramList: paramList, negated: negated}, nil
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

func (p *pqlParser) parseInListTemplate() ([]pqlOperand, bool, error) {
	t := p.peek()
	if t.kind == pqlParam {
		p.next()
		p.paramCount++
		return nil, true, nil
	}
	var closeKind pqlTokKind
	switch t.kind {
	case pqlLParen:
		closeKind = pqlRParen
	case pqlLBracket:
		closeKind = pqlRBracket
	default:
		return nil, false, validationErr("Expected '(', '[', or '?' after IN in PartiQL WHERE")
	}
	p.next()
	var list []pqlOperand
	if p.peek().kind != closeKind {
		for {
			op, err := p.parseWhereOperand()
			if err != nil {
				return nil, false, err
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
		return nil, false, validationErr("Expected closing delimiter after IN list in PartiQL")
	}
	return list, false, nil
}

func (p *pqlParser) parseWhereOperand() (pqlOperand, error) {
	t := p.peek()
	switch t.kind {
	case pqlParam, pqlSingleQuoted, pqlNumber, pqlLBracket, pqlLBrace:
		v, err := p.parseValueExpr()
		if err != nil {
			return nil, err
		}
		return &pqlOpValExpr{expr: v}, nil
	case pqlIdent:
		upper := strings.ToUpper(t.val)
		if upper == "TRUE" || upper == "FALSE" || upper == "NULL" {
			v, err := p.parseValueExpr()
			if err != nil {
				return nil, err
			}
			return &pqlOpValExpr{expr: v}, nil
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

// PartiQLKeyPlan describes the extracted partition/sort key bounds for a PartiQL WHERE clause.
type PartiQLKeyPlan struct {
	HasPK           bool
	PKVal           AttributeValue
	HasSK           bool
	SKOp            string // "=", "<", "<=", ">", ">=", "BETWEEN", "begins_with"
	SKVal1          AttributeValue
	SKVal2          AttributeValue
	ConsumedClauses int
}

// ExtractPartiQLKeyPlan extracts primary or secondary index key bounds from where.
func ExtractPartiQLKeyPlan(ts TableSchema, indexName string, where PQLCond) (PartiQLKeyPlan, error) {
	if where == nil {
		return PartiQLKeyPlan{}, nil
	}
	pkAttr := ts.PK
	skAttr := ts.SK
	if indexName != "" {
		idx, ok := LookupTableIndex(ts, indexName)
		if !ok {
			return PartiQLKeyPlan{}, validationErr("The table does not have the specified index: " + indexName)
		}
		pkAttr = idx.PK
		skAttr = idx.SK
	}
	skName := ""
	if skAttr != nil {
		skName = skAttr.Name
	}

	var clauses []PQLCond
	flattenPqlAnd(where, &clauses)

	var plan PartiQLKeyPlan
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
			if name == pkAttr.Name && op == "=" && AVMatchesKeyType(val, pkAttr.Type) {
				if !plan.HasPK {
					plan.HasPK = true
					plan.PKVal = val
					plan.ConsumedClauses++
				}
			} else if skName != "" && name == skName && op != "<>" && AVMatchesKeyType(val, skAttr.Type) {
				if !plan.HasSK || op == "=" {
					if !plan.HasSK {
						plan.ConsumedClauses++
					}
					plan.HasSK = true
					plan.SKOp = op
					plan.SKVal1 = val
					plan.SKVal2 = AttributeValue{}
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
			if !ok1 || !ok2 || !AVMatchesKeyType(lo.val, skAttr.Type) || !AVMatchesKeyType(hi.val, skAttr.Type) {
				continue
			}
			if !plan.HasSK {
				plan.HasSK = true
				plan.SKOp = "BETWEEN"
				plan.SKVal1 = lo.val
				plan.SKVal2 = hi.val
				plan.ConsumedClauses++
			}
		case *pqlIn:
			if node.negated || len(node.list) != 1 {
				continue
			}
			lp, ok := node.val.(*pqlOpPath)
			if !ok || len(lp.path) != 1 || lp.path[0].IsIndex || lp.path[0].Attr != pkAttr.Name {
				continue
			}
			if ev, ok := node.list[0].(*pqlOpVal); ok && AVMatchesKeyType(ev.val, pkAttr.Type) {
				if !plan.HasPK {
					plan.HasPK = true
					plan.PKVal = ev.val
					plan.ConsumedClauses++
				}
			}
		case *pqlWrappedCond:
			if bw, ok := node.inner.(*condBeginsWith); ok && skName != "" {
				if len(bw.path) == 1 && !bw.path[0].IsIndex && bw.path[0].Attr == skName {
					if pv, ok2 := bw.prefix.(*opVal); ok2 && AVMatchesKeyType(pv.val, skAttr.Type) {
						if !plan.HasSK {
							plan.HasSK = true
							plan.SKOp = "begins_with"
							plan.SKVal1 = pv.val
							plan.ConsumedClauses++
						}
					}
				}
			}
		}
	}
	return plan, nil
}

func flattenPqlAnd(c PQLCond, out *[]PQLCond) {
	if a, ok := c.(*pqlAnd); ok {
		flattenPqlAnd(a.left, out)
		flattenPqlAnd(a.right, out)
		return
	}
	*out = append(*out, c)
}

// CountPartiQLWhereAndClauses returns the number of top-level conjunctive WHERE clauses.
func CountPartiQLWhereAndClauses(where PQLCond) int {
	if where == nil {
		return 0
	}
	var clauses []PQLCond
	flattenPqlAnd(where, &clauses)
	return len(clauses)
}

// PQLCondTopLevelAttrs returns all top-level attribute names referenced in cond.
func PQLCondTopLevelAttrs(cond PQLCond) []string {
	if cond == nil {
		return nil
	}
	var out []string
	collectOp := func(op pqlOperand) {
		switch o := op.(type) {
		case *pqlOpPath:
			if len(o.path) > 0 && !o.path[0].IsIndex {
				out = append(out, o.path[0].Attr)
			}
		case *pqlOpSize:
			if len(o.path) > 0 && !o.path[0].IsIndex {
				out = append(out, o.path[0].Attr)
			}
		}
	}
	var walk func(c PQLCond)
	walk = func(c PQLCond) {
		switch node := c.(type) {
		case *pqlOr:
			walk(node.left)
			walk(node.right)
		case *pqlAnd:
			walk(node.left)
			walk(node.right)
		case *pqlNot:
			walk(node.inner)
		case *pqlCmp:
			collectOp(node.left)
			collectOp(node.right)
		case *pqlBetween:
			collectOp(node.val)
			collectOp(node.lo)
			collectOp(node.hi)
		case *pqlIn:
			collectOp(node.val)
			for _, el := range node.list {
				collectOp(el)
			}
		case *pqlIsNull:
			if len(node.path) > 0 && !node.path[0].IsIndex {
				out = append(out, node.path[0].Attr)
			}
		case *pqlIsMissing:
			if len(node.path) > 0 && !node.path[0].IsIndex {
				out = append(out, node.path[0].Attr)
			}
		case *pqlWrappedCond:
			out = append(out, CondNodeTopLevelAttrs(node.inner)...)
		case *pqlTemplateFnCond:
			if len(node.path) > 0 && !node.path[0].IsIndex {
				out = append(out, node.path[0].Attr)
			}
			collectOp(node.arg)
		}
	}
	walk(cond)
	return out
}

// PartiQLRow pairs a document ID with its materialized DynamoDB Item for sorting.
type PartiQLRow struct {
	DocID string
	Item  Item
}

// SortPartiQLResults sorts entries stably according to orderBy.
func SortPartiQLResults(entries []PartiQLRow, orderBy []PQLOrderClause) {
	if len(orderBy) == 0 || len(entries) <= 1 {
		return
	}
	sort.SliceStable(entries, func(i, j int) bool {
		a, b := entries[i], entries[j]
		for _, cl := range orderBy {
			va, okA := GetPath(a.Item, cl.Path)
			vb, okB := GetPath(b.Item, cl.Path)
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
				cmp, comparable = CompareScalarAV(va, vb)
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
				if cl.Desc {
					return cmp > 0
				}
				return cmp < 0
			}
		}
		return a.DocID < b.DocID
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
