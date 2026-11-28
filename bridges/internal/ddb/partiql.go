package ddb

import (
	"fmt"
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
			if (c >= '0' && c <= '9') || (c == '-' && i+1 < n && input[i+1] >= '0' && input[i+1] <= '9') {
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
				toks = append(toks, pqlTok{pqlNumber, input[start:i], start})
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

type parsedPartiQL struct {
	kind       pqlKind
	table      string
	selectAll  bool
	selectCols []string
	insertItem Item
	sets       []pqlSetAssign
	where      CondNode
}

type pqlSetAssign struct {
	col string
	val AttributeValue
}

type pqlParser struct {
	toks     []pqlTok
	pos      int
	params   []AttributeValue
	paramIdx int
}

func (p *pqlParser) peek() pqlTok {
	if p.pos >= len(p.toks) {
		return pqlTok{kind: pqlEOF}
	}
	return p.toks[p.pos]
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

func (p *pqlParser) parseIdentOrQuoted() (string, error) {
	t := p.next()
	switch t.kind {
	case pqlIdent, pqlDoubleQuoted:
		return t.val, nil
	default:
		return "", validationErr(fmt.Sprintf("Expected identifier at position %d, got %q", t.pos, t.val))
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
				col, err := p.parseIdentOrQuoted()
				if err != nil {
					return nil, err
				}
				res.selectCols = append(res.selectCols, col)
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
		if p.consumeKW("WHERE") {
			cond, err := p.parseWhereOr()
			if err != nil {
				return nil, err
			}
			res.where = cond
		}
		if p.peek().kind != pqlEOF {
			return nil, validationErr("Unexpected trailing tokens in PartiQL SELECT")
		}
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
		return &parsedPartiQL{kind: pqlInsert, table: tbl, insertItem: val.M}, nil

	case "UPDATE":
		tbl, err := p.parseIdentOrQuoted()
		if err != nil {
			return nil, err
		}
		res := &parsedPartiQL{kind: pqlUpdate, table: tbl}
		for p.consumeKW("SET") {
			for {
				col, err := p.parseIdentOrQuoted()
				if err != nil {
					return nil, err
				}
				if eq := p.next(); eq.kind != pqlEq {
					return nil, validationErr("Expected '=' in PartiQL UPDATE SET")
				}
				val, err := p.parseValue()
				if err != nil {
					return nil, err
				}
				res.sets = append(res.sets, pqlSetAssign{col: col, val: val})
				if p.peek().kind == pqlComma {
					p.next()
					continue
				}
				break
			}
		}
		if len(res.sets) == 0 {
			return nil, validationErr("PartiQL UPDATE requires SET clause")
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
		return res, nil

	default:
		return nil, validationErr("Unsupported PartiQL statement: " + kwTok.val)
	}
}

func (p *pqlParser) parseWhereOr() (CondNode, error) {
	left, err := p.parseWhereAnd()
	if err != nil {
		return nil, err
	}
	for p.consumeKW("OR") {
		right, err := p.parseWhereAnd()
		if err != nil {
			return nil, err
		}
		left = &condOr{left: left, right: right}
	}
	return left, nil
}

func (p *pqlParser) parseWhereAnd() (CondNode, error) {
	left, err := p.parseWhereNot()
	if err != nil {
		return nil, err
	}
	for p.consumeKW("AND") {
		right, err := p.parseWhereNot()
		if err != nil {
			return nil, err
		}
		left = &condAnd{left: left, right: right}
	}
	return left, nil
}

func (p *pqlParser) parseWhereNot() (CondNode, error) {
	if p.consumeKW("NOT") {
		inner, err := p.parseWhereNot()
		if err != nil {
			return nil, err
		}
		return &condNot{inner: inner}, nil
	}
	return p.parseWherePrimary()
}

func (p *pqlParser) parseWherePrimary() (CondNode, error) {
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
	col, err := p.parseIdentOrQuoted()
	if err != nil {
		return nil, err
	}
	left := &opPath{path: DocPath{{Attr: col}}}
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
	val, err := p.parseValue()
	if err != nil {
		return nil, err
	}
	return &condCmp{op: cmpOp, left: left, right: &opVal{val: val}}, nil
}
