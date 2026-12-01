package ddbcore

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
)

// PathSeg represents one segment of a DynamoDB document path (field name or list index).
type PathSeg struct {
	Attr    string
	IsIndex bool
	Index   int
	isAlias bool
}

// DocPath is a parsed DynamoDB attribute path (e.g. a.b[0].#st).
type DocPath []PathSeg

// ResolveAttrName substitutes #alias via exprAttrNames if present.
func ResolveAttrName(raw string, names map[string]string) (string, error) {
	if strings.HasPrefix(raw, "#") {
		if names == nil {
			return "", validationErr(fmt.Sprintf("ExpressionAttributeNames missing entry for %q", raw))
		}
		v, ok := names[raw]
		if !ok {
			return "", validationErr(fmt.Sprintf("An expression attribute name used in the document path is not defined: %q", raw))
		}
		return v, nil
	}
	return raw, nil
}

// ResolveAttrValue looks up :val in exprAttrValues.
func ResolveAttrValue(raw string, values map[string]AttributeValue) (AttributeValue, error) {
	if values == nil {
		return AttributeValue{}, validationErr(fmt.Sprintf("ExpressionAttributeValues missing entry for %q", raw))
	}
	v, ok := values[raw]
	if !ok {
		return AttributeValue{}, validationErr(fmt.Sprintf("An expression attribute value used in expression is not defined: %q", raw))
	}
	return ValidateAndNormalize(v)
}

// ParserCaches holds bounded goroutine-safe LRU caches for parsed DynamoDB
// expression templates and PartiQL statement templates (Speedup #2).
type ParserCaches struct {
	cond    *coretypes.LRUCache[string, CondNode]
	update  *coretypes.LRUCache[string, *updateTemplate]
	proj    *coretypes.LRUCache[string, []DocPath]
	partiql *coretypes.LRUCache[string, *pqlTemplate]
}

// NewParserCaches creates bounded LRU caches for expressions and PartiQL statements.
// If capacity <= 0, coretypes.DefaultLRUCapacity (256) is used.
func NewParserCaches(capacity int) *ParserCaches {
	if capacity <= 0 {
		capacity = coretypes.DefaultLRUCapacity
	}
	return &ParserCaches{
		cond:    coretypes.NewLRUCache[string, CondNode](capacity),
		update:  coretypes.NewLRUCache[string, *updateTemplate](capacity),
		proj:    coretypes.NewLRUCache[string, []DocPath](capacity),
		partiql: coretypes.NewLRUCache[string, *pqlTemplate](capacity),
	}
}

// CondLen returns the number of cached condition/filter templates.
func (c *ParserCaches) CondLen() int { return c.cond.Len() }

// UpdateLen returns the number of cached update expression templates.
func (c *ParserCaches) UpdateLen() int { return c.update.Len() }

// ProjLen returns the number of cached projection expression templates.
func (c *ParserCaches) ProjLen() int { return c.proj.Len() }

// PartiQLLen returns the number of cached PartiQL statement templates.
func (c *ParserCaches) PartiQLLen() int { return c.partiql.Len() }

var defaultCaches = NewParserCaches(coretypes.DefaultLRUCapacity)

type tokKind int

const (
	tokEOF tokKind = iota
	tokIdent
	tokNameAlias // #foo
	tokValAlias  // :foo
	tokNumber
	tokComma
	tokDot
	tokLBracket
	tokRBracket
	tokLParen
	tokRParen
	tokEq
	tokNe // <>
	tokLt
	tokLe
	tokGt
	tokGe
	tokPlus
	tokMinus
)

type exprTok struct {
	kind tokKind
	val  string
	pos  int
}

func tokenizeExpr(input string) ([]exprTok, error) {
	var toks []exprTok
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
		case ',':
			toks = append(toks, exprTok{tokComma, ",", start})
			i++
		case '.':
			toks = append(toks, exprTok{tokDot, ".", start})
			i++
		case '[':
			toks = append(toks, exprTok{tokLBracket, "[", start})
			i++
		case ']':
			toks = append(toks, exprTok{tokRBracket, "]", start})
			i++
		case '(':
			toks = append(toks, exprTok{tokLParen, "(", start})
			i++
		case ')':
			toks = append(toks, exprTok{tokRParen, ")", start})
			i++
		case '=':
			toks = append(toks, exprTok{tokEq, "=", start})
			i++
		case '+':
			toks = append(toks, exprTok{tokPlus, "+", start})
			i++
		case '-':
			toks = append(toks, exprTok{tokMinus, "-", start})
			i++
		case '<':
			if i+1 < n && input[i+1] == '>' {
				toks = append(toks, exprTok{tokNe, "<>", start})
				i += 2
			} else if i+1 < n && input[i+1] == '=' {
				toks = append(toks, exprTok{tokLe, "<=", start})
				i += 2
			} else {
				toks = append(toks, exprTok{tokLt, "<", start})
				i++
			}
		case '>':
			if i+1 < n && input[i+1] == '=' {
				toks = append(toks, exprTok{tokGe, ">=", start})
				i += 2
			} else {
				toks = append(toks, exprTok{tokGt, ">", start})
				i++
			}
		case '#':
			i++
			for i < n && isIdentCont(input[i]) {
				i++
			}
			if i == start+1 {
				return nil, validationErr(fmt.Sprintf("Invalid '#' token at position %d", start))
			}
			toks = append(toks, exprTok{tokNameAlias, input[start:i], start})
		case ':':
			i++
			for i < n && isIdentCont(input[i]) {
				i++
			}
			if i == start+1 {
				return nil, validationErr(fmt.Sprintf("Invalid ':' token at position %d", start))
			}
			toks = append(toks, exprTok{tokValAlias, input[start:i], start})
		default:
			if c >= '0' && c <= '9' {
				for i < n && input[i] >= '0' && input[i] <= '9' {
					i++
				}
				toks = append(toks, exprTok{tokNumber, input[start:i], start})
			} else if isIdentStart(c) {
				for i < n && isIdentCont(input[i]) {
					i++
				}
				toks = append(toks, exprTok{tokIdent, input[start:i], start})
			} else {
				return nil, validationErr(fmt.Sprintf("Unexpected character %q at position %d in expression", c, start))
			}
		}
	}
	toks = append(toks, exprTok{tokEOF, "", n})
	return toks, nil
}

func isIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
}

func isIdentCont(c byte) bool {
	return isIdentStart(c) || (c >= '0' && c <= '9')
}

type exprParser struct {
	toks []exprTok
	pos  int
}

func (p *exprParser) peek() exprTok {
	if p.pos >= len(p.toks) {
		return exprTok{kind: tokEOF}
	}
	return p.toks[p.pos]
}

func (p *exprParser) next() exprTok {
	t := p.peek()
	if p.pos < len(p.toks) {
		p.pos++
	}
	return t
}

func (p *exprParser) isKeyword(kw string) bool {
	t := p.peek()
	return t.kind == tokIdent && strings.EqualFold(t.val, kw)
}

func (p *exprParser) consumeKeyword(kw string) bool {
	if p.isKeyword(kw) {
		p.pos++
		return true
	}
	return false
}

var ddbExprReservedKeywords = map[string]struct{}{
	"ABORT": {}, "ABSOLUTE": {}, "ACTION": {}, "ADD": {}, "AFTER": {}, "AGENT": {}, "AGGREGATE": {},
	"ALL": {}, "ALLOCATE": {}, "ALTER": {}, "ANALYZE": {}, "AND": {}, "ANY": {}, "ARCHIVE": {}, "ARE": {},
	"ARRAY": {}, "AS": {}, "ASC": {}, "ASCII": {}, "ASENSITIVE": {}, "ASSERTION": {}, "ASYMMETRIC": {},
	"AT": {}, "ATOMIC": {}, "ATTACH": {}, "ATTRIBUTE": {}, "AUTH": {}, "AUTHORIZATION": {}, "AUTHORIZE": {},
	"AUTO": {}, "AVG": {}, "BACK": {}, "BACKUP": {}, "BASE": {}, "BATCH": {}, "BEFORE": {}, "BEGIN": {},
	"BETWEEN": {}, "BIGINT": {}, "BINARY": {}, "BIT": {}, "BLOB": {}, "BLOCK": {}, "BOOLEAN": {},
	"BOTH": {}, "BREADTH": {}, "BUCKET": {}, "BULK": {}, "BY": {}, "BYTE": {}, "CALL": {}, "CALLED": {},
	"CALLING": {}, "CAPACITY": {}, "CASCADE": {}, "CASCADED": {}, "CASE": {}, "CAST": {}, "CATALOG": {},
	"CHAR": {}, "CHARACTER": {}, "CHECK": {}, "CLASS": {}, "CLOB": {}, "CLOSE": {}, "CLUSTER": {},
	"CLUSTERED": {}, "CLUSTERING": {}, "CLUSTERS": {}, "COALESCE": {}, "COLLATE": {}, "COLLATION": {},
	"COLLECTION": {}, "COLUMN": {}, "COLUMNS": {}, "COMBINE": {}, "COMMENT": {}, "COMMIT": {},
	"COMPACT": {}, "COMPILE": {}, "COMPRESS": {}, "CONDITION": {}, "CONFLICT": {}, "CONNECT": {},
	"CONNECTION": {}, "CONSISTENCY": {}, "CONSISTENT": {}, "CONSTRAINT": {}, "CONSTRAINTS": {},
	"CONSTRUCTOR": {}, "CONSUMED": {}, "CONTINUE": {}, "CONVERT": {}, "COPY": {}, "CORRESPONDING": {},
	"COUNT": {}, "COUNTER": {}, "CREATE": {}, "CROSS": {}, "CUBE": {}, "CURRENT": {}, "CURSOR": {},
	"CYCLE": {}, "DATA": {}, "DATABASE": {}, "DATE": {}, "DATETIME": {}, "DAY": {}, "DEALLOCATE": {},
	"DEC": {}, "DECIMAL": {}, "DECLARE": {}, "DEFAULT": {}, "DEFERRABLE": {}, "DEFERRED": {},
	"DEFINE": {}, "DEFINED": {}, "DEFINITION": {}, "DELETE": {}, "DELIMITED": {}, "DEPTH": {},
	"DEREF": {}, "DESC": {}, "DESCRIBE": {}, "DESCRIPTOR": {}, "DETACH": {}, "DETERMINISTIC": {},
	"DIAGNOSTICS": {}, "DIRECTORIES": {}, "DISABLE": {}, "DISCONNECT": {}, "DISTINCT": {}, "DISTRIBUTE": {},
	"DO": {}, "DOMAIN": {}, "DOUBLE": {}, "DROP": {}, "DUMP": {}, "DURATION": {}, "DYNAMIC": {},
	"EACH": {}, "ELEMENT": {}, "ELSE": {}, "ELSEIF": {}, "EMPTY": {}, "ENABLE": {}, "END": {},
	"EQUAL": {}, "EQUALS": {}, "ERROR": {}, "ESCAPE": {}, "ESCAPED": {}, "EVAL": {}, "EVALUATE": {},
	"EXCEEDED": {}, "EXCEPT": {}, "EXCEPTION": {}, "EXCEPTIONS": {}, "EXCLUSIVE": {}, "EXEC": {},
	"EXECUTE": {}, "EXISTS": {}, "EXIT": {}, "EXPLAIN": {}, "EXPLODE": {}, "EXPORT": {}, "EXPRESSION": {},
	"EXTENDED": {}, "EXTERNAL": {}, "EXTRACT": {}, "FAIL": {}, "FALSE": {}, "FAMILY": {}, "FETCH": {},
	"FIELDS": {}, "FILE": {}, "FILTER": {}, "FILTERING": {}, "FINAL": {}, "FINISH": {}, "FIRST": {},
	"FIXED": {}, "FLATTERN": {}, "FLOAT": {}, "FOR": {}, "FORCE": {}, "FOREIGN": {}, "FORMAT": {},
	"FORWARD": {}, "FOUND": {}, "FREE": {}, "FROM": {}, "FULL": {}, "FUNCTION": {}, "FUNCTIONS": {},
	"GENERAL": {}, "GENERATE": {}, "GET": {}, "GLOB": {}, "GLOBAL": {}, "GO": {}, "GOTO": {},
	"GRANT": {}, "GREATER": {}, "GROUP": {}, "GROUPING": {}, "HANDLER": {}, "HASH": {}, "HAVE": {},
	"HAVING": {}, "HEAP": {}, "HIDDEN": {}, "HOLD": {}, "HOUR": {}, "IDENTIFIED": {}, "IDENTITY": {},
	"IF": {}, "IGNORE": {}, "IMMEDIATE": {}, "IMPORT": {}, "IN": {}, "INCLUDING": {}, "INCLUSIVE": {},
	"INCREMENT": {}, "INCREMENTAL": {}, "INDEX": {}, "INDEXED": {}, "INDEXES": {}, "INDICATOR": {},
	"INFINITE": {}, "INITIALLY": {}, "INLINE": {}, "INNER": {}, "INNTER": {}, "INOUT": {}, "INPUT": {},
	"INSENSITIVE": {}, "INSERT": {}, "INSTEAD": {}, "INT": {}, "INTEGER": {}, "INTERSECT": {},
	"INTERVAL": {}, "INTO": {}, "INVALIDATE": {}, "IS": {}, "ISOLATION": {}, "ITEM": {}, "ITEMS": {},
	"ITERATE": {}, "JOIN": {}, "KEY": {}, "KEYS": {}, "LAG": {}, "LANGUAGE": {}, "LARGE": {}, "LAST": {},
	"LATERAL": {}, "LEAD": {}, "LEADING": {}, "LEAVE": {}, "LEFT": {}, "LENGTH": {}, "LESS": {},
	"LEVEL": {}, "LIKE": {}, "LIMIT": {}, "LIMITED": {}, "LINES": {}, "LIST": {}, "LOAD": {}, "LOCAL": {},
	"LOCALTIME": {}, "LOCALTIMESTAMP": {}, "LOCATION": {}, "LOCATOR": {}, "LOCK": {}, "LOCKS": {},
	"LOG": {}, "LOGED": {}, "LONG": {}, "LOOP": {}, "LOWER": {}, "MAP": {}, "MATCH": {}, "MATERIALIZED": {},
	"MAX": {}, "MAXLEN": {}, "MEMBER": {}, "MERGE": {}, "METHOD": {}, "METRICS": {}, "MIN": {},
	"MINUS": {}, "MINUTE": {}, "MISSING": {}, "MOD": {}, "MODE": {}, "MODIFIES": {}, "MODIFY": {},
	"MODULE": {}, "MONTH": {}, "MULTI": {}, "MULTISET": {}, "NAME": {}, "NAMES": {}, "NATIONAL": {},
	"NATURAL": {}, "NCHAR": {}, "NCLOB": {}, "NEW": {}, "NEXT": {}, "NO": {}, "NONE": {}, "NOT": {},
	"NULL": {}, "NULLIF": {}, "NUMBER": {}, "NUMERIC": {}, "OBJECT": {}, "OF": {}, "OFFLINE": {},
	"OFFSET": {}, "OLD": {}, "ON": {}, "ONLINE": {}, "ONLY": {}, "OPAQUE": {}, "OPEN": {}, "OPERATOR": {},
	"OPTION": {}, "OR": {}, "ORDER": {}, "ORDINALITY": {}, "OTHER": {}, "OTHERS": {}, "OUT": {},
	"OUTER": {}, "OUTPUT": {}, "OVER": {}, "OVERLAPS": {}, "OVERRIDE": {}, "OWNER": {}, "PAD": {},
	"PARALLEL": {}, "PARAMETER": {}, "PARAMETERS": {}, "PARTIAL": {}, "PARTITION": {}, "PARTITIONED": {},
	"PARTITIONS": {}, "PATH": {}, "PERCENT": {}, "PERCENTILE": {}, "PERMISSION": {}, "PERMISSIONS": {},
	"PIPE": {}, "PIPELINED": {}, "PLAN": {}, "POOL": {}, "POSITION": {}, "PRECISION": {}, "PREPARE": {},
	"PRESERVE": {}, "PRIMARY": {}, "PRIOR": {}, "PRIVATE": {}, "PRIVILEGES": {}, "PROCEDURE": {},
	"PROCESSED": {}, "PROJECT": {}, "PROJECTION": {}, "PROPERTY": {}, "PROVISIONING": {}, "PUBLIC": {},
	"PUT": {}, "QUERY": {}, "QUIT": {}, "QUORUM": {}, "RAISE": {}, "RANDOM": {}, "RANGE": {},
	"RANK": {}, "RAW": {}, "READ": {}, "READS": {}, "REAL": {}, "REBUILD": {}, "RECORD": {},
	"RECURSIVE": {}, "REDUCE": {}, "REF": {}, "REFERENCE": {}, "REFERENCES": {}, "REFERENCING": {},
	"REGEXP": {}, "REGION": {}, "REINDEX": {}, "RELATIVE": {}, "RELEASE": {}, "REMAINDER": {},
	"RENAME": {}, "REPEAT": {}, "REPLACE": {}, "REQUEST": {}, "RESET": {}, "RESIGNAL": {}, "RESOURCE": {},
	"RESPONSE": {}, "RESTORE": {}, "RESTRICT": {}, "RESULT": {}, "RETURN": {}, "RETURNING": {},
	"RETURNS": {}, "REVERSE": {}, "REVOKE": {}, "RIGHT": {}, "ROLE": {}, "ROLES": {}, "ROLLBACK": {},
	"ROLLUP": {}, "ROUTINE": {}, "ROW": {}, "ROWS": {}, "RULE": {}, "RULES": {}, "SAMPLE": {},
	"SATISFIES": {}, "SAVE": {}, "SAVEPOINT": {}, "SCAN": {}, "SCHEMA": {}, "SCOPE": {}, "SCROLL": {},
	"SEARCH": {}, "SECOND": {}, "SECTION": {}, "SEGMENT": {}, "SEGMENTS": {}, "SELECT": {}, "SELF": {},
	"SEMI": {}, "SENSITIVE": {}, "SEPARATE": {}, "SEQUENCE": {}, "SERIALIZABLE": {}, "SESSION": {},
	"SET": {}, "SETS": {}, "SHARD": {}, "SHARE": {}, "SHARED": {}, "SHORT": {}, "SHOW": {}, "SIGNAL": {},
	"SIMILAR": {}, "SIZE": {}, "SKEWED": {}, "SMALLINT": {}, "SNAPSHOT": {}, "SOME": {}, "SOURCE": {},
	"SPACE": {}, "SPACES": {}, "SPARSE": {}, "SPECIFIC": {}, "SPECIFICTYPE": {}, "SPLIT": {}, "SQL": {},
	"SQLCODE": {}, "SQLERROR": {}, "SQLEXCEPTION": {}, "SQLSTATE": {}, "SQLWARNING": {}, "START": {},
	"STATE": {}, "STATIC": {}, "STATUS": {}, "STORAGE": {}, "STORE": {}, "STORED": {}, "STREAM": {},
	"STRING": {}, "STRUCT": {}, "STYLE": {}, "SUB": {}, "SUBMULTISET": {}, "SUBPARTITION": {},
	"SUBSTRING": {}, "SUBTYPE": {}, "SUM": {}, "SUPER": {}, "SYMMETRIC": {}, "SYNONYM": {}, "SYSTEM": {},
	"TABLE": {}, "TABLESAMPLE": {}, "TEMP": {}, "TEMPORARY": {}, "TERMINATED": {}, "TEXT": {}, "THAN": {},
	"THEN": {}, "THROUGHPUT": {}, "TIME": {}, "TIMESTAMP": {}, "TIMEZONE": {}, "TINYINT": {}, "TO": {},
	"TOKEN": {}, "TOTAL": {}, "TOUCH": {}, "TRAILING": {}, "TRANSACTION": {}, "TRANSFORM": {},
	"TRANSLATE": {}, "TRANSLATION": {}, "TREAT": {}, "TRIGGER": {}, "TRIM": {}, "TRUE": {}, "TRUNCATE": {},
	"TTL": {}, "TUPLE": {}, "TYPE": {}, "UNDER": {}, "UNDO": {}, "UNION": {}, "UNIQUE": {}, "UNIT": {},
	"UNKNOWN": {}, "UNLOGGED": {}, "UNNEST": {}, "UNPROCESSED": {}, "UNSIGNED": {}, "UNTIL": {},
	"UPDATE": {}, "UPPER": {}, "URL": {}, "USAGE": {}, "USE": {}, "USER": {}, "USERS": {}, "USING": {},
	"UUID": {}, "VACUUM": {}, "VALUE": {}, "VALUED": {}, "VALUES": {}, "VARCHAR": {}, "VARIABLE": {},
	"VARIANCE": {}, "VARINT": {}, "VARYING": {}, "VIEW": {}, "VIEWS": {}, "VIRTUAL": {}, "VOID": {},
	"WAIT": {}, "WHEN": {}, "WHENEVER": {}, "WHERE": {}, "WHILE": {}, "WINDOW": {}, "WITH": {},
	"WITHIN": {}, "WITHOUT": {}, "WORK": {}, "WRAPPED": {}, "WRITE": {}, "YEAR": {}, "ZONE": {},
}

func isDDBExprReservedKeyword(s string) bool {
	_, ok := ddbExprReservedKeywords[strings.ToUpper(s)]
	return ok
}

func (p *exprParser) parsePathTemplate() (DocPath, error) {
	t := p.next()
	var segs DocPath
	switch t.kind {
	case tokIdent:
		if isDDBExprReservedKeyword(t.val) {
			return nil, validationErr(fmt.Sprintf("Invalid expression: Attribute name is a reserved keyword; reserved keyword: %s", t.val))
		}
		segs = append(segs, PathSeg{Attr: t.val})
	case tokNameAlias:
		segs = append(segs, PathSeg{Attr: t.val, isAlias: true})
	default:
		return nil, validationErr(fmt.Sprintf("Expected attribute name at position %d, got %q", t.pos, t.val))
	}

	for {
		switch p.peek().kind {
		case tokDot:
			p.next()
			nt := p.next()
			switch nt.kind {
			case tokIdent:
				if isDDBExprReservedKeyword(nt.val) {
					return nil, validationErr(fmt.Sprintf("Invalid expression: Attribute name is a reserved keyword; reserved keyword: %s", nt.val))
				}
				segs = append(segs, PathSeg{Attr: nt.val})
			case tokNameAlias:
				segs = append(segs, PathSeg{Attr: nt.val, isAlias: true})
			default:
				return nil, validationErr(fmt.Sprintf("Expected attribute name after '.' at position %d", nt.pos))
			}
		case tokLBracket:
			p.next()
			idxTok := p.next()
			if idxTok.kind != tokNumber {
				return nil, validationErr(fmt.Sprintf("Expected list index number at position %d", idxTok.pos))
			}
			idx, err := strconv.Atoi(idxTok.val)
			if err != nil || idx < 0 {
				return nil, validationErr(fmt.Sprintf("Invalid list index %q", idxTok.val))
			}
			if closeTok := p.next(); closeTok.kind != tokRBracket {
				return nil, validationErr(fmt.Sprintf("Expected ']' at position %d", closeTok.pos))
			}
			segs = append(segs, PathSeg{IsIndex: true, Index: idx})
		default:
			return segs, nil
		}
	}
}

func bindDocPath(tmpl DocPath, names map[string]string) (DocPath, error) {
	out := make(DocPath, len(tmpl))
	for i, seg := range tmpl {
		if seg.isAlias {
			resolved, err := ResolveAttrName(seg.Attr, names)
			if err != nil {
				return nil, err
			}
			out[i] = PathSeg{Attr: resolved}
		} else {
			out[i] = PathSeg{Attr: seg.Attr, IsIndex: seg.IsIndex, Index: seg.Index}
		}
	}
	return out, nil
}

// --- Condition / Filter AST ---

// CondNode evaluates a boolean predicate against an Item.
type CondNode interface {
	Eval(item Item) (bool, error)
}

type condOr struct{ left, right CondNode }
type condAnd struct{ left, right CondNode }
type condNot struct{ inner CondNode }
type condCmp struct {
	op    string
	left  Operand
	right Operand
}
type condBetween struct {
	val, lo, hi Operand
}
type condIn struct {
	val  Operand
	list []Operand
}
type condAttrExists struct{ path DocPath }
type condAttrNotExists struct{ path DocPath }
type condAttrType struct {
	path     DocPath
	wantType Operand
}
type condBeginsWith struct {
	path   DocPath
	prefix Operand
}
type condContains struct {
	path    DocPath
	operand Operand
}

// Operand produces an AttributeValue (from Item path, literal alias, or size()).
type Operand interface {
	EvalOp(item Item) (AttributeValue, bool, error)
}

type opPath struct{ path DocPath }
type opVal struct{ val AttributeValue }
type opValAlias struct{ alias string }
type opSize struct{ path DocPath }

func (o *opValAlias) EvalOp(_ Item) (AttributeValue, bool, error) {
	return AttributeValue{}, false, validationErr(fmt.Sprintf("Unbound expression attribute value %q", o.alias))
}

// ParseConditionExpression parses ConditionExpression or FilterExpression using the default bounded LRU cache.
func ParseConditionExpression(expr string, names map[string]string, values map[string]AttributeValue) (CondNode, error) {
	return defaultCaches.ParseConditionExpression(expr, names, values)
}

// ParseConditionExpression parses ConditionExpression or FilterExpression using c's bounded LRU cache.
func (c *ParserCaches) ParseConditionExpression(expr string, names map[string]string, values map[string]AttributeValue) (CondNode, error) {
	tmpl, err := c.parseConditionTemplate(expr)
	if err != nil || tmpl == nil {
		return nil, err
	}
	return bindCondNode(tmpl, names, values)
}

func (c *ParserCaches) parseConditionTemplate(expr string) (CondNode, error) {
	if strings.TrimSpace(expr) == "" {
		return nil, nil
	}
	if cached, ok := c.cond.Get(expr); ok {
		return cached, nil
	}
	toks, err := tokenizeExpr(expr)
	if err != nil {
		return nil, err
	}
	p := &exprParser{toks: toks}
	node, err := p.parseOr()
	if err != nil {
		return nil, err
	}
	if p.peek().kind != tokEOF {
		return nil, validationErr(fmt.Sprintf("Unexpected token %q at position %d in expression", p.peek().val, p.peek().pos))
	}
	c.cond.Put(expr, node)
	return node, nil
}

func bindCondNode(n CondNode, names map[string]string, values map[string]AttributeValue) (CondNode, error) {
	switch c := n.(type) {
	case *condOr:
		l, err := bindCondNode(c.left, names, values)
		if err != nil {
			return nil, err
		}
		r, err := bindCondNode(c.right, names, values)
		if err != nil {
			return nil, err
		}
		return &condOr{left: l, right: r}, nil
	case *condAnd:
		l, err := bindCondNode(c.left, names, values)
		if err != nil {
			return nil, err
		}
		r, err := bindCondNode(c.right, names, values)
		if err != nil {
			return nil, err
		}
		return &condAnd{left: l, right: r}, nil
	case *condNot:
		inner, err := bindCondNode(c.inner, names, values)
		if err != nil {
			return nil, err
		}
		return &condNot{inner: inner}, nil
	case *condCmp:
		l, err := bindOperand(c.left, names, values)
		if err != nil {
			return nil, err
		}
		r, err := bindOperand(c.right, names, values)
		if err != nil {
			return nil, err
		}
		return &condCmp{op: c.op, left: l, right: r}, nil
	case *condBetween:
		v, err := bindOperand(c.val, names, values)
		if err != nil {
			return nil, err
		}
		lo, err := bindOperand(c.lo, names, values)
		if err != nil {
			return nil, err
		}
		hi, err := bindOperand(c.hi, names, values)
		if err != nil {
			return nil, err
		}
		return &condBetween{val: v, lo: lo, hi: hi}, nil
	case *condIn:
		v, err := bindOperand(c.val, names, values)
		if err != nil {
			return nil, err
		}
		list := make([]Operand, len(c.list))
		for i, item := range c.list {
			list[i], err = bindOperand(item, names, values)
			if err != nil {
				return nil, err
			}
		}
		return &condIn{val: v, list: list}, nil
	case *condAttrExists:
		p, err := bindDocPath(c.path, names)
		if err != nil {
			return nil, err
		}
		return &condAttrExists{path: p}, nil
	case *condAttrNotExists:
		p, err := bindDocPath(c.path, names)
		if err != nil {
			return nil, err
		}
		return &condAttrNotExists{path: p}, nil
	case *condAttrType:
		p, err := bindDocPath(c.path, names)
		if err != nil {
			return nil, err
		}
		wt, err := bindOperand(c.wantType, names, values)
		if err != nil {
			return nil, err
		}
		return &condAttrType{path: p, wantType: wt}, nil
	case *condBeginsWith:
		p, err := bindDocPath(c.path, names)
		if err != nil {
			return nil, err
		}
		pf, err := bindOperand(c.prefix, names, values)
		if err != nil {
			return nil, err
		}
		return &condBeginsWith{path: p, prefix: pf}, nil
	case *condContains:
		p, err := bindDocPath(c.path, names)
		if err != nil {
			return nil, err
		}
		op, err := bindOperand(c.operand, names, values)
		if err != nil {
			return nil, err
		}
		return &condContains{path: p, operand: op}, nil
	default:
		return n, nil
	}
}

func bindOperand(op Operand, names map[string]string, values map[string]AttributeValue) (Operand, error) {
	switch o := op.(type) {
	case *opPath:
		p, err := bindDocPath(o.path, names)
		if err != nil {
			return nil, err
		}
		return &opPath{path: p}, nil
	case *opSize:
		p, err := bindDocPath(o.path, names)
		if err != nil {
			return nil, err
		}
		return &opSize{path: p}, nil
	case *opValAlias:
		av, err := ResolveAttrValue(o.alias, values)
		if err != nil {
			return nil, err
		}
		return &opVal{val: av}, nil
	default:
		return op, nil
	}
}

func (p *exprParser) parseOr() (CondNode, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.consumeKeyword("OR") {
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = &condOr{left: left, right: right}
	}
	return left, nil
}

func (p *exprParser) parseAnd() (CondNode, error) {
	left, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for p.consumeKeyword("AND") {
		right, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		left = &condAnd{left: left, right: right}
	}
	return left, nil
}

func (p *exprParser) parseNot() (CondNode, error) {
	if p.consumeKeyword("NOT") {
		inner, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return &condNot{inner: inner}, nil
	}
	return p.parseCondPrimary()
}

func (p *exprParser) parseCondPrimary() (CondNode, error) {
	if p.peek().kind == tokLParen {
		p.next()
		inner, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		if closeTok := p.next(); closeTok.kind != tokRParen {
			return nil, validationErr(fmt.Sprintf("Expected ')' at position %d", closeTok.pos))
		}
		return inner, nil
	}

	// Check boolean functions (attribute_exists, attribute_not_exists, attribute_type, begins_with, contains).
	if p.peek().kind == tokIdent && p.pos+1 < len(p.toks) && p.toks[p.pos+1].kind == tokLParen {
		fnName := strings.ToLower(p.peek().val)
		switch fnName {
		case "attribute_exists", "attribute_not_exists", "attribute_type", "begins_with", "contains":
			p.next() // ident
			p.next() // (
			path, err := p.parsePathTemplate()
			if err != nil {
				return nil, err
			}
			switch fnName {
			case "attribute_exists":
				if closeTok := p.next(); closeTok.kind != tokRParen {
					return nil, validationErr("Expected ')' after attribute_exists")
				}
				return &condAttrExists{path: path}, nil
			case "attribute_not_exists":
				if closeTok := p.next(); closeTok.kind != tokRParen {
					return nil, validationErr("Expected ')' after attribute_not_exists")
				}
				return &condAttrNotExists{path: path}, nil
			default:
				if comma := p.next(); comma.kind != tokComma {
					return nil, validationErr(fmt.Sprintf("Expected ',' in %s()", fnName))
				}
				arg, err := p.parseOperand()
				if err != nil {
					return nil, err
				}
				if closeTok := p.next(); closeTok.kind != tokRParen {
					return nil, validationErr(fmt.Sprintf("Expected ')' after %s()", fnName))
				}
				switch fnName {
				case "attribute_type":
					return &condAttrType{path: path, wantType: arg}, nil
				case "begins_with":
					return &condBeginsWith{path: path, prefix: arg}, nil
				case "contains":
					return &condContains{path: path, operand: arg}, nil
				}
			}
		}
	}

	left, err := p.parseOperand()
	if err != nil {
		return nil, err
	}

	if p.consumeKeyword("BETWEEN") {
		lo, err := p.parseOperand()
		if err != nil {
			return nil, err
		}
		if !p.consumeKeyword("AND") {
			return nil, validationErr("Expected AND in BETWEEN expression")
		}
		hi, err := p.parseOperand()
		if err != nil {
			return nil, err
		}
		return &condBetween{val: left, lo: lo, hi: hi}, nil
	}

	if p.consumeKeyword("IN") {
		if lp := p.next(); lp.kind != tokLParen {
			return nil, validationErr("Expected '(' after IN")
		}
		var list []Operand
		for {
			op, err := p.parseOperand()
			if err != nil {
				return nil, err
			}
			list = append(list, op)
			if p.peek().kind == tokComma {
				p.next()
				continue
			}
			break
		}
		if rp := p.next(); rp.kind != tokRParen {
			return nil, validationErr("Expected ')' closing IN list")
		}
		return &condIn{val: left, list: list}, nil
	}

	opTok := p.next()
	var cmpOp string
	switch opTok.kind {
	case tokEq:
		cmpOp = "="
	case tokNe:
		cmpOp = "<>"
	case tokLt:
		cmpOp = "<"
	case tokLe:
		cmpOp = "<="
	case tokGt:
		cmpOp = ">"
	case tokGe:
		cmpOp = ">="
	default:
		return nil, validationErr(fmt.Sprintf("Expected comparison operator at position %d, got %q", opTok.pos, opTok.val))
	}
	right, err := p.parseOperand()
	if err != nil {
		return nil, err
	}
	return &condCmp{op: cmpOp, left: left, right: right}, nil
}

func (p *exprParser) parseOperand() (Operand, error) {
	t := p.peek()
	if t.kind == tokValAlias {
		p.next()
		return &opValAlias{alias: t.val}, nil
	}
	if t.kind == tokIdent && strings.EqualFold(t.val, "size") && p.pos+1 < len(p.toks) && p.toks[p.pos+1].kind == tokLParen {
		p.next() // size
		p.next() // (
		path, err := p.parsePathTemplate()
		if err != nil {
			return nil, err
		}
		if rp := p.next(); rp.kind != tokRParen {
			return nil, validationErr("Expected ')' after size()")
		}
		return &opSize{path: path}, nil
	}
	path, err := p.parsePathTemplate()
	if err != nil {
		return nil, err
	}
	return &opPath{path: path}, nil
}

// --- KeyConditionExpression ---

// ParsedKeyCondition represents `pk = :pk [AND sk_cond]`.
type ParsedKeyCondition struct {
	PKName  string
	PKValue AttributeValue
	HasSK   bool
	SKName  string
	SKOp    string // "=", "<", "<=", ">", ">=", "BETWEEN", "begins_with"
	SKVal1  AttributeValue
	SKVal2  AttributeValue // for BETWEEN
}

// ParseKeyConditionExpression parses DynamoDB KeyConditionExpression against pkName/skName.
func ParseKeyConditionExpression(expr, pkName, skName string, names map[string]string, values map[string]AttributeValue) (*ParsedKeyCondition, error) {
	return defaultCaches.ParseKeyConditionExpression(expr, pkName, skName, names, values)
}

// ParseKeyConditionExpression parses DynamoDB KeyConditionExpression using c's LRU cache.
func (c *ParserCaches) ParseKeyConditionExpression(expr, pkName, skName string, names map[string]string, values map[string]AttributeValue) (*ParsedKeyCondition, error) {
	if strings.TrimSpace(expr) == "" {
		return nil, validationErr("KeyConditionExpression is required")
	}
	tmpl, err := c.parseConditionTemplate(expr)
	if err != nil {
		return nil, err
	}
	cond, err := bindCondNode(tmpl, names, values)
	if err != nil {
		return nil, err
	}

	var clauses []CondNode
	switch cn := cond.(type) {
	case *condAnd:
		clauses = flattenAnd(cn)
	default:
		clauses = []CondNode{cond}
	}

	out := &ParsedKeyCondition{}
	for _, cl := range clauses {
		switch node := cl.(type) {
		case *condCmp:
			name, val, swapped, err := extractKeyCmp(node)
			if err != nil {
				return nil, err
			}
			op := node.op
			if swapped {
				op = flipCmpOp(op)
			}
			if name == pkName {
				if op != "=" {
					return nil, validationErr("Query key condition on partition key must use '='")
				}
				out.PKName = name
				out.PKValue = val
			} else if skName != "" && name == skName {
				if out.HasSK {
					return nil, validationErr("Multiple sort key conditions in KeyConditionExpression")
				}
				out.HasSK = true
				out.SKName = name
				out.SKOp = op
				out.SKVal1 = val
			} else {
				return nil, validationErr(fmt.Sprintf("KeyConditionExpression references non-key attribute %q", name))
			}
		case *condBetween:
			lp, ok := node.val.(*opPath)
			if !ok || len(lp.path) != 1 || lp.path[0].IsIndex {
				return nil, validationErr("Invalid BETWEEN target in KeyConditionExpression")
			}
			v1, ok1 := node.lo.(*opVal)
			v2, ok2 := node.hi.(*opVal)
			if !ok1 || !ok2 {
				return nil, validationErr("BETWEEN bounds in KeyConditionExpression must be expression values")
			}
			if lp.path[0].Attr != skName {
				return nil, validationErr("BETWEEN is only supported on sort key in KeyConditionExpression")
			}
			out.HasSK = true
			out.SKName = skName
			out.SKOp = "BETWEEN"
			out.SKVal1 = v1.val
			out.SKVal2 = v2.val
		case *condBeginsWith:
			if len(node.path) != 1 || node.path[0].IsIndex || node.path[0].Attr != skName {
				return nil, validationErr("begins_with in KeyConditionExpression must target sort key")
			}
			v, ok := node.prefix.(*opVal)
			if !ok {
				return nil, validationErr("begins_with prefix must be an expression value")
			}
			out.HasSK = true
			out.SKName = skName
			out.SKOp = "begins_with"
			out.SKVal1 = v.val
		default:
			return nil, validationErr("Unsupported clause in KeyConditionExpression")
		}
	}
	if out.PKName == "" {
		return nil, validationErr("KeyConditionExpression must include partition key equality condition")
	}
	return out, nil
}

func flattenAnd(c *condAnd) []CondNode {
	var out []CondNode
	if la, ok := c.left.(*condAnd); ok {
		out = append(out, flattenAnd(la)...)
	} else {
		out = append(out, c.left)
	}
	if ra, ok := c.right.(*condAnd); ok {
		out = append(out, flattenAnd(ra)...)
	} else {
		out = append(out, c.right)
	}
	return out
}

func extractKeyCmp(c *condCmp) (name string, val AttributeValue, swapped bool, err error) {
	if lp, ok := c.left.(*opPath); ok {
		if rv, ok2 := c.right.(*opVal); ok2 && len(lp.path) == 1 && !lp.path[0].IsIndex {
			return lp.path[0].Attr, rv.val, false, nil
		}
	}
	if rp, ok := c.right.(*opPath); ok {
		if lv, ok2 := c.left.(*opVal); ok2 && len(rp.path) == 1 && !rp.path[0].IsIndex {
			return rp.path[0].Attr, lv.val, true, nil
		}
	}
	return "", AttributeValue{}, false, validationErr("Invalid key comparison in KeyConditionExpression")
}

func flipCmpOp(op string) string {
	switch op {
	case "<":
		return ">"
	case "<=":
		return ">="
	case ">":
		return "<"
	case ">=":
		return "<="
	default:
		return op
	}
}

// --- UpdateExpression AST ---

type UpdatePlan struct {
	Sets    []SetAction
	Removes []DocPath
	Adds    []AddDeleteAction
	Deletes []AddDeleteAction
}

type SetAction struct {
	Path DocPath
	Expr SetRHS
}

type SetRHS interface {
	EvalSet(item Item) (AttributeValue, error)
}

type setVal struct{ val AttributeValue }
type setValAlias struct{ alias string }
type setPath struct{ path DocPath }
type setArith struct {
	op          string // "+" or "-"
	left, right SetRHS
}
type setIfNotExists struct {
	path DocPath
	def  SetRHS
}
type setListAppend struct {
	first, second SetRHS
}

func (s *setValAlias) EvalSet(_ Item) (AttributeValue, error) {
	return AttributeValue{}, validationErr(fmt.Sprintf("Unbound expression attribute value %q", s.alias))
}

type AddDeleteAction struct {
	Path DocPath
	Val  AttributeValue
}

type addDeleteTemplate struct {
	path     DocPath
	valAlias string
}

type updateTemplate struct {
	sets    []SetAction
	removes []DocPath
	adds    []addDeleteTemplate
	deletes []addDeleteTemplate
}

// ParseUpdateExpression parses SET, REMOVE, ADD, and DELETE clauses in any order.
func ParseUpdateExpression(expr string, names map[string]string, values map[string]AttributeValue) (*UpdatePlan, error) {
	return defaultCaches.ParseUpdateExpression(expr, names, values)
}

// ParseUpdateExpression parses UpdateExpression using c's bounded LRU cache.
func (c *ParserCaches) ParseUpdateExpression(expr string, names map[string]string, values map[string]AttributeValue) (*UpdatePlan, error) {
	if strings.TrimSpace(expr) == "" {
		return nil, validationErr("UpdateExpression cannot be empty")
	}
	tmpl, ok := c.update.Get(expr)
	if !ok {
		var err error
		tmpl, err = parseUpdateTemplate(expr)
		if err != nil {
			return nil, err
		}
		c.update.Put(expr, tmpl)
	}
	return bindUpdatePlan(tmpl, names, values)
}

func parseUpdateTemplate(expr string) (*updateTemplate, error) {
	toks, err := tokenizeExpr(expr)
	if err != nil {
		return nil, err
	}
	p := &exprParser{toks: toks}
	tmpl := &updateTemplate{}
	seenClause := make(map[string]bool)

	for p.peek().kind != tokEOF {
		t := p.next()
		if t.kind != tokIdent {
			return nil, validationErr(fmt.Sprintf("Expected UPDATE clause keyword at position %d, got %q", t.pos, t.val))
		}
		kw := strings.ToUpper(t.val)
		if seenClause[kw] {
			return nil, validationErr(fmt.Sprintf("Duplicate %s section in UpdateExpression", kw))
		}
		seenClause[kw] = true

		switch kw {
		case "SET":
			for {
				path, err := p.parsePathTemplate()
				if err != nil {
					return nil, err
				}
				if eq := p.next(); eq.kind != tokEq {
					return nil, validationErr("Expected '=' in SET clause")
				}
				rhs, err := p.parseSetRHS()
				if err != nil {
					return nil, err
				}
				tmpl.sets = append(tmpl.sets, SetAction{Path: path, Expr: rhs})
				if p.peek().kind == tokComma {
					p.next()
					continue
				}
				break
			}
		case "REMOVE":
			for {
				path, err := p.parsePathTemplate()
				if err != nil {
					return nil, err
				}
				tmpl.removes = append(tmpl.removes, path)
				if p.peek().kind == tokComma {
					p.next()
					continue
				}
				break
			}
		case "ADD":
			for {
				path, err := p.parsePathTemplate()
				if err != nil {
					return nil, err
				}
				vt := p.next()
				if vt.kind != tokValAlias {
					return nil, validationErr("Expected value placeholder in ADD clause")
				}
				tmpl.adds = append(tmpl.adds, addDeleteTemplate{path: path, valAlias: vt.val})
				if p.peek().kind == tokComma {
					p.next()
					continue
				}
				break
			}
		case "DELETE":
			for {
				path, err := p.parsePathTemplate()
				if err != nil {
					return nil, err
				}
				vt := p.next()
				if vt.kind != tokValAlias {
					return nil, validationErr("Expected value placeholder in DELETE clause")
				}
				tmpl.deletes = append(tmpl.deletes, addDeleteTemplate{path: path, valAlias: vt.val})
				if p.peek().kind == tokComma {
					p.next()
					continue
				}
				break
			}
		default:
			return nil, validationErr(fmt.Sprintf("Invalid UpdateExpression clause keyword %q", t.val))
		}
	}
	return tmpl, nil
}

func bindUpdatePlan(tmpl *updateTemplate, names map[string]string, values map[string]AttributeValue) (*UpdatePlan, error) {
	plan := &UpdatePlan{
		Sets:    make([]SetAction, len(tmpl.sets)),
		Removes: make([]DocPath, len(tmpl.removes)),
		Adds:    make([]AddDeleteAction, len(tmpl.adds)),
		Deletes: make([]AddDeleteAction, len(tmpl.deletes)),
	}
	for i, sa := range tmpl.sets {
		bp, err := bindDocPath(sa.Path, names)
		if err != nil {
			return nil, err
		}
		br, err := bindSetRHS(sa.Expr, names, values)
		if err != nil {
			return nil, err
		}
		plan.Sets[i] = SetAction{Path: bp, Expr: br}
	}
	for i, rp := range tmpl.removes {
		bp, err := bindDocPath(rp, names)
		if err != nil {
			return nil, err
		}
		plan.Removes[i] = bp
	}
	for i, aa := range tmpl.adds {
		bp, err := bindDocPath(aa.path, names)
		if err != nil {
			return nil, err
		}
		av, err := ResolveAttrValue(aa.valAlias, values)
		if err != nil {
			return nil, err
		}
		plan.Adds[i] = AddDeleteAction{Path: bp, Val: av}
	}
	for i, da := range tmpl.deletes {
		bp, err := bindDocPath(da.path, names)
		if err != nil {
			return nil, err
		}
		av, err := ResolveAttrValue(da.valAlias, values)
		if err != nil {
			return nil, err
		}
		plan.Deletes[i] = AddDeleteAction{Path: bp, Val: av}
	}
	if err := checkUpdatePathOverlaps(plan); err != nil {
		return nil, err
	}
	return plan, nil
}

func bindSetRHS(rhs SetRHS, names map[string]string, values map[string]AttributeValue) (SetRHS, error) {
	switch s := rhs.(type) {
	case *setValAlias:
		av, err := ResolveAttrValue(s.alias, values)
		if err != nil {
			return nil, err
		}
		return &setVal{val: av}, nil
	case *setPath:
		bp, err := bindDocPath(s.path, names)
		if err != nil {
			return nil, err
		}
		return &setPath{path: bp}, nil
	case *setArith:
		l, err := bindSetRHS(s.left, names, values)
		if err != nil {
			return nil, err
		}
		r, err := bindSetRHS(s.right, names, values)
		if err != nil {
			return nil, err
		}
		return &setArith{op: s.op, left: l, right: r}, nil
	case *setIfNotExists:
		bp, err := bindDocPath(s.path, names)
		if err != nil {
			return nil, err
		}
		def, err := bindSetRHS(s.def, names, values)
		if err != nil {
			return nil, err
		}
		return &setIfNotExists{path: bp, def: def}, nil
	case *setListAppend:
		f, err := bindSetRHS(s.first, names, values)
		if err != nil {
			return nil, err
		}
		sec, err := bindSetRHS(s.second, names, values)
		if err != nil {
			return nil, err
		}
		return &setListAppend{first: f, second: sec}, nil
	default:
		return rhs, nil
	}
}

func checkUpdatePathOverlaps(plan *UpdatePlan) error {
	var all []DocPath
	for _, s := range plan.Sets {
		all = append(all, s.Path)
	}
	all = append(all, plan.Removes...)
	for _, a := range plan.Adds {
		all = append(all, a.Path)
	}
	for _, d := range plan.Deletes {
		all = append(all, d.Path)
	}
	for i := 0; i < len(all); i++ {
		for j := i + 1; j < len(all); j++ {
			if docPathsOverlap(all[i], all[j]) {
				return validationErr("Invalid UpdateExpression: Two document paths overlap with each other; must remove or rewrite one of these paths")
			}
		}
	}
	return nil
}

func docPathsOverlap(a, b DocPath) bool {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if a[i] != b[i] {
			return false
		}
	}
	return n > 0
}

// ValidateExpressionAliases ensures every key in ExpressionAttributeNames and
// ExpressionAttributeValues is referenced in at least one of exprs.
func ValidateExpressionAliases(names map[string]string, values map[string]AttributeValue, exprs ...string) error {
	if len(names) == 0 && len(values) == 0 {
		return nil
	}
	usedNames := make(map[string]bool, len(names))
	usedValues := make(map[string]bool, len(values))
	for _, expr := range exprs {
		if strings.TrimSpace(expr) == "" {
			continue
		}
		toks, err := tokenizeExpr(expr)
		if err != nil {
			continue
		}
		for _, tok := range toks {
			switch tok.kind {
			case tokNameAlias:
				usedNames[tok.val] = true
			case tokValAlias:
				usedValues[tok.val] = true
			}
		}
	}
	for k := range names {
		if !usedNames[k] {
			return validationErr(fmt.Sprintf("Value provided in ExpressionAttributeNames unused in expressions: keys: {%s}", k))
		}
	}
	for k := range values {
		if !usedValues[k] {
			return validationErr(fmt.Sprintf("Value provided in ExpressionAttributeValues unused in expressions: keys: {%s}", k))
		}
	}
	return nil
}

// CondNodeTopLevelAttrs returns all top-level attribute names referenced by node.
func CondNodeTopLevelAttrs(node CondNode) []string {
	if node == nil {
		return nil
	}
	var out []string
	var collectOp func(op Operand)
	collectOp = func(op Operand) {
		switch o := op.(type) {
		case *opPath:
			if len(o.path) > 0 && !o.path[0].IsIndex {
				out = append(out, o.path[0].Attr)
			}
		case *opSize:
			if len(o.path) > 0 && !o.path[0].IsIndex {
				out = append(out, o.path[0].Attr)
			}
		}
	}
	var walk func(n CondNode)
	walk = func(n CondNode) {
		switch c := n.(type) {
		case *condOr:
			walk(c.left)
			walk(c.right)
		case *condAnd:
			walk(c.left)
			walk(c.right)
		case *condNot:
			walk(c.inner)
		case *condCmp:
			collectOp(c.left)
			collectOp(c.right)
		case *condBetween:
			collectOp(c.val)
			collectOp(c.lo)
			collectOp(c.hi)
		case *condIn:
			collectOp(c.val)
			for _, x := range c.list {
				collectOp(x)
			}
		case *condAttrExists:
			if len(c.path) > 0 && !c.path[0].IsIndex {
				out = append(out, c.path[0].Attr)
			}
		case *condAttrNotExists:
			if len(c.path) > 0 && !c.path[0].IsIndex {
				out = append(out, c.path[0].Attr)
			}
		case *condAttrType:
			if len(c.path) > 0 && !c.path[0].IsIndex {
				out = append(out, c.path[0].Attr)
			}
			collectOp(c.wantType)
		case *condBeginsWith:
			if len(c.path) > 0 && !c.path[0].IsIndex {
				out = append(out, c.path[0].Attr)
			}
			collectOp(c.prefix)
		case *condContains:
			if len(c.path) > 0 && !c.path[0].IsIndex {
				out = append(out, c.path[0].Attr)
			}
			collectOp(c.operand)
		}
	}
	walk(node)
	return out
}

func (p *exprParser) parseSetRHS() (SetRHS, error) {
	left, err := p.parseSetTerm()
	if err != nil {
		return nil, err
	}
	for p.peek().kind == tokPlus || p.peek().kind == tokMinus {
		opTok := p.next()
		right, err := p.parseSetTerm()
		if err != nil {
			return nil, err
		}
		left = &setArith{op: opTok.val, left: left, right: right}
	}
	return left, nil
}

func (p *exprParser) parseSetTerm() (SetRHS, error) {
	t := p.peek()
	if t.kind == tokValAlias {
		p.next()
		return &setValAlias{alias: t.val}, nil
	}
	if t.kind == tokIdent && p.pos+1 < len(p.toks) && p.toks[p.pos+1].kind == tokLParen {
		fn := strings.ToLower(t.val)
		switch fn {
		case "if_not_exists":
			p.next()
			p.next()
			path, err := p.parsePathTemplate()
			if err != nil {
				return nil, err
			}
			if c := p.next(); c.kind != tokComma {
				return nil, validationErr("Expected ',' in if_not_exists()")
			}
			def, err := p.parseSetRHS()
			if err != nil {
				return nil, err
			}
			if rp := p.next(); rp.kind != tokRParen {
				return nil, validationErr("Expected ')' after if_not_exists()")
			}
			return &setIfNotExists{path: path, def: def}, nil
		case "list_append":
			p.next()
			p.next()
			first, err := p.parseSetRHS()
			if err != nil {
				return nil, err
			}
			if c := p.next(); c.kind != tokComma {
				return nil, validationErr("Expected ',' in list_append()")
			}
			second, err := p.parseSetRHS()
			if err != nil {
				return nil, err
			}
			if rp := p.next(); rp.kind != tokRParen {
				return nil, validationErr("Expected ')' after list_append()")
			}
			return &setListAppend{first: first, second: second}, nil
		}
	}
	path, err := p.parsePathTemplate()
	if err != nil {
		return nil, err
	}
	return &setPath{path: path}, nil
}

// ParseProjectionPaths parses ProjectionExpression into a slice of DocPaths.
func ParseProjectionPaths(expr string, names map[string]string) ([]DocPath, error) {
	return defaultCaches.ParseProjectionPaths(expr, names)
}

// ParseProjectionPaths parses ProjectionExpression using c's bounded LRU cache.
func (c *ParserCaches) ParseProjectionPaths(expr string, names map[string]string) ([]DocPath, error) {
	if strings.TrimSpace(expr) == "" {
		return nil, nil
	}
	tmpl, ok := c.proj.Get(expr)
	if !ok {
		toks, err := tokenizeExpr(expr)
		if err != nil {
			return nil, err
		}
		p := &exprParser{toks: toks}
		var paths []DocPath
		for {
			path, err := p.parsePathTemplate()
			if err != nil {
				return nil, err
			}
			paths = append(paths, path)
			if p.peek().kind == tokComma {
				p.next()
				continue
			}
			break
		}
		if p.peek().kind != tokEOF {
			return nil, validationErr("Unexpected token in ProjectionExpression")
		}
		tmpl = paths
		c.proj.Put(expr, tmpl)
	}
	out := make([]DocPath, len(tmpl))
	for i, tp := range tmpl {
		bp, err := bindDocPath(tp, names)
		if err != nil {
			return nil, err
		}
		out[i] = bp
	}
	return out, nil
}
