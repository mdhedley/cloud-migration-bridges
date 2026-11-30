package observe

import (
	"encoding/json"
	"net/http"
	"sort"
	"strings"
	"unicode"
)

var ddbExprKeywords = map[string]bool{
	"SET": true, "REMOVE": true, "ADD": true, "DELETE": true,
	"AND": true, "OR": true, "NOT": true, "BETWEEN": true, "IN": true,
}

var ddbExprBuiltins = map[string]bool{
	"attribute_exists": true, "attribute_not_exists": true, "attribute_type": true,
	"begins_with": true, "contains": true, "size": true,
	"if_not_exists": true, "list_append": true,
}

// SkeletonizeDynamoDB extracts normalized, zero-PII expression AST skeletons and
// sorted lowercase header keys from a DynamoDB JSON request.
func SkeletonizeDynamoDB(_ string, body []byte, headers http.Header) (exprSkeletons []string, headerKeys []string) {
	headerKeys = extractHeaderKeys(headers)
	if len(body) == 0 {
		return nil, headerKeys
	}
	var obj map[string]any
	if err := json.Unmarshal(body, &obj); err != nil {
		return nil, headerKeys
	}

	exprFields := []string{
		"KeyConditionExpression",
		"FilterExpression",
		"ConditionExpression",
		"UpdateExpression",
		"ProjectionExpression",
	}
	for _, field := range exprFields {
		if raw, ok := obj[field].(string); ok && strings.TrimSpace(raw) != "" {
			exprSkeletons = append(exprSkeletons, field+":"+SkeletonizeDynamoDBExpression(raw))
		}
	}
	if rawStmt, ok := obj["Statement"].(string); ok && strings.TrimSpace(rawStmt) != "" {
		exprSkeletons = append(exprSkeletons, "Statement:"+SkeletonizeCosmosSQLString(rawStmt))
	}
	if stmts, ok := obj["Statements"].([]any); ok {
		for _, item := range stmts {
			if m, ok := item.(map[string]any); ok {
				if rawStmt, ok := m["Statement"].(string); ok && strings.TrimSpace(rawStmt) != "" {
					exprSkeletons = append(exprSkeletons, "Statement:"+SkeletonizeCosmosSQLString(rawStmt))
				}
			}
		}
	}
	if txItems, ok := obj["TransactItems"].([]any); ok {
		for _, item := range txItems {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			for _, subKey := range []string{"Put", "Update", "Delete", "ConditionCheck"} {
				sub, ok := m[subKey].(map[string]any)
				if !ok {
					continue
				}
				for _, field := range exprFields {
					if raw, ok := sub[field].(string); ok && strings.TrimSpace(raw) != "" {
						exprSkeletons = append(exprSkeletons, subKey+"."+field+":"+SkeletonizeDynamoDBExpression(raw))
					}
				}
			}
		}
	}
	return exprSkeletons, headerKeys
}

// SkeletonizeDynamoDBExpression normalizes a DynamoDB expression string into a
// zero-PII AST skeleton (preserving keywords, operators, and built-ins while
// replacing all #names, :values, bare attribute paths, and literals).
func SkeletonizeDynamoDBExpression(expr string) string {
	var out strings.Builder
	n := len(expr)
	i := 0
	needSpace := false
	emit := func(tok string, spaceBefore, spaceAfter bool) {
		if spaceBefore && needSpace && out.Len() > 0 {
			out.WriteByte(' ')
		}
		out.WriteString(tok)
		needSpace = spaceAfter
	}

	for i < n {
		ch := expr[i]
		if unicode.IsSpace(rune(ch)) {
			i++
			continue
		}
		// Quoted literal
		if ch == '\'' || ch == '"' {
			q := ch
			i++
			for i < n {
				if expr[i] == '\\' && i+1 < n {
					i += 2
					continue
				}
				if expr[i] == q {
					i++
					break
				}
				i++
			}
			emit("'?'", true, true)
			continue
		}
		// Expression attribute name placeholder (#name)
		if ch == '#' {
			i++
			for i < n && (isIdentChar(expr[i])) {
				i++
			}
			emit("#attr", true, true)
			continue
		}
		// Expression attribute value placeholder (:val)
		if ch == ':' {
			i++
			for i < n && (isIdentChar(expr[i])) {
				i++
			}
			emit(":val", true, true)
			continue
		}
		// Multi-char operators
		if i+1 < n {
			two := expr[i : i+2]
			if two == "<>" || two == "<=" || two == ">=" {
				emit(two, true, true)
				i += 2
				continue
			}
		}
		// Single-char punctuation/operators
		switch ch {
		case '(':
			emit("(", false, false)
			i++
			continue
		case ')':
			emit(")", false, true)
			i++
			continue
		case ',':
			emit(",", false, true)
			i++
			continue
		case '[':
			// Consume index digits cleanly
			i++
			for i < n && expr[i] != ']' {
				i++
			}
			if i < n && expr[i] == ']' {
				i++
			}
			emit("[#]", false, true)
			continue
		case '.':
			// Collapse dotted attribute paths (a.b.c -> #attr)
			i++
			if i < n && (expr[i] == '#' || isIdentStart(expr[i])) {
				if expr[i] == '#' {
					i++
				}
				for i < n && isIdentChar(expr[i]) {
					i++
				}
			}
			// Keep single #attr token for dotted path
			continue
		case '=', '<', '>', '+', '-':
			emit(string(ch), true, true)
			i++
			continue
		}
		// Numeric literal
		if ch >= '0' && ch <= '9' {
			for i < n && ((expr[i] >= '0' && expr[i] <= '9') || expr[i] == '.') {
				i++
			}
			emit("0", true, true)
			continue
		}
		// Identifier / keyword / built-in function
		if isIdentStart(ch) {
			start := i
			for i < n && isIdentChar(expr[i]) {
				i++
			}
			word := expr[start:i]
			upper := strings.ToUpper(word)
			lower := strings.ToLower(word)
			// Peek for function call '('
			j := i
			for j < n && unicode.IsSpace(rune(expr[j])) {
				j++
			}
			isCall := j < n && expr[j] == '('
			switch {
			case isCall && ddbExprBuiltins[lower]:
				emit(lower, true, false)
			case ddbExprKeywords[upper]:
				emit(upper, true, true)
			default:
				emit("#attr", true, true)
			}
			continue
		}
		i++
	}
	return strings.TrimSpace(out.String())
}

var cosmosSQLKeywords = map[string]bool{
	"SELECT": true, "VALUE": true, "DISTINCT": true, "TOP": true,
	"FROM": true, "JOIN": true, "IN": true, "WHERE": true,
	"AND": true, "OR": true, "NOT": true, "BETWEEN": true, "LIKE": true,
	"GROUP": true, "BY": true, "ORDER": true, "ASC": true, "DESC": true,
	"OFFSET": true, "LIMIT": true, "AS": true, "EXISTS": true,
	"ARRAY": true, "CASE": true, "WHEN": true, "THEN": true, "ELSE": true, "END": true,
	"IS": true, "NULL": true, "TRUE": true, "FALSE": true, "OVER": true,
	"PARTITION": true, "UNDEFINED": true, "ESCAPE": true,
	// PartiQL DML/query keywords
	"INSERT": true, "INTO": true, "UPDATE": true, "SET": true, "DELETE": true,
	"REMOVE": true, "RETURNING": true, "MISSING": true,
}

// Explicit allowlist of known Cosmos DB SQL & PartiQL built-in functions.
// Non-allowlisted function calls MUST be redacted to #fn so arbitrary
// WORD(...) secrets or identifiers never leak into skeletons or captures.
var cosmosSQLBuiltins = map[string]bool{
	// Aggregates
	"COUNT": true, "SUM": true, "AVG": true, "MIN": true, "MAX": true,

	// Type checking
	"IS_DEFINED": true, "IS_NULL": true, "IS_ARRAY": true, "IS_BOOL": true,
	"IS_NUMBER": true, "IS_OBJECT": true, "IS_STRING": true, "IS_PRIMITIVE": true,
	"IS_INTEGER": true, "IS_FINITE_NUMBER": true,

	// Array & Set
	"ARRAY_CONTAINS": true, "ARRAY_CONTAINS_ANY": true, "ARRAY_CONTAINS_ALL": true,
	"ARRAY_LENGTH": true, "ARRAY_SLICE": true, "ARRAY_CONCAT": true,
	"OBJECTTOARRAY": true, "SETINTERSECT": true, "SETUNION": true,

	// String
	"CONTAINS": true, "STARTSWITH": true, "ENDSWITH": true, "STRINGEQUALS": true,
	"UPPER": true, "LOWER": true, "TRIM": true, "LTRIM": true, "RTRIM": true,
	"LENGTH": true, "CONCAT": true, "SUBSTRING": true, "INDEX_OF": true,
	"REPLACE": true, "REVERSE": true, "REPLICATE": true, "LEFT": true, "RIGHT": true,
	"SPLIT": true, "REGEXMATCH": true,

	// Conversion
	"TOSTRING": true, "NUMBER": true, "TONUMBER": true,
	"STRINGTOARRAY": true, "STRINGTOBOOLEAN": true, "STRINGTONULL": true,
	"STRINGTONUMBER": true, "STRINGTOOBJECT": true,

	// Math & Bitwise
	"ABS": true, "CEILING": true, "FLOOR": true, "ROUND": true, "TRUNC": true,
	"SQRT": true, "POWER": true, "EXP": true, "LOG": true, "LOG10": true,
	"SIGN": true, "PI": true, "SIN": true, "COS": true, "TAN": true, "COT": true,
	"ASIN": true, "ACOS": true, "ATAN": true, "ATN2": true, "DEGREES": true, "RADIANS": true,
	"INTBITAND": true, "INTBITOR": true, "INTBITXOR": true, "INTBITNOT": true,
	"INTLSHIFT": true, "INTRSHIFT": true, "INTMOD": true,
	"INTADD": true, "INTSUB": true, "INTMUL": true, "INTDIV": true,

	// Date & Time
	"GETCURRENTDATETIME": true, "GETCURRENTTIMESTAMP": true, "GETCURRENTTIMESTAMPS": true,
	"DATETIMEPART": true, "DATETIMEADD": true, "DATETIMEDIFF": true, "DATETIMEFROMPARTS": true,
	"DATETIMETOTICKS": true, "DATETIMETOTIMESTAMP": true, "TICKSTODATETIME": true, "TIMESTAMPTODATETIME": true,

	// Conditional
	"IIF": true, "COALESCE": true,

	// Spatial (explicitly allowlisted; never wildcard ST_*)
	"ST_DISTANCE": true, "ST_WITHIN": true, "ST_INTERSECTS": true,
	"ST_ISVALID": true, "ST_ISVALIDDETAILED": true,

	// Vector / Full-text
	"VECTORDISTANCE": true, "FULLTEXTCONTAINS": true, "FULLTEXTCONTAINSALL": true,
	"FULLTEXTCONTAINSANY": true, "FULLTEXTSCORE": true, "RRF": true,

	// PartiQL / DynamoDB built-ins
	"BEGINS_WITH": true, "ATTRIBUTE_EXISTS": true, "ATTRIBUTE_NOT_EXISTS": true,
	"ATTRIBUTE_TYPE": true, "SIZE": true, "CAST": true, "NULLIF": true,
	"CHAR_LENGTH": true, "CHARACTER_LENGTH": true, "OCTET_LENGTH": true, "BIT_LENGTH": true,
	"SUBSTR": true, "CURRENT_DATE": true, "UTCNOW": true,
}

// SkeletonizeCosmosSQL extracts a normalized, zero-PII SQL AST skeleton from a
// Cosmos DB SQL query request body.
func SkeletonizeCosmosSQL(body []byte) string {
	if len(body) == 0 {
		return ""
	}
	var obj struct {
		Query string `json:"query"`
	}
	if err := json.Unmarshal(body, &obj); err == nil && strings.TrimSpace(obj.Query) != "" {
		return SkeletonizeCosmosSQLString(obj.Query)
	}
	return ""
}

// SkeletonizeCosmosSQLString normalizes a Cosmos SQL / PartiQL query string into
// a zero-PII structural skeleton.
func SkeletonizeCosmosSQLString(sql string) string {
	var out strings.Builder
	n := len(sql)
	i := 0
	needSpace := false
	prevKeyword := ""
	emit := func(tok string, spaceBefore, spaceAfter bool) {
		if spaceBefore && needSpace && out.Len() > 0 {
			out.WriteByte(' ')
		}
		out.WriteString(tok)
		needSpace = spaceAfter
	}

	for i < n {
		ch := sql[i]
		if unicode.IsSpace(rune(ch)) {
			i++
			continue
		}
		// String literal
		if ch == '\'' || ch == '"' {
			q := ch
			i++
			for i < n {
				if sql[i] == '\\' && i+1 < n {
					i += 2
					continue
				}
				if sql[i] == q {
					if i+1 < n && sql[i+1] == q {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			emit("'?'", true, true)
			prevKeyword = ""
			continue
		}
		// Parameter @param
		if ch == '@' {
			i++
			for i < n && isIdentChar(sql[i]) {
				i++
			}
			emit("@p", true, true)
			prevKeyword = ""
			continue
		}
		// Two-char operators
		if i+1 < n {
			two := sql[i : i+2]
			if two == "<>" || two == "!=" || two == "<=" || two == ">=" || two == "??" || two == "||" {
				emit(two, true, true)
				i += 2
				prevKeyword = ""
				continue
			}
		}
		switch ch {
		case '(':
			emit("(", true, false)
			i++
			prevKeyword = ""
			continue
		case ')':
			emit(")", false, true)
			i++
			prevKeyword = ""
			continue
		case ',':
			emit(",", false, true)
			i++
			prevKeyword = ""
			continue
		case '[':
			i++
			for i < n && sql[i] != ']' {
				i++
			}
			if i < n && sql[i] == ']' {
				i++
			}
			emit("[#]", false, true)
			prevKeyword = ""
			continue
		case '=', '<', '>', '+', '-', '*', '/', '%', '?':
			emit(string(ch), true, true)
			i++
			prevKeyword = ""
			continue
		}
		// Numeric literal
		if ch >= '0' && ch <= '9' {
			for i < n && ((sql[i] >= '0' && sql[i] <= '9') || sql[i] == '.' || sql[i] == 'e' || sql[i] == 'E') {
				i++
			}
			emit("0", true, true)
			prevKeyword = ""
			continue
		}
		// Identifier / dotted path / function call / keyword
		if isIdentStart(ch) {
			start := i
			for i < n && isIdentChar(sql[i]) {
				i++
			}
			parts := []string{sql[start:i]}
			for i < n && sql[i] == '.' {
				i++
				if i < n && isIdentStart(sql[i]) {
					ps := i
					for i < n && isIdentChar(sql[i]) {
						i++
					}
					parts = append(parts, sql[ps:i])
				}
			}
			j := i
			for j < n && unicode.IsSpace(rune(sql[j])) {
				j++
			}
			isCall := j < n && sql[j] == '('

			if len(parts) == 1 {
				word := parts[0]
				upper := strings.ToUpper(word)
				if isCall {
					switch {
					case cosmosSQLBuiltins[upper]:
						emit(upper, true, false)
					case cosmosSQLKeywords[upper]:
						emit(upper, true, true)
					default:
						emit("#fn", true, false)
					}
					prevKeyword = ""
					continue
				}
				if cosmosSQLKeywords[upper] {
					emit(upper, true, true)
					prevKeyword = upper
					continue
				}
				if prevKeyword == "FROM" || prevKeyword == "JOIN" {
					emit("#root", true, true)
				} else {
					emit("#ident", true, true)
				}
				prevKeyword = ""
				continue
			}

			// Dotted identifier: udf.<fn>(...) vs member path c.a.b
			if strings.EqualFold(parts[0], "udf") && isCall {
				emit("udf.#fn", true, false)
			} else if isCall {
				emit("#fn", true, false)
			} else {
				emit("#ident", true, true)
			}
			prevKeyword = ""
			continue
		}
		i++
	}
	return strings.TrimSpace(out.String())
}

// PayloadSizeBucket returns a fixed-cardinality payload size bucket label.
func PayloadSizeBucket(n int) string {
	switch {
	case n <= 0:
		return "0B"
	case n <= 1024:
		return "1B-1KB"
	case n <= 16*1024:
		return "1KB-16KB"
	case n <= 64*1024:
		return "16KB-64KB"
	case n <= 1024*1024:
		return "64KB-1MB"
	default:
		return ">1MB"
	}
}

func extractHeaderKeys(h http.Header) []string {
	if len(h) == 0 {
		return nil
	}
	keys := make([]string, 0, len(h))
	for k := range h {
		keys = append(keys, strings.ToLower(k))
	}
	sort.Strings(keys)
	return keys
}

func isIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
}

func isIdentChar(c byte) bool {
	return isIdentStart(c) || (c >= '0' && c <= '9')
}
