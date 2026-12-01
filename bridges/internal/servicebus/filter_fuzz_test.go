package servicebus

import (
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
)

// Exact in-Go GCP Pub/Sub subscription filter parser & evaluator supporting:
// `=`, `!=`, `hasPrefix`, `attributes:k`, `NOT`, `AND`, `OR`, `()`.
type sbPSNode interface {
	eval(attrs map[string]string) bool
}

type sbPSPresence struct{ key string }

func (n sbPSPresence) eval(attrs map[string]string) bool {
	_, ok := attrs[n.key]
	return ok
}

type sbPSCmp struct {
	key string
	op  string
	val string
}

func (n sbPSCmp) eval(attrs map[string]string) bool {
	v, ok := attrs[n.key]
	if !ok {
		return false
	}
	if n.op == "=" {
		return v == n.val
	}
	return v != n.val
}

type sbPSPrefix struct {
	key    string
	prefix string
}

func (n sbPSPrefix) eval(attrs map[string]string) bool {
	v, ok := attrs[n.key]
	return ok && strings.HasPrefix(v, n.prefix)
}

type sbPSNot struct{ inner sbPSNode }

func (n sbPSNot) eval(attrs map[string]string) bool {
	return !n.inner.eval(attrs)
}

type sbPSBool struct {
	op    string
	left  sbPSNode
	right sbPSNode
}

func (n sbPSBool) eval(attrs map[string]string) bool {
	if n.op == "AND" {
		return n.left.eval(attrs) && n.right.eval(attrs)
	}
	return n.left.eval(attrs) || n.right.eval(attrs)
}

type sbPSTok struct {
	kind string
	lit  string
}

func tokenizeSBPubSubFilter(s string) ([]sbPSTok, error) {
	var out []sbPSTok
	i := 0
	for i < len(s) {
		c := s[i]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			i++
			continue
		}
		switch c {
		case '(', ')', ',', ':', '.', '=':
			out = append(out, sbPSTok{kind: string(c), lit: string(c)})
			i++
		case '!':
			if i+1 >= len(s) || s[i+1] != '=' {
				return nil, fmt.Errorf("unexpected '!' at %d", i)
			}
			out = append(out, sbPSTok{kind: "!=", lit: "!="})
			i += 2
		case '"':
			j := i + 1
			escaped := false
			closed := false
			for j < len(s) {
				ch := s[j]
				if escaped {
					escaped = false
					j++
					continue
				}
				if ch == '\\' {
					escaped = true
					j++
					continue
				}
				if ch == '"' {
					j++
					closed = true
					break
				}
				j++
			}
			if !closed {
				return nil, fmt.Errorf("unterminated string at %d", i)
			}
			unq, err := strconv.Unquote(s[i:j])
			if err != nil {
				return nil, fmt.Errorf("invalid string literal %s: %w", s[i:j], err)
			}
			out = append(out, sbPSTok{kind: "STR", lit: unq})
			i = j
		default:
			if isSBPSIdentChar(c) {
				start := i
				for i < len(s) && isSBPSIdentChar(s[i]) {
					i++
				}
				out = append(out, sbPSTok{kind: "ID", lit: s[start:i]})
				continue
			}
			return nil, fmt.Errorf("unexpected char %q at %d", c, i)
		}
	}
	out = append(out, sbPSTok{kind: "EOF"})
	return out, nil
}

func isSBPSIdentChar(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-'
}

type sbPSParser struct {
	toks []sbPSTok
	pos  int
}

func (p *sbPSParser) peek() sbPSTok {
	if p.pos >= len(p.toks) {
		return sbPSTok{kind: "EOF"}
	}
	return p.toks[p.pos]
}

func (p *sbPSParser) next() sbPSTok {
	t := p.peek()
	if p.pos < len(p.toks) {
		p.pos++
	}
	return t
}

func parseSBPubSubFilter(expr string) (sbPSNode, error) {
	if strings.TrimSpace(expr) == "" {
		return nil, nil
	}
	toks, err := tokenizeSBPubSubFilter(expr)
	if err != nil {
		return nil, err
	}
	p := &sbPSParser{toks: toks}
	node, err := p.parseOr()
	if err != nil {
		return nil, err
	}
	if p.peek().kind != "EOF" {
		return nil, fmt.Errorf("unexpected trailing token %q", p.peek().lit)
	}
	return node, nil
}

func (p *sbPSParser) parseOr() (sbPSNode, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.peek().kind == "ID" && p.peek().lit == "OR" {
		p.next()
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = sbPSBool{op: "OR", left: left, right: right}
	}
	return left, nil
}

func (p *sbPSParser) parseAnd() (sbPSNode, error) {
	left, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for p.peek().kind == "ID" && p.peek().lit == "AND" {
		p.next()
		right, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		left = sbPSBool{op: "AND", left: left, right: right}
	}
	return left, nil
}

func (p *sbPSParser) parseNot() (sbPSNode, error) {
	if p.peek().kind == "ID" && p.peek().lit == "NOT" {
		p.next()
		inner, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return sbPSNot{inner: inner}, nil
	}
	return p.parsePrimary()
}

func (p *sbPSParser) parsePrimary() (sbPSNode, error) {
	t := p.peek()
	switch t.kind {
	case "(":
		p.next()
		inner, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		if p.next().kind != ")" {
			return nil, fmt.Errorf("expected ')'")
		}
		return inner, nil
	case "ID":
		if t.lit == "hasPrefix" {
			p.next()
			if p.next().kind != "(" {
				return nil, fmt.Errorf("expected '(' after hasPrefix")
			}
			if tok := p.next(); tok.kind != "ID" || tok.lit != "attributes" {
				return nil, fmt.Errorf("expected attributes in hasPrefix")
			}
			if p.next().kind != "." {
				return nil, fmt.Errorf("expected '.' in hasPrefix")
			}
			keyTok := p.next()
			if keyTok.kind != "ID" && keyTok.kind != "STR" {
				return nil, fmt.Errorf("expected attr key in hasPrefix")
			}
			if p.next().kind != "," {
				return nil, fmt.Errorf("expected ',' in hasPrefix")
			}
			valTok := p.next()
			if valTok.kind != "STR" {
				return nil, fmt.Errorf("expected string literal in hasPrefix")
			}
			if p.next().kind != ")" {
				return nil, fmt.Errorf("expected ')' closing hasPrefix")
			}
			return sbPSPrefix{key: keyTok.lit, prefix: valTok.lit}, nil
		}
		if t.lit == "attributes" {
			p.next()
			sep := p.next()
			switch sep.kind {
			case ":":
				keyTok := p.next()
				if keyTok.kind != "ID" && keyTok.kind != "STR" {
					return nil, fmt.Errorf("expected attribute name after ':'")
				}
				return sbPSPresence{key: keyTok.lit}, nil
			case ".":
				keyTok := p.next()
				if keyTok.kind != "ID" && keyTok.kind != "STR" {
					return nil, fmt.Errorf("expected attribute name after '.'")
				}
				opTok := p.next()
				if opTok.kind != "=" && opTok.kind != "!=" {
					return nil, fmt.Errorf("expected '=' or '!=', got %q", opTok.lit)
				}
				valTok := p.next()
				if valTok.kind != "STR" {
					return nil, fmt.Errorf("expected string literal value")
				}
				return sbPSCmp{key: keyTok.lit, op: opTok.kind, val: valTok.lit}, nil
			default:
				return nil, fmt.Errorf("expected ':' or '.' after attributes")
			}
		}
		return nil, fmt.Errorf("unexpected identifier %q", t.lit)
	default:
		return nil, fmt.Errorf("unexpected token %q", t.lit)
	}
}

func evalSBPubSubFilter(expr string, psAttrs map[string]string) (bool, error) {
	if strings.TrimSpace(expr) == "" {
		return true, nil
	}
	node, err := parseSBPubSubFilter(expr)
	if err != nil {
		return false, err
	}
	if node == nil {
		return true, nil
	}
	return node.eval(psAttrs), nil
}

func TestServiceBusSQLLikeEscapeUnquoteAndAction(t *testing.T) {
	// LIKE ... ESCAPE '...' and '' quote unescaping.
	msg := Message{
		AppProperties: map[string]any{
			"name": "O'Neil",
			"rate": "100%_ok",
		},
	}
	if !MatchesRule(RuleMeta{FilterType: RuleFilterSql, SqlFilter: "name = 'O''Neil'"}, msg) {
		t.Fatal("expected '' quote unescaping match")
	}
	if !MatchesRule(RuleMeta{FilterType: RuleFilterSql, SqlFilter: `rate LIKE '100\%\_ok' ESCAPE '\'`}, msg) {
		t.Fatal("expected LIKE ... ESCAPE '\\' to match literal % and _")
	}
	if MatchesRule(RuleMeta{FilterType: RuleFilterSql, SqlFilter: `rate LIKE '100\%\_ok' ESCAPE '\'`}, Message{
		AppProperties: map[string]any{"rate": "100xxok"},
	}) {
		t.Fatal("escaped % and _ must not act as wildcards")
	}

	// SqlRuleAction SET / REMOVE.
	updated, err := ApplySQLRuleAction(`SET tier = 'gold'; SET score = score + 5; SET sys.Label = 'O''Neil'; REMOVE temp`, Message{
		AppProperties: map[string]any{"score": int64(10), "temp": "dropme"},
	})
	if err != nil {
		t.Fatalf("ApplySQLRuleAction: %v", err)
	}
	if updated.AppProperties["tier"] != "gold" || updated.AppProperties["score"] != int64(15) || updated.Properties.Label != "O'Neil" {
		t.Fatalf("unexpected action result: %+v", updated)
	}
	if _, exists := updated.AppProperties["temp"]; exists {
		t.Fatal("expected REMOVE temp to delete property")
	}

	// Reject OR, NOT, parens, <>, !=, <, >, and numeric equality in CompileSQLFilterToPubSub.
	rejectCases := []string{
		"a = '1' OR b = '2'",
		"(a = 'x')",
		"NOT a = 'x'",
		"a <> 'x'",
		"a != 'x'",
		"a < 'z'",
		"a > 'a'",
		"x = 10",
		"x = '10'",
		"x = '10.0'",
	}
	for _, tc := range rejectCases {
		if got := CompileSQLFilterToPubSub(tc); got != "" {
			t.Fatalf("CompileSQLFilterToPubSub(%q) = %q, want \"\"", tc, got)
		}
	}
}

func FuzzFilterPushdownSoundness(f *testing.F) {
	seeds := []struct {
		sql     string
		label   string
		propKey string
		propVal string
		numVal  float64
		hasNum  bool
	}{
		{"a = 'x' OR b = 'y'", "Order", "a", "x", 0, false},
		{"(a = 'x' AND b = 'y')", "Order", "a", "x", 0, false},
		{"NOT a = 'x'", "Order", "a", "y", 0, false},
		{"x = '10'", "", "x", "10.0", 10.0, true},
		{"x = 10", "", "x", "10.0", 10.0, true},
		{"x <> 'a'", "", "x", "b", 0, false},
		{"x != 'a'", "", "x", "b", 0, false},
		{"x > 'a'", "", "x", "b", 0, false},
		{"x < 'z'", "", "x", "b", 0, false},
		{"region IN ('us', 'eu')", "", "region", "eu", 0, false},
		{"region IS NULL", "", "other", "1", 0, false},
		{"region IS NOT NULL", "", "region", "us", 0, false},
		{"sys.Subject = 'OrderCreated' AND user.region = 'eu'", "OrderCreated", "region", "eu", 0, false},
		{"name = 'O''Neil'", "", "name", "O'Neil", 0, false},
		{"s LIKE '100\\%' ESCAPE '\\'", "", "s", "100%", 0, false},
	}
	for _, s := range seeds {
		f.Add(s.sql, s.label, s.propKey, s.propVal, s.numVal, s.hasNum)
	}

	f.Fuzz(func(t *testing.T, sqlExpr, label, propKey, propVal string, numVal float64, hasNum bool) {
		msg := Message{
			Properties: BrokerProperties{
				Label:         label,
				Subject:       label,
				CorrelationId: propVal,
				MessageId:     "m-1",
			},
			AppProperties: map[string]any{},
		}
		if propKey != "" {
			if hasNum {
				msg.AppProperties[propKey] = numVal
			} else {
				msg.AppProperties[propKey] = propVal
			}
		}

		exprs := []string{sqlExpr}
		if propKey != "" {
			escaped := strings.ReplaceAll(propVal, "'", "''")
			exprs = append(exprs,
				fmt.Sprintf("%s = '%s'", propKey, escaped),
				fmt.Sprintf("%s IN ('%s', 'alt')", propKey, escaped),
				fmt.Sprintf("%s IS NULL", propKey),
				fmt.Sprintf("%s IS NOT NULL", propKey),
				fmt.Sprintf("%s = '%s' OR sys.Subject = 'x'", propKey, escaped),
			)
		}

		for _, expr := range exprs {
			compiled := CompileSQLFilterToPubSub(expr)
			if compiled == "" {
				continue
			}
			if len(compiled) > 256 {
				t.Fatalf("compiled filter exceeded 256 bytes (%d): %q", len(compiled), compiled)
			}
			_, psAttrs, _ := encodeMessageToPubSub(msg, codec.SchemaModeBilingualNative)
			psMatch, err := evalSBPubSubFilter(compiled, psAttrs)
			if err != nil {
				t.Fatalf("CompileSQLFilterToPubSub(%q) emitted invalid Pub/Sub filter %q: %v", expr, compiled, err)
			}
			fullMatch := MatchesRule(RuleMeta{FilterType: RuleFilterSql, SqlFilter: expr}, msg)
			if fullMatch && !psMatch {
				t.Fatalf("FALSE NEGATIVE: sql=%q msg=%+v compiled=%q psAttrs=%+v", expr, msg, compiled, psAttrs)
			}
		}
	})
}
