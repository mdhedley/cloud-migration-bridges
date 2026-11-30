package awssqssns

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

type snsQueryVectorFile struct {
	SchemaVersion string `json:"schemaVersion"`
	Vectors       []struct {
		ID       string         `json:"id"`
		DSL      string         `json:"dsl"`
		SubMode  string         `json:"subMode"`
		Input    map[string]any `json:"input"`
		Expected struct {
			Status  int   `json:"status"`
			Matched *bool `json:"matched"`
		} `json:"expected"`
	} `json:"vectors"`
}

type psFilterNode interface {
	eval(attrs map[string]string) bool
}

type psPresenceNode struct{ key string }

func (n psPresenceNode) eval(attrs map[string]string) bool {
	_, ok := attrs[n.key]
	return ok
}

type psCmpNode struct {
	key string
	op  string
	val string
}

func (n psCmpNode) eval(attrs map[string]string) bool {
	v, ok := attrs[n.key]
	if !ok {
		return false
	}
	if n.op == "=" {
		return v == n.val
	}
	return v != n.val
}

type psPrefixNode struct {
	key    string
	prefix string
}

func (n psPrefixNode) eval(attrs map[string]string) bool {
	v, ok := attrs[n.key]
	return ok && strings.HasPrefix(v, n.prefix)
}

type psNotNode struct{ inner psFilterNode }

func (n psNotNode) eval(attrs map[string]string) bool {
	return !n.inner.eval(attrs)
}

type psBoolNode struct {
	op    string
	left  psFilterNode
	right psFilterNode
}

func (n psBoolNode) eval(attrs map[string]string) bool {
	if n.op == "AND" {
		return n.left.eval(attrs) && n.right.eval(attrs)
	}
	return n.left.eval(attrs) || n.right.eval(attrs)
}

type psTok struct {
	kind string
	lit  string
}

func tokenizePubSubFilter(s string) ([]psTok, error) {
	var out []psTok
	i := 0
	for i < len(s) {
		c := s[i]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			i++
			continue
		}
		switch c {
		case '(', ')', ',', ':', '.', '=':
			out = append(out, psTok{kind: string(c), lit: string(c)})
			i++
		case '!':
			if i+1 >= len(s) || s[i+1] != '=' {
				return nil, fmt.Errorf("unexpected '!' at %d", i)
			}
			out = append(out, psTok{kind: "!=", lit: "!="})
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
			out = append(out, psTok{kind: "STR", lit: unq})
			i = j
		default:
			if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
				start := i
				for i < len(s) {
					ch := s[i]
					if !((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_' || ch == '-') {
						break
					}
					i++
				}
				out = append(out, psTok{kind: "ID", lit: s[start:i]})
				continue
			}
			return nil, fmt.Errorf("unexpected char %q at %d", c, i)
		}
	}
	out = append(out, psTok{kind: "EOF"})
	return out, nil
}

type psParser struct {
	toks []psTok
	pos  int
}

func (p *psParser) peek() psTok {
	if p.pos >= len(p.toks) {
		return psTok{kind: "EOF"}
	}
	return p.toks[p.pos]
}

func (p *psParser) next() psTok {
	t := p.peek()
	if p.pos < len(p.toks) {
		p.pos++
	}
	return t
}

func evalPubSubFilter(expr string, psAttrs map[string]string) (bool, error) {
	if strings.TrimSpace(expr) == "" {
		return true, nil
	}
	toks, err := tokenizePubSubFilter(expr)
	if err != nil {
		return false, err
	}
	p := &psParser{toks: toks}
	node, err := p.parseOr()
	if err != nil {
		return false, err
	}
	if p.peek().kind != "EOF" {
		return false, fmt.Errorf("unexpected trailing token %q", p.peek().lit)
	}
	return node.eval(psAttrs), nil
}

func (p *psParser) parseOr() (psFilterNode, error) {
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
		left = psBoolNode{op: "OR", left: left, right: right}
	}
	return left, nil
}

func (p *psParser) parseAnd() (psFilterNode, error) {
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
		left = psBoolNode{op: "AND", left: left, right: right}
	}
	return left, nil
}

func (p *psParser) parseNot() (psFilterNode, error) {
	if p.peek().kind == "ID" && p.peek().lit == "NOT" {
		p.next()
		inner, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return psNotNode{inner: inner}, nil
	}
	return p.parsePrimary()
}

func (p *psParser) parsePrimary() (psFilterNode, error) {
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
			idTok := p.next()
			if idTok.kind != "ID" || idTok.lit != "attributes" || p.next().kind != "." {
				return nil, fmt.Errorf("expected attributes. in hasPrefix")
			}
			keyTok := p.next()
			if (keyTok.kind != "ID" && keyTok.kind != "STR") || p.next().kind != "," {
				return nil, fmt.Errorf("expected key and ',' in hasPrefix")
			}
			strTok := p.next()
			if strTok.kind != "STR" || p.next().kind != ")" {
				return nil, fmt.Errorf("expected string literal and ')' in hasPrefix")
			}
			return psPrefixNode{key: keyTok.lit, prefix: strTok.lit}, nil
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
				return psPresenceNode{key: keyTok.lit}, nil
			case ".":
				keyTok := p.next()
				if keyTok.kind != "ID" && keyTok.kind != "STR" {
					return nil, fmt.Errorf("expected attribute name after '.'")
				}
				opTok := p.next()
				if opTok.kind != "=" && opTok.kind != "!=" {
					return nil, fmt.Errorf("expected '=' or '!='")
				}
				valTok := p.next()
				if valTok.kind != "STR" {
					return nil, fmt.Errorf("expected string literal")
				}
				return psCmpNode{key: keyTok.lit, op: opTok.kind, val: valTok.lit}, nil
			}
		}
	}
	return nil, fmt.Errorf("unexpected token %q", t.lit)
}

func TestSNSFilterGoldenParityAndCompilePubSubSoundness(t *testing.T) {
	p := filepath.Join("..", "..", "..", "conformance", "vectors", "queries", "sns-eventbridge-pattern.golden.json")
	raw, err := os.ReadFile(p)
	if errors.Is(err, os.ErrNotExist) {
		t.Skipf("golden vector file %s not yet generated", p)
		return
	}
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	var vf snsQueryVectorFile
	if err := json.Unmarshal(raw, &vf); err != nil {
		t.Fatalf("unmarshal %s: %v", p, err)
	}

	executed := 0
	for _, vec := range vf.Vectors {
		if vec.SubMode != "sns-filter" {
			continue
		}
		executed++
		t.Run(vec.ID, func(t *testing.T) {
			var policyStr string
			if rawPol, ok := vec.Input["policy"]; ok {
				if s, ok := rawPol.(string); ok {
					policyStr = s
				} else {
					b, _ := json.Marshal(rawPol)
					policyStr = string(b)
				}
			}
			scope, _ := vec.Input["scope"].(string)
			if scope == "" {
				scope = "MessageAttributes"
			}
			var bodyStr string
			if bRaw, ok := vec.Input["messageBody"]; ok {
				if s, ok := bRaw.(string); ok {
					bodyStr = s
				} else {
					b, _ := json.Marshal(bRaw)
					bodyStr = string(b)
				}
			}
			attrs := map[string]MessageAttributeValue{}
			if rawAttrs, ok := vec.Input["messageAttributes"].(map[string]any); ok {
				for k, v := range rawAttrs {
					switch tv := v.(type) {
					case map[string]any:
						dt, _ := tv["DataType"].(string)
						if dt == "" {
							dt = "String"
						}
						sv, _ := tv["StringValue"].(string)
						attrs[k] = MessageAttributeValue{DataType: dt, StringValue: sv}
					case string:
						attrs[k] = MessageAttributeValue{DataType: "String", StringValue: tv}
					default:
						attrs[k] = MessageAttributeValue{DataType: "Number", StringValue: fmt.Sprint(tv)}
					}
				}
			}

			got := MatchesFilterPolicy(policyStr, attrs, bodyStr, scope)
			if vec.Expected.Matched != nil && got != *vec.Expected.Matched {
				t.Fatalf("MatchesFilterPolicy = %v, want %v (policy=%s)", got, *vec.Expected.Matched, policyStr)
			}

			if compiled, ok := CompilePubSubFilterWithScope(policyStr, scope); ok {
				if len(compiled) > maxPubSubFilterBytes {
					t.Fatalf("compiled filter exceeded %d bytes: %d", maxPubSubFilterBytes, len(compiled))
				}
				psMatch, perr := evalPubSubFilter(compiled, encodeAttributes(attrs))
				if perr != nil {
					t.Fatalf("evalPubSubFilter(%q): %v", compiled, perr)
				}
				if got && !psMatch {
					t.Fatalf("soundness violation: MatchesFilterPolicy=true but PubSub=%v (%q)", psMatch, compiled)
				}
			}
		})
	}
	if executed != 100 {
		t.Fatalf("expected 100 sns-filter vectors executed, got %d", executed)
	}

	// Explicit checks for wildcard, anything-but wildcard, String.Array, key quoting, exists, and 256-byte limit
	if !MatchesFilterPolicy(
		`{"event":[{"wildcard":"order.*.created"}],"sku":[{"anything-but":{"wildcard":"test-*"}}]}`,
		map[string]MessageAttributeValue{
			"event": {DataType: "String", StringValue: "order.eu.created"},
			"sku":   {DataType: "String", StringValue: "prod-123"},
		}, "", "MessageAttributes") {
		t.Fatal("expected wildcard + anything-but wildcard to match")
	}
	if MatchesFilterPolicy(
		`{"sku":[{"anything-but":{"wildcard":"test-*"}}]}`,
		map[string]MessageAttributeValue{
			"sku": {DataType: "String", StringValue: "test-999"},
		}, "", "MessageAttributes") {
		t.Fatal("expected anything-but wildcard to reject test-999")
	}
	if expr := CompilePubSubFilter(`{"price":[10]}`); expr != "" {
		t.Fatalf("numeric matcher must not compile, got %q", expr)
	}
	if expr := CompilePubSubFilter(`{"my-key":[{"exists":true}],"status":[{"anything-but":["closed"]}]}`); expr != `attributes:"my-key" AND ((attributes:status AND attributes.status != "closed") OR attributes."_t.status" = "String.Array")` {
		t.Fatalf("unexpected compiled key-quoted/exists/anything-but filter: %q", expr)
	}
	longVal := strings.Repeat("a", 250)
	if expr := CompilePubSubFilter(fmt.Sprintf(`{"k":[%q]}`, longVal)); expr != "" {
		t.Fatalf("expected >256-byte filter to return empty string, got %q", expr)
	}
}
