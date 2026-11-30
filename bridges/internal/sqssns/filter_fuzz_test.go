package sqssns

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"
)

// Exact in-Go GCP Pub/Sub subscription filter parser & evaluator supporting:
// `=`, `!=`, `hasPrefix`, `attributes:k`, `NOT`, `AND`, `OR`, `()`.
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
	op  string // "=" or "!="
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
	op    string // "AND" or "OR"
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
	kind string // EOF, (, ), ,, :, ., =, !=, STR, ID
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
			if isPSIdentChar(c) {
				start := i
				for i < len(s) && isPSIdentChar(s[i]) {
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

func isPSIdentChar(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-'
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

func parsePubSubFilter(expr string) (psFilterNode, error) {
	if strings.TrimSpace(expr) == "" {
		return nil, nil
	}
	toks, err := tokenizePubSubFilter(expr)
	if err != nil {
		return nil, err
	}
	p := &psParser{toks: toks}
	node, err := p.parseOr()
	if err != nil {
		return nil, err
	}
	if p.peek().kind != "EOF" {
		return nil, fmt.Errorf("unexpected trailing token %q", p.peek().lit)
	}
	return node, nil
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
			key, err := p.parseAttrRef()
			if err != nil {
				return nil, err
			}
			if p.next().kind != "," {
				return nil, fmt.Errorf("expected ',' in hasPrefix")
			}
			strTok := p.next()
			if strTok.kind != "STR" {
				return nil, fmt.Errorf("expected string literal in hasPrefix, got %q", strTok.lit)
			}
			if p.next().kind != ")" {
				return nil, fmt.Errorf("expected ')' closing hasPrefix")
			}
			return psPrefixNode{key: key, prefix: strTok.lit}, nil
		}
		if t.lit == "attributes" {
			p.next()
			sep := p.next()
			switch sep.kind {
			case ":":
				keyTok := p.next()
				if keyTok.kind != "ID" && keyTok.kind != "STR" {
					return nil, fmt.Errorf("expected attribute name after ':', got %q", keyTok.lit)
				}
				return psPresenceNode{key: keyTok.lit}, nil
			case ".":
				keyTok := p.next()
				if keyTok.kind != "ID" && keyTok.kind != "STR" {
					return nil, fmt.Errorf("expected attribute name after '.', got %q", keyTok.lit)
				}
				opTok := p.next()
				if opTok.kind != "=" && opTok.kind != "!=" {
					return nil, fmt.Errorf("expected '=' or '!=', got %q", opTok.lit)
				}
				valTok := p.next()
				if valTok.kind != "STR" {
					return nil, fmt.Errorf("expected string literal value, got %q", valTok.lit)
				}
				return psCmpNode{key: keyTok.lit, op: opTok.kind, val: valTok.lit}, nil
			default:
				return nil, fmt.Errorf("expected ':' or '.' after attributes, got %q", sep.lit)
			}
		}
		return nil, fmt.Errorf("unexpected identifier %q", t.lit)
	default:
		return nil, fmt.Errorf("unexpected token %q", t.lit)
	}
}

func (p *psParser) parseAttrRef() (string, error) {
	idTok := p.next()
	if idTok.kind != "ID" || idTok.lit != "attributes" {
		return "", fmt.Errorf("expected 'attributes', got %q", idTok.lit)
	}
	if p.next().kind != "." {
		return "", fmt.Errorf("expected '.' after attributes")
	}
	keyTok := p.next()
	if keyTok.kind != "ID" && keyTok.kind != "STR" {
		return "", fmt.Errorf("expected attribute name, got %q", keyTok.lit)
	}
	return keyTok.lit, nil
}

func evalPubSubFilter(expr string, psAttrs map[string]string) (bool, error) {
	if strings.TrimSpace(expr) == "" {
		return true, nil
	}
	node, err := parsePubSubFilter(expr)
	if err != nil {
		return false, err
	}
	if node == nil {
		return true, nil
	}
	return node.eval(psAttrs), nil
}

func TestSNSFilterWildcardAndCompilePubSubSoundness(t *testing.T) {
	fp, err := ParseFilterPolicy(`{"event":[{"wildcard":"order.*.created"}],"sku":[{"anything-but":{"wildcard":"test-*"}}]}`, "MessageAttributes")
	if err != nil {
		t.Fatalf("ParseFilterPolicy wildcard: %v", err)
	}
	if !fp.Match("", map[string]MessageAttribute{
		"event": {DataType: "String", StringValue: "order.eu.created"},
		"sku":   {DataType: "String", StringValue: "prod-123"},
	}) {
		t.Fatal("expected wildcard match")
	}
	if fp.Match("", map[string]MessageAttribute{
		"event": {DataType: "String", StringValue: "order.eu.created"},
		"sku":   {DataType: "String", StringValue: "test-999"},
	}) {
		t.Fatal("expected anything-but wildcard to reject test-999")
	}

	// float64 matchers must be rejected by CompilePubSubFilter (otherwise "10.0" is falsely dropped).
	if expr, ok := CompilePubSubFilter(`{"price":[10]}`, "MessageAttributes"); ok || expr != "" {
		t.Fatalf("float64 matcher must not compile to Pub/Sub filter, got (%q, %v)", expr, ok)
	}

	// String.Array must NOT produce false negatives when compiled.
	compiled, ok := CompilePubSubFilter(`{"tags":["vip"]}`, "MessageAttributes")
	if !ok {
		t.Fatal("expected string matcher to compile with String.Array fallback")
	}
	arrAttrs := map[string]MessageAttribute{
		"tags": {DataType: "String.Array", StringValue: `["std","vip"]`},
	}
	fpArr, _ := ParseFilterPolicy(`{"tags":["vip"]}`, "MessageAttributes")
	if !fpArr.Match("", arrAttrs) {
		t.Fatal("expected String.Array to match full FilterPolicy")
	}
	psMatched, err := evalPubSubFilter(compiled, EncodePubSubAttributes(arrAttrs))
	if err != nil {
		t.Fatalf("evalPubSubFilter(%q): %v", compiled, err)
	}
	if !psMatched {
		t.Fatalf("String.Array produced false negative under compiled filter %q", compiled)
	}
}

func FuzzFilterPushdownSoundness(f *testing.F) {
	seeds := []struct {
		policy string
		scope  string
		k1     string
		dt1    string
		v1     string
		k2     string
		v2     string
	}{
		{`{"env":["prod","staging"]}`, "MessageAttributes", "env", "String", "prod", "region", "us"},
		{`{"env":["prod"]}`, "MessageAttributes", "env", "String.Array", `["dev","prod"]`, "x", "1"},
		{`{"env":[{"prefix":"pr"}]}`, "MessageAttributes", "env", "String.Array", `["prod"]`, "x", "1"},
		{`{"env":[{"anything-but":["dev"]}]}`, "MessageAttributes", "env", "String", "prod", "x", "1"},
		{`{"env":[{"exists":true}]}`, "MessageAttributes", "env", "String", "", "x", "1"},
		{`{"env":[{"exists":false}]}`, "MessageAttributes", "other", "String", "1", "x", "1"},
		{`{"price":[10]}`, "MessageAttributes", "price", "Number", "10.0", "x", "1"},
		{`{"my-key":["v1"]}`, "MessageAttributes", "my-key", "String", "v1", "x", "1"},
		{`{"k1":["a",{"exists":false}]}`, "MessageAttributes", "k1", "String.Array", `["a"]`, "x", "1"},
		{`{"event":[{"wildcard":"a*c"}]}`, "MessageAttributes", "event", "String", "abc", "x", "1"},
		{`{"$or":[{"a":["1"]},{"b":["2"]}]}`, "MessageAttributes", "a", "String", "1", "b", "2"},
		{`{"detail":{"status":["ok"]}}`, "MessageBody", "status", "String", "ok", "x", "1"},
	}
	for _, s := range seeds {
		f.Add(s.policy, s.scope, s.k1, s.dt1, s.v1, s.k2, s.v2)
	}

	f.Fuzz(func(t *testing.T, policyJSON, scope, k1, dt1, v1, k2, v2 string) {
		if scope == "" {
			scope = "MessageAttributes"
		}

		// Test both raw fuzzed policyJSON and a deterministic structured policy built from fuzz inputs.
		policies := []string{policyJSON}
		if k1 != "" {
			if b, err := json.Marshal(map[string]any{k1: []any{v1}}); err == nil {
				policies = append(policies, string(b))
			}
			if b, err := json.Marshal(map[string]any{k1: []any{map[string]any{"prefix": v1}}}); err == nil {
				policies = append(policies, string(b))
			}
			if b, err := json.Marshal(map[string]any{k1: []any{map[string]any{"anything-but": []any{v1}}}}); err == nil {
				policies = append(policies, string(b))
			}
			if b, err := json.Marshal(map[string]any{k1: []any{map[string]any{"exists": len(v2)%2 == 0}}}); err == nil {
				policies = append(policies, string(b))
			}
		}

		attrs := map[string]MessageAttribute{}
		if k1 != "" {
			dt := dt1
			if dt == "" {
				dt = "String"
			}
			attrs[k1] = MessageAttribute{DataType: dt, StringValue: v1}
		}
		if k2 != "" && k2 != k1 {
			attrs[k2] = MessageAttribute{DataType: "String", StringValue: v2}
		}

		for _, pol := range policies {
			fp, err := ParseFilterPolicy(pol, scope)
			if err != nil || fp == nil {
				continue
			}
			compiled, ok := CompilePubSubFilter(pol, scope)
			if !ok {
				continue
			}
			if len(compiled) == 0 || len(compiled) > maxPubSubFilterBytes {
				t.Fatalf("compiled filter length %d out of bounds (1..%d): %q", len(compiled), maxPubSubFilterBytes, compiled)
			}

			psAttrs := EncodePubSubAttributes(attrs)
			psMatch, perr := evalPubSubFilter(compiled, psAttrs)
			if perr != nil {
				t.Fatalf("CompilePubSubFilter emitted invalid Pub/Sub filter %q: %v (policy=%s)", compiled, perr, pol)
			}

			fullMatch := fp.Match("", attrs)
			if fullMatch && !psMatch {
				t.Fatalf("FALSE NEGATIVE: policy=%s attrs=%+v compiled=%q psAttrs=%+v", pol, attrs, compiled, psAttrs)
			}
		}
	})
}
