package coretypes

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"
)

func TestELENAndDecimalOperations(t *testing.T) {
	ordered := []string{
		"-10000000000000000000000000000000000001",
		"-100",
		"-2.5",
		"-1.23",
		"-1.2",
		"-0.0001",
		"0",
		"0.0001",
		"1.2",
		"1.23",
		"99999999999999999999999.123456789012345",
		"99999999999999999999999.123456789012346",
		"10000000000000000000000000000000000000",
	}

	encoded := make([]string, len(ordered))
	for i, s := range ordered {
		if err := ValidateDecimal(s); err != nil {
			t.Fatalf("ValidateDecimal(%q): %v", s, err)
		}
		e, err := EncodeELEN(s)
		if err != nil {
			t.Fatalf("EncodeELEN(%q): %v", s, err)
		}
		encoded[i] = e
	}

	sortedCopy := append([]string(nil), encoded...)
	sort.Strings(sortedCopy)
	for i := range encoded {
		if encoded[i] != sortedCopy[i] {
			t.Fatalf("ELEN sort mismatch at %d (%q): got %v, want %v", i, ordered[i], encoded, sortedCopy)
		}
	}

	for i := 0; i < len(ordered)-1; i++ {
		cmp, err := CompareDecimal(ordered[i], ordered[i+1])
		if err != nil || cmp != -1 {
			t.Fatalf("CompareDecimal(%q, %q) = (%d, %v), want (-1, nil)", ordered[i], ordered[i+1], cmp, err)
		}
		cmpRev, err := CompareDecimal(ordered[i+1], ordered[i])
		if err != nil || cmpRev != 1 {
			t.Fatalf("CompareDecimal(%q, %q) = (%d, %v), want (1, nil)", ordered[i+1], ordered[i], cmpRev, err)
		}
	}
	if cmp, err := CompareDecimal("001.2300", "1.23"); err != nil || cmp != 0 {
		t.Fatalf("CompareDecimal(001.2300, 1.23) = (%d, %v), want (0, nil)", cmp, err)
	}

	canonCases := []struct {
		in   string
		want string
	}{
		{"-0.00", "0"},
		{"0042.500", "42.5"},
		{"1.2e3", "1200"},
		{"-5e-4", "-0.0005"},
	}
	for _, tc := range canonCases {
		got, err := CanonicalDecimal(tc.in)
		if err != nil || got != tc.want {
			t.Fatalf("CanonicalDecimal(%q) = (%q, %v), want (%q, nil)", tc.in, got, err, tc.want)
		}
	}

	sum, err := AddDecimals("9007199254740992", "1")
	if err != nil || sum != "9007199254740993" {
		t.Fatalf("AddDecimals(>2^53) = (%q, %v), want 9007199254740993", sum, err)
	}
	diff, err := SubDecimals("9007199254740993", "2")
	if err != nil || diff != "9007199254740991" {
		t.Fatalf("SubDecimals(>2^53) = (%q, %v), want 9007199254740991", diff, err)
	}

	invalid := []string{
		"",
		"NaN",
		"Infinity",
		"-inf",
		"123456789012345678901234567890123456789", // 39 digits
		"1e200", // exponent out of range
		"1.2.3",
		"abc",
	}
	for _, s := range invalid {
		if err := ValidateDecimal(s); !errors.Is(err, ErrInvalidDecimal) {
			t.Fatalf("ValidateDecimal(%q) = %v, want ErrInvalidDecimal", s, err)
		}
	}
}

func TestDocKeyEncoding(t *testing.T) {
	if !IsPlainSafeKey("order_123-A#b:c@d.e") {
		t.Fatal("expected safe ASCII key to be plain safe")
	}
	for _, unsafe := range []string{"", ".", "..", "__name__", "a/b", "hello world"} {
		if IsPlainSafeKey(unsafe) {
			t.Fatalf("expected %q not to be plain safe", unsafe)
		}
	}
	if got := EncodeDocKeyComponent("a/b"); got == "a/b" || got[:6] != "~b64u~" {
		t.Fatalf("EncodeDocKeyComponent(a/b) = %q", got)
	}
	if got := EncodeOrderedStringKey("a/b"); got == "a/b" || got[:3] != "~x~" {
		t.Fatalf("EncodeOrderedStringKey(a/b) = %q", got)
	}
	if got := CompositeDocID("pk1", "sk1"); got != "pk1#~#sk1" {
		t.Fatalf("CompositeDocID = %q", got)
	}
	if got := CompositeDocID("pk1", ""); got != "pk1" {
		t.Fatalf("CompositeDocID(empty sk) = %q", got)
	}
}

func TestSchemaModeAndSelectKind(t *testing.T) {
	if m, err := ParseSchemaMode(""); err != nil || m != SchemaModeBilingualNative || !m.IsBilingualNative() || m.IsStrictEnvelope() {
		t.Fatalf("empty SchemaMode = (%q, %v)", m, err)
	}
	if m, err := ParseSchemaMode(" strict_envelope "); err != nil || m != SchemaModeStrictEnvelope || !m.IsStrictEnvelope() || m.IsBilingualNative() {
		t.Fatalf("strict SchemaMode = (%q, %v)", m, err)
	}
	if SchemaModeAuto != SchemaModeBilingualNative {
		t.Fatalf("SchemaModeAuto = %q, want %q", SchemaModeAuto, SchemaModeBilingualNative)
	}
	if _, err := ParseSchemaMode("invalid"); err == nil {
		t.Fatal("expected error for invalid schema mode")
	}

	for _, sk := range []SelectKind{SelectKindFullDoc, SelectKindProjected, SelectKindScalar, SelectKindAggregate, SelectKindValue} {
		parsed, err := ParseSelectKind(sk.String())
		if err != nil || parsed != sk {
			t.Fatalf("ParseSelectKind(%q) = (%v, %v), want %v", sk.String(), parsed, err, sk)
		}
	}
	if !SelectKindFullDoc.SupportsMatchedIndices() || SelectKindProjected.SupportsMatchedIndices() {
		t.Fatal("unexpected SupportsMatchedIndices behavior")
	}
}

func TestQueryError(t *testing.T) {
	sentinel := errors.New("underlying")
	qe := NewStrictSemanticError("BadRequest", 1001, "unsupported builtin", sentinel)
	if qe.Error() != "unsupported builtin" {
		t.Fatalf("Error() = %q", qe.Error())
	}
	if !errors.Is(qe, sentinel) {
		t.Fatal("expected Unwrap to preserve sentinel")
	}
	if qe.Origin() != OriginBridgeSemanticStrict {
		t.Fatalf("Origin() = %q, want %q", qe.Origin(), OriginBridgeSemanticStrict)
	}

	br := NewBadRequestError("ValidationException", "bad key")
	if br.HTTPStatus != 400 || br.Origin() != OriginBridgeValidation {
		t.Fatalf("unexpected BadRequest error: %+v", br)
	}
	var nilErr *QueryError
	if nilErr.Error() != "<nil>" || nilErr.Unwrap() != nil || nilErr.Origin() != "" {
		t.Fatal("unexpected nil QueryError behavior")
	}
}

func TestLRUCacheEvictionAndRecency(t *testing.T) {
	def := NewLRUCache[string, int](0)
	if def.Cap() != DefaultLRUCapacity {
		t.Fatalf("default Cap = %d, want %d", def.Cap(), DefaultLRUCapacity)
	}

	c := NewLRUCache[string, int](3)
	c.Put("a", 1)
	c.Put("b", 2)
	c.Put("c", 3)
	if c.Len() != 3 {
		t.Fatalf("Len = %d, want 3", c.Len())
	}

	// Peek should NOT refresh recency; "a" stays oldest.
	if v, ok := c.Peek("a"); !ok || v != 1 {
		t.Fatalf("Peek(a) = (%d, %v)", v, ok)
	}
	// Get("a") SHOULD refresh recency; now "b" is oldest.
	if v, ok := c.Get("a"); !ok || v != 1 {
		t.Fatalf("Get(a) = (%d, %v)", v, ok)
	}

	c.Put("d", 4) // evicts "b"
	if _, ok := c.Get("b"); ok {
		t.Fatal("expected b to be evicted")
	}
	for _, k := range []string{"a", "c", "d"} {
		if _, ok := c.Get(k); !ok {
			t.Fatalf("expected %q to remain in cache", k)
		}
	}

	// Update existing key should not evict.
	c.Put("a", 10)
	if v, ok := c.Get("a"); !ok || v != 10 || c.Len() != 3 {
		t.Fatalf("updated a = (%d, %v), len=%d", v, ok, c.Len())
	}

	if !c.Delete("c") || c.Delete("c") {
		t.Fatal("unexpected Delete return value")
	}
	c.Clear()
	if c.Len() != 0 {
		t.Fatalf("expected empty cache after Clear, len=%d", c.Len())
	}
}

func TestLRUCacheConcurrentRace(t *testing.T) {
	const capacity = 32
	c := NewLRUCache[string, int](capacity)
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				k := fmt.Sprintf("k-%d", (gid*7+i)%64)
				c.Put(k, i)
				_, _ = c.Get(k)
				_, _ = c.Peek(k)
				if i%25 == 0 {
					_ = c.Delete(k)
				}
				if c.Len() > capacity {
					t.Errorf("cache exceeded capacity %d: len=%d", capacity, c.Len())
				}
			}
		}(g)
	}
	wg.Wait()
	if c.Len() > capacity {
		t.Fatalf("final Len=%d exceeded capacity=%d", c.Len(), capacity)
	}
}
