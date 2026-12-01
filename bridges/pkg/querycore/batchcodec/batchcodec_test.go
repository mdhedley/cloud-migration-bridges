package batchcodec

import (
	"bytes"
	"encoding/json"
	"errors"
	"go/parser"
	"go/token"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
)

func TestZeroReflectImport(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	fset := token.NewFileSet()
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Join(".", name), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("ParseFile(%s): %v", name, err)
		}
		for _, imp := range f.Imports {
			if imp.Path.Value == `"reflect"` {
				t.Fatalf("file %s must NOT import reflect", name)
			}
		}
	}
}

func TestValueRoundTripAllKindsAndInt64Precision(t *testing.T) {
	original := ObjectValue([]Field{
		{Key: "nullField", Value: NullValue()},
		{Key: "boolTrue", Value: BoolValue(true)},
		{Key: "boolFalse", Value: BoolValue(false)},
		{Key: "above53Pos", Value: Int64Value(9007199254740993)},
		{Key: "above53Neg", Value: Int64Value(-9007199254740993)},
		{Key: "maxInt64", Value: Int64Value(math.MaxInt64)},
		{Key: "minInt64", Value: Int64Value(math.MinInt64)},
		{Key: "maxUint64", Value: Uint64Value(math.MaxUint64)},
		{Key: "float", Value: Float64Value(3.141592653589793)},
		{Key: "text", Value: StringValue("hello 🌍")},
		{Key: "blob", Value: BytesValue([]byte{0x00, 0xff, 0x10, 0x42})},
		{Key: "raw", Value: RawJSONValue([]byte(`{"big":9007199254740993,"u":18446744073709551615}`))},
		{Key: "arr", Value: ArrayValue([]Value{
			Int64Value(1),
			StringValue("two"),
			ObjectValue([]Field{{Key: "nested", Value: BoolValue(true)}}),
		})},
	})

	wire, err := EncodeValue(original)
	if err != nil {
		t.Fatalf("EncodeValue: %v", err)
	}
	decoded, err := DecodeValue(wire)
	if err != nil {
		t.Fatalf("DecodeValue: %v", err)
	}

	if v, ok := decoded.Get("above53Pos"); !ok || v.Kind != KindInt64 || v.Int64 != 9007199254740993 {
		t.Fatalf("above53Pos = %+v", v)
	}
	if v, ok := decoded.Get("above53Neg"); !ok || v.Kind != KindInt64 || v.Int64 != -9007199254740993 {
		t.Fatalf("above53Neg = %+v", v)
	}
	if v, ok := decoded.Get("maxUint64"); !ok || v.Kind != KindUint64 || v.Uint64 != math.MaxUint64 {
		t.Fatalf("maxUint64 = %+v", v)
	}
	if v, ok := decoded.Get("blob"); !ok || v.Kind != KindBytes || !bytes.Equal(v.Bytes, []byte{0x00, 0xff, 0x10, 0x42}) {
		t.Fatalf("blob = %+v", v)
	}
	if v, ok := decoded.Get("raw"); !ok || v.Kind != KindRawJSON || string(v.Bytes) != `{"big":9007199254740993,"u":18446744073709551615}` {
		t.Fatalf("raw = %+v", v)
	}

	// Verify Value.ToAny preserves exact int64/uint64 and json.RawMessage.
	anyMap, ok := decoded.ToAny().(map[string]any)
	if !ok {
		t.Fatalf("ToAny type = %T", decoded.ToAny())
	}
	if anyMap["above53Pos"] != int64(9007199254740993) {
		t.Fatalf("ToAny above53Pos = %v (%T)", anyMap["above53Pos"], anyMap["above53Pos"])
	}
	if anyMap["maxUint64"] != uint64(math.MaxUint64) {
		t.Fatalf("ToAny maxUint64 = %v (%T)", anyMap["maxUint64"], anyMap["maxUint64"])
	}
	if rm, ok := anyMap["raw"].(json.RawMessage); !ok || string(rm) != `{"big":9007199254740993,"u":18446744073709551615}` {
		t.Fatalf("ToAny raw = %v (%T)", anyMap["raw"], anyMap["raw"])
	}
}

func TestJSONPassthroughAndPrecisionAbove2Pow53(t *testing.T) {
	rawJSON := []byte(`{"id":"item-1","gt53":9007199254740993,"neg53":-9007199254740993,"u64":18446744073709551615,"pi":3.5,"arr":[9007199254740993,"\uD83D\uDE00","a\"b\\c"]}`)
	val, err := DecodeJSONValue(rawJSON)
	if err != nil {
		t.Fatalf("DecodeJSONValue: %v", err)
	}
	if v, ok := val.Get("gt53"); !ok || v.Kind != KindInt64 || v.Int64 != 9007199254740993 {
		t.Fatalf("gt53 = %+v", v)
	}
	if v, ok := val.Get("neg53"); !ok || v.Kind != KindInt64 || v.Int64 != -9007199254740993 {
		t.Fatalf("neg53 = %+v", v)
	}
	if v, ok := val.Get("u64"); !ok || v.Kind != KindUint64 || v.Uint64 != 18446744073709551615 {
		t.Fatalf("u64 = %+v", v)
	}
	if v, ok := val.Get("pi"); !ok || v.Kind != KindFloat64 || v.Float64 != 3.5 {
		t.Fatalf("pi = %+v", v)
	}
	arr, ok := val.Get("arr")
	if !ok || arr.Kind != KindArray || len(arr.Array) != 3 {
		t.Fatalf("arr = %+v", arr)
	}
	if arr.Array[0].Kind != KindInt64 || arr.Array[0].Int64 != 9007199254740993 {
		t.Fatalf("arr[0] = %+v", arr.Array[0])
	}
	if arr.Array[1].Str != "😀" || arr.Array[2].Str != `a"b\c` {
		t.Fatalf("arr strings = %q, %q", arr.Array[1].Str, arr.Array[2].Str)
	}

	// Re-encode JSON and confirm exact 64-bit integer literals survive intact.
	outJSON, err := EncodeJSONValue(val)
	if err != nil {
		t.Fatalf("EncodeJSONValue: %v", err)
	}
	if !bytes.Contains(outJSON, []byte("9007199254740993")) || !bytes.Contains(outJSON, []byte("18446744073709551615")) {
		t.Fatalf("EncodeJSONValue lost integer precision: %s", outJSON)
	}

	// MaterializeValue expands KindRawJSON wrapped inside binary Value.
	wrapped := ObjectValue([]Field{
		{Key: "doc", Value: RawJSONValue(rawJSON)},
	})
	wire, err := EncodeValue(wrapped)
	if err != nil {
		t.Fatalf("EncodeValue(wrapped): %v", err)
	}
	decoded, err := DecodeValue(wire)
	if err != nil {
		t.Fatalf("DecodeValue(wrapped): %v", err)
	}
	mat, err := MaterializeValue(decoded)
	if err != nil {
		t.Fatalf("MaterializeValue: %v", err)
	}
	innerDoc, ok := mat.Get("doc")
	if !ok || innerDoc.Kind != KindObject {
		t.Fatalf("innerDoc = %+v", innerDoc)
	}
	if v, ok := innerDoc.Get("gt53"); !ok || v.Int64 != 9007199254740993 {
		t.Fatalf("materialized gt53 = %+v", v)
	}
}

func TestBatchRoundTripEmptyAndLarge(t *testing.T) {
	emptyWire, err := EncodeBatch(nil)
	if err != nil {
		t.Fatalf("EncodeBatch(nil): %v", err)
	}
	emptyDec, err := DecodeBatch(emptyWire)
	if err != nil || len(emptyDec) != 0 {
		t.Fatalf("DecodeBatch(empty) = (%d, %v)", len(emptyDec), err)
	}

	const count = 1000
	docs := make([]Value, count)
	for i := 0; i < count; i++ {
		docs[i] = ObjectValue([]Field{
			{Key: "id", Value: Int64Value(int64(i))},
			{Key: "pk", Value: StringValue("tenant-1")},
			{Key: "big", Value: Int64Value(9007199254740993 + int64(i))},
			{Key: "active", Value: BoolValue(i%2 == 0)},
		})
	}
	wire, err := EncodeBatch(docs)
	if err != nil {
		t.Fatalf("EncodeBatch(1000): %v", err)
	}
	decoded, err := DecodeBatch(wire)
	if err != nil {
		t.Fatalf("DecodeBatch(1000): %v", err)
	}
	if len(decoded) != count {
		t.Fatalf("len(decoded) = %d, want %d", len(decoded), count)
	}
	if v, ok := decoded[999].Get("big"); !ok || v.Int64 != 9007199254740993+999 {
		t.Fatalf("doc[999].big = %+v", v)
	}
}

func TestMatchedIndicesRoundTrip(t *testing.T) {
	empty, err := EncodeMatchedIndices(nil)
	if err != nil {
		t.Fatalf("EncodeMatchedIndices(nil): %v", err)
	}
	decEmpty, err := DecodeMatchedIndices(empty)
	if err != nil || len(decEmpty) != 0 {
		t.Fatalf("DecodeMatchedIndices(empty) = (%v, %v)", decEmpty, err)
	}

	want := []int32{0, 3, 17, 255, 1024, 999999}
	wire, err := EncodeMatchedIndices(want)
	if err != nil {
		t.Fatalf("EncodeMatchedIndices: %v", err)
	}
	got, err := DecodeMatchedIndices(wire)
	if err != nil {
		t.Fatalf("DecodeMatchedIndices: %v", err)
	}
	if len(got) != len(want) {
		t.Fatalf("len = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got[%d] = %d, want %d", i, got[i], want[i])
		}
	}
}

func TestCompileResultRoundTrip(t *testing.T) {
	res := coretypes.CompileResult{
		PushdownPlan: coretypes.PushdownPlan{
			Query: coretypes.StructuredQuery{
				Collection: "Orders",
				KeyRange: coretypes.KeyRange{
					Collection: "Orders",
					PrefixID:   "acct1#~#",
					StartAt:    "acct1#~#001",
					EndBefore:  "acct1#~#999",
					Limit:      50,
					Descending: true,
				},
				Filters: []coretypes.FieldFilter{
					{Path: "status", Op: coretypes.FilterOpEq, Value: "OPEN"},
					{Path: "amount", Op: coretypes.FilterOpGt, Value: int64(9007199254740993)},
					{Path: "tags", Op: coretypes.FilterOpIn, Value: []string{"a", "b"}},
				},
				OrderBy: []coretypes.SortClause{
					{Path: "createdAt", Descending: true},
				},
				Limit:       25,
				MaxScanDocs: 10000,
			},
			SupplementalXRange: &coretypes.KeyRange{
				Collection: "Orders",
				PrefixID:   "acct1#~#~x~",
			},
			HasResidual:    true,
			CanPushLimit:   false,
			FallbackReason: "non_conjunctive_or",
		},
		HasResidual:      true,
		ReferencedFields: []string{"status", "amount", "tags"},
		SelectKind:       coretypes.SelectKindProjected,
		ASTKey:           "cosmos:abc123",
		Diagnostics:      []string{"residual_or"},
		Error:            coretypes.NewStrictSemanticError("BadRequest", 1001, "scan cap", nil),
	}

	wire, err := EncodeCompileResult(res)
	if err != nil {
		t.Fatalf("EncodeCompileResult: %v", err)
	}
	got, err := DecodeCompileResult(wire)
	if err != nil {
		t.Fatalf("DecodeCompileResult: %v", err)
	}

	if got.SelectKind != coretypes.SelectKindProjected || got.ASTKey != "cosmos:abc123" || !got.HasResidual {
		t.Fatalf("top-level mismatch: %+v", got)
	}
	if len(got.ReferencedFields) != 3 || got.ReferencedFields[1] != "amount" {
		t.Fatalf("ReferencedFields = %v", got.ReferencedFields)
	}
	if got.PushdownPlan.Query.KeyRange.PrefixID != "acct1#~#" || !got.PushdownPlan.Query.KeyRange.Descending {
		t.Fatalf("KeyRange = %+v", got.PushdownPlan.Query.KeyRange)
	}
	if len(got.PushdownPlan.Query.Filters) != 3 || got.PushdownPlan.Query.Filters[1].Value != int64(9007199254740993) {
		t.Fatalf("Filters = %+v", got.PushdownPlan.Query.Filters)
	}
	if got.PushdownPlan.SupplementalXRange == nil || got.PushdownPlan.SupplementalXRange.PrefixID != "acct1#~#~x~" {
		t.Fatalf("SupplementalXRange = %+v", got.PushdownPlan.SupplementalXRange)
	}
	if got.Error == nil || !got.Error.OriginStrict || got.Error.SubStatus != 1001 {
		t.Fatalf("Error = %+v", got.Error)
	}
}

func TestCorruptAndBoundsSafety(t *testing.T) {
	// Malformed length claiming 4 GiB must fail cleanly without panic/OOM.
	malicious := []byte{byte(KindString), 0xff, 0xff, 0xff, 0xff, 0x0f}
	if _, err := DecodeValue(malicious); !errors.Is(err, ErrCorruptPayload) {
		t.Fatalf("expected ErrCorruptPayload on bogus length, got %v", err)
	}
	maliciousArr := []byte{byte(KindArray), 0xff, 0xff, 0xff, 0x01}
	if _, err := DecodeValue(maliciousArr); !errors.Is(err, ErrCorruptPayload) {
		t.Fatalf("expected ErrCorruptPayload on bogus array len, got %v", err)
	}
	if _, err := DecodeBatch([]byte{'Q', 'B', 0x01, 0x00, 0x01}); err == nil {
		t.Fatal("expected truncated batch error")
	}
	if _, err := DecodeMatchedIndices([]byte{'Q', 'I', 0x01, 0x00, 0x05, 0x00, 0x00, 0x00}); err == nil {
		t.Fatal("expected truncated matched indices error")
	}
	if _, err := DecodeCompileResult([]byte{'Q', 'C', 0x01}); err == nil {
		t.Fatal("expected truncated compile result error")
	}
	if _, err := DecodeJSONValue([]byte(`{"a":1} trailing`)); !errors.Is(err, ErrInvalidJSON) {
		t.Fatalf("expected ErrInvalidJSON on trailing token, got %v", err)
	}

	// Nesting depth > MaxNestingDepth must fail cleanly.
	deep := NullValue()
	for i := 0; i < MaxNestingDepth+5; i++ {
		deep = ArrayValue([]Value{deep})
	}
	if _, err := EncodeValue(deep); !errors.Is(err, ErrMaxDepth) {
		t.Fatalf("expected ErrMaxDepth, got %v", err)
	}
}

func TestValueFromAnySupportedTypes(t *testing.T) {
	in := map[string]any{
		"s":    "x",
		"i":    42,
		"i64":  int64(9007199254740993),
		"u64":  uint64(18446744073709551615),
		"num":  json.Number("9007199254740993"),
		"strs": []string{"a", "b"},
		"ints": []int64{1, 2},
		"raw":  json.RawMessage(`{"k":1}`),
	}
	v, err := ValueFromAny(in)
	if err != nil {
		t.Fatalf("ValueFromAny: %v", err)
	}
	if num, ok := v.Get("num"); !ok || num.Kind != KindInt64 || num.Int64 != 9007199254740993 {
		t.Fatalf("num = %+v", num)
	}
	if _, err := ValueFromAny(struct{ X int }{1}); !errors.Is(err, ErrUnsupportedVal) {
		t.Fatalf("expected ErrUnsupportedVal for arbitrary struct, got %v", err)
	}
}
