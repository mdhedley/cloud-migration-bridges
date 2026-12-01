package abi

import (
	"bytes"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/batchcodec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/sbcore"
)

func mustEncode(t *testing.T, v batchcodec.Value) []byte {
	t.Helper()
	b, err := batchcodec.EncodeValue(v)
	if err != nil {
		t.Fatalf("EncodeValue: %v", err)
	}
	return b
}

func mustDecodeOK(t *testing.T, resp []byte) []byte {
	t.Helper()
	if len(resp) < 1 {
		t.Fatalf("empty ABI response")
	}
	if resp[0] != StatusOK {
		errObj, err := batchcodec.DecodeValue(resp[1:])
		t.Fatalf("expected StatusOK (0x00), got 0x%02x (err=%v, decodeErr=%v)", resp[0], errObj.ToAny(), err)
	}
	return resp[1:]
}

func mustDecodeErr(t *testing.T, resp []byte) batchcodec.Value {
	t.Helper()
	if len(resp) < 2 {
		t.Fatalf("short ABI error response: %d bytes", len(resp))
	}
	if resp[0] != StatusErr {
		t.Fatalf("expected StatusErr (0x01), got 0x%02x", resp[0])
	}
	v, err := batchcodec.DecodeValue(resp[1:])
	if err != nil {
		t.Fatalf("DecodeValue(err): %v", err)
	}
	if v.Kind != batchcodec.KindObject {
		t.Fatalf("expected KindObject error, got %s", v.Kind)
	}
	return v
}

func assertZeroAllocs(t *testing.T) {
	t.Helper()
	if c := LiveAllocCount(); c != 0 {
		t.Fatalf("expected LiveAllocCount()==0, got %d", c)
	}
	if b := LiveAllocBytes(); b != 0 {
		t.Fatalf("expected LiveAllocBytes()==0, got %d", b)
	}
}

func TestZeroReflectInABIPackage(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	fset := token.NewFileSet()
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Join(".", entry.Name()), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("ParseFile(%s): %v", entry.Name(), err)
		}
		for _, imp := range f.Imports {
			if strings.Trim(imp.Path.Value, `"`) == "reflect" {
				t.Fatalf("forbidden reflect import in %s", entry.Name())
			}
		}
	}
}

func TestScratchFastPathAndLargeAllocFallback(t *testing.T) {
	assertZeroAllocs(t)
	sPtr := GetScratchBuf()
	if sPtr == 0 {
		t.Fatalf("expected non-zero scratch pointer")
	}

	// Free(0) and Free(scratchPtr) must be safe no-ops.
	Free(0)
	Free(sPtr)
	assertZeroAllocs(t)

	// Fast path <= 64 KiB: ptr==0 and ptr==sPtr both read from scratch buffer.
	payload := []byte("hello-scratch-abi")
	copy(ScratchSlice()[:len(payload)], payload)

	got0, err := ReadInput(0, uint32(len(payload)))
	if err != nil || !bytes.Equal(got0, payload) {
		t.Fatalf("ReadInput(0): got=%q err=%v", got0, err)
	}
	gotS, err := ReadInput(sPtr, uint32(len(payload)))
	if err != nil || !bytes.Equal(gotS, payload) {
		t.Fatalf("ReadInput(sPtr): got=%q err=%v", gotS, err)
	}

	// Out-of-bounds scratch read returns error.
	if _, err := ReadInput(sPtr, ScratchBufferSize+1); err == nil {
		t.Fatalf("expected out-of-bounds error for >ScratchBufferSize")
	}

	// WriteOutput <= 64 KiB stays in scratch buffer (1 crossing, no Free needed).
	smallOut := bytes.Repeat([]byte("A"), ScratchBufferSize)
	packedSmall := WriteOutput(smallOut)
	outBytes, needsFree, outPtr, err := ReadPackedOutput(packedSmall)
	if err != nil {
		t.Fatalf("ReadPackedOutput(small): %v", err)
	}
	if needsFree || outPtr != sPtr {
		t.Fatalf("expected scratch output without Free, got needsFree=%v outPtr=%d sPtr=%d", needsFree, outPtr, sPtr)
	}
	if !bytes.Equal(outBytes, smallOut) {
		t.Fatalf("small output mismatch")
	}
	assertZeroAllocs(t)

	// > 64 KiB fallback: 128 KiB and 512 KiB Alloc/Free + WriteOutput.
	for _, sz := range []int{128 * 1024, 512 * 1024} {
		inPtr := Alloc(uint32(sz))
		if inPtr == 0 || inPtr == sPtr {
			t.Fatalf("expected distinct non-zero alloc ptr for %d bytes, got %d", sz, inPtr)
		}
		if LiveAllocCount() != 1 || LiveAllocBytes() != uint64(sz) {
			t.Fatalf("unexpected live alloc diagnostics: count=%d bytes=%d", LiveAllocCount(), LiveAllocBytes())
		}
		buf, ok := PinnedSlice(inPtr)
		if !ok || len(buf) != sz {
			t.Fatalf("PinnedSlice(%d) failed: ok=%v len=%d", inPtr, ok, len(buf))
		}
		large := bytes.Repeat([]byte{0x5A}, sz)
		copy(buf, large)

		got, err := ReadInput(inPtr, uint32(sz))
		if err != nil || !bytes.Equal(got, large) {
			t.Fatalf("ReadInput(%d): err=%v", sz, err)
		}

		// WriteOutput > 64 KiB allocates and pins until Free.
		packedLarge := WriteOutput(large)
		outLarge, needsFreeLarge, outLargePtr, err := ReadPackedOutput(packedLarge)
		if err != nil {
			t.Fatalf("ReadPackedOutput(%d): %v", sz, err)
		}
		if !needsFreeLarge || outLargePtr == sPtr || outLargePtr == 0 {
			t.Fatalf("expected heap alloc output for %d bytes", sz)
		}
		if !bytes.Equal(outLarge, large) {
			t.Fatalf("large output mismatch for %d bytes", sz)
		}

		Free(inPtr)
		Free(outLargePtr)
		assertZeroAllocs(t)

		// Reading freed pointer must fail cleanly.
		if _, err := ReadInput(inPtr, 4); err == nil {
			t.Fatalf("expected error reading freed pointer %d", inPtr)
		}
	}
}

func TestTenThousandAllocFreeStressZeroLeaks(t *testing.T) {
	assertZeroAllocs(t)
	const iterations = 10000
	for i := 0; i < iterations; i++ {
		sz := uint32(65537 + (i % 1024))
		p := Alloc(sz)
		if p == 0 {
			t.Fatalf("Alloc returned 0 at iter %d", i)
		}
		Free(p)
	}
	assertZeroAllocs(t)

	// Concurrent -race check across goroutines.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				p := Alloc(uint32(70000 + id*10 + (i % 64)))
				if _, err := ReadInput(p, 16); err != nil {
					t.Errorf("ReadInput failed: %v", err)
				}
				Free(p)
			}
		}(g)
	}
	wg.Wait()
	assertZeroAllocs(t)
}

func TestCompileQueryAllDialects(t *testing.T) {
	// 1. cosmos-sql
	reqCosmos := mustEncode(t, batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "dialect", Value: batchcodec.StringValue("cosmos-sql")},
		{Key: "query", Value: batchcodec.StringValue("SELECT * FROM c WHERE c.status = @st AND c.age > 21")},
		{Key: "params", Value: batchcodec.ObjectValue([]batchcodec.Field{
			{Key: "@st", Value: batchcodec.StringValue("active")},
		})},
		{Key: "schemaMode", Value: batchcodec.StringValue("BILINGUAL_NATIVE")},
	}))
	resCosmos, err := batchcodec.DecodeCompileResult(mustDecodeOK(t, CompileQuery(reqCosmos)))
	if err != nil {
		t.Fatalf("DecodeCompileResult(cosmos-sql): %v", err)
	}
	if resCosmos.SelectKind != coretypes.SelectKindFullDoc {
		t.Fatalf("expected SelectKindFullDoc, got %s", resCosmos.SelectKind)
	}
	if len(resCosmos.ReferencedFields) < 2 {
		t.Fatalf("expected referencedFields [age, status], got %v", resCosmos.ReferencedFields)
	}

	// 2. table-odata
	reqOData := mustEncode(t, batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "dialect", Value: batchcodec.StringValue("table-odata")},
		{Key: "table", Value: batchcodec.StringValue("orders")},
		{Key: "query", Value: batchcodec.StringValue("PartitionKey eq 'p1' and amount gt 100")},
		{Key: "selectFields", Value: batchcodec.ArrayValue([]batchcodec.Value{
			batchcodec.StringValue("RowKey"),
			batchcodec.StringValue("amount"),
		})},
	}))
	resOData, err := batchcodec.DecodeCompileResult(mustDecodeOK(t, CompileQuery(reqOData)))
	if err != nil {
		t.Fatalf("DecodeCompileResult(table-odata): %v", err)
	}
	if resOData.SelectKind != coretypes.SelectKindProjected {
		t.Fatalf("expected SelectKindProjected, got %s", resOData.SelectKind)
	}
	if resOData.PushdownPlan.Query.Collection != "orders" {
		t.Fatalf("expected collection 'orders', got %q", resOData.PushdownPlan.Query.Collection)
	}

	// 3. ddb-expr with TableSchema
	reqDDB := mustEncode(t, batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "dialect", Value: batchcodec.StringValue("ddb-expr")},
		{Key: "tableSchema", Value: batchcodec.ObjectValue([]batchcodec.Field{
			{Key: "name", Value: batchcodec.StringValue("orders")},
			{Key: "pk", Value: batchcodec.ObjectValue([]batchcodec.Field{
				{Key: "name", Value: batchcodec.StringValue("pk")},
				{Key: "type", Value: batchcodec.StringValue("S")},
			})},
			{Key: "sk", Value: batchcodec.ObjectValue([]batchcodec.Field{
				{Key: "name", Value: batchcodec.StringValue("sk")},
				{Key: "type", Value: batchcodec.StringValue("S")},
			})},
		})},
		{Key: "keyCondition", Value: batchcodec.StringValue("pk = :pk")},
		{Key: "query", Value: batchcodec.StringValue("#st = :active")},
		{Key: "names", Value: batchcodec.ObjectValue([]batchcodec.Field{
			{Key: "#st", Value: batchcodec.StringValue("status")},
		})},
		{Key: "values", Value: batchcodec.ObjectValue([]batchcodec.Field{
			{Key: ":pk", Value: batchcodec.ObjectValue([]batchcodec.Field{{Key: "S", Value: batchcodec.StringValue("u1")}})},
			{Key: ":active", Value: batchcodec.ObjectValue([]batchcodec.Field{{Key: "S", Value: batchcodec.StringValue("active")}})},
		})},
	}))
	resDDB, err := batchcodec.DecodeCompileResult(mustDecodeOK(t, CompileQuery(reqDDB)))
	if err != nil {
		t.Fatalf("DecodeCompileResult(ddb-expr): %v", err)
	}
	if !resDDB.HasResidual || resDDB.SelectKind != coretypes.SelectKindFullDoc {
		t.Fatalf("unexpected DDB compile result: %+v", resDDB)
	}
	if len(resDDB.ReferencedFields) != 1 || resDDB.ReferencedFields[0] != "status" {
		t.Fatalf("expected ReferencedFields=[status], got %v", resDDB.ReferencedFields)
	}

	// 4. ddb-partiql
	reqPartiQL := mustEncode(t, batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "dialect", Value: batchcodec.StringValue("ddb-partiql")},
		{Key: "query", Value: batchcodec.StringValue(`SELECT id, total FROM "orders" WHERE total > ?`)},
		{Key: "params", Value: batchcodec.ArrayValue([]batchcodec.Value{
			batchcodec.ObjectValue([]batchcodec.Field{{Key: "N", Value: batchcodec.StringValue("100")}}),
		})},
	}))
	resPartiQL, err := batchcodec.DecodeCompileResult(mustDecodeOK(t, CompileQuery(reqPartiQL)))
	if err != nil {
		t.Fatalf("DecodeCompileResult(ddb-partiql): %v", err)
	}
	if !resPartiQL.HasResidual || resPartiQL.SelectKind != coretypes.SelectKindProjected {
		t.Fatalf("unexpected PartiQL compile result: %+v", resPartiQL)
	}
}

func TestEvalResidualBatchAllDialectsAndBigIntPrecision(t *testing.T) {
	// 1. cosmos-sql matched indices (SELECT *) + >2^53 raw JSON passthrough
	docs := []batchcodec.Value{
		batchcodec.RawJSONValue([]byte(`{"id":"1","big":9007199254740992}`)),
		batchcodec.RawJSONValue([]byte(`{"id":"2","big":9007199254740993}`)),
		batchcodec.RawJSONValue([]byte(`{"id":"3","big":9007199254740995}`)),
	}
	reqIndices := mustEncode(t, batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "dialect", Value: batchcodec.StringValue("cosmos-sql")},
		{Key: "query", Value: batchcodec.StringValue("SELECT * FROM c WHERE c.big > 9007199254740992")},
		{Key: "docs", Value: batchcodec.ArrayValue(docs)},
	}))
	indices, err := batchcodec.DecodeMatchedIndices(mustDecodeOK(t, EvalResidualBatch(reqIndices)))
	if err != nil {
		t.Fatalf("DecodeMatchedIndices(cosmos-sql): %v", err)
	}
	if len(indices) != 2 || indices[0] != 1 || indices[1] != 2 {
		t.Fatalf("expected indices [1 2], got %v", indices)
	}

	// 2. cosmos-sql projected + nested QB frame input preserving >2^53 int64
	qbFrame, err := batchcodec.EncodeBatch(docs)
	if err != nil {
		t.Fatalf("EncodeBatch: %v", err)
	}
	reqProj := mustEncode(t, batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "dialect", Value: batchcodec.StringValue("cosmos-sql")},
		{Key: "query", Value: batchcodec.StringValue("SELECT c.id, c.big FROM c WHERE c.big = 9007199254740993")},
		{Key: "docs", Value: batchcodec.BytesValue(qbFrame)},
	}))
	items, err := batchcodec.DecodeBatch(mustDecodeOK(t, EvalResidualBatch(reqProj)))
	if err != nil {
		t.Fatalf("DecodeBatch(cosmos-sql projected): %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("expected 1 projected item, got %d", len(items))
	}
	bigVal, ok := items[0].Get("big")
	if !ok || bigVal.Kind != batchcodec.KindInt64 || bigVal.Int64 != 9007199254740993 {
		t.Fatalf("expected exact int64 9007199254740993, got %+v (ok=%v)", bigVal, ok)
	}

	// 3. table-odata matched indices + projected
	odataDocs := []batchcodec.Value{
		batchcodec.RawJSONValue([]byte(`{"PartitionKey":"p1","RowKey":"r1","val":10}`)),
		batchcodec.RawJSONValue([]byte(`{"PartitionKey":"p1","RowKey":"r2","val":25}`)),
	}
	reqODataIdx := mustEncode(t, batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "dialect", Value: batchcodec.StringValue("table-odata")},
		{Key: "query", Value: batchcodec.StringValue("val ge 20")},
		{Key: "docs", Value: batchcodec.ArrayValue(odataDocs)},
	}))
	odataIdx, err := batchcodec.DecodeMatchedIndices(mustDecodeOK(t, EvalResidualBatch(reqODataIdx)))
	if err != nil || len(odataIdx) != 1 || odataIdx[0] != 1 {
		t.Fatalf("table-odata indices: got=%v err=%v", odataIdx, err)
	}

	reqODataProj := mustEncode(t, batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "dialect", Value: batchcodec.StringValue("table-odata")},
		{Key: "query", Value: batchcodec.StringValue("val ge 20")},
		{Key: "selectFields", Value: batchcodec.ArrayValue([]batchcodec.Value{batchcodec.StringValue("RowKey")})},
		{Key: "docs", Value: batchcodec.ArrayValue(odataDocs)},
	}))
	odataItems, err := batchcodec.DecodeBatch(mustDecodeOK(t, EvalResidualBatch(reqODataProj)))
	if err != nil || len(odataItems) != 1 {
		t.Fatalf("table-odata projected: items=%v err=%v", odataItems, err)
	}
	if rk, ok := odataItems[0].Get("RowKey"); !ok || rk.Str != "r2" {
		t.Fatalf("expected RowKey='r2', got %+v", rk)
	}

	// 4. ddb-expr (wireItems=true + >2^53)
	ddbDocs := []batchcodec.Value{
		batchcodec.RawJSONValue([]byte(`{"pk":{"S":"1"},"n":{"N":"9007199254740992"}}`)),
		batchcodec.RawJSONValue([]byte(`{"pk":{"S":"2"},"n":{"N":"9007199254740993"}}`)),
	}
	reqDDB := mustEncode(t, batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "dialect", Value: batchcodec.StringValue("ddb-expr")},
		{Key: "query", Value: batchcodec.StringValue("n = :big")},
		{Key: "wireItems", Value: batchcodec.BoolValue(true)},
		{Key: "values", Value: batchcodec.ObjectValue([]batchcodec.Field{
			{Key: ":big", Value: batchcodec.ObjectValue([]batchcodec.Field{{Key: "N", Value: batchcodec.StringValue("9007199254740993")}})},
		})},
		{Key: "docs", Value: batchcodec.ArrayValue(ddbDocs)},
	}))
	ddbIdx, err := batchcodec.DecodeMatchedIndices(mustDecodeOK(t, EvalResidualBatch(reqDDB)))
	if err != nil || len(ddbIdx) != 1 || ddbIdx[0] != 1 {
		t.Fatalf("ddb-expr indices: got=%v err=%v", ddbIdx, err)
	}

	// 5. ddb-partiql
	pqlDocs := []batchcodec.Value{
		batchcodec.RawJSONValue([]byte(`{"id":"a","n":9007199254740992}`)),
		batchcodec.RawJSONValue([]byte(`{"id":"b","n":9007199254740993}`)),
	}
	reqPQL := mustEncode(t, batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "dialect", Value: batchcodec.StringValue("ddb-partiql")},
		{Key: "query", Value: batchcodec.StringValue(`SELECT * FROM "t" WHERE n = ?`)},
		{Key: "params", Value: batchcodec.ArrayValue([]batchcodec.Value{
			batchcodec.ObjectValue([]batchcodec.Field{{Key: "N", Value: batchcodec.StringValue("9007199254740993")}}),
		})},
		{Key: "docs", Value: batchcodec.ArrayValue(pqlDocs)},
	}))
	pqlIdx, err := batchcodec.DecodeMatchedIndices(mustDecodeOK(t, EvalResidualBatch(reqPQL)))
	if err != nil || len(pqlIdx) != 1 || pqlIdx[0] != 1 {
		t.Fatalf("ddb-partiql indices: got=%v err=%v", pqlIdx, err)
	}
}

func TestEvalCosmosPatchPreservesBigInt(t *testing.T) {
	req := mustEncode(t, batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "doc", Value: batchcodec.RawJSONValue([]byte(`{"id":"d1","seq":9007199254740992,"status":"old"}`))},
		{Key: "condition", Value: batchcodec.StringValue("from c where c.seq >= 9007199254740992")},
		{Key: "operations", Value: batchcodec.ArrayValue([]batchcodec.Value{
			batchcodec.ObjectValue([]batchcodec.Field{
				{Key: "op", Value: batchcodec.StringValue("incr")},
				{Key: "path", Value: batchcodec.StringValue("/seq")},
				{Key: "value", Value: batchcodec.Int64Value(1)},
			}),
			batchcodec.ObjectValue([]batchcodec.Field{
				{Key: "op", Value: batchcodec.StringValue("set")},
				{Key: "path", Value: batchcodec.StringValue("/status")},
				{Key: "value", Value: batchcodec.StringValue("new")},
			}),
		})},
	}))
	out, err := batchcodec.DecodeValue(mustDecodeOK(t, EvalCosmosPatch(req)))
	if err != nil {
		t.Fatalf("DecodeValue(patch): %v", err)
	}
	seqVal, ok := out.Get("seq")
	if !ok || seqVal.Kind != batchcodec.KindInt64 || seqVal.Int64 != 9007199254740993 {
		t.Fatalf("expected seq=9007199254740993, got %+v (ok=%v)", seqVal, ok)
	}
	stVal, ok := out.Get("status")
	if !ok || stVal.Str != "new" {
		t.Fatalf("expected status='new', got %+v", stVal)
	}
}

func TestEvalSNSFilterAllOps(t *testing.T) {
	policy := `{"tier":["gold"],"num":[{"numeric":[">",9007199254740992]}]}`

	// match
	reqMatch := mustEncode(t, batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "op", Value: batchcodec.StringValue("match")},
		{Key: "policy", Value: batchcodec.StringValue(policy)},
		{Key: "attributes", Value: batchcodec.ObjectValue([]batchcodec.Field{
			{Key: "tier", Value: batchcodec.ObjectValue([]batchcodec.Field{
				{Key: "DataType", Value: batchcodec.StringValue("String")},
				{Key: "StringValue", Value: batchcodec.StringValue("gold")},
			})},
			{Key: "num", Value: batchcodec.ObjectValue([]batchcodec.Field{
				{Key: "DataType", Value: batchcodec.StringValue("Number")},
				{Key: "StringValue", Value: batchcodec.StringValue("9007199254740993")},
			})},
		})},
	}))
	mVal, err := batchcodec.DecodeValue(mustDecodeOK(t, EvalSNSFilter(reqMatch)))
	if err != nil || mVal.Kind != batchcodec.KindBool || !mVal.Bool {
		t.Fatalf("SNS match expected true, got %+v err=%v", mVal, err)
	}

	// batch
	reqBatch := mustEncode(t, batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "op", Value: batchcodec.StringValue("batch")},
		{Key: "policy", Value: batchcodec.StringValue(`{"env":["prod"]}`)},
		{Key: "docs", Value: batchcodec.ArrayValue([]batchcodec.Value{
			batchcodec.ObjectValue([]batchcodec.Field{
				{Key: "attributes", Value: batchcodec.ObjectValue([]batchcodec.Field{
					{Key: "env", Value: batchcodec.StringValue("dev")},
				})},
			}),
			batchcodec.ObjectValue([]batchcodec.Field{
				{Key: "attributes", Value: batchcodec.ObjectValue([]batchcodec.Field{
					{Key: "env", Value: batchcodec.StringValue("prod")},
				})},
			}),
		})},
	}))
	idx, err := batchcodec.DecodeMatchedIndices(mustDecodeOK(t, EvalSNSFilter(reqBatch)))
	if err != nil || len(idx) != 1 || idx[0] != 1 {
		t.Fatalf("SNS batch expected [1], got %v err=%v", idx, err)
	}

	// compile
	reqCompile := mustEncode(t, batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "op", Value: batchcodec.StringValue("compile")},
		{Key: "policy", Value: batchcodec.StringValue(`{"env":["prod"]}`)},
		{Key: "scope", Value: batchcodec.StringValue("MessageAttributes")},
	}))
	cVal, err := batchcodec.DecodeValue(mustDecodeOK(t, EvalSNSFilter(reqCompile)))
	if err != nil {
		t.Fatalf("SNS compile decode: %v", err)
	}
	if okVal, ok := cVal.Get("ok"); !ok || !okVal.Bool {
		t.Fatalf("expected compile ok=true, got %+v", cVal)
	}
	if comp, ok := cVal.Get("compiled"); !ok || comp.Str == "" {
		t.Fatalf("expected non-empty compiled filter, got %+v", cVal)
	}
}

func TestEvalSBSQLFilterAllOps(t *testing.T) {
	msg1 := batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "messageId", Value: batchcodec.StringValue("m1")},
		{Key: "subject", Value: batchcodec.StringValue("orders.created")},
		{Key: "appProperties", Value: batchcodec.ObjectValue([]batchcodec.Field{
			{Key: "priority", Value: batchcodec.Int64Value(1)},
		})},
	})
	msg2 := batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "messageId", Value: batchcodec.StringValue("m2")},
		{Key: "subject", Value: batchcodec.StringValue("orders.created")},
		{Key: "appProperties", Value: batchcodec.ObjectValue([]batchcodec.Field{
			{Key: "priority", Value: batchcodec.Int64Value(5)},
		})},
	})

	// match
	reqMatch := mustEncode(t, batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "op", Value: batchcodec.StringValue("match")},
		{Key: "expr", Value: batchcodec.StringValue("sys.Subject = 'orders.created' AND priority >= 3")},
		{Key: "message", Value: msg2},
	}))
	mVal, err := batchcodec.DecodeValue(mustDecodeOK(t, EvalSBSQLFilter(reqMatch)))
	if err != nil || !mVal.Bool {
		t.Fatalf("SB match expected true, got %+v err=%v", mVal, err)
	}

	// batch
	reqBatch := mustEncode(t, batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "op", Value: batchcodec.StringValue("batch")},
		{Key: "expr", Value: batchcodec.StringValue("priority >= 3")},
		{Key: "messages", Value: batchcodec.ArrayValue([]batchcodec.Value{msg1, msg2})},
	}))
	idx, err := batchcodec.DecodeMatchedIndices(mustDecodeOK(t, EvalSBSQLFilter(reqBatch)))
	if err != nil || len(idx) != 1 || idx[0] != 1 {
		t.Fatalf("SB batch expected [1], got %v err=%v", idx, err)
	}

	// action
	reqAction := mustEncode(t, batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "op", Value: batchcodec.StringValue("action")},
		{Key: "action", Value: batchcodec.StringValue("SET priority = priority + 10; SET routed = 'yes'")},
		{Key: "message", Value: msg2},
	}))
	updatedVal, err := batchcodec.DecodeValue(mustDecodeOK(t, EvalSBSQLFilter(reqAction)))
	if err != nil {
		t.Fatalf("SB action decode: %v", err)
	}
	updatedMsg, err := sbcore.MessageFromBatchValue(updatedVal)
	if err != nil {
		t.Fatalf("MessageFromBatchValue: %v", err)
	}
	if updatedMsg.AppProperties["routed"] != "yes" || updatedMsg.AppProperties["priority"] != int64(15) {
		t.Fatalf("unexpected updated AppProperties: %+v", updatedMsg.AppProperties)
	}

	// compile SQL & CorrelationFilter
	reqCompileSQL := mustEncode(t, batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "op", Value: batchcodec.StringValue("compile")},
		{Key: "expr", Value: batchcodec.StringValue("sys.Subject = 'orders.created' AND priority = 'high'")},
	}))
	compSQL, err := batchcodec.DecodeValue(mustDecodeOK(t, EvalSBSQLFilter(reqCompileSQL)))
	if err != nil {
		t.Fatalf("SB compile SQL: %v", err)
	}
	if okVal, _ := compSQL.Get("ok"); !okVal.Bool {
		t.Fatalf("expected SB SQL compile ok=true, got %+v", compSQL)
	}

	reqCompileCF := mustEncode(t, batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "op", Value: batchcodec.StringValue("compile")},
		{Key: "correlationFilter", Value: batchcodec.ObjectValue([]batchcodec.Field{
			{Key: "subject", Value: batchcodec.StringValue("alerts")},
		})},
	}))
	compCF, err := batchcodec.DecodeValue(mustDecodeOK(t, EvalSBSQLFilter(reqCompileCF)))
	if err != nil {
		t.Fatalf("SB compile CF: %v", err)
	}
	if okVal, _ := compCF.Get("ok"); !okVal.Bool {
		t.Fatalf("expected SB CF compile ok=true, got %+v", compCF)
	}
}

func TestStructuredErrorEnvelopesAndOneCrossingDispatch(t *testing.T) {
	assertZeroAllocs(t)

	// 1. bridge-semantic-strict: Cosmos unsupported ST_* builtin
	reqStrict := mustEncode(t, batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "dialect", Value: batchcodec.StringValue("cosmos-sql")},
		{Key: "query", Value: batchcodec.StringValue("SELECT * FROM c WHERE ST_DISTANCE(c.loc, c.target) < 10")},
	}))
	errStrict := mustDecodeErr(t, CompileQuery(reqStrict))
	if origin, _ := errStrict.Get("errorOrigin"); origin.Str != coretypes.OriginBridgeSemanticStrict {
		t.Fatalf("expected errorOrigin=%q, got %+v", coretypes.OriginBridgeSemanticStrict, origin)
	}
	if hasSub, _ := errStrict.Get("hasSubStatus"); !hasSub.Bool {
		t.Fatalf("expected hasSubStatus=true for ST_* error")
	}

	// 2. bridge-semantic-strict: Cosmos patch invalid path without leading '/'
	reqPatchStrict := mustEncode(t, batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "doc", Value: batchcodec.RawJSONValue([]byte(`{"id":"1"}`))},
		{Key: "operations", Value: batchcodec.ArrayValue([]batchcodec.Value{
			batchcodec.ObjectValue([]batchcodec.Field{
				{Key: "op", Value: batchcodec.StringValue("set")},
				{Key: "path", Value: batchcodec.StringValue("badpath")},
				{Key: "value", Value: batchcodec.Int64Value(1)},
			}),
		})},
	}))
	errPatchStrict := mustDecodeErr(t, EvalCosmosPatch(reqPatchStrict))
	if origin, _ := errPatchStrict.Get("errorOrigin"); origin.Str != coretypes.OriginBridgeSemanticStrict {
		t.Fatalf("expected errorOrigin=%q for invalid patch path, got %+v", coretypes.OriginBridgeSemanticStrict, origin)
	}

	// 3. bridge-validation: syntax error / unknown dialect / invalid SNS JSON
	reqVal := mustEncode(t, batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "dialect", Value: batchcodec.StringValue("unknown-dialect")},
	}))
	errVal := mustDecodeErr(t, CompileQuery(reqVal))
	if origin, _ := errVal.Get("errorOrigin"); origin.Str != coretypes.OriginBridgeValidation {
		t.Fatalf("expected errorOrigin=%q, got %+v", coretypes.OriginBridgeValidation, origin)
	}

	reqSNSBad := mustEncode(t, batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "op", Value: batchcodec.StringValue("match")},
		{Key: "policy", Value: batchcodec.StringValue("{bad-json")},
	}))
	errSNS := mustDecodeErr(t, EvalSNSFilter(reqSNSBad))
	if origin, _ := errSNS.Get("errorOrigin"); origin.Str != coretypes.OriginBridgeValidation {
		t.Fatalf("expected errorOrigin=%q for invalid SNS JSON, got %+v", coretypes.OriginBridgeValidation, origin)
	}

	// 4. End-to-end 1-crossing Dispatch* wrappers via scratch buffer
	sPtr := GetScratchBuf()
	copy(ScratchSlice()[:len(reqStrict)], reqStrict)
	packed := DispatchCompileQuery(sPtr, uint32(len(reqStrict)))
	respBytes, needsFree, outPtr, err := ReadPackedOutput(packed)
	if err != nil || needsFree || outPtr != sPtr {
		t.Fatalf("DispatchCompileQuery scratch failed: err=%v needsFree=%v outPtr=%d", err, needsFree, outPtr)
	}
	errStrict2 := mustDecodeErr(t, respBytes)
	if origin, _ := errStrict2.Get("errorOrigin"); origin.Str != coretypes.OriginBridgeSemanticStrict {
		t.Fatalf("DispatchCompileQuery errorOrigin mismatch: %+v", origin)
	}
	assertZeroAllocs(t)
}
