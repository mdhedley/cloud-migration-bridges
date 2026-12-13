package awsdynamodb_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/sdks/go/awsdynamodb"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
	"google.golang.org/api/option"
	"google.golang.org/grpc/metadata"
)

type memBackend struct {
	mu              sync.RWMutex
	cols            map[string]map[string]map[string]any
	recordedReasons []string
}

func newMemBackend() *memBackend {
	return &memBackend{cols: make(map[string]map[string]map[string]any)}
}

func (m *memBackend) recordMetadata(ctx context.Context) {
	if md, ok := metadata.FromOutgoingContext(ctx); ok {
		for _, v := range md.Get(core.MetadataRequestReason) {
			m.recordedReasons = append(m.recordedReasons, v)
		}
	}
}

func (m *memBackend) Get(ctx context.Context, col, id string) (map[string]any, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.recordMetadata(ctx)
	d, ok := m.cols[col][id]
	if !ok {
		return nil, nil
	}
	cp := make(map[string]any, len(d))
	for k, v := range d {
		cp[k] = v
	}
	return cp, nil
}

func (m *memBackend) Set(ctx context.Context, col, id string, fields map[string]any) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.recordMetadata(ctx)
	if m.cols[col] == nil {
		m.cols[col] = make(map[string]map[string]any)
	}
	cp := make(map[string]any, len(fields))
	for k, v := range fields {
		cp[k] = v
	}
	m.cols[col][id] = cp
	return nil
}

func (m *memBackend) Delete(ctx context.Context, col, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.recordMetadata(ctx)
	delete(m.cols[col], id)
	return nil
}

func (m *memBackend) RunTx(ctx context.Context, fn func(context.Context, awsdynamodb.TxBackend) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var ops []func()
	tx := &memTx{owner: m, ops: &ops}
	if err := fn(ctx, tx); err != nil {
		return err
	}
	for _, op := range ops {
		op()
	}
	return nil
}

type memTx struct {
	owner *memBackend
	ops   *[]func()
}

func (t *memTx) Get(ctx context.Context, col, id string) (map[string]any, error) {
	t.owner.recordMetadata(ctx)
	d, ok := t.owner.cols[col][id]
	if !ok {
		return nil, nil
	}
	cp := make(map[string]any, len(d))
	for k, v := range d {
		cp[k] = v
	}
	return cp, nil
}

func (t *memTx) Set(ctx context.Context, col, id string, fields map[string]any) error {
	t.owner.recordMetadata(ctx)
	cp := make(map[string]any, len(fields))
	for k, v := range fields {
		cp[k] = v
	}
	*t.ops = append(*t.ops, func() {
		if t.owner.cols[col] == nil {
			t.owner.cols[col] = make(map[string]map[string]any)
		}
		t.owner.cols[col][id] = cp
	})
	return nil
}

func (t *memTx) Delete(ctx context.Context, col, id string) error {
	t.owner.recordMetadata(ctx)
	*t.ops = append(*t.ops, func() {
		delete(t.owner.cols[col], id)
	})
	return nil
}

func TestNativeFirestoreEscapeHatchOffline(t *testing.T) {
	c, err := awsdynamodb.NewClient(context.Background(), awsdynamodb.Options{
		ProjectID:     "test-proj",
		ClientOptions: []option.ClientOption{option.WithoutAuthentication()},
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer c.Close()
	if c.NativeFirestore() == nil {
		t.Fatal("expected non-nil *firestore.Client")
	}
	if c.SchemaMode() != core.BilingualNative {
		t.Fatalf("SchemaMode = %v, want BilingualNative", c.SchemaMode())
	}

	// Production constructor must require ProjectID (no hidden test defaults).
	t.Setenv("GOOGLE_CLOUD_PROJECT", "")
	t.Setenv("GCP_PROJECT", "")
	if _, err := awsdynamodb.NewClient(context.Background(), awsdynamodb.Options{Backend: newMemBackend()}); err == nil {
		t.Fatal("expected error when ProjectID and env vars are empty")
	}
}

func TestStage1Stage2BilingualParityAndDocKeys(t *testing.T) {
	if got := awsdynamodb.EncodeDocKeyComponent("CUST#1"); got != "CUST#1" {
		t.Fatalf("CUST#1 = %q", got)
	}
	if got := awsdynamodb.EncodeDocKeyComponent("user:a@b-1_2.3"); got != "user:a@b-1_2.3" {
		t.Fatalf("safe = %q", got)
	}
	if got := awsdynamodb.EncodeDocKeyComponent("."); got != "~b64u~Lg" {
		t.Fatalf(". = %q", got)
	}
	if got := awsdynamodb.EncodeDocKeyComponent(".."); got != "~b64u~Li4" {
		t.Fatalf(".. = %q", got)
	}
	if got := awsdynamodb.EncodeDocKeyComponent("__proto__"); got != "~b64u~X19wcm90b19f" {
		t.Fatalf("__proto__ = %q", got)
	}
	if got := awsdynamodb.EncodeDocKeyComponent("a/b"); got != "~b64u~YS9i" {
		t.Fatalf("a/b = %q", got)
	}
	if got := awsdynamodb.EncodeDocKeyComponent("x~y"); got != "~b64u~eH55" {
		t.Fatalf("x~y = %q", got)
	}
	if got := awsdynamodb.EncodeDocKeyComponent(strings.Repeat("x", 257)); !strings.HasPrefix(got, "~b64u~") {
		t.Fatalf("257B = %q", got)
	}

	if got := awsdynamodb.EncodeOrderedStringKey("ORD#1"); got != "ORD#1" {
		t.Fatalf("ORD#1 = %q", got)
	}
	if got := awsdynamodb.EncodeOrderedStringKey("a/b"); got != "~x~612f62" {
		t.Fatalf("ordered a/b = %q", got)
	}
	if got := awsdynamodb.EncodeOrderedStringKey(".."); got != "~x~2e2e" {
		t.Fatalf("ordered .. = %q", got)
	}

	mem := newMemBackend()
	c, err := awsdynamodb.NewClient(context.Background(), awsdynamodb.Options{ProjectID: "p", Backend: mem})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer c.Close()

	if err := c.PutItem(context.Background(), "BinKeys", awsdynamodb.Item{
		"PK": awsdynamodb.BytesAV([]byte{0xde, 0xad, 0xbe, 0xef}),
		"v":  awsdynamodb.StringAV("ok"),
	}, ""); err != nil {
		t.Fatalf("PutItem BinKeys: %v", err)
	}
	if _, ok := mem.cols["BinKeys"]["deadbeef"]; !ok {
		t.Fatalf("expected hex doc ID 'deadbeef', got %+v", mem.cols["BinKeys"])
	}

	it := awsdynamodb.Item{
		"PK":    awsdynamodb.StringAV("ORD#1"),
		"SK":    awsdynamodb.StringAV("META"),
		"n":     awsdynamodb.NumAV("-42.5"),
		"big":   awsdynamodb.NumAV("10000000000000000000000000000000000001"),
		"trail": awsdynamodb.NumAV("1.230"),
		"b":     awsdynamodb.BytesAV([]byte{0xde, 0xad}),
		"flag":  awsdynamodb.BoolAV(true),
		"nil":   awsdynamodb.NullAV(true),
		"lst":   awsdynamodb.ListAV([]awsdynamodb.AttributeValue{awsdynamodb.StringAV("a"), awsdynamodb.NumAV("1.230"), awsdynamodb.SSAV([]string{"y", "x"})}),
		"mp":    awsdynamodb.MapAV(map[string]awsdynamodb.AttributeValue{"k": awsdynamodb.BoolAV(false), "sub": awsdynamodb.NumAV("9999999999999999999999")}),
		"ss":    awsdynamodb.SSAV([]string{"b", "a"}),
		"ns":    awsdynamodb.NSAV([]string{"10", "2.5", "10000000000000000000000000000000000001"}),
		"bs":    awsdynamodb.BSAV([][]byte{[]byte("z")}),
	}

	nativeFields, err := awsdynamodb.ItemToDocumentFields(it, core.BilingualNative, true)
	if err != nil {
		t.Fatalf("ItemToDocumentFields: %v", err)
	}
	if f, ok := nativeFields["n"].(float64); !ok || f != -42.5 {
		t.Fatalf("expected float64(-42.5), got %T %v", nativeFields["n"], nativeFields["n"])
	}
	if _, hasRaw := nativeFields[awsdynamodb.StrictRawField]; hasRaw {
		t.Fatal("did not expect _ddb_raw in BilingualNative")
	}
	meta, ok := nativeFields[awsdynamodb.DDBMetaField].(map[string]any)
	if !ok {
		t.Fatalf("expected _ddb_meta map, got %T", nativeFields[awsdynamodb.DDBMetaField])
	}
	if meta["sets"] == nil || meta["big_nums"] == nil || meta["ns_exact"] == nil {
		t.Fatalf("expected sets, big_nums, ns_exact in _ddb_meta, got %+v", meta)
	}
	back, err := awsdynamodb.DocumentFieldsToItem(nativeFields)
	if err != nil || *back["n"].N != "-42.5" || *back["big"].N != "10000000000000000000000000000000000001" || *back["trail"].N != "1.230" {
		t.Fatalf("DocumentFieldsToItem: back=%+v err=%v", back, err)
	}

	strictFields, err := awsdynamodb.ItemToDocumentFields(it, core.StrictEnvelope, true)
	if err != nil {
		t.Fatalf("StrictEnvelope ItemToDocumentFields: %v", err)
	}
	if _, hasRaw := strictFields[awsdynamodb.StrictRawField].(string); !hasRaw {
		t.Fatal("expected string _ddb_raw in StrictEnvelope")
	}

	ordered := []string{"-100", "-2.5", "0", "0.5", "9", "100", "10000000000000000000000000000000000000", "10000000000000000000000000000000000001"}
	enc := make([]string, len(ordered))
	for i, n := range ordered {
		enc[i], err = awsdynamodb.EncodeELEN(n)
		if err != nil {
			t.Fatalf("EncodeELEN(%s): %v", n, err)
		}
	}
	cp := append([]string(nil), enc...)
	sort.Strings(cp)
	if strings.Join(enc, ",") != strings.Join(cp, ",") || enc[6] == enc[7] {
		t.Fatalf("ELEN sort/precision mismatch: %v vs %v", enc, cp)
	}

	if _, err := awsdynamodb.EncodeELEN("100000000000000000000000000000000000001"); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("expected ErrValidation for 39 digits, got %v", err)
	}
	if _, err := awsdynamodb.ItemToDocumentFields(awsdynamodb.Item{"bad": awsdynamodb.SSAV(nil)}, core.BilingualNative, true); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("expected ErrValidation for empty SS, got %v", err)
	}
	if _, err := awsdynamodb.ItemToDocumentFields(awsdynamodb.Item{"bad": awsdynamodb.NullAV(false)}, core.BilingualNative, true); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("expected ErrValidation for NULL=false, got %v", err)
	}
	if _, err := awsdynamodb.ValidateItem(awsdynamodb.Item{"big": awsdynamodb.StringAV(strings.Repeat("x", awsdynamodb.MaxDynamoDBItemBytes+1))}, true); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("expected ErrValidation over 400 KiB, got %v", err)
	}
}

func TestCRUDAtomicTransactionsAuditReasonAndRedaction(t *testing.T) {
	mem := newMemBackend()
	c, err := awsdynamodb.NewClient(context.Background(), awsdynamodb.Options{
		ProjectID: "p",
		Backend:   mem,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer c.Close()

	const secret = "go-oidc-secret-token"
	actorObj := core.AuditActor{Actor: "alice@corp.com", Reason: "go-test", OIDCToken: secret}
	if strings.Contains(actorObj.String(), secret) || strings.Contains(fmt.Sprintf("%#v", actorObj), secret) {
		t.Fatal("AuditActor String/GoString leaked OIDCToken")
	}
	rawJSON, _ := json.Marshal(actorObj)
	if strings.Contains(string(rawJSON), secret) {
		t.Fatal("AuditActor JSON leaked OIDCToken")
	}

	ctx := c.WithAuditActor(context.Background(), actorObj)
	actor, ok := c.EffectiveAuditActor(ctx)
	if !ok || actor.Actor != "alice@corp.com" {
		t.Fatalf("EffectiveAuditActor = (%+v, %v)", actor, ok)
	}

	if err := c.PutItem(ctx, "Orders", awsdynamodb.Item{}, ""); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("expected ErrValidation on empty Item, got %v", err)
	}

	if err := c.PutItem(ctx, "Orders", awsdynamodb.Item{"PK": awsdynamodb.StringAV("C1"), "SK": awsdynamodb.StringAV("O1")}, ""); err != nil {
		t.Fatalf("PutItem: %v", err)
	}
	if _, exists := mem.cols["Orders"]["C1#~#O1"]; !exists {
		t.Fatalf("expected Stage 1 DocID 'C1#~#O1', got %+v", mem.cols["Orders"])
	}
	if len(mem.recordedReasons) == 0 || !strings.Contains(mem.recordedReasons[0], "actor=alice@corp.com") {
		t.Fatalf("expected x-goog-request-reason in gRPC outgoing metadata, got %+v", mem.recordedReasons)
	}
	for _, r := range mem.recordedReasons {
		if strings.Contains(r, secret) {
			t.Fatalf("x-goog-request-reason leaked OIDCToken: %q", r)
		}
	}

	got, err := c.GetItem(ctx, "Orders", awsdynamodb.Item{"PK": awsdynamodb.StringAV("C1"), "SK": awsdynamodb.StringAV("O1")})
	if err != nil || *got["PK"].S != "C1" {
		t.Fatalf("GetItem: got=%+v err=%v", got, err)
	}
	if err := c.PutItem(ctx, "Orders", awsdynamodb.Item{"PK": awsdynamodb.StringAV("C1"), "SK": awsdynamodb.StringAV("O1")}, "attribute_not_exists(PK)"); !errors.Is(err, awsdynamodb.ErrConditionalCheckFailed) {
		t.Fatalf("expected ErrConditionalCheckFailed, got %v", err)
	}

	// Atomic rollback: item 0 must not commit if item 1 fails condition
	if err := c.TransactWritePuts(ctx, []awsdynamodb.TransactPut{
		{TableName: "Orders", Item: awsdynamodb.Item{"PK": awsdynamodb.StringAV("TXROLL"), "SK": awsdynamodb.StringAV("1")}},
		{TableName: "Orders", Item: awsdynamodb.Item{"PK": awsdynamodb.StringAV("C1"), "SK": awsdynamodb.StringAV("O1")}, ConditionExpression: "attribute_not_exists(PK)"},
	}, ""); !errors.Is(err, awsdynamodb.ErrTransactionCanceled) {
		t.Fatalf("expected ErrTransactionCanceled, got %v", err)
	}
	if _, leaked := mem.cols["Orders"]["TXROLL#~#1"]; leaked {
		t.Fatal("atomic rollback failed: TXROLL#~#1 persisted")
	}

	puts := []awsdynamodb.TransactPut{{TableName: "Orders", Item: awsdynamodb.Item{"PK": awsdynamodb.StringAV("TX1")}, ConditionExpression: "attribute_not_exists(PK)"}}
	if err := c.TransactWritePuts(ctx, puts, "tok-1"); err != nil {
		t.Fatalf("TransactWritePuts 1: %v", err)
	}
	if err := c.TransactWritePuts(ctx, puts, "tok-1"); err != nil {
		t.Fatalf("TransactWritePuts replay: %v", err)
	}
	if err := c.TransactWritePuts(ctx, []awsdynamodb.TransactPut{{TableName: "Orders", Item: awsdynamodb.Item{"PK": awsdynamodb.StringAV("TX2")}}}, "tok-1"); !errors.Is(err, awsdynamodb.ErrIdempotentParameterMismatch) {
		t.Fatalf("expected ErrIdempotentParameterMismatch, got %v", err)
	}
	if err := c.TransactWritePuts(ctx, puts, ""); !errors.Is(err, awsdynamodb.ErrTransactionCanceled) {
		t.Fatalf("expected ErrTransactionCanceled, got %v", err)
	}
}

func TestFullConditionExpressionEvalInPutAndTransact(t *testing.T) {
	mem := newMemBackend()
	c, err := awsdynamodb.NewClient(context.Background(), awsdynamodb.Options{
		ProjectID: "p",
		Backend:   mem,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer c.Close()
	ctx := context.Background()

	// Seed item with two matching attributes.
	if err := c.PutItem(ctx, "Orders", awsdynamodb.Item{
		"PK":  awsdynamodb.StringAV("COND1"),
		"SK":  awsdynamodb.StringAV("V1"),
		"lhs": awsdynamodb.NumAV("42"),
		"rhs": awsdynamodb.NumAV("42"),
	}, ""); err != nil {
		t.Fatalf("seed PutItem: %v", err)
	}

	// Invalid ConditionExpression syntax (reserved keyword) must fail with ErrValidation.
	if err := c.PutItem(ctx, "Orders", awsdynamodb.Item{
		"PK": awsdynamodb.StringAV("COND1"),
		"SK": awsdynamodb.StringAV("V1"),
	}, "status = status"); !errors.Is(err, awsdynamodb.ErrValidation) {
		t.Fatalf("expected ErrValidation for reserved keyword, got %v", err)
	}

	// Compound condition (attribute_exists AND lhs = rhs) succeeds when lhs == rhs.
	if err := c.PutItem(ctx, "Orders", awsdynamodb.Item{
		"PK":  awsdynamodb.StringAV("COND1"),
		"SK":  awsdynamodb.StringAV("V1"),
		"lhs": awsdynamodb.NumAV("42"),
		"rhs": awsdynamodb.NumAV("99"),
	}, "attribute_exists(PK) AND lhs = rhs"); err != nil {
		t.Fatalf("expected compound PutItem to succeed, got %v", err)
	}

	// Now lhs != rhs -> compound condition fails with ErrConditionalCheckFailed.
	if err := c.PutItem(ctx, "Orders", awsdynamodb.Item{
		"PK": awsdynamodb.StringAV("COND1"),
		"SK": awsdynamodb.StringAV("V1"),
	}, "attribute_exists(PK) AND lhs = rhs"); !errors.Is(err, awsdynamodb.ErrConditionalCheckFailed) {
		t.Fatalf("expected ErrConditionalCheckFailed, got %v", err)
	}

	// TransactWritePuts evaluates full conditions including attribute_exists on missing item.
	if err := c.TransactWritePuts(ctx, []awsdynamodb.TransactPut{
		{
			TableName:           "Orders",
			Item:                awsdynamodb.Item{"PK": awsdynamodb.StringAV("MISSING"), "SK": awsdynamodb.StringAV("1")},
			ConditionExpression: "attribute_exists(PK)",
		},
	}, ""); !errors.Is(err, awsdynamodb.ErrTransactionCanceled) {
		t.Fatalf("expected ErrTransactionCanceled for missing attribute_exists, got %v", err)
	}

	// TransactWritePuts succeeds with NOT attribute_exists(missing_field) on existing item.
	if err := c.TransactWritePuts(ctx, []awsdynamodb.TransactPut{
		{
			TableName:           "Orders",
			Item:                awsdynamodb.Item{"PK": awsdynamodb.StringAV("COND1"), "SK": awsdynamodb.StringAV("V1"), "lhs": awsdynamodb.NumAV("1")},
			ConditionExpression: "attribute_exists(PK) AND NOT attribute_exists(missing_attr)",
		},
	}, ""); err != nil {
		t.Fatalf("expected TransactWritePuts compound condition to succeed, got %v", err)
	}
}
