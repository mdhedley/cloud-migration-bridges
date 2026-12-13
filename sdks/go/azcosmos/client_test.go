package azcosmos_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/sdks/go/azcosmos"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type memBackend struct {
	mu              sync.Mutex
	cols            map[string]map[string]azcosmos.StoredDoc
	recordedReasons []string
	clockNs         atomic.Int64
}

func newMemBackend() *memBackend {
	b := &memBackend{cols: make(map[string]map[string]azcosmos.StoredDoc)}
	b.clockNs.Store(1_700_000_000_000_000_000)
	return b
}

func (m *memBackend) recordMetadata(ctx context.Context) {
	if md, ok := metadata.FromOutgoingContext(ctx); ok {
		for _, v := range md.Get(core.MetadataRequestReason) {
			m.recordedReasons = append(m.recordedReasons, v)
		}
	}
}

func (m *memBackend) Get(ctx context.Context, col, id string) (*azcosmos.StoredDoc, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.recordMetadata(ctx)
	d, ok := m.cols[col][id]
	if !ok {
		return nil, nil
	}
	return &d, nil
}

func (m *memBackend) Set(ctx context.Context, col, id string, fields map[string]any) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.recordMetadata(ctx)
	if m.cols[col] == nil {
		m.cols[col] = make(map[string]azcosmos.StoredDoc)
	}
	ns := m.clockNs.Add(1_000_000)
	m.cols[col][id] = azcosmos.StoredDoc{ID: id, Fields: fields, UpdateTimeNs: ns}
	return nil
}

func (m *memBackend) Delete(ctx context.Context, col, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.recordMetadata(ctx)
	delete(m.cols[col], id)
	return nil
}

func (m *memBackend) List(ctx context.Context, col string) ([]azcosmos.StoredDoc, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.recordMetadata(ctx)
	out := make([]azcosmos.StoredDoc, 0, len(m.cols[col]))
	for id, d := range m.cols[col] {
		d.ID = id
		out = append(out, d)
	}
	return out, nil
}

func (m *memBackend) RunTx(ctx context.Context, fn func(context.Context, azcosmos.TxBackend) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var ops []func() error
	tx := &memTx{owner: m, ops: &ops}
	if err := fn(ctx, tx); err != nil {
		return err
	}
	for _, op := range ops {
		if err := op(); err != nil {
			return err
		}
	}
	return nil
}

type memTx struct {
	owner *memBackend
	ops   *[]func() error
}

func (t *memTx) Get(ctx context.Context, col, id string) (*azcosmos.StoredDoc, error) {
	t.owner.recordMetadata(ctx)
	d, ok := t.owner.cols[col][id]
	if !ok {
		return nil, nil
	}
	return &d, nil
}

func (t *memTx) Set(_ context.Context, col, id string, fields map[string]any) error {
	*t.ops = append(*t.ops, func() error {
		if t.owner.cols[col] == nil {
			t.owner.cols[col] = make(map[string]azcosmos.StoredDoc)
		}
		ns := t.owner.clockNs.Add(1_000_000)
		t.owner.cols[col][id] = azcosmos.StoredDoc{ID: id, Fields: fields, UpdateTimeNs: ns}
		return nil
	})
	return nil
}

func (t *memTx) Delete(_ context.Context, col, id string) error {
	*t.ops = append(*t.ops, func() error {
		delete(t.owner.cols[col], id)
		return nil
	})
	return nil
}

func TestStage1Stage2DocIDAndTableParityVectors(t *testing.T) {
	cases := []struct {
		got, want string
	}{
		{azcosmos.CosmosDocID("TENANT#77", "ord-9001"), "TENANT#77#~#ord-9001"},
		{azcosmos.CosmosDocID("a/b", "c/d"), "~b64u~YS9i#~#~b64u~Yy9k"},
		{azcosmos.CosmosDocID("__proto__", "__proto__"), "~b64u~X19wcm90b19f#~#~b64u~X19wcm90b19f"},
		{azcosmos.CosmosDocID(".", ".."), "~b64u~Lg#~#~b64u~Li4"},
		{azcosmos.TableDocID("p1", "a/b"), "p1#~#~x~612f62"},
		{azcosmos.TableDocID("TENANT#1", "row-1"), "TENANT#1#~#row-1"},
	}
	for _, tc := range cases {
		if tc.got != tc.want {
			t.Fatalf("got %q, want %q", tc.got, tc.want)
		}
	}
}

func TestNativeClientAndForAuditActorConcreteAndRedaction(t *testing.T) {
	backend := newMemBackend()
	client, err := azcosmos.NewClient(context.Background(), azcosmos.ClientOptions{
		ProjectID:     "test-proj",
		Backend:       backend,
		ClientOptions: []option.ClientOption{option.WithoutAuthentication()},
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer func() { _ = client.Close() }()

	if client.NativeFirestore() == nil {
		t.Fatal("expected non-nil *firestore.Client from NativeFirestore()")
	}

	// Production constructor must require ProjectID (no hidden test defaults).
	t.Setenv("GOOGLE_CLOUD_PROJECT", "")
	t.Setenv("GCP_PROJECT", "")
	if _, err := azcosmos.NewClient(context.Background(), azcosmos.ClientOptions{Backend: backend}); err == nil {
		t.Fatal("expected error when ProjectID and env vars are empty")
	}

	const secret = "go-cosmos-oidc-secret"
	actor := core.AuditActor{Actor: "alice@corp.com", OIDCToken: secret}
	bound, err := client.ForAuditActor(actor)
	if err != nil {
		t.Fatalf("ForAuditActor failed: %v", err)
	}
	var _ *azcosmos.Client = bound

	orders := bound.Database("shop").Container("orders")
	if _, err := orders.CreateItem(context.Background(), "acme", map[string]any{
		"id": "o1", "tenantId": "acme", "total": 10, "ttl": -1, "tags": []any{"vip"},
	}); err != nil {
		t.Fatalf("CreateItem failed: %v", err)
	}

	if len(backend.recordedReasons) == 0 {
		t.Fatal("expected recorded audit reasons")
	}
	for _, r := range backend.recordedReasons {
		if !strings.Contains(r, "actor=alice@corp.com") {
			t.Fatalf("missing actor in reason %q", r)
		}
		if strings.Contains(r, secret) {
			t.Fatalf("secret leaked in reason %q", r)
		}
	}
}

func TestCodecCrudPatchQueryBatchAndTables(t *testing.T) {
	backend := newMemBackend()
	client, err := azcosmos.NewClient(context.Background(), azcosmos.ClientOptions{
		ProjectID: "test-proj",
		Backend:   backend,
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer func() { _ = client.Close() }()

	orders := client.Database("shop").Container("orders")
	ctx := client.WithAuditActor(context.Background(), core.AuditActor{Actor: "bob@corp.com", OIDCToken: "tok"})
	created, err := orders.CreateItem(ctx, "TENANT#77", map[string]any{
		"id": "o1", "tenantId": "TENANT#77", "total": 10, "ttl": -1, "tags": []any{"vip", "fast"},
	})
	if err != nil {
		t.Fatalf("CreateItem: %v", err)
	}
	if created["ttl"] != -1 {
		t.Fatalf("expected ttl=-1 preserved, got %v", created["ttl"])
	}
	// Verify no synthetic "pk" injected into BILINGUAL_NATIVE stored doc
	storedDoc := backend.cols["orders"][azcosmos.CosmosDocID("TENANT#77", "o1")]
	if _, hasPK := storedDoc.Fields["pk"]; hasPK {
		t.Fatalf("unexpected synthetic pk field in BILINGUAL_NATIVE stored doc: %v", storedDoc.Fields)
	}
	etag, _ := created["_etag"].(string)

	// Validation: empty id, ttl < -1, ttl == 0, fractional ttl
	if _, err := orders.CreateItem(ctx, "TENANT#77", map[string]any{"id": "  "}); !errors.Is(err, azcosmos.ErrBadRequest) {
		t.Fatalf("expected ErrBadRequest for empty id, got %v", err)
	}
	if _, err := orders.CreateItem(ctx, "TENANT#77", map[string]any{"id": "tneg", "ttl": -2}); !errors.Is(err, azcosmos.ErrBadRequest) {
		t.Fatalf("expected ErrBadRequest for ttl=-2, got %v", err)
	}
	if _, err := orders.CreateItem(ctx, "TENANT#77", map[string]any{"id": "tzero", "ttl": 0}); !errors.Is(err, azcosmos.ErrBadRequest) {
		t.Fatalf("expected ErrBadRequest for ttl=0, got %v", err)
	}
	if _, err := orders.CreateItem(ctx, "TENANT#77", map[string]any{"id": "tfloat", "ttl": 1.5}); !errors.Is(err, azcosmos.ErrBadRequest) {
		t.Fatalf("expected ErrBadRequest for ttl=1.5, got %v", err)
	}

	_, err = orders.CreateItem(ctx, "TENANT#77", map[string]any{"id": "o1", "tenantId": "TENANT#77"})
	if !errors.Is(err, azcosmos.ErrConflict) {
		t.Fatalf("expected conflict, got %v", err)
	}

	_, err = orders.ReplaceItem(ctx, "TENANT#77", "o1", map[string]any{"id": "o1", "tenantId": "TENANT#77"}, `"999"`)
	if !errors.Is(err, azcosmos.ErrPreconditionFailed) {
		t.Fatalf("expected 412, got %v", err)
	}

	// Patch with array append /- and index set
	patched, err := orders.PatchItem(ctx, "TENANT#77", "o1", []azcosmos.PatchOp{
		{Op: "incr", Path: "/total", Value: 5},
		{Op: "set", Path: "/note", Value: "ok"},
		{Op: "add", Path: "/tags/-", Value: "gold"},
		{Op: "set", Path: "/tags/0", Value: "vip2"},
	}, "from c where c.total = 10", etag)
	if err != nil {
		t.Fatalf("PatchItem: %v", err)
	}
	if patched["total"] != int64(15) {
		t.Fatalf("expected total 15, got %v", patched["total"])
	}
	tags := patched["tags"].([]any)
	if len(tags) != 3 || tags[0] != "vip2" || tags[2] != "gold" {
		t.Fatalf("unexpected patched tags: %v", tags)
	}

	// QueryItems on tenantId (no "pk" field) + SQL WHERE predicates + projections + fail-closed malformed SQL
	if _, err := orders.CreateItem(ctx, "TENANT#88", map[string]any{
		"id": "o2", "tenantId": "TENANT#88", "total": 99, "tags": []any{"gold"},
	}); err != nil {
		t.Fatalf("CreateItem o2: %v", err)
	}
	res, err := orders.QueryItems(ctx, "SELECT VALUE c.id FROM c WHERE ARRAY_CONTAINS(c.tags, @tag) AND c.total >= 15 AND c.total <> 99 AND STARTSWITH(c.note, 'o') AND NOT IS_NULL(c.note)", map[string]any{"@tag": "gold"}, "TENANT#77")
	if err != nil || len(res) != 1 || res[0] != "o1" {
		t.Fatalf("unexpected query result: %v, err=%v", res, err)
	}
	projRes, err := orders.QueryItems(ctx, "SELECT c.id, c.total AS amt FROM c WHERE IS_DEFINED(c.note) AND CONTAINS(c.note, 'o') AND ENDSWITH(c.note, 'k')", nil, "TENANT#77")
	if err != nil || len(projRes) != 1 {
		t.Fatalf("unexpected projection result: %v, err=%v", projRes, err)
	}
	projRow := projRes[0].(map[string]any)
	if projRow["id"] != "o1" || projRow["amt"] != int64(15) {
		t.Fatalf("unexpected projection row: %v", projRow)
	}
	if _, err := orders.QueryItems(ctx, "SELECT * FROM c WHERE BAD_FN(c.id) = 1", nil, "TENANT#77"); !errors.Is(err, azcosmos.ErrBadRequest) {
		t.Fatalf("expected ErrBadRequest for unsupported SQL func, got %v", err)
	}
	if _, err := orders.QueryItems(ctx, "SELECT * FROM c WHERE (c.total = 1", nil, "TENANT#77"); !errors.Is(err, azcosmos.ErrBadRequest) {
		t.Fatalf("expected ErrBadRequest for malformed SQL, got %v", err)
	}
	for _, goodSciSQL := range []string{
		"SELECT TOP 1e2 * FROM c",
		"SELECT * FROM c OFFSET 1e2 LIMIT 1",
		"SELECT * FROM c OFFSET 0 LIMIT 1e2",
	} {
		if _, err := orders.QueryItems(ctx, goodSciSQL, nil, "TENANT#77"); err != nil {
			t.Fatalf("expected valid scientific integer SQL %q to succeed, got %v", goodSciSQL, err)
		}
	}
	for _, badSQL := range []string{
		"SELECT TOP 1e-2 * FROM c",
		"SELECT TOP 1.5 * FROM c",
		"SELECT TOP 99999999999 * FROM c",
		"SELECT TOP 99999999999999999999999 * FROM c",
		"SELECT * FROM c OFFSET 1e-2 LIMIT 1",
		"SELECT * FROM c OFFSET 0 LIMIT 1.5",
		"SELECT * FROM c OFFSET 99999999999 LIMIT 1",
		"SELECT * FROM c OFFSET 0 LIMIT 99999999999",
		"SELECT * FROM c WHERE c.total = 1e500",
	} {
		if _, err := orders.QueryItems(ctx, badSQL, nil, "TENANT#77"); !errors.Is(err, azcosmos.ErrBadRequest) {
			t.Fatalf("expected ErrBadRequest for %q, got %v", badSQL, err)
		}
	}
	if bigRes, err := orders.QueryItems(ctx, "SELECT * FROM c WHERE c.total = 999999999999999999999999999", nil, "TENANT#77"); err != nil || len(bigRes) != 0 {
		t.Fatalf("expected empty result without error for big integer literal, got res=%v err=%v", bigRes, err)
	}

	// ExecuteTransactionalBatch Upsert + Patch
	batchOk, err := orders.ExecuteTransactionalBatch(ctx, "TENANT#77", []azcosmos.BatchOp{
		{OperationType: "Upsert", ResourceBody: map[string]any{"id": "u1", "tenantId": "TENANT#77", "count": 1}},
		{OperationType: "Patch", ID: "u1", ResourceBody: map[string]any{"operations": []azcosmos.PatchOp{{Op: "incr", Path: "/count", Value: 4}}}},
	})
	if err != nil || len(batchOk) != 2 || batchOk[0].StatusCode != 201 || batchOk[1].StatusCode != 200 {
		t.Fatalf("unexpected batch upsert/patch result: %v, err=%v", batchOk, err)
	}
	u1, err := orders.ReadItem(ctx, "TENANT#77", "u1")
	if err != nil || u1["count"] != int64(5) {
		t.Fatalf("expected u1 count=5, got %v, err=%v", u1, err)
	}

	_, err = orders.ExecuteTransactionalBatch(ctx, "TENANT#77", []azcosmos.BatchOp{
		{OperationType: "Create", ResourceBody: map[string]any{"id": "b1", "tenantId": "TENANT#77"}},
		{OperationType: "Replace", ID: "o1", IfMatch: `"stale"`, ResourceBody: map[string]any{"id": "o1", "tenantId": "TENANT#77"}},
	})
	var bfe *azcosmos.BatchFailedError
	if !errors.As(err, &bfe) || bfe.Results[0].StatusCode != 424 || bfe.Results[1].StatusCode != 412 {
		t.Fatalf("expected batch rollback 424/412, got %v", err)
	}
	if _, err := orders.ReadItem(ctx, "TENANT#77", "b1"); !errors.Is(err, azcosmos.ErrNotFound) {
		t.Fatalf("expected b1 rolled back, got %v", err)
	}

	// Expired _bridge_expire_at enforcement on ReadItem & QueryItems
	backend.cols["orders"][azcosmos.CosmosDocID("TENANT#77", "expired-1")] = azcosmos.StoredDoc{
		ID: azcosmos.CosmosDocID("TENANT#77", "expired-1"),
		Fields: map[string]any{
			"id":                   "expired-1",
			azcosmos.ExpireAtField: time.Now().UTC().Add(-time.Minute),
		},
		UpdateTimeNs: time.Now().UTC().UnixNano(),
	}
	if _, err := orders.ReadItem(ctx, "TENANT#77", "expired-1"); !errors.Is(err, azcosmos.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for expired doc, got %v", err)
	}

	// _cosmos_overflow AUTO_CHUNK write + read reassembly + STRICT_ENVELOPE top-level id/ttl
	bigBlob := strings.Repeat("z", 1_200_000)
	bigOut, err := orders.CreateItem(ctx, "TENANT#77", map[string]any{"id": "big-1", "tenantId": "TENANT#77", "blob": bigBlob})
	if err != nil || bigOut["blob"] != bigBlob {
		t.Fatalf("expected AUTO_CHUNK roundtrip, err=%v", err)
	}
	if len(backend.cols[azcosmos.OverflowCollection]) < 2 {
		t.Fatalf("expected overflow chunks written")
	}
	bigRead, err := orders.ReadItem(ctx, "TENANT#77", "big-1")
	if err != nil || bigRead["blob"] != bigBlob {
		t.Fatalf("expected reassembled blob, err=%v", err)
	}

	strictFields, err := azcosmos.ItemToDocumentFields(map[string]any{"id": "s1", "ttl": -1, "v": 1}, "TENANT#77", core.StrictEnvelope, azcosmos.OverflowAutoChunk, true)
	if err != nil || strictFields["id"] != "s1" || strictFields["ttl"] != -1 {
		t.Fatalf("expected top-level id/ttl in StrictEnvelope, got %v, err=%v", strictFields, err)
	}

	tbl := client.TableClient("vectable")
	ent, err := tbl.CreateEntity(ctx, map[string]any{"PartitionKey": "p1", "RowKey": "r1", "v": 7})
	if err != nil || !strings.HasPrefix(ent["odata.etag"].(string), `"0x`) {
		t.Fatalf("unexpected table create: %v, err=%v", ent, err)
	}
	if err := tbl.SubmitTransaction(ctx, []map[string]any{
		{"PartitionKey": "p1", "RowKey": "r1"},
	}); !errors.Is(err, azcosmos.ErrConflict) {
		t.Fatalf("expected duplicate entity ErrConflict in SubmitTransaction, got %v", err)
	}
	if err := tbl.SubmitTransaction(ctx, []map[string]any{
		{"PartitionKey": "p1", "RowKey": "dup"},
		{"PartitionKey": "p1", "RowKey": "dup"},
	}); !errors.Is(err, azcosmos.ErrConflict) {
		t.Fatalf("expected intra-batch duplicate ErrConflict in SubmitTransaction, got %v", err)
	}
	if err := tbl.SubmitTransaction(ctx, []map[string]any{
		{"PartitionKey": "p1", "RowKey": "a"},
		{"PartitionKey": "p2", "RowKey": "b"},
	}); !errors.Is(err, azcosmos.ErrBadRequest) {
		t.Fatalf("expected cross-PK error, got %v", err)
	}
}

func TestFirestoreUnavailablePropagatesNonNotFoundError(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = lis.Close() }()

	srv := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, _ grpc.ServerStream) error {
		return status.Error(codes.Unavailable, "simulated firestore unavailable")
	}))
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer func() { _ = conn.Close() }()

	client, err := azcosmos.NewClient(context.Background(), azcosmos.ClientOptions{
		ProjectID:     "test-proj",
		ClientOptions: []option.ClientOption{option.WithGRPCConn(conn), option.WithoutAuthentication()},
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = client.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_, readErr := client.Database("shop").Container("orders").ReadItem(ctx, "TENANT#77", "ord-1")
	if readErr == nil {
		t.Fatal("expected error when Firestore returns Unavailable")
	}
	if errors.Is(readErr, azcosmos.ErrNotFound) {
		t.Fatalf("ReadItem swallowed Unavailable as ErrNotFound: %v", readErr)
	}
}
