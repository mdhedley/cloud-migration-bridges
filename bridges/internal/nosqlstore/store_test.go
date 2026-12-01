package nosqlstore

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/firestore"
	"cloud.google.com/go/firestore/apiv1/firestorepb"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

func TestELENSortOrder38Digits(t *testing.T) {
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

	if err := ValidateDecimal("123456789012345678901234567890123456789"); err == nil {
		t.Fatal("expected >38 significant digits to fail validation")
	}
}

func TestMemoryStoreCRUDTxScanTTLAndChanges(t *testing.T) {
	ctx := context.Background()
	st := NewMemoryStore()
	defer st.Close()

	if err := st.EnsureCollection(ctx, "Orders"); err != nil {
		t.Fatalf("EnsureCollection: %v", err)
	}
	if ok, _ := st.CollectionExists(ctx, "Orders"); !ok {
		t.Fatal("expected Orders collection to exist")
	}

	d1, err := st.Put(ctx, &Document{
		Collection: "Orders",
		ID:         "PK1#~#A",
		Fields:     map[string]any{"PK": "PK1", "SK": "A", "v": int64(1)},
	}, Precondition{MustNotExist: true})
	if err != nil {
		t.Fatalf("Put d1: %v", err)
	}

	// Duplicate MustNotExist must fail.
	if _, err := st.Put(ctx, &Document{
		Collection: "Orders",
		ID:         "PK1#~#A",
		Fields:     map[string]any{"PK": "PK1", "SK": "A"},
	}, Precondition{MustNotExist: true}); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("expected ErrAlreadyExists, got %v", err)
	}

	// Transactional rollback on error.
	err = st.RunTx(ctx, func(tctx context.Context, tx Tx) error {
		if err := tx.Set(tctx, &Document{
			Collection: "Orders",
			ID:         "PK1#~#B",
			Fields:     map[string]any{"PK": "PK1", "SK": "B"},
		}, Precondition{}); err != nil {
			return err
		}
		return errors.New("abort tx")
	})
	if err == nil {
		t.Fatal("expected tx error")
	}
	if _, err := st.Get(ctx, "Orders", "PK1#~#B"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("rolled-back doc should not exist, got %v", err)
	}

	// Optimistic concurrency check.
	stale := d1.UpdateTime.Add(-time.Second)
	if _, err := st.Put(ctx, &Document{
		Collection: "Orders",
		ID:         "PK1#~#A",
		Fields:     map[string]any{"PK": "PK1", "SK": "A", "v": int64(2)},
	}, Precondition{ExpectedUpdTime: &stale}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed, got %v", err)
	}

	// TTL expiry.
	past := time.Now().UTC().Add(-time.Second)
	_, err = st.Put(ctx, &Document{
		Collection: "Orders",
		ID:         "PK1#~#EXP",
		Fields:     map[string]any{"PK": "PK1", "SK": "EXP"},
		ExpireAt:   &past,
	}, Precondition{})
	if err != nil {
		t.Fatalf("Put expired doc: %v", err)
	}
	if _, err := st.Get(ctx, "Orders", "PK1#~#EXP"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expired doc must return ErrNotFound, got %v", err)
	}

	// ScanRange + ChangeEvents.
	docs, hasMore, err := st.ScanRange(ctx, KeyRange{Collection: "Orders", PrefixID: "PK1#~#"})
	if err != nil || hasMore || len(docs) != 1 || docs[0].ID != "PK1#~#A" {
		t.Fatalf("ScanRange = (%v, %v, %v)", docs, hasMore, err)
	}

	evs, lastLSN, err := st.ReadChanges(ctx, "Orders", -1, 0, 10)
	if err != nil || len(evs) == 0 || lastLSN == 0 {
		t.Fatalf("ReadChanges = (%d, %d, %v)", len(evs), lastLSN, err)
	}

	// Concurrent puts under -race.
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			id := CompositeDocID("CONC", EncodeOrderedStringKey(string(rune('A'+idx))))
			_, _ = st.Put(ctx, &Document{
				Collection: "Orders",
				ID:         id,
				Fields:     map[string]any{"i": int64(idx)},
			}, Precondition{})
		}(i)
	}
	wg.Wait()
}

func TestFaultInjectingStore(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode([]bridgeboot.FaultRule{
			{Code: "UNAVAILABLE", Service: "*", Message: "injected down"},
		})
	}))
	defer srv.Close()

	st := NewFaultInjectingStore(NewMemoryStore(), bridgeboot.NewFaultChecker(srv.URL))
	_, err := st.Get(context.Background(), "Orders", "1")
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("expected codes.Unavailable, got %v", err)
	}
}

func TestFirestoreScanRangeUsesDocumentRefInWhere(t *testing.T) {
	ctx := context.Background()
	fs, err := NewFirestoreStore(ctx, FirestoreConfig{
		ProjectID:     "test-proj",
		DatabaseID:    "(default)",
		ClientOptions: []option.ClientOption{option.WithoutAuthentication()},
	})
	if err != nil {
		t.Fatalf("NewFirestoreStore: %v", err)
	}
	defer fs.Close()

	fq, err := fs.buildScanQuery(KeyRange{
		Collection: "Orders",
		PrefixID:   "CUST#1#~#",
		Limit:      10,
	})
	if err != nil {
		t.Fatalf("buildScanQuery: %v", err)
	}
	raw, err := fq.Serialize()
	if err != nil {
		t.Fatalf("fq.Serialize: %v", err)
	}
	var req firestorepb.RunQueryRequest
	if err := proto.Unmarshal(raw, &req); err != nil {
		t.Fatalf("proto.Unmarshal: %v", err)
	}
	sq := req.GetStructuredQuery()
	if sq == nil || sq.GetWhere() == nil {
		t.Fatalf("expected structured query where clause, got %+v", sq)
	}
	cf := sq.GetWhere().GetCompositeFilter()
	if cf == nil || len(cf.GetFilters()) != 2 {
		t.Fatalf("expected 2 composite filters for prefix range, got %+v", sq.GetWhere())
	}
	for i, f := range cf.GetFilters() {
		ff := f.GetFieldFilter()
		if ff == nil || ff.GetField().GetFieldPath() != firestore.DocumentID {
			t.Fatalf("filter[%d] expected __name__ field filter, got %+v", i, f)
		}
		refVal := ff.GetValue().GetReferenceValue()
		if refVal == "" || ff.GetValue().GetStringValue() != "" {
			t.Fatalf("filter[%d] must encode DocumentID as ReferenceValue (got ref=%q str=%q)", i, refVal, ff.GetValue().GetStringValue())
		}
		if !strings.Contains(refVal, "/documents/Orders/CUST#1#~#") {
			t.Fatalf("filter[%d] unexpected ReferenceValue: %q", i, refVal)
		}
	}

	if _, err := fs.buildScanQuery(KeyRange{Collection: "Orders", PrefixID: "bad/slash"}); err == nil {
		t.Fatal("expected buildScanQuery to reject PrefixID containing '/'")
	}
}

func TestMemoryTxScanRangeNoDeadlockAndStagedVisibility(t *testing.T) {
	ctx := context.Background()
	st := NewMemoryStore()
	defer st.Close()

	_, err := st.Put(ctx, &Document{
		Collection: "Orders",
		ID:         "PK1#~#A",
		Fields:     map[string]any{"v": int64(1)},
	}, Precondition{})
	if err != nil {
		t.Fatalf("Put: %v", err)
	}

	err = st.RunTx(ctx, func(tctx context.Context, tx Tx) error {
		if err := tx.Set(tctx, &Document{
			Collection: "Orders",
			ID:         "PK1#~#B",
			Fields:     map[string]any{"v": int64(2)},
		}, Precondition{}); err != nil {
			return err
		}
		docs, _, err := tx.ScanRange(tctx, KeyRange{Collection: "Orders", PrefixID: "PK1#~#"})
		if err != nil {
			return err
		}
		if len(docs) != 2 {
			t.Fatalf("expected 2 docs inside tx.ScanRange (existing + staged), got %d", len(docs))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("RunTx: %v", err)
	}
}

func TestParseBackendProfileAndFactoryFailClosed(t *testing.T) {
	cases := []struct {
		in   string
		want BackendProfile
		ok   bool
	}{
		{"", ProfileFirestore, true},
		{"FIRESTORE_ENTERPRISE", ProfileFirestore, true},
		{"firestore-native", ProfileFirestore, true},
		{"SPANNER", ProfileSpanner, true},
		{"cloud-spanner", ProfileSpanner, true},
		{"CLOUD_SPANNER", ProfileSpanner, true},
		{"BIGTABLE", ProfileBigtable, true},
		{"cloud-bigtable", ProfileBigtable, true},
		{"CLOUD_BIGTABLE", ProfileBigtable, true},
		{"unknown-db", "", false},
		{"dynamodb", "", false},
	}
	for _, tc := range cases {
		got, err := ParseBackendProfile(tc.in)
		if tc.ok && (err != nil || got != tc.want) {
			t.Fatalf("ParseBackendProfile(%q) = (%q, %v), want (%q, nil)", tc.in, got, err, tc.want)
		}
		if !tc.ok && err == nil {
			t.Fatalf("ParseBackendProfile(%q) expected error, got %q", tc.in, got)
		}
	}

	t.Setenv("BACKEND_PROFILE", "cloud-spanner")
	cfg, err := ConfigFromEnv(bridgecore.Config{GCPProjectID: "p"}, nil)
	if err != nil || cfg.Profile != ProfileSpanner {
		t.Fatalf("ConfigFromEnv(cloud-spanner) = (%+v, %v)", cfg, err)
	}

	t.Setenv("BACKEND_PROFILE", "cloud-bigtable")
	cfg, err = ConfigFromEnv(bridgecore.Config{GCPProjectID: "p"}, nil)
	if err != nil || cfg.Profile != ProfileBigtable {
		t.Fatalf("ConfigFromEnv(cloud-bigtable) = (%+v, %v)", cfg, err)
	}

	t.Setenv("BACKEND_PROFILE", "firestore-native")
	cfg, err = ConfigFromEnv(bridgecore.Config{GCPProjectID: "p"}, nil)
	if err != nil || cfg.Profile != ProfileFirestore {
		t.Fatalf("ConfigFromEnv(firestore-native) = (%+v, %v)", cfg, err)
	}

	t.Setenv("BACKEND_PROFILE", "invalid-profile")
	if _, err := ConfigFromEnv(bridgecore.Config{GCPProjectID: "p"}, nil); err == nil {
		t.Fatal("expected ConfigFromEnv to fail closed on invalid BACKEND_PROFILE")
	}

	if _, err := NewStore(context.Background(), Config{Profile: "invalid-profile", ProjectID: "p"}); err == nil {
		t.Fatal("expected NewStore to fail closed on invalid BACKEND_PROFILE")
	}

	// Verify NewStore routes "cloud-spanner" / "cloud-bigtable" to Spanner / Bigtable (not Firestore!).
	s, err := NewStore(context.Background(), Config{
		Profile:   BackendProfile("cloud-spanner"),
		ProjectID: "p",
	})
	if err == nil {
		if s.BackendName() != "spanner" {
			t.Fatalf("expected spanner backend, got %q", s.BackendName())
		}
		_ = s.Close()
	} else if !strings.Contains(err.Error(), "SPANNER") && status.Code(err) != codes.Unimplemented {
		t.Fatalf("unexpected error for cloud-spanner: %v", err)
	}

	bt, err := NewStore(context.Background(), Config{
		Profile:   BackendProfile("cloud-bigtable"),
		ProjectID: "p",
	})
	if err == nil {
		if bt.BackendName() != "bigtable" {
			t.Fatalf("expected bigtable backend, got %q", bt.BackendName())
		}
		_ = bt.Close()
	} else if !strings.Contains(err.Error(), "BIGTABLE") && status.Code(err) != codes.Unimplemented {
		t.Fatalf("unexpected error for cloud-bigtable: %v", err)
	}
}

func TestMemoryStorePutReturnsCommittedUpdateTimeForOptimisticConcurrency(t *testing.T) {
	ctx := context.Background()
	st := NewMemoryStore()
	defer st.Close()

	d1, err := st.Put(ctx, &Document{
		Collection: "Orders",
		ID:         "PK1#~#OCC",
		Fields:     map[string]any{"PK": "PK1", "SK": "OCC", "v": int64(1)},
	}, Precondition{MustNotExist: true})
	if err != nil {
		t.Fatalf("initial Put: %v", err)
	}
	if d1 == nil || d1.UpdateTime.IsZero() || d1.LSN <= 0 {
		t.Fatalf("expected committed UpdateTime and positive LSN from Put, got %+v", d1)
	}

	d2, err := st.Put(ctx, &Document{
		Collection: "Orders",
		ID:         "PK1#~#OCC",
		Fields:     map[string]any{"PK": "PK1", "SK": "OCC", "v": int64(2)},
	}, Precondition{ExpectedUpdTime: &d1.UpdateTime})
	if err != nil {
		t.Fatalf("Put with ExpectedUpdTime=&d1.UpdateTime failed: %v", err)
	}
	if !d2.UpdateTime.After(d1.UpdateTime) || d2.LSN <= d1.LSN {
		t.Fatalf("expected UpdateTime and LSN to advance: d1=(%v,%d) d2=(%v,%d)", d1.UpdateTime, d1.LSN, d2.UpdateTime, d2.LSN)
	}

	if _, err := st.Put(ctx, &Document{
		Collection: "Orders",
		ID:         "PK1#~#OCC",
		Fields:     map[string]any{"PK": "PK1", "SK": "OCC", "v": int64(3)},
	}, Precondition{ExpectedUpdTime: &d1.UpdateTime}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed with stale d1.UpdateTime, got %v", err)
	}
}

func TestFirestoreReservedDunderKeyEscaping(t *testing.T) {
	in := map[string]any{
		"PK":                  "acct#1",
		"__edb_e__":           "order",
		"__edb_v__":           "1",
		"_bridge_dunder_user": "literal",
		"nested": map[string]any{
			"__meta__": "inner",
			"ok":       true,
		},
	}
	sanitized := sanitizeFirestoreFields(in)
	for k := range sanitized {
		if strings.HasPrefix(k, "__") && strings.HasSuffix(k, "__") {
			t.Fatalf("sanitized top-level key %q still matches Firestore reserved __.*__ pattern", k)
		}
	}
	nestedSan, ok := sanitized["nested"].(map[string]any)
	if !ok {
		t.Fatalf("expected sanitized nested map, got %T", sanitized["nested"])
	}
	for k := range nestedSan {
		if strings.HasPrefix(k, "__") && strings.HasSuffix(k, "__") {
			t.Fatalf("sanitized nested key %q still matches Firestore reserved __.*__ pattern", k)
		}
	}

	roundTrip := unsanitizeFirestoreFields(sanitized)
	if roundTrip["__edb_e__"] != "order" || roundTrip["__edb_v__"] != "1" {
		t.Fatalf("dunder fields lost on round-trip: %+v", roundTrip)
	}
	if roundTrip["_bridge_dunder_user"] != "literal" {
		t.Fatalf("escaped-prefix literal lost on round-trip: %+v", roundTrip)
	}
	nestedRT := roundTrip["nested"].(map[string]any)
	if nestedRT["__meta__"] != "inner" || nestedRT["ok"] != true {
		t.Fatalf("nested dunder field lost on round-trip: %+v", nestedRT)
	}
	if sanitizeFirestoreKey("__edb_e__") != "_bridge_dunder___edb_e__" {
		t.Fatalf("unexpected sanitized key: %q", sanitizeFirestoreKey("__edb_e__"))
	}
}

func startMockMetadataServer(t *testing.T, token string) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Metadata-Flavor") != "Google" {
			http.Error(w, "missing Metadata-Flavor", http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": token,
			"expires_in":   3600,
			"token_type":   "Bearer",
		})
	}))
	t.Cleanup(srv.Close)
	return strings.TrimPrefix(srv.URL, "http://")
}

func assertADCBearerWiring(t *testing.T, name string, emulatorEnv string, buildFn func() (*gcpclient.BearerTokenCredentials, []option.ClientOption, error)) {
	t.Helper()
	metaHost := startMockMetadataServer(t, "ya29.adc-"+name)
	t.Setenv("GCE_METADATA_HOST", metaHost)
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")
	t.Setenv("MOCKGCP_ENDPOINT", "")
	t.Setenv(emulatorEnv, "")

	creds, opts, err := buildFn()
	if err != nil {
		t.Fatalf("%s dial options failed: %v", name, err)
	}
	if len(opts) == 0 {
		t.Fatalf("%s returned zero ClientOptions", name)
	}

	// Empty context must fall back to ADC (GCE metadata server).
	md, err := creds.GetRequestMetadata(gcpclient.WithRequestReason(context.Background(), "reason=adc-probe"))
	if err != nil {
		t.Fatalf("%s GetRequestMetadata(empty ctx): %v", name, err)
	}
	if md["authorization"] != "Bearer ya29.adc-"+name {
		t.Fatalf("%s authorization = %q, want %q", name, md["authorization"], "Bearer ya29.adc-"+name)
	}
	if md["x-goog-request-reason"] != "reason=adc-probe" {
		t.Fatalf("%s x-goog-request-reason = %q, want reason=adc-probe", name, md["x-goog-request-reason"])
	}

	// Context token must take precedence over ADC.
	ctxTok := gcpclient.WithBearerToken(context.Background(), "ya29.ctx-override")
	mdCtx, err := creds.GetRequestMetadata(ctxTok)
	if err != nil {
		t.Fatalf("%s GetRequestMetadata(ctx token): %v", name, err)
	}
	if mdCtx["authorization"] != "Bearer ya29.ctx-override" {
		t.Fatalf("%s ctx authorization = %q, want Bearer ya29.ctx-override", name, mdCtx["authorization"])
	}

	// Emulator env must suppress ADC fallback cleanly.
	t.Setenv(emulatorEnv, "127.0.0.1:9999")
	credsEmu, _, err := buildFn()
	if err != nil {
		t.Fatalf("%s dial options (emulator): %v", name, err)
	}
	mdEmu, err := credsEmu.GetRequestMetadata(context.Background())
	if err != nil {
		t.Fatalf("%s GetRequestMetadata(emulator): %v", name, err)
	}
	if _, hasAuth := mdEmu["authorization"]; hasAuth {
		t.Fatalf("%s expected emulator mode to suppress ADC authorization, got %q", name, mdEmu["authorization"])
	}
}

func TestFirestoreADCBearerCredentialsWiring(t *testing.T) {
	assertADCBearerWiring(t, "firestore", gcpclient.EnvFirestoreEmulator, defaultFirestoreDialOptions)
}

type fakeFirestoreHealthServer struct {
	firestorepb.UnimplementedFirestoreServer
	mu             sync.Mutex
	delay          time.Duration
	hasDeadline    bool
	remainingUntil time.Duration
}

func (f *fakeFirestoreHealthServer) ListCollectionIds(ctx context.Context, _ *firestorepb.ListCollectionIdsRequest) (*firestorepb.ListCollectionIdsResponse, error) {
	dl, ok := ctx.Deadline()
	f.mu.Lock()
	f.hasDeadline = ok
	if ok {
		f.remainingUntil = time.Until(dl)
	}
	delay := f.delay
	f.mu.Unlock()

	if delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}
	return &firestorepb.ListCollectionIdsResponse{}, nil
}

func TestFirestoreLiveHealthCheckTimeoutAccommodatesColdStart(t *testing.T) {
	t.Setenv(gcpclient.EnvFirestoreEmulator, "")

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	fakeSrv := &fakeFirestoreHealthServer{delay: 400 * time.Millisecond}
	grpcSrv := grpc.NewServer()
	firestorepb.RegisterFirestoreServer(grpcSrv, fakeSrv)
	serveDone := make(chan error, 1)
	go func() { serveDone <- grpcSrv.Serve(lis) }()
	t.Cleanup(func() {
		grpcSrv.Stop()
		<-serveDone
	})

	fs, err := NewFirestoreStore(t.Context(), FirestoreConfig{
		ProjectID:  "test-proj",
		DatabaseID: "(default)",
		ClientOptions: []option.ClientOption{
			option.WithEndpoint(lis.Addr().String()),
			option.WithoutAuthentication(),
			option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
		},
	})
	if err != nil {
		t.Fatalf("NewFirestoreStore: %v", err)
	}
	defer fs.Close()

	// 400ms > old 250ms limit must succeed under 1500ms HealthCheck timeout.
	if err := fs.HealthCheck(context.Background()); err != nil {
		t.Fatalf("FirestoreStore.HealthCheck(400ms RPC) failed: %v", err)
	}

	fakeSrv.mu.Lock()
	hasDL := fakeSrv.hasDeadline
	rem := fakeSrv.remainingUntil
	fakeSrv.mu.Unlock()
	if !hasDL || rem < 1*time.Second || rem > 2*time.Second {
		t.Fatalf("observed Firestore HealthCheck deadline = (has=%v, rem=%v), want [1s, 2s]", hasDL, rem)
	}

	// Exceeding the 1500ms budget must fail cleanly with DeadlineExceeded.
	fakeSrv.mu.Lock()
	fakeSrv.delay = 2500 * time.Millisecond
	fakeSrv.mu.Unlock()
	if err := fs.HealthCheck(context.Background()); err == nil {
		t.Fatal("expected HealthCheck to fail when RPC exceeds 1500ms budget")
	}
}
