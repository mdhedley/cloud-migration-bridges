package gcpclient

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"
)

func TestPoolSizeDirectPathAndEmulators(t *testing.T) {
	poolCases := map[int]int{
		-1: 4,
		0:  4,
		1:  4,
		2:  4,
		3:  6,
		8:  16,
	}
	for in, want := range poolCases {
		if got := PoolSizeFor(in); got != want {
			t.Errorf("PoolSizeFor(%d) = %d, want %d", in, got, want)
		}
	}
	if DefaultPoolSize() < 4 {
		t.Errorf("DefaultPoolSize() = %d, want >= 4", DefaultPoolSize())
	}

	makeLookup := func(m map[string]string) func(string) (string, bool) {
		return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
	}

	// DirectPath enabled in prod, auto-disabled when emulator is active or unsupported service
	dpProd := makeLookup(map[string]string{
		EnvDirectPathXDS: "true",
	})
	if !DirectPathEnabledFromLookup(dpProd) {
		t.Fatalf("DirectPathEnabledFromLookup expected true")
	}
	if !EffectiveDirectPath(ServiceSpanner, dpProd) || !EffectiveDirectPath(ServiceBigtable, dpProd) || !EffectiveDirectPath(ServiceStorage, dpProd) || !EffectiveDirectPath(ServiceFirestore, dpProd) {
		t.Errorf("expected EffectiveDirectPath true for supported prod services")
	}
	if EffectiveDirectPath(ServicePubSub, dpProd) || EffectiveDirectPath(ServiceMockGCP, dpProd) {
		t.Errorf("expected EffectiveDirectPath false for non-DirectPath services")
	}

	dpWithEmu := makeLookup(map[string]string{
		EnvDirectPathXDS:     "1",
		EnvFirestoreEmulator: "http://127.0.0.1:8080/",
		EnvSpannerEmulator:   "127.0.0.1:9010",
		EnvBigtableEmulator:  "localhost:8086",
		EnvPubSubEmulator:    "127.0.0.1:8085",
		EnvStorageEmulator:   "https://127.0.0.1:4443/",
		EnvMockGCPEndpoint:   "127.0.0.1:9099",
	})
	if EffectiveDirectPath(ServiceFirestore, dpWithEmu) {
		t.Errorf("EffectiveDirectPath MUST be false when emulator is active")
	}

	em := EmulatorEndpointsFromLookup(dpWithEmu)
	wantTargets := map[TargetService][2]string{
		ServiceFirestore: {"127.0.0.1:8080", "http://127.0.0.1:8080"},
		ServiceSpanner:   {"127.0.0.1:9010", "http://127.0.0.1:9010"},
		ServiceBigtable:  {"localhost:8086", "http://localhost:8086"},
		ServicePubSub:    {"127.0.0.1:8085", "http://127.0.0.1:8085"},
		ServiceStorage:   {"127.0.0.1:4443", "https://127.0.0.1:4443"},
		ServiceMockGCP:   {"127.0.0.1:9099", "http://127.0.0.1:9099"},
	}
	for svc, want := range wantTargets {
		gt, ok := em.GRPCTarget(svc)
		if !ok || gt != want[0] {
			t.Errorf("%s GRPCTarget = (%q, %v), want %q", svc, gt, ok, want[0])
		}
		he, ok := em.HTTPEndpoint(svc)
		if !ok || he != want[1] {
			t.Errorf("%s HTTPEndpoint = (%q, %v), want %q", svc, he, ok, want[1])
		}
	}

	// BuildDialConfig for emulator vs prod
	emuCfg, err := BuildDialConfig(ServiceSpanner, WithEnvLookup(dpWithEmu), WithPoolSize(10))
	if err != nil {
		t.Fatalf("BuildDialConfig(emulator) err: %v", err)
	}
	if !emuCfg.IsEmulator || emuCfg.DirectPath || emuCfg.Endpoint != "127.0.0.1:9010" || emuCfg.PoolSize != 10 {
		t.Fatalf("unexpected emulator DialConfig: %+v", emuCfg)
	}

	prodCfg, err := BuildDialConfig(ServiceSpanner, WithEnvLookup(dpProd))
	if err != nil {
		t.Fatalf("BuildDialConfig(prod) err: %v", err)
	}
	if prodCfg.IsEmulator || !prodCfg.DirectPath || prodCfg.Endpoint != "spanner.googleapis.com:443" {
		t.Fatalf("unexpected prod DialConfig: %+v", prodCfg)
	}
}

func TestBearerTokenCredentialsAndBufconnGRPC(t *testing.T) {
	// Defaults: TLS required, fail closed on missing token
	creds := NewContextBearerCredentials()
	if !creds.RequireTransportSecurity() {
		t.Fatalf("RequireTransportSecurity default must be true")
	}
	if _, err := creds.GetRequestMetadata(context.Background()); !errors.Is(err, ErrMissingBearerToken) {
		t.Fatalf("missing token err = %v, want ErrMissingBearerToken", err)
	}

	// WithAllowEmptyToken(true)
	emptyOK := NewContextBearerCredentials(WithAllowEmptyToken(true))
	md, err := emptyOK.GetRequestMetadata(WithRequestReason(context.Background(), "op=GetItem"))
	if err != nil || md["authorization"] != "" || md["x-goog-request-reason"] != "op=GetItem" {
		t.Fatalf("allowEmpty metadata = (%+v, %v)", md, err)
	}

	// Provider error must NOT leak raw secret token
	secretTok := "ya29.super-secret-token-value"
	leaky := NewBearerTokenCredentials(func(context.Context) (string, error) {
		return secretTok, errors.New("upstream rejected " + secretTok)
	})
	_, err = leaky.GetRequestMetadata(context.Background())
	if err == nil || strings.Contains(err.Error(), secretTok) {
		t.Fatalf("token leaked in error message: %v", err)
	}

	// Bearer prefix deduplication + concurrent real bufconn gRPC multiplexing
	insecureCreds := NewContextBearerCredentials(WithAllowInsecureTransport(true))
	if insecureCreds.RequireTransportSecurity() {
		t.Fatalf("expected RequireTransportSecurity == false when allowInsecure=true")
	}

	lis := bufconn.Listen(1 << 20)
	var mu sync.Mutex
	seenAuth := make(map[string]string)
	grpcSrv := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		inMD, ok := metadata.FromIncomingContext(stream.Context())
		if !ok {
			return errors.New("missing incoming metadata")
		}
		authVals := inMD.Get("authorization")
		reasonVals := inMD.Get("x-goog-request-reason")
		if len(authVals) != 1 || len(reasonVals) != 1 {
			return errors.New("unexpected metadata counts")
		}
		mu.Lock()
		seenAuth[reasonVals[0]] = authVals[0]
		mu.Unlock()
		return nil
	}))
	go func() { _ = grpcSrv.Serve(lis) }()
	defer grpcSrv.Stop()

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithPerRPCCredentials(insecureCreds),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient err: %v", err)
	}
	defer conn.Close()

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			reason := "caller-" + string(rune('a'+idx))
			rawTok := "tok-" + string(rune('a'+idx))
			if idx%2 == 0 {
				rawTok = "Bearer " + rawTok // exercise deduplication
			}
			ctx := WithBearerToken(WithRequestReason(context.Background(), reason), rawTok)
			st, err := conn.NewStream(ctx, &grpc.StreamDesc{}, "/test.Svc/Call")
			if err != nil {
				t.Errorf("NewStream(%s) err: %v", reason, err)
				return
			}
			_ = st.CloseSend()
			var dummy []byte
			_ = st.RecvMsg(&dummy)
		}(i)
	}
	wg.Wait()

	if len(seenAuth) != 16 {
		t.Fatalf("seenAuth count = %d, want 16", len(seenAuth))
	}
	for i := 0; i < 16; i++ {
		reason := "caller-" + string(rune('a'+i))
		want := "Bearer tok-" + string(rune('a'+i))
		if seenAuth[reason] != want {
			t.Errorf("caller %s got auth %q, want %q", reason, seenAuth[reason], want)
		}
	}
}

func TestBufferPoolsZeroLeakAndConcurrency(t *testing.T) {
	b64 := Get64KiB()
	if len(b64.Bytes()) != BufSize64KiB {
		t.Fatalf("64KiB len = %d", len(b64.Bytes()))
	}
	b64.Release()
	// Double release must be a safe no-op and Bytes() must return nil after release.
	b64.Release()
	if b64.Bytes() != nil {
		t.Fatalf("Bytes() after Release must be nil")
	}

	b256 := Get256KiB()
	if len(b256.Bytes()) != BufSize256KiB {
		t.Fatalf("256KiB len = %d", len(b256.Bytes()))
	}
	b256.Release()

	// zeroOnRelease clears sensitive contents before returning to pool.
	zeroPool := NewBufferPool(1024, true)
	p1 := zeroPool.Get()
	for i := range p1.Bytes() {
		p1.Bytes()[i] = 0xAA
	}
	rawRef := p1.Bytes()
	p1.Release()
	for i, v := range rawRef {
		if v != 0 {
			t.Fatalf("zeroOnRelease failed at index %d: got 0x%02x", i, v)
		}
	}

	// CopyBuffered 2 MiB stream
	src := bytes.Repeat([]byte("0123456789abcdef"), 128*1024)
	var dst bytes.Buffer
	n, err := CopyBuffered(&dst, bytes.NewReader(src), BufSize256KiB)
	if err != nil || n != int64(len(src)) || !bytes.Equal(dst.Bytes(), src) {
		t.Fatalf("CopyBuffered failed: n=%d err=%v", n, err)
	}

	// 64-goroutine concurrency stress under -race detecting any aliasing bug.
	pool := NewBufferPool(4096, true)
	var wg sync.WaitGroup
	for g := 0; g < 64; g++ {
		wg.Add(1)
		go func(id byte) {
			defer wg.Done()
			for iter := 0; iter < 50; iter++ {
				pb := pool.Get()
				buf := pb.Bytes()
				for i := range buf {
					buf[i] = id
				}
				for i := range buf {
					if buf[i] != id {
						t.Errorf("buffer aliasing detected: got %d, want %d", buf[i], id)
						break
					}
				}
				pb.Release()
				pb.Release() // idempotent double release under concurrency
			}
		}(byte(g + 1))
	}
	wg.Wait()
}

func TestBearerNormalizationAndSecretRedaction(t *testing.T) {
	creds := NewContextBearerCredentials()

	// Repeated case-insensitive Bearer prefixes normalize cleanly.
	normCases := []struct {
		in   string
		want string
	}{
		{"Bearer Bearer tok", "Bearer tok"},
		{"  bearer  BEARER  tok  ", "Bearer tok"},
		{"Bearer\ttok", "Bearer tok"},
		{"BearerToken123", "Bearer BearerToken123"},
	}
	for _, tc := range normCases {
		md, err := creds.GetRequestMetadata(WithBearerToken(context.Background(), tc.in))
		if err != nil {
			t.Fatalf("GetRequestMetadata(%q) unexpected err: %v", tc.in, err)
		}
		if md["authorization"] != tc.want {
			t.Errorf("GetRequestMetadata(%q) authorization = %q, want %q", tc.in, md["authorization"], tc.want)
		}
	}

	// Bare "Bearer" (with or without whitespace / repetition) fails closed with ErrMissingBearerToken.
	for _, bare := range []string{"Bearer", "Bearer   ", "bearer", "Bearer Bearer", "  BEARER  "} {
		if _, err := creds.GetRequestMetadata(WithBearerToken(context.Background(), bare)); !errors.Is(err, ErrMissingBearerToken) {
			t.Errorf("GetRequestMetadata(%q) err = %v, want ErrMissingBearerToken", bare, err)
		}
	}

	// Secret redaction when provider returns "Bearer " + secret and error embeds raw secret.
	rawSecret := "ya29.TOP_SECRET_TOKEN_DO_NOT_LEAK_998877"
	leaky := NewBearerTokenCredentials(func(context.Context) (string, error) {
		return "Bearer " + rawSecret, errors.New("sts failed for token " + rawSecret)
	})
	_, err := leaky.GetRequestMetadata(context.Background())
	if err == nil {
		t.Fatalf("expected error from leaky provider")
	}
	if strings.Contains(err.Error(), rawSecret) {
		t.Fatalf("raw secret leaked in error: %v", err)
	}
}

func TestPooledBufferConcurrentBytesAndRelease(t *testing.T) {
	for _, zeroOnRelease := range []bool{false, true} {
		pool := NewBufferPool(1024, zeroOnRelease)
		for iter := 0; iter < 200; iter++ {
			pb := pool.Get()
			var wg sync.WaitGroup
			for g := 0; g < 8; g++ {
				wg.Add(1)
				go func(id int) {
					defer wg.Done()
					if id%2 == 0 {
						_ = pb.Bytes()
					} else {
						pb.Release()
					}
				}(g)
			}
			wg.Wait()
			pb.Release()
			if pb.Bytes() != nil {
				t.Fatalf("Bytes() after Release() must be nil")
			}
		}
	}
}

func TestADCBearerCredentialsFallbackAndSuppression(t *testing.T) {
	var metaCalls atomic.Int32
	metaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Metadata-Flavor") != "Google" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		metaCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "adc-meta-token-1",
			"expires_in":   3600,
		})
	}))
	defer metaSrv.Close()

	makeLookup := func(m map[string]string) func(string) (string, bool) {
		return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
	}

	// 1. Live mode without context token falls back to ADC metadata and caches.
	liveCreds := NewADCBearerCredentials(ServicePubSub, WithADCOptions(
		WithADCEnvLookup(makeLookup(map[string]string{
			"GCE_METADATA_HOST": metaSrv.URL,
		})),
	))
	md1, err := liveCreds.GetRequestMetadata(WithRequestReason(context.Background(), "op=Publish"))
	if err != nil {
		t.Fatalf("liveCreds GetRequestMetadata err: %v", err)
	}
	if md1["authorization"] != "Bearer adc-meta-token-1" || md1["x-goog-request-reason"] != "op=Publish" {
		t.Fatalf("liveCreds md1 = %+v", md1)
	}
	md2, err := liveCreds.GetRequestMetadata(context.Background())
	if err != nil || md2["authorization"] != "Bearer adc-meta-token-1" {
		t.Fatalf("liveCreds md2 = (%+v, %v)", md2, err)
	}
	if metaCalls.Load() != 1 {
		t.Fatalf("expected cached metadata token (1 call), got %d", metaCalls.Load())
	}

	// 2. Context token always takes precedence over ADC.
	mdCtx, err := liveCreds.GetRequestMetadata(WithBearerToken(context.Background(), "ctx-federated-tok"))
	if err != nil || mdCtx["authorization"] != "Bearer ctx-federated-tok" {
		t.Fatalf("context override mdCtx = (%+v, %v)", mdCtx, err)
	}

	// 3. MOCKGCP_ENDPOINT or target emulator host suppresses ADC fallback cleanly.
	for _, suppressEnv := range []map[string]string{
		{"GCE_METADATA_HOST": metaSrv.URL, EnvMockGCPEndpoint: "http://127.0.0.1:9099"},
		{"GCE_METADATA_HOST": metaSrv.URL, EnvPubSubEmulator: "127.0.0.1:8085"},
	} {
		emuCreds := NewADCBearerCredentials(ServicePubSub, WithADCOptions(
			WithADCEnvLookup(makeLookup(suppressEnv)),
		))
		mdEmu, err := emuCreds.GetRequestMetadata(context.Background())
		if err != nil || mdEmu["authorization"] != "" {
			t.Fatalf("emulator/mockgcp suppressed md = (%+v, %v)", mdEmu, err)
		}
	}
	if metaCalls.Load() != 1 {
		t.Fatalf("expected zero metadata calls when emulator/mockgcp active, got %d", metaCalls.Load())
	}

	// 4. GOOGLE_APPLICATION_CREDENTIALS service_account JSON signs JWT and exchanges token.
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	pemStr := string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}))
	var tokenHits atomic.Int32
	tokSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tokenHits.Add(1)
		_ = r.ParseForm()
		if r.FormValue("grant_type") != "urn:ietf:params:oauth:grant-type:jwt-bearer" || r.FormValue("assertion") == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "sa-jwt-token-xyz",
			"expires_in":   3600,
		})
	}))
	defer tokSrv.Close()

	saPath := filepath.Join(t.TempDir(), "sa.json")
	saJSON, _ := json.Marshal(map[string]string{
		"type":         "service_account",
		"client_email": "ci-runner@example.iam.gserviceaccount.com",
		"private_key":  pemStr,
		"token_uri":    tokSrv.URL,
	})
	if err := os.WriteFile(saPath, saJSON, 0o600); err != nil {
		t.Fatal(err)
	}
	saCreds := NewADCBearerCredentials(ServiceStorage, WithADCOptions(
		WithADCEnvLookup(makeLookup(map[string]string{
			"GOOGLE_APPLICATION_CREDENTIALS": saPath,
		})),
	))
	mdSA, err := saCreds.GetRequestMetadata(context.Background())
	if err != nil || mdSA["authorization"] != "Bearer sa-jwt-token-xyz" || tokenHits.Load() != 1 {
		t.Fatalf("service_account ADC md = (%+v, %v) hits=%d", mdSA, err, tokenHits.Load())
	}

	// 5. Missing ADC preserves WithAllowEmptyToken(true), fails closed when false.
	failMetaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer failMetaSrv.Close()
	allowEmptyMissing := NewADCBearerCredentials(ServiceSpanner, WithADCOptions(
		WithADCEnvLookup(makeLookup(map[string]string{"GCE_METADATA_HOST": failMetaSrv.URL})),
	))
	mdEmpty, err := allowEmptyMissing.GetRequestMetadata(context.Background())
	if err != nil || mdEmpty["authorization"] != "" {
		t.Fatalf("missing ADC with allowEmpty=true = (%+v, %v), want empty nil", mdEmpty, err)
	}
	strictMissing := NewADCBearerCredentials(ServiceSpanner, WithAllowEmptyToken(false), WithADCOptions(
		WithADCEnvLookup(makeLookup(map[string]string{"GCE_METADATA_HOST": failMetaSrv.URL})),
	))
	if _, err := strictMissing.GetRequestMetadata(context.Background()); err == nil {
		t.Fatal("missing ADC with allowEmpty=false expected error, got nil")
	}
}
