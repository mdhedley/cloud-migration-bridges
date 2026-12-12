package bridgecore

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
)

func getFreeLocalAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func TestServerGracefulDrainReadinessAndLoopbackTraffic(t *testing.T) {
	addr := getFreeLocalAddr(t)
	inFlightEntered := make(chan struct{})
	releaseInFlight := make(chan struct{})

	p, err := NewPipeline(t.Context(), PipelineOptions{
		Config: Config{
			BridgeName:         "test-drain",
			AuthMode:           auth.AuthModeWorkloadPassthrough,
			ListenAddr:         addr,
			ShutdownDrainDelay: 350 * time.Millisecond,
			ShutdownTimeout:    15 * time.Second,
		},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/slow" {
				close(inFlightEntered)
				select {
				case <-releaseInFlight:
				case <-r.Context().Done():
					http.Error(w, "canceled", http.StatusServiceUnavailable)
					return
				}
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
		}),
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}

	var hookDeadline time.Time
	var hookHasDeadline bool
	srv, err := NewServer(ServerOptions{
		Pipeline: p,
		ShutdownHooks: []ShutdownHook{
			func(ctx context.Context) error {
				hookDeadline, hookHasDeadline = ctx.Deadline()
				return nil
			},
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	startErrCh := make(chan error, 1)
	go func() {
		startErrCh <- srv.Start(ctx)
	}()

	baseURL := "http://" + addr
	client := &http.Client{Timeout: 3 * time.Second}

	// Wait until /healthz/ready returns 200.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.Get(baseURL + "/healthz/ready")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Start an in-flight request that blocks until released.
	inFlightResCh := make(chan int, 1)
	go func() {
		resp, err := client.Get(baseURL + "/slow")
		if err != nil {
			inFlightResCh <- -1
			return
		}
		_ = resp.Body.Close()
		inFlightResCh <- resp.StatusCode
	}()
	<-inFlightEntered

	// Trigger SIGTERM-equivalent context cancellation.
	cancel()

	// Poll /healthz/ready — must flip to 503 immediately while DrainDelay is active.
	readyCheckDeadline := time.Now().Add(200 * time.Millisecond)
	flipped503 := false
	for time.Now().Before(readyCheckDeadline) {
		resp, err := client.Get(baseURL + "/healthz/ready")
		if err == nil {
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusServiceUnavailable && strings.Contains(string(body), "draining") {
				flipped503 = true
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !flipped503 {
		close(releaseInFlight)
		t.Fatalf("/healthz/ready did not flip to 503 draining promptly during DrainDelay")
	}

	// While still inside DrainDelay, a new loopback request MUST still succeed with 200 OK.
	respLoopback, err := client.Get(baseURL + "/fast")
	if err != nil {
		close(releaseInFlight)
		t.Fatalf("loopback request during DrainDelay failed: %v", err)
	}
	_ = respLoopback.Body.Close()
	if respLoopback.StatusCode != http.StatusOK {
		close(releaseInFlight)
		t.Fatalf("loopback request during DrainDelay status = %d, want 200", respLoopback.StatusCode)
	}

	// Release the in-flight request; it must also finish 200 OK.
	close(releaseInFlight)
	if code := <-inFlightResCh; code != http.StatusOK {
		t.Fatalf("in-flight request status = %d, want 200", code)
	}

	if err := <-startErrCh; err != nil {
		t.Fatalf("Server.Start returned error: %v", err)
	}

	// Verify Server.Start honored ShutdownTimeout=15s (> hardcoded 10s).
	if !hookHasDeadline {
		t.Fatalf("expected ShutdownHook context to carry a deadline")
	}
	if rem := time.Until(hookDeadline); rem <= 10*time.Second {
		t.Fatalf("ShutdownHook deadline remaining = %v, expected > 10s (ShutdownTimeout=15s)", rem)
	}
}

type fragmentedPrefaceConn struct {
	net.Conn
	mu          sync.Mutex
	prefaceSent int
}

func (c *fragmentedPrefaceConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.prefaceSent < len(http2ClientPreface) && len(p) > 0 {
		// Split the first 24-byte h2c preface into two chunks separated by 25ms (< 50ms)
		// to verify incremental preface inspection under ReadHeaderTimeout.
		firstSplit := 14 - c.prefaceSent
		if firstSplit > 0 && len(p) > firstSplit {
			n1, err := c.Conn.Write(p[:firstSplit])
			c.prefaceSent += n1
			if err != nil {
				return n1, err
			}
			time.Sleep(25 * time.Millisecond)
			n2, err := c.Conn.Write(p[n1:])
			rem := len(http2ClientPreface) - c.prefaceSent
			if n2 > rem {
				c.prefaceSent += rem
			} else {
				c.prefaceSent += n2
			}
			return n1 + n2, err
		}
		rem := len(http2ClientPreface) - c.prefaceSent
		if len(p) > rem {
			c.prefaceSent += rem
		} else {
			c.prefaceSent += len(p)
		}
	}
	return c.Conn.Write(p)
}

func TestServerPrefaceTimeoutH2CAndSlowlorisRegression(t *testing.T) {
	p, err := NewPipeline(t.Context(), PipelineOptions{
		Config: Config{
			BridgeName: "test-preface-timeout",
			AuthMode:   auth.AuthModeWorkloadPassthrough,
			ListenAddr: "127.0.0.1:0",
		},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, rerr := io.ReadAll(r.Body)
			if rerr != nil {
				http.Error(w, rerr.Error(), http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
		}),
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}

	srv, err := NewServer(ServerOptions{
		Pipeline:          p,
		ReadHeaderTimeout: 100 * time.Millisecond,
		IdleTimeout:       5 * time.Second,
		DisableH2C:        false,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	addr := ln.Addr().String()
	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- srv.Serve(ln)
	}()
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if serr := srv.Shutdown(shutCtx); serr != nil {
			t.Errorf("srv.Shutdown: %v", serr)
		}
		if rerr := <-serveErrCh; rerr != nil {
			t.Errorf("srv.Serve: %v", rerr)
		}
	}()

	// 1. Slowloris stalls (0-byte, 1-byte "G", 14-byte partial h2c preface) must terminate < 2s.
	t.Run("slowloris_stalls", func(t *testing.T) {
		cases := []struct {
			name    string
			payload []byte
		}{
			{name: "zero_byte", payload: nil},
			{name: "one_byte_G", payload: []byte("G")},
			{name: "partial_h2c_preface_14B", payload: []byte("PRI * HTTP/2.0")},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				start := time.Now()
				conn, derr := net.DialTimeout("tcp", addr, 2*time.Second)
				if derr != nil {
					t.Fatalf("dial: %v", derr)
				}
				defer conn.Close()

				if len(tc.payload) > 0 {
					if _, werr := conn.Write(tc.payload); werr != nil {
						t.Fatalf("write payload: %v", werr)
					}
				}
				_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
				respBytes, rerr := io.ReadAll(conn)
				elapsed := time.Since(start)
				if rerr != nil {
					var ne net.Error
					if errors.As(rerr, &ne) && ne.Timeout() {
						t.Fatalf("%s was NOT terminated by ReadHeaderTimeout within 2s (elapsed=%v)", tc.name, elapsed)
					}
				}
				if elapsed >= 2*time.Second {
					t.Fatalf("%s took too long to terminate: %v", tc.name, elapsed)
				}
				if len(respBytes) > 0 &&
					!bytes.Contains(respBytes, []byte("408 Request Timeout")) &&
					!bytes.Contains(respBytes, []byte("400 Bad Request")) {
					t.Fatalf("%s unexpected response %q", tc.name, string(respBytes))
				}
			})
		}
	})

	// 2. Fragmented 24-byte h2c preface + 250ms idle pause + second request + slow >250ms body.
	t.Run("h2c_fragmented_preface_idle_and_slow_body", func(t *testing.T) {
		var dialCount atomic.Int32
		h2cProtos := new(http.Protocols)
		h2cProtos.SetUnencryptedHTTP2(true)
		tr := &http.Transport{
			Protocols: h2cProtos,
			DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
				dialCount.Add(1)
				c, derr := (&net.Dialer{Timeout: 2 * time.Second}).DialContext(ctx, network, address)
				if derr != nil {
					return nil, derr
				}
				return &fragmentedPrefaceConn{Conn: c}, nil
			},
		}
		defer tr.CloseIdleConnections()
		client := &http.Client{Transport: tr, Timeout: 5 * time.Second}

		// First h2c request (with fragmented 24-byte preface across 2 chunks within 50ms).
		resp1, rerr := client.Post("http://"+addr+"/h2c-1", "text/plain", strings.NewReader("first"))
		if rerr != nil {
			t.Fatalf("h2c first request failed: %v", rerr)
		}
		b1, _ := io.ReadAll(resp1.Body)
		_ = resp1.Body.Close()
		if resp1.StatusCode != http.StatusOK || string(b1) != "first" {
			t.Fatalf("h2c first response = %d %q, want 200 \"first\"", resp1.StatusCode, string(b1))
		}

		// Idle pause > 2.5 * ReadHeaderTimeout (250ms vs 100ms).
		time.Sleep(250 * time.Millisecond)

		// Second h2c request with slow body > 250ms on the same idle connection.
		pr, pw := io.Pipe()
		go func() {
			_, _ = pw.Write([]byte("chunk1-"))
			time.Sleep(260 * time.Millisecond)
			_, _ = pw.Write([]byte("chunk2"))
			_ = pw.Close()
		}()
		req2, _ := http.NewRequest(http.MethodPut, "http://"+addr+"/h2c-slow", pr)
		req2.ContentLength = int64(len("chunk1-chunk2"))
		resp2, rerr := client.Do(req2)
		if rerr != nil {
			t.Fatalf("h2c second slow-body request failed: %v", rerr)
		}
		b2, _ := io.ReadAll(resp2.Body)
		_ = resp2.Body.Close()
		if resp2.StatusCode != http.StatusOK || string(b2) != "chunk1-chunk2" {
			t.Fatalf("h2c second response = %d %q, want 200 \"chunk1-chunk2\"", resp2.StatusCode, string(b2))
		}
		if got := dialCount.Load(); got != 1 {
			t.Fatalf("expected h2c connection reuse (dialCount=1), got %d", got)
		}
	})

	// 3. HTTP/1.1 headers sent immediately + body streamed over 250ms (> ReadHeaderTimeout).
	t.Run("http1_slow_body_after_headers", func(t *testing.T) {
		http1Protos := new(http.Protocols)
		http1Protos.SetHTTP1(true)
		tr := &http.Transport{
			Protocols:         http1Protos,
			DisableKeepAlives: true,
		}
		defer tr.CloseIdleConnections()
		client := &http.Client{Transport: tr, Timeout: 5 * time.Second}

		pr, pw := io.Pipe()
		go func() {
			_, _ = pw.Write([]byte("hello-"))
			time.Sleep(260 * time.Millisecond)
			_, _ = pw.Write([]byte("http1"))
			_ = pw.Close()
		}()
		req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/http1-slow", pr)
		req.ContentLength = int64(len("hello-http1"))
		resp, rerr := client.Do(req)
		if rerr != nil {
			t.Fatalf("http1 slow-body request failed: %v", rerr)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || string(body) != "hello-http1" {
			t.Fatalf("http1 slow-body response = %d %q, want 200 \"hello-http1\"", resp.StatusCode, string(body))
		}
	})
}

func TestServerAutoSelfSignedLoopbackHTTPSAndEmulatorPEM(t *testing.T) {
	addr := getFreeLocalAddr(t)
	p, err := NewPipeline(t.Context(), PipelineOptions{
		Config: Config{
			BridgeName: "azure-cosmos-nosql",
			AuthMode:   auth.AuthModeFederatedPrincipal,
			ListenAddr: addr,
			TLS:        TLSConfig{AutoSelfSigned: true},
		},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			scheme := "http"
			if r.TLS != nil {
				scheme = "https"
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"endpoint":"` + scheme + `://` + r.Host + `/"}`))
		}),
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}

	srv, err := NewServer(ServerOptions{Pipeline: p})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if !srv.TLSEnabled() {
		t.Fatal("expected srv.TLSEnabled() == true")
	}
	if srv.httpServer.Protocols.UnencryptedHTTP2() {
		t.Fatal("expected UnencryptedHTTP2() == false when TLS is enabled")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- srv.Start(ctx)
	}()
	defer func() {
		cancel()
		if err := <-serveErrCh; err != nil {
			t.Errorf("srv.Start: %v", err)
		}
	}()

	baseURL := "https://" + addr
	bootstrapClient := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		},
	}
	defer bootstrapClient.CloseIdleConnections()

	// Wait for HTTPS listener to accept and serve /_explorer/emulator.pem without auth.
	var pemBytes []byte
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp, gerr := bootstrapClient.Get(baseURL + "/_explorer/emulator.pem")
		if gerr == nil {
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				if ct := resp.Header.Get("Content-Type"); ct != "application/x-pem-file" {
					t.Fatalf("/_explorer/emulator.pem Content-Type = %q, want application/x-pem-file", ct)
				}
				if cc := resp.Header.Get("Cache-Control"); cc != "no-store" {
					t.Fatalf("/_explorer/emulator.pem Cache-Control = %q, want no-store", cc)
				}
				if cl := resp.Header.Get("Content-Length"); cl == "" {
					t.Fatal("/_explorer/emulator.pem missing Content-Length")
				}
				pemBytes = body
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	if len(pemBytes) == 0 {
		t.Fatal("failed to fetch /_explorer/emulator.pem over loopback HTTPS")
	}

	// Verify PEM certificate structure, IsCA, KeyUsage, ExtKeyUsage, and SANs.
	block, _ := pem.Decode(pemBytes)
	if block == nil || block.Type != "CERTIFICATE" {
		t.Fatalf("invalid PEM block: %v", block)
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	if !cert.IsCA || !cert.BasicConstraintsValid {
		t.Fatalf("expected IsCA=true BasicConstraintsValid=true, got (%v, %v)", cert.IsCA, cert.BasicConstraintsValid)
	}
	wantKU := x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment
	if cert.KeyUsage&wantKU != wantKU {
		t.Fatalf("KeyUsage = %v, want %v", cert.KeyUsage, wantKU)
	}
	hasServerAuth := false
	for _, eku := range cert.ExtKeyUsage {
		if eku == x509.ExtKeyUsageServerAuth {
			hasServerAuth = true
		}
	}
	if !hasServerAuth {
		t.Fatalf("ExtKeyUsage missing ExtKeyUsageServerAuth: %v", cert.ExtKeyUsage)
	}
	hasLocalhost := false
	for _, dns := range cert.DNSNames {
		if dns == "localhost" {
			hasLocalhost = true
		}
	}
	if !hasLocalhost {
		t.Fatalf("DNSNames missing localhost: %v", cert.DNSNames)
	}
	hasV4, hasV6 := false, false
	for _, ip := range cert.IPAddresses {
		if ip.Equal(net.ParseIP("127.0.0.1")) {
			hasV4 = true
		}
		if ip.Equal(net.ParseIP("::1")) {
			hasV6 = true
		}
	}
	if !hasV4 || !hasV6 {
		t.Fatalf("IPAddresses missing 127.0.0.1 or ::1: %v", cert.IPAddresses)
	}

	// Verify HEAD /_explorer/emulator.pem returns 200 with Content-Length and empty body.
	headResp, err := bootstrapClient.Head(baseURL + "/_explorer/emulator.pem")
	if err != nil {
		t.Fatalf("HEAD /_explorer/emulator.pem: %v", err)
	}
	headBody, _ := io.ReadAll(headResp.Body)
	_ = headResp.Body.Close()
	if headResp.StatusCode != http.StatusOK || len(headBody) != 0 || headResp.Header.Get("Content-Type") != "application/x-pem-file" {
		t.Fatalf("HEAD /_explorer/emulator.pem unexpected: status=%d bodyLen=%d ct=%q", headResp.StatusCode, len(headBody), headResp.Header.Get("Content-Type"))
	}

	// Build a strictly verified HTTPS client trusting ONLY the fetched emulator.pem.
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		t.Fatal("AppendCertsFromPEM failed")
	}
	verifiedClient := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				RootCAs:    pool,
				MinVersion: tls.VersionTLS12,
			},
			ForceAttemptHTTP2: true,
		},
	}
	defer verifiedClient.CloseIdleConnections()

	readyResp, err := verifiedClient.Get(baseURL + "/healthz/ready")
	if err != nil {
		t.Fatalf("verified GET /healthz/ready failed: %v", err)
	}
	_ = readyResp.Body.Close()
	if readyResp.StatusCode != http.StatusOK || readyResp.TLS == nil || readyResp.Proto != "HTTP/2.0" {
		t.Fatalf("verified /healthz/ready = status=%d tls=%v proto=%q, want 200 non-nil HTTP/2.0",
			readyResp.StatusCode, readyResp.TLS != nil, readyResp.Proto)
	}

	// Request with cloud auth header to /_explorer/emulator.pem must NOT bypass auth pipeline.
	authReq, _ := http.NewRequest(http.MethodGet, baseURL+"/_explorer/emulator.pem", nil)
	authReq.Header.Set("Authorization", "Bearer invalid-jwt")
	authResp, err := verifiedClient.Do(authReq)
	if err != nil {
		t.Fatalf("verified GET with Bearer failed: %v", err)
	}
	_ = authResp.Body.Close()
	if authResp.StatusCode != http.StatusForbidden && authResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("GET /_explorer/emulator.pem with Bearer status = %d, want 401/403", authResp.StatusCode)
	}

	// Plain HTTP request against TLS port must fail (not h2c/http).
	plainResp, plainErr := (&http.Client{Timeout: time.Second}).Get("http://" + addr + "/healthz/ready")
	if plainErr == nil {
		_ = plainResp.Body.Close()
		if plainResp.StatusCode == http.StatusOK {
			t.Fatal("plain HTTP unexpectedly succeeded against TLS server")
		}
	}
}

func TestServerAutoSelfSignedDistinctLoopbackIPInSANs(t *testing.T) {
	mat, err := generateLoopbackSelfSignedTLS("127.0.0.2:8082")
	if err != nil {
		t.Fatalf("generateLoopbackSelfSignedTLS: %v", err)
	}
	block, _ := pem.Decode(mat.certPEM)
	if block == nil {
		t.Fatal("expected PEM block")
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	found := false
	for _, ip := range cert.IPAddresses {
		if ip.Equal(net.ParseIP("127.0.0.2")) {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected 127.0.0.2 in cert IPAddresses SANs, got %v", cert.IPAddresses)
	}
}

func TestServerExplicitTLSCertAndKey(t *testing.T) {
	tmpDir := t.TempDir()
	certPath := filepath.Join(tmpDir, "tls.crt")
	keyPath := filepath.Join(tmpDir, "tls.key")

	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	tmpl := x509.Certificate{
		SerialNumber:          big.NewInt(42),
		Subject:               pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IsCA:                  true,
		BasicConstraintsValid: true,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("CreateCertificate: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("MarshalECPrivateKey: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatalf("WriteFile cert: %v", err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatalf("WriteFile key: %v", err)
	}

	addr := getFreeLocalAddr(t)
	p, err := NewPipeline(t.Context(), PipelineOptions{
		Config: Config{
			BridgeName: "test-explicit-tls",
			AuthMode:   auth.AuthModeWorkloadPassthrough,
			ListenAddr: addr,
			TLS: TLSConfig{
				CertFile: certPath,
				KeyFile:  keyPath,
			},
		},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.TLS == nil {
				http.Error(w, "missing TLS", http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("tls-ok"))
		}),
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}

	srv, err := NewServer(ServerOptions{Pipeline: p})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Start(ctx) }()
	defer func() {
		cancel()
		if err := <-errCh; err != nil {
			t.Errorf("srv.Start: %v", err)
		}
	}()

	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(certPEM)
	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{RootCAs: pool},
		},
	}
	defer client.CloseIdleConnections()

	var resp *http.Response
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp, err = client.Get("https://" + addr + "/check")
		if err == nil {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("GET https://.../check failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "tls-ok" {
		t.Fatalf("unexpected TLS response: status=%d body=%q", resp.StatusCode, string(body))
	}

	// Missing cert file fails closed in NewServer.
	pBad, err := NewPipeline(t.Context(), PipelineOptions{
		Config: Config{
			BridgeName: "test-bad-tls",
			AuthMode:   auth.AuthModeWorkloadPassthrough,
			ListenAddr: "127.0.0.1:0",
			TLS: TLSConfig{
				CertFile: filepath.Join(tmpDir, "missing.crt"),
				KeyFile:  keyPath,
			},
		},
	})
	if err != nil {
		t.Fatalf("NewPipeline(bad): %v", err)
	}
	if _, err := NewServer(ServerOptions{Pipeline: pBad}); err == nil {
		t.Fatal("expected NewServer to fail closed on missing TLS cert file")
	}
}
