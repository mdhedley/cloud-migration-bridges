package bridgecore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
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
