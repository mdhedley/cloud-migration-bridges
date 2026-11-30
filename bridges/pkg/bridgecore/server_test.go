package bridgecore

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/auth"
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
