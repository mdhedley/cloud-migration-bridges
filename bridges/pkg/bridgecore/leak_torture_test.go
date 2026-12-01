package bridgecore

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

func triggerTCPRST(conn net.Conn) {
	if conn == nil {
		return
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetLinger(0)
	}
	_ = conn.Close()
}

type chunkedZeroReader struct {
	remaining int64
	onRead    func(readSoFar int64)
	readTotal int64
	chunk     []byte
}

func (r *chunkedZeroReader) Read(p []byte) (int, error) {
	if r.remaining <= 0 {
		return 0, io.EOF
	}
	n := len(p)
	if int64(n) > r.remaining {
		n = int(r.remaining)
	}
	if n > len(r.chunk) {
		n = len(r.chunk)
	}
	copy(p[:n], r.chunk[:n])
	r.remaining -= int64(n)
	r.readTotal += int64(n)
	if r.onRead != nil {
		r.onRead(r.readTotal)
	}
	return n, nil
}

func TestLeakTortureHTTP1H2CSlowlorisBufpoolAndGRPC(t *testing.T) {
	defer goleak.VerifyNone(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 1. Downstream bufconn gRPC server tracking active stream handlers.
	grpcLis := bufconn.Listen(1 << 20)
	var activeGRPCHandlers atomic.Int64
	grpcSrv := grpc.NewServer(
		grpc.WaitForHandlers(true),
		grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
			activeGRPCHandlers.Add(1)
			defer activeGRPCHandlers.Add(-1)

			// Hold stream open until client closes send or stream context is cancelled by HTTP/h2c RST.
			var msg []byte
			for {
				if err := stream.RecvMsg(&msg); err != nil {
					return nil
				}
				select {
				case <-stream.Context().Done():
					return stream.Context().Err()
				default:
				}
			}
		}),
	)
	grpcServeDone := make(chan struct{})
	go func() {
		defer close(grpcServeDone)
		_ = grpcSrv.Serve(grpcLis)
	}()

	var grpcConn *grpc.ClientConn
	stopGRPC := func() {
		if grpcConn != nil {
			_ = grpcConn.Close()
		}
		gracefulDone := make(chan struct{})
		go func() {
			defer close(gracefulDone)
			grpcSrv.GracefulStop()
		}()
		select {
		case <-gracefulDone:
		case <-time.After(5 * time.Second):
			grpcSrv.Stop()
			<-gracefulDone
		}
		<-grpcServeDone
		_ = grpcLis.Close()
	}

	waitZero := func(timeout time.Duration, counters ...*atomic.Int64) {
		t.Helper()
		deadline := time.Now().Add(timeout)
		for time.Now().Before(deadline) {
			allZero := true
			for _, c := range counters {
				if c.Load() != 0 {
					allZero = false
					break
				}
			}
			if allZero {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		for i, c := range counters {
			if v := c.Load(); v != 0 {
				t.Fatalf("active handler counter %d did not drain to 0 within %v: got %d", i, timeout, v)
			}
		}
	}

	grpcCreds := gcpclient.NewContextBearerCredentials(gcpclient.WithAllowInsecureTransport(true))
	var err error
	grpcConn, err = grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return grpcLis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithPerRPCCredentials(grpcCreds),
	)
	if err != nil {
		stopGRPC()
		t.Fatalf("grpc.NewClient: %v", err)
	}

	// 2. bridgecore.Pipeline + bridgecore.Server (HTTP/1.1 + h2c + ReadHeaderTimeout=200ms).
	const streamBodyBytes = 2 * 1024 * 1024 // 2 MiB
	payload256K := bytes.Repeat([]byte("B"), gcpclient.BufSize256KiB)
	var activeHTTPHandlers atomic.Int64

	tel, err := telemetry.Init(ctx, telemetry.Config{
		BridgeName: "leak-torture-bridge",
		LogWriter:  io.Discard,
	})
	if err != nil {
		stopGRPC()
		t.Fatalf("telemetry.Init: %v", err)
	}
	emitter, err := audit.NewEmitter(audit.Config{
		Sink: audit.NewJSONWriterSink(io.Discard),
	})
	if err != nil {
		_ = tel.Shutdown(context.Background())
		stopGRPC()
		t.Fatalf("audit.NewEmitter: %v", err)
	}

	p, err := NewPipeline(ctx, PipelineOptions{
		Config: Config{
			BridgeName: "leak-torture-bridge",
			AuthMode:   auth.AuthModeWorkloadPassthrough,
			ListenAddr: "127.0.0.1:0",
		},
		Telemetry:    tel,
		AuditEmitter: emitter,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			activeHTTPHandlers.Add(1)
			defer activeHTTPHandlers.Add(-1)

			pb := gcpclient.Get256KiB()
			defer pb.Release()

			// Open a downstream gRPC stream bound to r.Context() to prove RST propagates cancellation.
			gCtx := gcpclient.WithBearerToken(r.Context(), "torture-token")
			st, serr := grpcConn.NewStream(gCtx, &grpc.StreamDesc{ClientStreams: true, ServerStreams: true}, "/test.Bridge/Stream")
			if serr == nil {
				defer func() {
					_ = st.CloseSend()
				}()
			}

			if r.Method == http.MethodPut {
				if _, err := io.CopyBuffer(io.Discard, r.Body, pb.Bytes()); err != nil {
					return
				}
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("uploaded"))
				return
			}

			// GET /download streams 2 MiB using pooled 256 KiB buffer.
			copy(pb.Bytes(), payload256K)
			w.WriteHeader(http.StatusOK)
			rc := http.NewResponseController(w)
			for sent := 0; sent < streamBodyBytes; sent += gcpclient.BufSize256KiB {
				select {
				case <-r.Context().Done():
					return
				default:
				}
				if _, werr := w.Write(pb.Bytes()); werr != nil {
					return
				}
				_ = rc.Flush()
			}
		}),
	})
	if err != nil {
		_ = tel.Shutdown(context.Background())
		stopGRPC()
		t.Fatalf("NewPipeline: %v", err)
	}

	srv, err := NewServer(ServerOptions{
		Pipeline:          p,
		ReadHeaderTimeout: 200 * time.Millisecond,
		DisableH2C:        false,
	})
	if err != nil {
		_ = p.Telemetry.Shutdown(context.Background())
		stopGRPC()
		t.Fatalf("NewServer: %v", err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = p.Telemetry.Shutdown(context.Background())
		stopGRPC()
		t.Fatalf("net.Listen: %v", err)
	}
	addr := ln.Addr().String()
	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- srv.Serve(ln)
	}()

	shutdownAll := sync.OnceFunc(func() {
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer shutCancel()
		if serr := srv.Shutdown(shutCtx); serr != nil {
			t.Errorf("srv.Shutdown: %v", serr)
		}
		if rerr := <-serveErrCh; rerr != nil {
			t.Errorf("srv.Serve: %v", rerr)
		}
		stopGRPC()
		cancel()
	})
	defer shutdownAll()

	// Warm up one clean HTTP/1.1 request and one clean h2c request so one-time allocations settle.
	{
		tr := &http.Transport{DisableKeepAlives: true}
		resp, err := (&http.Client{Transport: tr, Timeout: 5 * time.Second}).Get("http://" + addr + "/healthz/ready")
		if err != nil {
			t.Fatalf("warmup http/1.1: %v", err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		tr.CloseIdleConnections()
	}
	{
		h2cProtos := new(http.Protocols)
		h2cProtos.SetUnencryptedHTTP2(true)
		tr := &http.Transport{Protocols: h2cProtos}
		resp, err := (&http.Client{Transport: tr, Timeout: 5 * time.Second}).Get("http://" + addr + "/healthz/ready")
		if err != nil {
			t.Fatalf("warmup h2c: %v", err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		tr.CloseIdleConnections()
	}

	runtime.GC()
	runtime.GC()
	var beforeMem, afterMem runtime.MemStats
	runtime.ReadMemStats(&beforeMem)

	// 3. Launch 200 HTTP/1.1 (100) + h2c (100) multi-MB streams aborted via TCP RST at 1B, 4KiB, 50%,
	// bounded to 32 concurrent in-flight streams so 2-vCPU -race runners do not starve SETTINGS/accept.
	const (
		rstConns       = 200
		rstMaxInFlight = 32
	)
	uploadChunk := bytes.Repeat([]byte("U"), 32*1024)
	sem := make(chan struct{}, rstMaxInFlight)
	var rstWG sync.WaitGroup
	rstWG.Add(rstConns)

	for i := 0; i < rstConns; i++ {
		go func(idx int) {
			defer rstWG.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			var cutoff int
			switch idx % 3 {
			case 0:
				cutoff = 1
			case 1:
				cutoff = 4096
			default:
				cutoff = streamBodyBytes / 2 // 50% of 2 MiB = 1 MiB
			}

			isH2C := idx%2 == 1
			isUpload := (idx/2)%2 == 0

			if !isH2C {
				conn, err := net.DialTimeout("tcp", addr, 10*time.Second)
				if err != nil {
					t.Errorf("http1 dial %d: %v", idx, err)
					return
				}
				_ = conn.SetDeadline(time.Now().Add(15 * time.Second))
				if isUpload {
					hdr := "PUT /upload HTTP/1.1\r\nHost: " + addr + "\r\nContent-Length: 2097152\r\n\r\n"
					_, _ = conn.Write([]byte(hdr))
					rem := cutoff
					for rem > 0 {
						n := len(uploadChunk)
						if n > rem {
							n = rem
						}
						if _, werr := conn.Write(uploadChunk[:n]); werr != nil {
							break
						}
						rem -= n
					}
					triggerTCPRST(conn)
				} else {
					hdr := "GET /download HTTP/1.1\r\nHost: " + addr + "\r\n\r\n"
					_, _ = conn.Write([]byte(hdr))
					br := bufio.NewReaderSize(conn, 8192)
					for {
						line, rerr := br.ReadString('\n')
						if rerr != nil || line == "\r\n" {
							break
						}
					}
					_, _ = io.CopyN(io.Discard, br, int64(cutoff))
					triggerTCPRST(conn)
				}
				return
			}

			// h2c connection with dedicated TCP socket captured for hard SetLinger(0)+Close() RST.
			var rawMu sync.Mutex
			var rawConn net.Conn
			var rstOnce sync.Once
			fireRST := func() {
				rstOnce.Do(func() {
					rawMu.Lock()
					c := rawConn
					rawMu.Unlock()
					triggerTCPRST(c)
				})
			}

			h2cProtos := new(http.Protocols)
			h2cProtos.SetUnencryptedHTTP2(true)
			tr := &http.Transport{
				Protocols: h2cProtos,
				DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
					c, derr := (&net.Dialer{Timeout: 10 * time.Second}).DialContext(ctx, network, address)
					if derr != nil {
						t.Errorf("h2c dial %d: %v", idx, derr)
					} else {
						rawMu.Lock()
						rawConn = c
						rawMu.Unlock()
					}
					return c, derr
				},
			}
			defer tr.CloseIdleConnections()
			client := &http.Client{Transport: tr, Timeout: 15 * time.Second}

			if isUpload {
				var triggered atomic.Bool
				bodyReader := &chunkedZeroReader{
					remaining: streamBodyBytes,
					chunk:     uploadChunk,
					onRead: func(readSoFar int64) {
						if readSoFar >= int64(cutoff) && triggered.CompareAndSwap(false, true) {
							fireRST()
						}
					},
				}
				req, _ := http.NewRequest(http.MethodPut, "http://"+addr+"/upload", bodyReader)
				req.ContentLength = streamBodyBytes
				resp, rerr := client.Do(req)
				if rerr == nil && resp != nil {
					_ = resp.Body.Close()
				}
				fireRST()
			} else {
				resp, rerr := client.Get("http://" + addr + "/download")
				if rerr == nil && resp != nil {
					_, _ = io.CopyN(io.Discard, resp.Body, int64(cutoff))
					fireRST()
					_ = resp.Body.Close()
				} else {
					fireRST()
				}
			}
		}(i)
	}

	rstWG.Wait()
	waitZero(5*time.Second, &activeHTTPHandlers, &activeGRPCHandlers)

	// 4. Launch 20 Slowloris connections in their own phase after the 200-stream burst so 2-vCPU
	// -race runs do not starve the accept loop, verifying ReadHeaderTimeout (200ms) kills all 20.
	const slowlorisConns = 20
	var slowWG sync.WaitGroup
	slowWG.Add(slowlorisConns)
	for i := 0; i < slowlorisConns; i++ {
		go func(idx int) {
			defer slowWG.Done()
			conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
			if err != nil {
				t.Errorf("slowloris dial %d: %v", idx, err)
				return
			}
			defer conn.Close()

			if _, err := conn.Write([]byte("G")); err != nil {
				t.Errorf("slowloris write %d: %v", idx, err)
				return
			}
			// Server ReadHeaderTimeout is strictly 200ms; Go's http.Server responds with 408 Request
			// Timeout or 400 Bad Request (when partial request-line already read) and closes the
			// connection well before the 5s client slack deadline.
			_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
			respBytes, rerr := io.ReadAll(conn)
			if rerr != nil {
				var ne net.Error
				if errors.As(rerr, &ne) && ne.Timeout() {
					t.Errorf("slowloris %d was NOT terminated by ReadHeaderTimeout within 5s", idx)
					return
				}
			}
			if len(respBytes) > 0 &&
				!bytes.Contains(respBytes, []byte("408 Request Timeout")) &&
				!bytes.Contains(respBytes, []byte("400 Bad Request")) {
				t.Errorf("slowloris %d unexpected response %q", idx, string(respBytes))
			}
		}(i)
	}

	slowWG.Wait()
	waitZero(5*time.Second, &activeHTTPHandlers, &activeGRPCHandlers)
	shutdownAll()

	// 5. Verify < 16 MiB HeapAlloc delta after 2s + runtime.GC() (and goleak.VerifyNone(t) via defer).
	time.Sleep(2 * time.Second)
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&afterMem)
	heapDelta := int64(afterMem.HeapAlloc) - int64(beforeMem.HeapAlloc)
	if heapDelta >= 16<<20 {
		t.Fatalf("HTTP/1.1+h2c+gRPC 200-RST HeapAlloc delta = %d bytes (>= 16 MiB)", heapDelta)
	}
}
