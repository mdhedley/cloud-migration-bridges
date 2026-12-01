package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/conformance/mockgcp/internal/emulators"
)

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		v = strings.TrimPrefix(strings.TrimPrefix(v, "http://"), "https://")
		return strings.TrimRight(v, "/")
	}
	return fallback
}

func main() {
	fsAddr := flag.String("firestore-listen", envOrDefault("FIRESTORE_EMULATOR_HOST", "127.0.0.1:8180"), "Firestore gRPC+REST listen address")
	psAddr := flag.String("pubsub-listen", envOrDefault("PUBSUB_EMULATOR_HOST", "127.0.0.1:8185"), "Pub/Sub gRPC+REST listen address")
	gcsAddr := flag.String("gcs-listen", envOrDefault("GCS_EMULATOR_LISTEN_ADDR", "127.0.0.1:4443"), "GCS JSON API v1 listen address")
	flag.Parse()

	fsEmu := emulators.NewFirestoreEmulator()
	psEmu := emulators.NewPubSubEmulator()
	defer func() { _ = psEmu.Close() }()
	gcsEmu := emulators.NewGCSEmulator()

	type srvEntry struct {
		name string
		ln   net.Listener
		srv  *http.Server
	}
	specs := []struct {
		name    string
		addr    string
		handler http.Handler
	}{
		{"firestore", *fsAddr, fsEmu.Handler()},
		{"pubsub", *psAddr, psEmu.Handler()},
		{"gcs", *gcsAddr, gcsEmu.Handler()},
	}

	entries := make([]srvEntry, 0, len(specs))
	for _, sp := range specs {
		ln, err := net.Listen("tcp", sp.addr)
		if err != nil {
			for _, e := range entries {
				_ = e.ln.Close()
			}
			log.Fatalf("local-emulators failed to listen on %s (%s): %v", sp.addr, sp.name, err)
		}
		entries = append(entries, srvEntry{
			name: sp.name,
			ln:   ln,
			srv: &http.Server{
				Handler:           sp.handler,
				ReadHeaderTimeout: 10 * time.Second,
			},
		})
	}

	errCh := make(chan error, len(entries))
	for _, e := range entries {
		entry := e
		go func() {
			log.Printf("local-emulators %s listening on %s", entry.name, entry.ln.Addr().String())
			if err := entry.srv.Serve(entry.ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}()
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case err := <-errCh:
		log.Fatalf("local-emulators server error: %v", err)
	case sig := <-sigCh:
		log.Printf("local-emulators received signal %s, shutting down", sig)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for _, e := range entries {
		entry := e
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = entry.srv.Shutdown(ctx)
		}()
	}
	wg.Wait()
}
