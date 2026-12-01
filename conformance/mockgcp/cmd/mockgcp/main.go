package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/conformance/mockgcp/internal/server"
)

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	listenAddr := flag.String("listen", envOrDefault("MOCKGCP_LISTEN_ADDR", "127.0.0.1:8099"), "TCP listen address")
	projectID := flag.String("project", envOrDefault("GCP_PROJECT_ID", "demo-project"), "Default GCP project ID")
	region := flag.String("region", envOrDefault("GCP_REGION", "us-central1"), "Default GCP region")
	auditFile := flag.String("audit-file", os.Getenv("MOCKGCP_AUDIT_FILE"), "Optional NDJSON audit dump path")
	flag.Parse()

	srv := server.New(server.Config{
		ListenAddr: *listenAddr,
		ProjectID:  *projectID,
		Region:     *region,
		AuditFile:  *auditFile,
	})

	errCh := make(chan error, 1)
	go func() {
		log.Printf("mockgcp listening on %s (project=%s region=%s)", *listenAddr, *projectID, *region)
		errCh <- srv.ListenAndServe()
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("mockgcp server error: %v", err)
		}
	case sig := <-sigCh:
		log.Printf("mockgcp received signal %s, shutting down", sig)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			log.Printf("mockgcp shutdown error: %v", err)
		}
	}
}
