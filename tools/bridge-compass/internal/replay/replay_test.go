package replay_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/replay"
)

func writeCaptureFixture(t *testing.T, lines []string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "capture.ndjson")
	if err := os.WriteFile(p, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatalf("write capture fixture: %v", err)
	}
	return p
}

func TestReplayPassCase(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		target := r.Header.Get("X-Amz-Target")
		switch {
		case strings.Contains(target, "PutItem"):
			w.Header().Set("x-amz-crc32", "111222333")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
		case strings.Contains(target, "Query"):
			w.Header().Set("x-amz-crc32", "444555666")
			w.Header().Set("X-Bridge-Error-Origin", "bridge-semantic-strict")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"__type":"ValidationException"}`))
		default:
			w.Header().Set("ETag", `"abc"`)
			w.Header().Set("x-ms-request-id", "req-1")
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srv.Close()

	capPath := writeCaptureFixture(t, []string{
		`{"schema":"bridge.capture.v1","timestamp":"2026-11-29T00:00:00Z","bridgeId":"aws-dynamodb","sourceOp":"PutItem","method":"POST","path":"/","requestHeaders":{"content-type":["application/x-amz-json-1.0"],"x-amz-target":["DynamoDB_20120810.PutItem"]},"requestBody":"{}","statusCode":200,"responseHeaders":{"x-amz-crc32":["999"]},"responseBody":"{}","latencyMs":50.0}`,
		`{"schema":"bridge.capture.v1","timestamp":"2026-11-29T00:00:01Z","bridgeId":"aws-dynamodb","sourceOp":"Query","method":"POST","path":"/","requestHeaders":{"content-type":["application/x-amz-json-1.0"],"x-amz-target":["DynamoDB_20120810.Query"]},"requestBody":"{}","statusCode":400,"responseHeaders":{"x-amz-crc32":["888"],"x-bridge-error-origin":["bridge-semantic-strict"]},"responseBody":"{}","latencyMs":50.0}`,
		`{"schema":"bridge.capture.v1","timestamp":"2026-11-29T00:00:02Z","bridgeId":"azure-blob-storage","sourceOp":"PutBlob","method":"PUT","path":"/seg_len3_abcd/seg_len4_ef12","requestHeaders":{"x-ms-version":["2023-11-03"]},"requestBody":"data","statusCode":201,"responseHeaders":{"etag":["\"xyz\""],"x-ms-request-id":["req-0"]},"latencyMs":50.0}`,
	})

	rep, err := replay.Run(context.Background(), replay.Options{
		CapturePath:        capPath,
		TargetURL:          srv.URL,
		Concurrency:        4,
		MaxP99RegressionMS: 200.0,
	})
	if err != nil {
		t.Fatalf("replay.Run failed: %v", err)
	}
	if !rep.Passed {
		t.Fatalf("expected replay pass, got failures=%+v ops=%+v", rep.Failures, rep.Ops)
	}
	md := string(replay.RenderMarkdown(rep))
	if !strings.Contains(md, "PASS") || !strings.Contains(md, "PutItem") || !strings.Contains(md, "PutBlob") {
		t.Fatalf("unexpected markdown report:\n%s", md)
	}
}

func TestReplayStatusMismatchFail(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("x-amz-crc32", "123")
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	capPath := writeCaptureFixture(t, []string{
		`{"schema":"bridge.capture.v1","timestamp":"2026-11-29T00:00:00Z","bridgeId":"aws-dynamodb","sourceOp":"PutItem","method":"POST","path":"/","requestHeaders":{},"requestBody":"{}","statusCode":200,"responseHeaders":{"x-amz-crc32":["999"]},"latencyMs":10.0}`,
	})

	rep, err := replay.Run(context.Background(), replay.Options{
		CapturePath:        capPath,
		TargetURL:          srv.URL,
		Concurrency:        2,
		MaxP99RegressionMS: -1,
	})
	if err != nil {
		t.Fatalf("replay.Run error: %v", err)
	}
	if rep.Passed || len(rep.Failures) != 1 || !strings.Contains(rep.Failures[0].Reason, "status class mismatch") {
		t.Fatalf("expected status class mismatch failure, got passed=%v failures=%+v", rep.Passed, rep.Failures)
	}
}

func TestReplayErrorOriginMismatchFail(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("x-amz-crc32", "123")
		w.Header().Set("X-Bridge-Error-Origin", "bridge-internal")
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()

	capPath := writeCaptureFixture(t, []string{
		`{"schema":"bridge.capture.v1","timestamp":"2026-11-29T00:00:00Z","bridgeId":"aws-dynamodb","sourceOp":"Query","method":"POST","path":"/","requestHeaders":{},"requestBody":"{}","statusCode":400,"responseHeaders":{"x-amz-crc32":["999"],"x-bridge-error-origin":["bridge-semantic-strict"]},"latencyMs":10.0}`,
	})

	rep, err := replay.Run(context.Background(), replay.Options{
		CapturePath:        capPath,
		TargetURL:          srv.URL,
		Concurrency:        1,
		MaxP99RegressionMS: -1,
	})
	if err != nil {
		t.Fatalf("replay.Run error: %v", err)
	}
	if rep.Passed || len(rep.Failures) != 1 || !strings.Contains(rep.Failures[0].Reason, "X-Bridge-Error-Origin mismatch") {
		t.Fatalf("expected X-Bridge-Error-Origin mismatch failure, got passed=%v failures=%+v", rep.Passed, rep.Failures)
	}
}

func TestReplayMissingWireHeaderFail(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Omit x-amz-crc32 and x-ms-request-id
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	capPath := writeCaptureFixture(t, []string{
		`{"schema":"bridge.capture.v1","timestamp":"2026-11-29T00:00:00Z","bridgeId":"aws-dynamodb","sourceOp":"GetItem","method":"POST","path":"/","requestHeaders":{},"requestBody":"{}","statusCode":200,"responseHeaders":{"x-amz-crc32":["12345"]},"latencyMs":10.0}`,
		`{"schema":"bridge.capture.v1","timestamp":"2026-11-29T00:00:01Z","bridgeId":"azure-blob-storage","sourceOp":"GetBlob","method":"GET","path":"/c/b","requestHeaders":{},"statusCode":200,"responseHeaders":{"etag":["\"e1\""],"x-ms-request-id":["r1"]},"latencyMs":10.0}`,
	})

	rep, err := replay.Run(context.Background(), replay.Options{
		CapturePath:        capPath,
		TargetURL:          srv.URL,
		Concurrency:        2,
		MaxP99RegressionMS: -1,
	})
	if err != nil {
		t.Fatalf("replay.Run error: %v", err)
	}
	if rep.Passed || len(rep.Failures) != 2 {
		t.Fatalf("expected 2 wire header failures, got passed=%v failures=%+v", rep.Passed, rep.Failures)
	}
	md := string(replay.RenderMarkdown(rep))
	if !strings.Contains(md, "missing required wire header") {
		t.Fatalf("expected missing wire header details in markdown:\n%s", md)
	}
}

func TestReplayP99RegressionFail(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(25 * time.Millisecond)
		w.Header().Set("x-amz-crc32", "123")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	capPath := writeCaptureFixture(t, []string{
		`{"schema":"bridge.capture.v1","timestamp":"2026-11-29T00:00:00Z","bridgeId":"aws-dynamodb","sourceOp":"PutItem","method":"POST","path":"/","requestHeaders":{},"requestBody":"{}","statusCode":200,"responseHeaders":{"x-amz-crc32":["123"]},"latencyMs":0.5}`,
	})

	rep, err := replay.Run(context.Background(), replay.Options{
		CapturePath:        capPath,
		TargetURL:          srv.URL,
		Concurrency:        1,
		MaxP99RegressionMS: 5.0,
	})
	if err != nil {
		t.Fatalf("replay.Run error: %v", err)
	}
	if rep.Passed || !rep.Ops[0].P99Regressed {
		t.Fatalf("expected p99 regression failure, got passed=%v op=%+v", rep.Passed, rep.Ops[0])
	}
}
