package observe_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/observe"
)

func TestParseSummaryNDJSON(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "observe.ndjson")
	content := strings.Join([]string{
		`{"schema":"bridge.observe.summary.v1","timestamp":"2026-11-29T00:00:00Z","bridgeId":"aws-dynamodb","sourceOp":"Query","method":"POST","statusClass":"2xx","count":12,"exprSkeletons":["KeyConditionExpression:#attr = :val","FilterExpression:begins_with(#attr, :val)"],"headerKeys":["content-type","x-amz-target"],"payloadBucket":"1B-1KB"}`,
		``,
		`{"schema":"bridge.observe.summary.v1","timestamp":"2026-11-29T00:00:10Z","bridgeId":"azure-cosmos-nosql","sourceOp":"QueryItems","method":"POST","statusClass":"4xx","count":2,"sqlSkeleton":"SELECT * FROM #root WHERE ST_DISTANCE(#ident, @p) < 0","payloadBucket":"1B-1KB","semanticGuard":"cosmos.unsupported_sql_builtin"}`,
	}, "\n")
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatalf("write summary: %v", err)
	}

	recs, err := observe.ParseSummaryNDJSON(p)
	if err != nil {
		t.Fatalf("ParseSummaryNDJSON: %v", err)
	}
	if len(recs) != 2 {
		t.Fatalf("expected 2 records, got %d", len(recs))
	}
	if recs[0].BridgeID != "aws-dynamodb" || len(recs[0].ExprSkeletons) != 2 || recs[0].Count != 12 {
		t.Fatalf("unexpected record 0: %+v", recs[0])
	}
	if recs[1].SemanticGuard != "cosmos.unsupported_sql_builtin" || !strings.Contains(recs[1].SQLSkeleton, "ST_DISTANCE") {
		t.Fatalf("unexpected record 1: %+v", recs[1])
	}
}

func TestParseSummaryNDJSONRejectsBadSchema(t *testing.T) {
	p := filepath.Join(t.TempDir(), "bad.ndjson")
	_ = os.WriteFile(p, []byte(`{"schema":"wrong.v0","bridgeId":"aws-dynamodb","sourceOp":"PutItem"}`+"\n"), 0o644)
	if _, err := observe.ParseSummaryNDJSON(p); err == nil {
		t.Fatalf("expected error for wrong schema")
	}
}

func TestParseCaptureNDJSON(t *testing.T) {
	p := filepath.Join(t.TempDir(), "capture.ndjson")
	content := `{"schema":"bridge.capture.v1","timestamp":"2026-11-29T00:00:00Z","bridgeId":"aws-dynamodb","sourceOp":"PutItem","method":"POST","path":"/","requestHeaders":{"x-amz-target":["DynamoDB_20120810.PutItem"]},"requestBody":"{}","statusCode":200,"responseHeaders":{"x-amz-crc32":["12345"]},"responseBody":"{}","latencyMs":1.25}` + "\n"
	_ = os.WriteFile(p, []byte(content), 0o644)

	recs, err := observe.ParseCaptureNDJSON(p)
	if err != nil {
		t.Fatalf("ParseCaptureNDJSON: %v", err)
	}
	if len(recs) != 1 || recs[0].SourceOp != "PutItem" || recs[0].LatencyMS != 1.25 {
		t.Fatalf("unexpected capture records: %+v", recs)
	}

	emptyPath := filepath.Join(t.TempDir(), "empty.ndjson")
	_ = os.WriteFile(emptyPath, []byte("\n\n"), 0o644)
	if _, err := observe.ParseCaptureNDJSON(emptyPath); err == nil {
		t.Fatalf("expected error for empty capture file")
	}
}
