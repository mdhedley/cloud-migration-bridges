package observe

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

const (
	SummarySchemaV1 = "bridge.observe.summary.v1"
	CaptureSchemaV1 = "bridge.capture.v1"
)

// SummaryRecord mirrors bridges/pkg/bridgecore/observe.SummaryRecord
// for bridge.observe.summary.v1 NDJSON files.
type SummaryRecord struct {
	Schema          string   `json:"schema"`
	Timestamp       string   `json:"timestamp"`
	BridgeID        string   `json:"bridgeId"`
	SourceOp        string   `json:"sourceOp"`
	Method          string   `json:"method"`
	StatusClass     string   `json:"statusClass"`
	Count           uint64   `json:"count"`
	ExprSkeletons   []string `json:"exprSkeletons,omitempty"`
	SQLSkeleton     string   `json:"sqlSkeleton,omitempty"`
	HeaderKeys      []string `json:"headerKeys,omitempty"`
	PayloadBucket   string   `json:"payloadBucket"`
	SemanticGuard   string   `json:"semanticGuard,omitempty"`
	UnmappedFeature string   `json:"unmappedFeature,omitempty"`
}

// CaptureRecord mirrors bridges/pkg/bridgecore/observe.CaptureRecord
// for bridge.capture.v1 NDJSON files.
type CaptureRecord struct {
	Schema          string              `json:"schema"`
	Timestamp       string              `json:"timestamp"`
	BridgeID        string              `json:"bridgeId"`
	SourceOp        string              `json:"sourceOp"`
	Method          string              `json:"method"`
	Path            string              `json:"path"`
	Query           string              `json:"query,omitempty"`
	RequestHeaders  map[string][]string `json:"requestHeaders"`
	RequestBody     string              `json:"requestBody,omitempty"`
	RequestBodyB64  string              `json:"requestBodyBase64,omitempty"`
	StatusCode      int                 `json:"statusCode"`
	ResponseHeaders map[string][]string `json:"responseHeaders"`
	ResponseBody    string              `json:"responseBody,omitempty"`
	ResponseBodyB64 string              `json:"responseBodyBase64,omitempty"`
	LatencyMS       float64             `json:"latencyMs"`
	SemanticGuard   string              `json:"semanticGuard,omitempty"`
	UnmappedFeature string              `json:"unmappedFeature,omitempty"`
}

// ParseSummaryNDJSON parses bridge.observe.summary.v1 NDJSON records from path.
func ParseSummaryNDJSON(path string) ([]SummaryRecord, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open runtime profile %q: %w", path, err)
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)

	var out []SummaryRecord
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var rec SummaryRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			return nil, fmt.Errorf("runtime profile %q line %d: %w", path, lineNo, err)
		}
		if rec.Schema != SummarySchemaV1 {
			return nil, fmt.Errorf("runtime profile %q line %d: unsupported schema %q (expected %q)", path, lineNo, rec.Schema, SummarySchemaV1)
		}
		if strings.TrimSpace(rec.SourceOp) == "" {
			return nil, fmt.Errorf("runtime profile %q line %d: missing sourceOp", path, lineNo)
		}
		out = append(out, rec)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("read runtime profile %q: %w", path, err)
	}
	return out, nil
}

// ParseCaptureNDJSON parses bridge.capture.v1 NDJSON records from path.
func ParseCaptureNDJSON(path string) ([]CaptureRecord, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open capture file %q: %w", path, err)
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)

	var out []CaptureRecord
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var rec CaptureRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			return nil, fmt.Errorf("capture file %q line %d: %w", path, lineNo, err)
		}
		if rec.Schema != CaptureSchemaV1 {
			return nil, fmt.Errorf("capture file %q line %d: unsupported schema %q (expected %q)", path, lineNo, rec.Schema, CaptureSchemaV1)
		}
		out = append(out, rec)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("read capture file %q: %w", path, err)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("capture file %q contains 0 records", path)
	}
	return out, nil
}
