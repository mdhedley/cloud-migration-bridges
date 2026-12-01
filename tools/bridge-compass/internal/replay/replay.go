package replay

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/observe"
)

var requiredWireHeaders = []string{
	"x-amz-crc32",
	"ETag",
	"x-ms-request-id",
}

// Options configures sanitized capture replay.
type Options struct {
	CapturePath        string
	TargetURL          string
	Concurrency        int
	MaxP99RegressionMS float64 // < 0 disables threshold failure while still reporting delta
	RequestTimeout     time.Duration
	Client             *http.Client
}

// Failure captures a single per-record parity or transport mismatch.
type Failure struct {
	RecordIndex    int    `json:"recordIndex"`
	BridgeID       string `json:"bridgeId"`
	SourceOp       string `json:"sourceOp"`
	Method         string `json:"method"`
	Path           string `json:"path"`
	ExpectedStatus int    `json:"expectedStatus"`
	ActualStatus   int    `json:"actualStatus"`
	Reason         string `json:"reason"`
}

// OpSummary summarizes replay results for one SourceOp.
type OpSummary struct {
	SourceOp           string  `json:"sourceOp"`
	Count              int     `json:"count"`
	StatusMismatches   int     `json:"statusMismatches"`
	OriginMismatches   int     `json:"originMismatches"`
	MissingWireHeaders int     `json:"missingWireHeaders"`
	TransportErrors    int     `json:"transportErrors"`
	BaselineP99MS      float64 `json:"baselineP99Ms"`
	ReplayP99MS        float64 `json:"replayP99Ms"`
	P99DeltaMS         float64 `json:"p99DeltaMs"`
	P99Regressed       bool    `json:"p99Regressed"`
	Passed             bool    `json:"passed"`
}

// Report represents the full capture replay diff report.
type Report struct {
	CapturePath        string      `json:"capturePath"`
	TargetURL          string      `json:"targetUrl"`
	Concurrency        int         `json:"concurrency"`
	MaxP99RegressionMS float64     `json:"maxP99RegressionMs"`
	TotalRecords       int         `json:"totalRecords"`
	Passed             bool        `json:"passed"`
	OverallBaselineP99 float64     `json:"overallBaselineP99Ms"`
	OverallReplayP99   float64     `json:"overallReplayP99Ms"`
	OverallP99Delta    float64     `json:"overallP99DeltaMs"`
	Ops                []OpSummary `json:"ops"`
	Failures           []Failure   `json:"failures,omitempty"`
}

type recordOutcome struct {
	rec            observe.CaptureRecord
	replayMS       float64
	actualStatus   int
	statusMismatch bool
	originMismatch bool
	missingHeader  bool
	transportErr   bool
	reasons        []string
}

// Run executes the capture replay against opts.TargetURL and returns the diff Report.
func Run(ctx context.Context, opts Options) (*Report, error) {
	if strings.TrimSpace(opts.CapturePath) == "" {
		return nil, fmt.Errorf("capture path is required")
	}
	targetParsed, err := url.Parse(strings.TrimSpace(opts.TargetURL))
	if err != nil || (targetParsed.Scheme != "http" && targetParsed.Scheme != "https") || targetParsed.Host == "" {
		return nil, fmt.Errorf("invalid target URL %q (expected http:// or https:// URL)", opts.TargetURL)
	}
	if opts.Concurrency <= 0 {
		opts.Concurrency = 4
	}
	if opts.RequestTimeout <= 0 {
		opts.RequestTimeout = 10 * time.Second
	}
	client := opts.Client
	if client == nil {
		client = &http.Client{Timeout: opts.RequestTimeout}
	}

	records, err := observe.ParseCaptureNDJSON(opts.CapturePath)
	if err != nil {
		return nil, err
	}

	outcomes := make([]recordOutcome, len(records))
	jobs := make(chan int, len(records))
	for i := range records {
		jobs <- i
	}
	close(jobs)

	workers := opts.Concurrency
	if workers > len(records) {
		workers = len(records)
	}

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				outcomes[idx] = executeOne(ctx, client, strings.TrimRight(opts.TargetURL, "/"), records[idx])
			}
		}()
	}
	wg.Wait()

	return aggregateReport(opts, outcomes), nil
}

func executeOne(ctx context.Context, client *http.Client, targetBase string, rec observe.CaptureRecord) recordOutcome {
	out := recordOutcome{rec: rec}
	method := strings.ToUpper(strings.TrimSpace(rec.Method))
	if method == "" {
		method = http.MethodPost
	}

	path := rec.Path
	if path == "" {
		path = "/"
	} else if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	fullURL := targetBase + path
	if rec.Query != "" {
		fullURL += "?" + rec.Query
	}

	var bodyBytes []byte
	if rec.RequestBodyB64 != "" {
		decoded, err := base64.StdEncoding.DecodeString(rec.RequestBodyB64)
		if err != nil {
			out.transportErr = true
			out.reasons = append(out.reasons, fmt.Sprintf("decode requestBodyBase64: %v", err))
			return out
		}
		bodyBytes = decoded
	} else if rec.RequestBody != "" {
		bodyBytes = []byte(rec.RequestBody)
	}

	req, err := http.NewRequestWithContext(ctx, method, fullURL, bytes.NewReader(bodyBytes))
	if err != nil {
		out.transportErr = true
		out.reasons = append(out.reasons, fmt.Sprintf("build request: %v", err))
		return out
	}

	for k, vals := range rec.RequestHeaders {
		lk := strings.ToLower(strings.TrimSpace(k))
		if lk == "" || lk == "host" || lk == "content-length" || lk == "transfer-encoding" || lk == "connection" {
			continue
		}
		for _, v := range vals {
			req.Header.Add(k, v)
		}
	}

	start := time.Now()
	resp, err := client.Do(req)
	out.replayMS = float64(time.Since(start).Nanoseconds()) / 1e6
	if err != nil {
		out.transportErr = true
		out.reasons = append(out.reasons, fmt.Sprintf("request error: %v", err))
		return out
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	out.actualStatus = resp.StatusCode

	expectedClass := statusClass(rec.StatusCode)
	actualClass := statusClass(resp.StatusCode)
	if expectedClass != actualClass {
		out.statusMismatch = true
		out.reasons = append(out.reasons, fmt.Sprintf("status class mismatch: expected %s (%d), got %s (%d)",
			expectedClass, rec.StatusCode, actualClass, resp.StatusCode))
	}

	expectedOrigin := headerFirstCaseInsensitive(rec.ResponseHeaders, "X-Bridge-Error-Origin")
	actualOrigin := strings.TrimSpace(resp.Header.Get("X-Bridge-Error-Origin"))
	if !strings.EqualFold(expectedOrigin, actualOrigin) {
		out.originMismatch = true
		out.reasons = append(out.reasons, fmt.Sprintf("X-Bridge-Error-Origin mismatch: expected %q, got %q",
			expectedOrigin, actualOrigin))
	}

	for _, hdr := range requiredWireHeaders {
		if hasHeaderCaseInsensitive(rec.ResponseHeaders, hdr) && strings.TrimSpace(resp.Header.Get(hdr)) == "" {
			out.missingHeader = true
			out.reasons = append(out.reasons, fmt.Sprintf("missing required wire header %q", hdr))
		}
	}

	return out
}

func aggregateReport(opts Options, outcomes []recordOutcome) *Report {
	type opBucket struct {
		summary     OpSummary
		baselineLat []float64
		replayLat   []float64
	}
	byOp := make(map[string]*opBucket)
	allBaseline := make([]float64, 0, len(outcomes))
	allReplay := make([]float64, 0, len(outcomes))
	var failures []Failure

	for i, o := range outcomes {
		opName := strings.TrimSpace(o.rec.SourceOp)
		if opName == "" {
			opName = "unknown"
		}
		b, ok := byOp[opName]
		if !ok {
			b = &opBucket{summary: OpSummary{SourceOp: opName}}
			byOp[opName] = b
		}
		b.summary.Count++
		if o.statusMismatch {
			b.summary.StatusMismatches++
		}
		if o.originMismatch {
			b.summary.OriginMismatches++
		}
		if o.missingHeader {
			b.summary.MissingWireHeaders++
		}
		if o.transportErr {
			b.summary.TransportErrors++
		}
		b.baselineLat = append(b.baselineLat, o.rec.LatencyMS)
		b.replayLat = append(b.replayLat, o.replayMS)
		allBaseline = append(allBaseline, o.rec.LatencyMS)
		allReplay = append(allReplay, o.replayMS)

		if len(o.reasons) > 0 {
			failures = append(failures, Failure{
				RecordIndex:    i + 1,
				BridgeID:       o.rec.BridgeID,
				SourceOp:       opName,
				Method:         o.rec.Method,
				Path:           o.rec.Path,
				ExpectedStatus: o.rec.StatusCode,
				ActualStatus:   o.actualStatus,
				Reason:         strings.Join(o.reasons, "; "),
			})
		}
	}

	opNames := make([]string, 0, len(byOp))
	for k := range byOp {
		opNames = append(opNames, k)
	}
	sort.Strings(opNames)

	overallBaseP99 := percentile99(allBaseline)
	overallReplayP99 := percentile99(allReplay)
	overallDelta := round3(overallReplayP99 - overallBaseP99)

	passed := len(failures) == 0
	if opts.MaxP99RegressionMS >= 0 && overallDelta > opts.MaxP99RegressionMS {
		passed = false
	}

	ops := make([]OpSummary, 0, len(opNames))
	for _, opName := range opNames {
		b := byOp[opName]
		baseP99 := percentile99(b.baselineLat)
		repP99 := percentile99(b.replayLat)
		delta := round3(repP99 - baseP99)
		regressed := opts.MaxP99RegressionMS >= 0 && delta > opts.MaxP99RegressionMS
		opPassed := b.summary.StatusMismatches == 0 &&
			b.summary.OriginMismatches == 0 &&
			b.summary.MissingWireHeaders == 0 &&
			b.summary.TransportErrors == 0 &&
			!regressed
		if !opPassed {
			passed = false
		}
		b.summary.BaselineP99MS = round3(baseP99)
		b.summary.ReplayP99MS = round3(repP99)
		b.summary.P99DeltaMS = delta
		b.summary.P99Regressed = regressed
		b.summary.Passed = opPassed
		ops = append(ops, b.summary)
	}

	return &Report{
		CapturePath:        opts.CapturePath,
		TargetURL:          opts.TargetURL,
		Concurrency:        opts.Concurrency,
		MaxP99RegressionMS: opts.MaxP99RegressionMS,
		TotalRecords:       len(outcomes),
		Passed:             passed,
		OverallBaselineP99: round3(overallBaseP99),
		OverallReplayP99:   round3(overallReplayP99),
		OverallP99Delta:    overallDelta,
		Ops:                ops,
		Failures:           failures,
	}
}

// RenderMarkdown formats the replay Report as Markdown.
func RenderMarkdown(rep *Report) []byte {
	var buf bytes.Buffer
	status := "PASS"
	if !rep.Passed {
		status = "FAIL"
	}
	buf.WriteString("# `bridge-compass` Sanitized Capture Replay Report\n\n")
	fmt.Fprintf(&buf, "- **Overall Status**: `%s`\n", status)
	fmt.Fprintf(&buf, "- **Capture File**: `%s`\n", rep.CapturePath)
	fmt.Fprintf(&buf, "- **Target URL**: `%s`\n", rep.TargetURL)
	fmt.Fprintf(&buf, "- **Total Records**: %d (concurrency: %d)\n", rep.TotalRecords, rep.Concurrency)
	fmt.Fprintf(&buf, "- **Overall p99 Latency**: baseline `%.3f ms` -> replay `%.3f ms` (delta `%+.3f ms`)\n",
		rep.OverallBaselineP99, rep.OverallReplayP99, rep.OverallP99Delta)
	if rep.MaxP99RegressionMS >= 0 {
		fmt.Fprintf(&buf, "- **Max Allowed p99 Regression**: `%.3f ms`\n", rep.MaxP99RegressionMS)
	}
	buf.WriteString("\n## Per-Operation Parity Summary\n\n")
	buf.WriteString("| SourceOp | Count | Status Mismatches | Origin Mismatches | Missing Wire Headers | Transport Errors | Baseline p99 (ms) | Replay p99 (ms) | Delta (ms) | Verdict |\n")
	buf.WriteString("|---|---:|---:|---:|---:|---:|---:|---:|---:|---|\n")
	for _, op := range rep.Ops {
		verdict := "PASS"
		if !op.Passed {
			verdict = "FAIL"
		}
		fmt.Fprintf(&buf, "| `%s` | %d | %d | %d | %d | %d | %.3f | %.3f | %+.3f | `%s` |\n",
			op.SourceOp, op.Count, op.StatusMismatches, op.OriginMismatches,
			op.MissingWireHeaders, op.TransportErrors,
			op.BaselineP99MS, op.ReplayP99MS, op.P99DeltaMS, verdict)
	}

	if len(rep.Failures) > 0 {
		buf.WriteString("\n## Parity Mismatches & Failures\n\n")
		buf.WriteString("| Record # | Bridge | SourceOp | Method | Path | Expected | Actual | Reason |\n")
		buf.WriteString("|---:|---|---|---|---|---:|---:|---|\n")
		for _, f := range rep.Failures {
			fmt.Fprintf(&buf, "| %d | `%s` | `%s` | `%s` | `%s` | %d | %d | %s |\n",
				f.RecordIndex, f.BridgeID, f.SourceOp, f.Method, f.Path, f.ExpectedStatus, f.ActualStatus, f.Reason)
		}
	}

	return buf.Bytes()
}

func statusClass(code int) string {
	switch {
	case code >= 500:
		return "5xx"
	case code >= 400:
		return "4xx"
	case code >= 300:
		return "3xx"
	case code >= 200:
		return "2xx"
	default:
		return "1xx"
	}
}

func headerFirstCaseInsensitive(h map[string][]string, target string) string {
	for k, vals := range h {
		if strings.EqualFold(k, target) && len(vals) > 0 {
			return strings.TrimSpace(vals[0])
		}
	}
	return ""
}

func hasHeaderCaseInsensitive(h map[string][]string, target string) bool {
	for k, vals := range h {
		if strings.EqualFold(k, target) && len(vals) > 0 && strings.TrimSpace(vals[0]) != "" {
			return true
		}
	}
	return false
}

func percentile99(vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	cp := append([]float64(nil), vals...)
	sort.Float64s(cp)
	idx := int(math.Ceil(0.99*float64(len(cp)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return cp[idx]
}

func round3(v float64) float64 {
	return math.Round(v*1000.0) / 1000.0
}
