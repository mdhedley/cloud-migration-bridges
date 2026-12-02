package observe

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const maxPassiveBuckets = 4096

// SummaryRecord represents one aggregated bridge.observe.summary.v1 NDJSON line
// emitted by passive mode (zero PII, zero raw keys/values).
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

type summaryBucket struct {
	sourceOp        string
	method          string
	statusClass     string
	exprSkeletons   []string
	sqlSkeleton     string
	headerKeys      []string
	payloadBucket   string
	semanticGuard   string
	unmappedFeature string
	count           uint64
}

// Recorder implements off / passive / record_sanitized observation.
type Recorder struct {
	cfg      Config
	mode     string
	bridgeID string

	writeMu sync.Mutex
	out     io.Writer
	closer  io.Closer

	passiveMu sync.Mutex
	summaries map[string]*summaryBucket

	captureCh       chan *CaptureRecord
	droppedCaptures atomic.Uint64
	droppedPassive  atomic.Uint64

	rngMu sync.Mutex
	rng   *rand.Rand

	stopCh    chan struct{}
	doneCh    chan struct{}
	closeOnce sync.Once
	closed    atomic.Bool
}

// NewRecorder constructs a Recorder from cfg. Returns (nil, nil) when cfg.Mode is "off".
func NewRecorder(cfg Config, bridgeID string) (*Recorder, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	mode := cfg.effectiveMode()
	if mode == ModeOff {
		return nil, nil
	}

	var out io.Writer = os.Stdout
	var closer io.Closer
	outPath := strings.TrimSpace(cfg.OutPath)
	if outPath != "" && !strings.EqualFold(outPath, "stdout") {
		if dir := filepath.Dir(outPath); dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0o750); err != nil {
				return nil, fmt.Errorf("observe: create output dir: %w", err)
			}
		}
		f, err := os.OpenFile(outPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			return nil, fmt.Errorf("observe: open output file %q: %w", outPath, err)
		}
		out = f
		closer = f
	}

	return newRecorder(cfg, bridgeID, out, closer)
}

// NewRecorderWithWriter constructs a Recorder writing NDJSON lines to w.
// Returns (nil, nil) when cfg.Mode is "off".
func NewRecorderWithWriter(cfg Config, bridgeID string, w io.Writer) (*Recorder, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.effectiveMode() == ModeOff {
		return nil, nil
	}
	if w == nil {
		return nil, errors.New("observe: writer must not be nil")
	}
	return newRecorder(cfg, bridgeID, w, nil)
}

func newRecorder(cfg Config, bridgeID string, w io.Writer, closer io.Closer) (*Recorder, error) {
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = DefaultFlushInterval
	}
	if cfg.RingCapacity <= 0 {
		cfg.RingCapacity = DefaultRingCapacity
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = DefaultMaxBodyBytes
	}
	if strings.TrimSpace(bridgeID) == "" {
		bridgeID = "gcp-migration-bridge"
	}

	r := &Recorder{
		cfg:       cfg,
		mode:      cfg.effectiveMode(),
		bridgeID:  bridgeID,
		out:       w,
		closer:    closer,
		summaries: make(map[string]*summaryBucket),
		rng:       rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 0x9e3779b97f4a7c15)),
		stopCh:    make(chan struct{}),
		doneCh:    make(chan struct{}),
	}
	if r.mode == ModeRecordSanitized || r.mode == ModeRecordErrors {
		r.captureCh = make(chan *CaptureRecord, cfg.RingCapacity)
	}
	go r.run()
	return r, nil
}

// Mode returns the effective observe mode ("off", "passive", "record_sanitized", or "record_errors").
func (r *Recorder) Mode() string {
	if r == nil {
		return ModeOff
	}
	return r.mode
}

// MaxBodyBytes returns the configured request/response body peek cap.
func (r *Recorder) MaxBodyBytes() int {
	if r == nil || r.cfg.MaxBodyBytes <= 0 {
		return DefaultMaxBodyBytes
	}
	return r.cfg.MaxBodyBytes
}

// CapturesBody reports whether the recorder inspects request bodies.
func (r *Recorder) CapturesBody() bool {
	return r != nil && (r.mode == ModePassive || r.mode == ModeRecordSanitized || r.mode == ModeRecordErrors)
}

// CapturesResponseBody reports whether the recorder captures response bodies.
func (r *Recorder) CapturesResponseBody() bool {
	return r != nil && (r.mode == ModeRecordSanitized || r.mode == ModeRecordErrors)
}

// DroppedCaptures returns the number of sanitized captures dropped due to a full ring buffer.
func (r *Recorder) DroppedCaptures() uint64 {
	if r == nil {
		return 0
	}
	return r.droppedCaptures.Load()
}

// DroppedPassive returns the number of passive observations dropped due to maxPassiveBuckets.
func (r *Recorder) DroppedPassive() uint64 {
	if r == nil {
		return 0
	}
	return r.droppedPassive.Load()
}

// Observe records one request/response observation according to the active mode.
// Safe to call on a nil *Recorder (no-op).
func (r *Recorder) Observe(pair RawPair) {
	if r == nil || r.closed.Load() {
		return
	}
	if pair.BridgeID == "" {
		pair.BridgeID = r.bridgeID
	}
	if pair.SourceOp == "" {
		pair.SourceOp = "unknown"
	}

	isErr := pair.StatusCode >= http.StatusBadRequest || strings.TrimSpace(pair.SemanticGuard) != ""
	switch r.mode {
	case ModePassive:
		r.observePassive(pair)
	case ModeRecordErrors:
		if !isErr {
			return
		}
		// Sanitize BEFORE buffering so unsanitized scalars never enter captureCh.
		rec, err := SanitizeCapture(pair)
		if err != nil {
			return
		}
		select {
		case r.captureCh <- rec:
		default:
			r.droppedCaptures.Add(1)
		}
	case ModeRecordSanitized:
		if !(r.cfg.AlwaysCaptureErrors && isErr) && !r.shouldSample() {
			return
		}
		// Sanitize BEFORE buffering so unsanitized scalars never enter captureCh.
		rec, err := SanitizeCapture(pair)
		if err != nil {
			return
		}
		select {
		case r.captureCh <- rec:
		default:
			r.droppedCaptures.Add(1)
		}
	}
}

func (r *Recorder) observePassive(pair RawPair) {
	statusClass := statusClassLabel(pair.StatusCode)
	var exprSkels []string
	var hdrKeys []string
	if isDynamoDBObservation(pair) {
		exprSkels, hdrKeys = SkeletonizeDynamoDB(pair.SourceOp, pair.RequestBody, pair.RequestHeaders)
	} else {
		hdrKeys = extractHeaderKeys(pair.RequestHeaders)
	}
	var sqlSkel string
	if isCosmosQueryObservation(pair) {
		sqlSkel = SkeletonizeCosmosSQL(pair.RequestBody)
	}
	sizeBucket := PayloadSizeBucket(len(pair.RequestBody))

	key := strings.Join([]string{
		pair.SourceOp,
		strings.ToUpper(pair.Method),
		statusClass,
		strings.Join(exprSkels, "|"),
		sqlSkel,
		strings.Join(hdrKeys, ","),
		sizeBucket,
		pair.SemanticGuard,
		pair.UnmappedFeature,
	}, "\x00")

	r.passiveMu.Lock()
	b, ok := r.summaries[key]
	if !ok {
		if len(r.summaries) >= maxPassiveBuckets {
			r.passiveMu.Unlock()
			r.droppedPassive.Add(1)
			return
		}
		b = &summaryBucket{
			sourceOp:        pair.SourceOp,
			method:          strings.ToUpper(pair.Method),
			statusClass:     statusClass,
			exprSkeletons:   exprSkels,
			sqlSkeleton:     sqlSkel,
			headerKeys:      hdrKeys,
			payloadBucket:   sizeBucket,
			semanticGuard:   pair.SemanticGuard,
			unmappedFeature: pair.UnmappedFeature,
		}
		r.summaries[key] = b
	}
	b.count++
	r.passiveMu.Unlock()
}

func (r *Recorder) shouldSample() bool {
	rate := r.cfg.SampleRate
	if rate <= 0 {
		return false
	}
	if rate >= 1.0 {
		return true
	}
	r.rngMu.Lock()
	v := r.rng.Float64()
	r.rngMu.Unlock()
	return v < rate
}

func (r *Recorder) run() {
	defer close(r.doneCh)

	if r.mode == ModePassive {
		ticker := time.NewTicker(r.cfg.FlushInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				_ = r.Flush(context.Background())
			case <-r.stopCh:
				_ = r.Flush(context.Background())
				return
			}
		}
	}

	// ModeRecordSanitized
	for {
		select {
		case rec := <-r.captureCh:
			_ = r.writeJSONLine(rec)
		case <-r.stopCh:
			for {
				select {
				case rec := <-r.captureCh:
					_ = r.writeJSONLine(rec)
				default:
					return
				}
			}
		}
	}
}

// Flush writes any pending passive summary buckets as NDJSON lines.
func (r *Recorder) Flush(_ context.Context) error {
	if r == nil || r.mode != ModePassive {
		return nil
	}
	r.passiveMu.Lock()
	if len(r.summaries) == 0 {
		r.passiveMu.Unlock()
		return nil
	}
	snap := r.summaries
	r.summaries = make(map[string]*summaryBucket)
	r.passiveMu.Unlock()

	keys := make([]string, 0, len(snap))
	for k := range snap {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	now := time.Now().UTC().Format(time.RFC3339Nano)
	var firstErr error
	for _, k := range keys {
		b := snap[k]
		rec := SummaryRecord{
			Schema:          SummarySchemaV1,
			Timestamp:       now,
			BridgeID:        r.bridgeID,
			SourceOp:        b.sourceOp,
			Method:          b.method,
			StatusClass:     b.statusClass,
			Count:           b.count,
			ExprSkeletons:   b.exprSkeletons,
			SQLSkeleton:     b.sqlSkeleton,
			HeaderKeys:      b.headerKeys,
			PayloadBucket:   b.payloadBucket,
			SemanticGuard:   b.semanticGuard,
			UnmappedFeature: b.unmappedFeature,
		}
		if err := r.writeJSONLine(rec); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (r *Recorder) writeJSONLine(v any) error {
	line, err := json.Marshal(v)
	if err != nil {
		return err
	}
	line = append(line, '\n')
	r.writeMu.Lock()
	_, wErr := r.out.Write(line)
	r.writeMu.Unlock()
	return wErr
}

// Close flushes pending records, stops background workers, and closes any owned output file.
func (r *Recorder) Close(ctx context.Context) error {
	if r == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var closeErr error
	r.closeOnce.Do(func() {
		r.closed.Store(true)
		close(r.stopCh)
		select {
		case <-r.doneCh:
		case <-ctx.Done():
			closeErr = ctx.Err()
		}
		if r.closer != nil {
			if err := r.closer.Close(); err != nil && closeErr == nil {
				closeErr = err
			}
		}
	})
	return closeErr
}

func statusClassLabel(status int) string {
	switch {
	case status >= 500:
		return "5xx"
	case status >= 400:
		return "4xx"
	case status >= 300:
		return "3xx"
	case status >= 200:
		return "2xx"
	default:
		return "1xx"
	}
}

func headerValueFold(h http.Header, name string) string {
	if len(h) == 0 {
		return ""
	}
	if v := h.Get(name); v != "" {
		return v
	}
	for k, vals := range h {
		if strings.EqualFold(k, name) && len(vals) > 0 {
			return vals[0]
		}
	}
	return ""
}

func isDynamoDBObservation(pair RawPair) bool {
	op := strings.ToLower(strings.TrimSpace(pair.SourceOp))
	if strings.HasPrefix(op, "dynamodb.") {
		return true
	}
	bid := strings.ToLower(strings.TrimSpace(pair.BridgeID))
	if strings.Contains(bid, "dynamodb") {
		return true
	}
	target := strings.ToLower(strings.TrimSpace(headerValueFold(pair.RequestHeaders, "X-Amz-Target")))
	return strings.HasPrefix(target, "dynamodb")
}

func isCosmosQueryObservation(pair RawPair) bool {
	if strings.EqualFold(strings.TrimSpace(headerValueFold(pair.RequestHeaders, "x-ms-documentdb-isquery")), "true") ||
		strings.EqualFold(strings.TrimSpace(headerValueFold(pair.RequestHeaders, "x-ms-documentdb-query")), "true") {
		return true
	}
	ct := strings.TrimSpace(headerValueFold(pair.RequestHeaders, "Content-Type"))
	if semi := strings.IndexByte(ct, ';'); semi >= 0 {
		ct = strings.TrimSpace(ct[:semi])
	}
	return strings.EqualFold(ct, "application/query+json")
}
