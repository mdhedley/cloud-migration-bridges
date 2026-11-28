package audit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"go.opentelemetry.io/otel/trace"
)

const (
	defaultMockGCPSinkTimeout = 2 * time.Second
	defaultSpanIDHex          = "0000000000000001"
)

// HTTPPostSinkOption customizes HTTPPostSink.
type HTTPPostSinkOption func(*HTTPPostSink)

// WithHTTPClient overrides the HTTP client used by HTTPPostSink.
func WithHTTPClient(c *http.Client) HTTPPostSinkOption {
	return func(s *HTTPPostSink) {
		if c != nil {
			s.client = c
		}
	}
}

// WithIncludeGCSHeaders enables forwarding Layer 3 GCS x-goog-custom-audit-* headers.
func WithIncludeGCSHeaders(include bool) HTTPPostSinkOption {
	return func(s *HTTPPostSink) {
		s.includeGCS = include
	}
}

// WithIncludePubSubHeaders enables forwarding Layer 3 Pub/Sub ce-actorsubject headers.
func WithIncludePubSubHeaders(include bool) HTTPPostSinkOption {
	return func(s *HTTPPostSink) {
		s.includePubSub = include
	}
}

// HTTPPostSink posts Layer 4 bridge.audit.v1 JSON records synchronously to a
// local/mockgcp endpoint (e.g. http://127.0.0.1:8099/_debug/audit-logs),
// attaching Layer 2 X-Goog-Request-Reason, W3C traceparent, and optional Layer 3
// headers from context attribution so mockgcp captures all 4 audit layers.
type HTTPPostSink struct {
	targetURL     string
	client        *http.Client
	includeGCS    bool
	includePubSub bool
}

// NewHTTPPostSink creates an HTTPPostSink targeting <baseEndpoint>/_debug/audit-logs.
func NewHTTPPostSink(baseEndpoint string, opts ...HTTPPostSinkOption) (*HTTPPostSink, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(baseEndpoint), "/")
	if trimmed == "" {
		return nil, errors.New("audit: HTTPPostSink requires a non-empty base endpoint")
	}
	if !strings.HasPrefix(trimmed, "http://") && !strings.HasPrefix(trimmed, "https://") {
		trimmed = "http://" + trimmed
	}
	targetURL := trimmed
	if !strings.HasSuffix(targetURL, "/_debug/audit-logs") {
		targetURL += "/_debug/audit-logs"
	}

	s := &HTTPPostSink{
		targetURL: targetURL,
		client: &http.Client{
			Timeout: defaultMockGCPSinkTimeout,
			Transport: &http.Transport{
				MaxIdleConns:        32,
				MaxIdleConnsPerHost: 16,
				IdleConnTimeout:     60 * time.Second,
			},
		},
		includeGCS:    true,
		includePubSub: true,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s, nil
}

// TargetURL returns the resolved POST target URL.
func (s *HTTPPostSink) TargetURL() string {
	return s.targetURL
}

// Emit marshals rec as JSON and synchronously POSTs it to mockgcp with Layers 2–3 headers.
func (s *HTTPPostSink) Emit(ctx context.Context, rec Record) error {
	if s == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	payload, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("audit: marshal record: %w", err)
	}

	postCtx, cancel := context.WithTimeout(ctx, defaultMockGCPSinkTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(postCtx, http.MethodPost, s.targetURL, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("audit: build sink request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	attr, hasAttr := AttributionFromContext(ctx)
	if hasAttr {
		attr.InjectHTTPHeaders(req.Header, s.includeGCS)
		if s.includePubSub && len(attr.PubSubAttributes) > 0 {
			if ceActor := SanitizeHeaderValue(attr.PubSubAttributes[AttrCEActorSubject], MaxPubSubAuditAttrLen); ceActor != "" {
				req.Header.Set(AttrCEActorSubject, ceActor)
			}
		}
	}

	if req.Header.Get(HeaderRequestReason) == "" {
		actor := rec.SourcePrincipal.FederatedSubject
		if actor == "" {
			actor = rec.SourcePrincipal.ObjectID
		}
		srcOp := rec.SourceOperation.Service
		if rec.SourceOperation.Action != "" {
			if srcOp != "" {
				srcOp += "." + rec.SourceOperation.Action
			} else {
				srcOp = rec.SourceOperation.Action
			}
		}
		if reason := FormatRequestReason(actor, srcOp, rec.TraceID); reason != "" {
			InjectHTTPRequestReason(req.Header, reason)
		}
	}

	if req.Header.Get("traceparent") == "" {
		if tp := formatTraceparent(ctx, rec.TraceID); tp != "" {
			req.Header.Set("traceparent", tp)
		}
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("audit: post to %s: %w", s.targetURL, err)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("audit: sink %s returned HTTP %d", s.targetURL, resp.StatusCode)
	}
	return nil
}

func formatTraceparent(ctx context.Context, fallbackTraceID string) string {
	if ctx != nil {
		sc := trace.SpanContextFromContext(ctx)
		if sc.IsValid() {
			flags := "00"
			if sc.IsSampled() {
				flags = "01"
			}
			return fmt.Sprintf("00-%s-%s-%s", sc.TraceID().String(), sc.SpanID().String(), flags)
		}
	}
	tid := strings.ToLower(strings.TrimSpace(fallbackTraceID))
	if len(tid) == 32 && isLowerHex(tid) {
		return "00-" + tid + "-" + defaultSpanIDHex + "-01"
	}
	return ""
}

func isLowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}
