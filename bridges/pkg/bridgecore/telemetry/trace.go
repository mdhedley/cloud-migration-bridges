package telemetry

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const (
	HeaderW3CTraceparent    = "traceparent"
	HeaderW3CTracestate     = "tracestate"
	HeaderAWSXRayTraceID    = "X-Amzn-Trace-Id"
	HeaderAzureDiagnosticID = "Diagnostic-Id"
	HeaderAzureRequestID    = "Request-Id"
	HeaderGCPCloudTraceCtx  = "X-Cloud-Trace-Context"
)

var (
	// ErrInvalidTraceContext indicates a malformed or invalid trace header.
	ErrInvalidTraceContext = errors.New("telemetry: invalid trace context header")
)

// ParseW3CTraceparent parses a W3C Trace Context traceparent header:
// "00-<32-lowercase-hex-traceid>-<16-lowercase-hex-spanid>-<2-lowercase-hex-flags>".
func ParseW3CTraceparent(raw string) (trace.SpanContext, error) {
	s := strings.TrimSpace(raw)
	parts := strings.Split(s, "-")
	if len(parts) != 4 {
		return trace.SpanContext{}, fmt.Errorf("%w: traceparent must have 4 dash-separated segments", ErrInvalidTraceContext)
	}
	ver, tidHex, sidHex, flagsHex := parts[0], parts[1], parts[2], parts[3]
	if len(ver) != 2 || !isLowerHex(ver) || ver == "ff" {
		return trace.SpanContext{}, fmt.Errorf("%w: invalid traceparent version %q", ErrInvalidTraceContext, ver)
	}
	if len(tidHex) != 32 || !isLowerHex(tidHex) {
		return trace.SpanContext{}, fmt.Errorf("%w: invalid traceparent trace-id", ErrInvalidTraceContext)
	}
	if len(sidHex) != 16 || !isLowerHex(sidHex) {
		return trace.SpanContext{}, fmt.Errorf("%w: invalid traceparent parent-id", ErrInvalidTraceContext)
	}
	if len(flagsHex) != 2 || !isLowerHex(flagsHex) {
		return trace.SpanContext{}, fmt.Errorf("%w: invalid traceparent flags", ErrInvalidTraceContext)
	}

	tid, err := trace.TraceIDFromHex(tidHex)
	if err != nil || !tid.IsValid() {
		return trace.SpanContext{}, fmt.Errorf("%w: zero or invalid trace-id", ErrInvalidTraceContext)
	}
	sid, err := trace.SpanIDFromHex(sidHex)
	if err != nil || !sid.IsValid() {
		return trace.SpanContext{}, fmt.Errorf("%w: zero or invalid span-id", ErrInvalidTraceContext)
	}
	flagBytes, err := hex.DecodeString(flagsHex)
	if err != nil || len(flagBytes) != 1 {
		return trace.SpanContext{}, fmt.Errorf("%w: invalid trace flags", ErrInvalidTraceContext)
	}

	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    tid,
		SpanID:     sid,
		TraceFlags: trace.TraceFlags(flagBytes[0]),
		Remote:     true,
	})
	return sc, nil
}

// FormatW3CTraceparent formats sc into canonical W3C traceparent format.
func FormatW3CTraceparent(sc trace.SpanContext) (string, error) {
	if !sc.IsValid() {
		return "", fmt.Errorf("%w: invalid span context", ErrInvalidTraceContext)
	}
	return fmt.Sprintf("00-%s-%s-%02x", sc.TraceID().String(), sc.SpanID().String(), byte(sc.TraceFlags())), nil
}

// ParseXRayTraceID parses an AWS X-Ray X-Amzn-Trace-Id header:
// "Root=1-<8hex>-<24hex>;Parent=<16hex>;Sampled=0|1".
func ParseXRayTraceID(raw string) (trace.SpanContext, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return trace.SpanContext{}, fmt.Errorf("%w: empty X-Amzn-Trace-Id", ErrInvalidTraceContext)
	}

	var rootVal, parentVal, sampledVal string
	hasSampled := false
	for _, seg := range strings.Split(s, ";") {
		seg = strings.TrimSpace(seg)
		if seg == "" {
			continue
		}
		k, v, ok := strings.Cut(seg, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		switch {
		case strings.EqualFold(k, "Root"):
			rootVal = v
		case strings.EqualFold(k, "Parent"):
			parentVal = v
		case strings.EqualFold(k, "Sampled"):
			sampledVal = v
			hasSampled = true
		}
	}

	if rootVal == "" {
		return trace.SpanContext{}, fmt.Errorf("%w: X-Amzn-Trace-Id missing Root", ErrInvalidTraceContext)
	}
	rootParts := strings.Split(rootVal, "-")
	if len(rootParts) != 3 || rootParts[0] != "1" || len(rootParts[1]) != 8 || len(rootParts[2]) != 24 {
		return trace.SpanContext{}, fmt.Errorf("%w: invalid X-Ray Root %q", ErrInvalidTraceContext, rootVal)
	}
	tidHex := strings.ToLower(rootParts[1] + rootParts[2])
	if !isLowerHex(tidHex) {
		return trace.SpanContext{}, fmt.Errorf("%w: non-hex X-Ray Root %q", ErrInvalidTraceContext, rootVal)
	}
	tid, err := trace.TraceIDFromHex(tidHex)
	if err != nil || !tid.IsValid() {
		return trace.SpanContext{}, fmt.Errorf("%w: zero X-Ray TraceID", ErrInvalidTraceContext)
	}

	var sid trace.SpanID
	if parentVal != "" {
		pHex := strings.ToLower(parentVal)
		if len(pHex) != 16 || !isLowerHex(pHex) {
			return trace.SpanContext{}, fmt.Errorf("%w: invalid X-Ray Parent %q", ErrInvalidTraceContext, parentVal)
		}
		sid, err = trace.SpanIDFromHex(pHex)
		if err != nil || !sid.IsValid() {
			return trace.SpanContext{}, fmt.Errorf("%w: zero X-Ray Parent", ErrInvalidTraceContext)
		}
	} else {
		sid = deriveFallbackSpanID(tid)
	}

	var flags trace.TraceFlags
	if hasSampled {
		switch sampledVal {
		case "1":
			flags = trace.FlagsSampled
		case "0", "?", "":
			flags = 0
		default:
			return trace.SpanContext{}, fmt.Errorf("%w: invalid X-Ray Sampled=%q", ErrInvalidTraceContext, sampledVal)
		}
	}

	return trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    tid,
		SpanID:     sid,
		TraceFlags: flags,
		Remote:     true,
	}), nil
}

// FormatXRayTraceID formats sc into AWS X-Ray X-Amzn-Trace-Id format:
// "Root=1-<8hex>-<24hex>;Parent=<16hex>;Sampled=0|1".
func FormatXRayTraceID(sc trace.SpanContext) (string, error) {
	if !sc.IsValid() {
		return "", fmt.Errorf("%w: invalid span context", ErrInvalidTraceContext)
	}
	tid := sc.TraceID().String()
	sid := sc.SpanID().String()
	sampled := 0
	if sc.IsSampled() {
		sampled = 1
	}
	return fmt.Sprintf("Root=1-%s-%s;Parent=%s;Sampled=%d", tid[0:8], tid[8:32], sid, sampled), nil
}

// ParseAzureDiagnosticID parses either a modern W3C Azure Diagnostic-Id
// ("00-<32hex>-<16hex>-<2hex>") or a legacy hierarchical Application Insights
// Request-Id ("|<root>.<parent>." or "|<root>.<seg1>.<seg2>_").
func ParseAzureDiagnosticID(raw string) (trace.SpanContext, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return trace.SpanContext{}, fmt.Errorf("%w: empty Azure Diagnostic-Id", ErrInvalidTraceContext)
	}
	if !strings.HasPrefix(s, "|") {
		return ParseW3CTraceparent(s)
	}

	trimmed := strings.TrimPrefix(s, "|")
	trimmed = strings.TrimRight(trimmed, "._")
	if trimmed == "" {
		return trace.SpanContext{}, fmt.Errorf("%w: empty hierarchical Azure Request-Id", ErrInvalidTraceContext)
	}

	segs := strings.Split(trimmed, ".")
	root := segs[0]
	if root == "" {
		return trace.SpanContext{}, fmt.Errorf("%w: empty root in Azure Request-Id", ErrInvalidTraceContext)
	}

	var tid trace.TraceID
	if lowerRoot := strings.ToLower(root); len(lowerRoot) == 32 && isLowerHex(lowerRoot) {
		parsed, err := trace.TraceIDFromHex(lowerRoot)
		if err == nil && parsed.IsValid() {
			tid = parsed
		}
	}
	if !tid.IsValid() {
		h := sha256.Sum256([]byte(root))
		copy(tid[:], h[:16])
		if !tid.IsValid() {
			tid[15] = 1
		}
	}

	var sid trace.SpanID
	if len(segs) >= 2 {
		last := segs[len(segs)-1]
		if lowerLast := strings.ToLower(last); len(lowerLast) == 16 && isLowerHex(lowerLast) {
			parsed, err := trace.SpanIDFromHex(lowerLast)
			if err == nil && parsed.IsValid() {
				sid = parsed
			}
		}
	}
	if !sid.IsValid() {
		h := sha256.Sum256([]byte(s))
		copy(sid[:], h[:8])
		if !sid.IsValid() {
			sid[7] = 1
		}
	}

	return trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    tid,
		SpanID:     sid,
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	}), nil
}

// FormatAzureDiagnosticID formats sc into modern W3C Azure Diagnostic-Id format.
func FormatAzureDiagnosticID(sc trace.SpanContext) (string, error) {
	return FormatW3CTraceparent(sc)
}

// FormatAzureLegacyRequestID formats sc into legacy Application Insights
// hierarchical format "|<32hex>.<16hex>." (round-trips losslessly with ParseAzureDiagnosticID).
func FormatAzureLegacyRequestID(sc trace.SpanContext) (string, error) {
	if !sc.IsValid() {
		return "", fmt.Errorf("%w: invalid span context", ErrInvalidTraceContext)
	}
	return fmt.Sprintf("|%s.%s.", sc.TraceID().String(), sc.SpanID().String()), nil
}

// ParseCloudTraceContext parses a GCP X-Cloud-Trace-Context header:
// "<32hex>/<uint64-decimal-span>[;o=0|1]".
func ParseCloudTraceContext(raw string) (trace.SpanContext, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return trace.SpanContext{}, fmt.Errorf("%w: empty X-Cloud-Trace-Context", ErrInvalidTraceContext)
	}
	traceAndSpan, opts, hasOpts := strings.Cut(s, ";")
	tidHex, spanDec, ok := strings.Cut(traceAndSpan, "/")
	if !ok {
		return trace.SpanContext{}, fmt.Errorf("%w: X-Cloud-Trace-Context missing '/'", ErrInvalidTraceContext)
	}
	tidHex = strings.ToLower(strings.TrimSpace(tidHex))
	if len(tidHex) != 32 || !isLowerHex(tidHex) {
		return trace.SpanContext{}, fmt.Errorf("%w: invalid Cloud Trace trace-id", ErrInvalidTraceContext)
	}
	tid, err := trace.TraceIDFromHex(tidHex)
	if err != nil || !tid.IsValid() {
		return trace.SpanContext{}, fmt.Errorf("%w: zero Cloud Trace trace-id", ErrInvalidTraceContext)
	}

	spanU64, err := strconv.ParseUint(strings.TrimSpace(spanDec), 10, 64)
	if err != nil {
		return trace.SpanContext{}, fmt.Errorf("%w: invalid Cloud Trace span-id %q", ErrInvalidTraceContext, spanDec)
	}
	var sid trace.SpanID
	if spanU64 == 0 {
		sid = deriveFallbackSpanID(tid)
	} else {
		binary.BigEndian.PutUint64(sid[:], spanU64)
	}

	var flags trace.TraceFlags
	if hasOpts {
		for _, tok := range strings.Split(opts, ";") {
			tok = strings.TrimSpace(tok)
			if strings.HasPrefix(tok, "o=") {
				v := strings.TrimPrefix(tok, "o=")
				switch v {
				case "1":
					flags = trace.FlagsSampled
				case "0":
					flags = 0
				default:
					return trace.SpanContext{}, fmt.Errorf("%w: invalid Cloud Trace option %q", ErrInvalidTraceContext, tok)
				}
			}
		}
	}

	return trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    tid,
		SpanID:     sid,
		TraceFlags: flags,
		Remote:     true,
	}), nil
}

// FormatCloudTraceContext formats sc into GCP X-Cloud-Trace-Context format:
// "<32hex>/<uint64-decimal-span>;o=0|1".
func FormatCloudTraceContext(sc trace.SpanContext) (string, error) {
	if !sc.IsValid() {
		return "", fmt.Errorf("%w: invalid span context", ErrInvalidTraceContext)
	}
	sid := sc.SpanID()
	spanU64 := binary.BigEndian.Uint64(sid[:])
	sampled := 0
	if sc.IsSampled() {
		sampled = 1
	}
	return fmt.Sprintf("%s/%d;o=%d", sc.TraceID().String(), spanU64, sampled), nil
}

// BridgePropagator is an OpenTelemetry TextMapPropagator that extracts trace
// context with priority W3C traceparent -> AWS X-Ray X-Amzn-Trace-Id ->
// Azure Diagnostic-Id -> Azure Request-Id -> GCP X-Cloud-Trace-Context, and
// injects W3C traceparent (plus optional X-Ray, Azure, and GCP headers).
type BridgePropagator struct {
	InjectXRay            bool
	InjectAzureDiagnostic bool
	InjectCloudTrace      bool
}

var _ propagation.TextMapPropagator = BridgePropagator{}

// Inject writes the active SpanContext from ctx into carrier.
func (p BridgePropagator) Inject(ctx context.Context, carrier propagation.TextMapCarrier) {
	if carrier == nil {
		return
	}
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return
	}
	if tp, err := FormatW3CTraceparent(sc); err == nil {
		carrier.Set(HeaderW3CTraceparent, tp)
	}
	if ts := sc.TraceState().String(); ts != "" {
		carrier.Set(HeaderW3CTracestate, ts)
	}
	if p.InjectXRay {
		if xr, err := FormatXRayTraceID(sc); err == nil {
			carrier.Set(HeaderAWSXRayTraceID, xr)
		}
	}
	if p.InjectAzureDiagnostic {
		if diag, err := FormatAzureDiagnosticID(sc); err == nil {
			carrier.Set(HeaderAzureDiagnosticID, diag)
		}
	}
	if p.InjectCloudTrace {
		if gcp, err := FormatCloudTraceContext(sc); err == nil {
			carrier.Set(HeaderGCPCloudTraceCtx, gcp)
		}
	}
}

// Extract parses inbound trace headers from carrier in strict precedence order:
// traceparent -> X-Amzn-Trace-Id -> Diagnostic-Id -> Request-Id -> X-Cloud-Trace-Context.
func (p BridgePropagator) Extract(ctx context.Context, carrier propagation.TextMapCarrier) context.Context {
	if carrier == nil {
		return ctx
	}

	if v := getCarrierFold(carrier, HeaderW3CTraceparent); v != "" {
		if sc, err := ParseW3CTraceparent(v); err == nil {
			if tsRaw := getCarrierFold(carrier, HeaderW3CTracestate); tsRaw != "" {
				if ts, err := trace.ParseTraceState(tsRaw); err == nil {
					sc = sc.WithTraceState(ts)
				}
			}
			return trace.ContextWithRemoteSpanContext(ctx, sc)
		}
	}

	if v := getCarrierFold(carrier, HeaderAWSXRayTraceID); v != "" {
		if sc, err := ParseXRayTraceID(v); err == nil {
			return trace.ContextWithRemoteSpanContext(ctx, sc)
		}
	}

	if v := getCarrierFold(carrier, HeaderAzureDiagnosticID); v != "" {
		if sc, err := ParseAzureDiagnosticID(v); err == nil {
			return trace.ContextWithRemoteSpanContext(ctx, sc)
		}
	}

	if v := getCarrierFold(carrier, HeaderAzureRequestID); v != "" {
		if sc, err := ParseAzureDiagnosticID(v); err == nil {
			return trace.ContextWithRemoteSpanContext(ctx, sc)
		}
	}

	if v := getCarrierFold(carrier, HeaderGCPCloudTraceCtx); v != "" {
		if sc, err := ParseCloudTraceContext(v); err == nil {
			return trace.ContextWithRemoteSpanContext(ctx, sc)
		}
	}

	return ctx
}

// Fields lists the carrier header keys managed by BridgePropagator.
func (p BridgePropagator) Fields() []string {
	fields := []string{HeaderW3CTraceparent, HeaderW3CTracestate}
	if p.InjectXRay {
		fields = append(fields, HeaderAWSXRayTraceID)
	}
	if p.InjectAzureDiagnostic {
		fields = append(fields, HeaderAzureDiagnosticID)
	}
	if p.InjectCloudTrace {
		fields = append(fields, HeaderGCPCloudTraceCtx)
	}
	return fields
}

func getCarrierFold(carrier propagation.TextMapCarrier, key string) string {
	if v := carrier.Get(key); v != "" {
		return v
	}
	if lower := strings.ToLower(key); lower != key {
		if v := carrier.Get(lower); v != "" {
			return v
		}
	}
	for _, k := range carrier.Keys() {
		if strings.EqualFold(k, key) {
			if v := carrier.Get(k); v != "" {
				return v
			}
		}
	}
	return ""
}

func deriveFallbackSpanID(tid trace.TraceID) trace.SpanID {
	var sid trace.SpanID
	copy(sid[:], tid[8:16])
	if !sid.IsValid() {
		sid[7] = 1
	}
	return sid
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
