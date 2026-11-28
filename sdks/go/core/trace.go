package core

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// Trace header constants matching Stage 1 bridgecore/telemetry.
const (
	HeaderW3CTraceparent    = "traceparent"
	HeaderW3CTracestate     = "tracestate"
	HeaderAWSXRayTraceID    = "X-Amzn-Trace-Id"
	HeaderAzureDiagnosticID = "Diagnostic-Id"
	HeaderAzureRequestID    = "Request-Id"
	HeaderGCPCloudTraceCtx  = "X-Cloud-Trace-Context"
)

// ErrInvalidTraceContext indicates a malformed or invalid trace header.
var ErrInvalidTraceContext = errors.New("core: invalid trace context header")

const (
	zeroTraceID = "00000000000000000000000000000000"
	zeroSpanID  = "0000000000000000"
)

// TraceContext represents a normalized 128-bit trace ID, 64-bit span ID, and
// 8-bit W3C trace flags.
type TraceContext struct {
	TraceID    string
	SpanID     string
	TraceFlags byte
}

// IsValid reports whether tc carries a valid non-zero 32-hex TraceID and
// non-zero 16-hex SpanID.
func (tc TraceContext) IsValid() bool {
	return len(tc.TraceID) == 32 && isLowerHex(tc.TraceID) && tc.TraceID != zeroTraceID &&
		len(tc.SpanID) == 16 && isLowerHex(tc.SpanID) && tc.SpanID != zeroSpanID
}

// IsSampled reports whether bit 0 of TraceFlags is set.
func (tc TraceContext) IsSampled() bool {
	return (tc.TraceFlags & 0x01) != 0
}

// ParseW3CTraceparent parses a W3C Trace Context traceparent header:
// "00-<32-lowercase-hex-traceid>-<16-lowercase-hex-spanid>-<2-lowercase-hex-flags>".
func ParseW3CTraceparent(raw string) (TraceContext, error) {
	s := strings.TrimSpace(raw)
	parts := strings.Split(s, "-")
	if len(parts) != 4 {
		return TraceContext{}, fmt.Errorf("%w: traceparent must have 4 dash-separated segments", ErrInvalidTraceContext)
	}
	ver, tidHex, sidHex, flagsHex := parts[0], parts[1], parts[2], parts[3]
	if len(ver) != 2 || !isLowerHex(ver) || ver == "ff" {
		return TraceContext{}, fmt.Errorf("%w: invalid traceparent version %q", ErrInvalidTraceContext, ver)
	}
	if len(tidHex) != 32 || !isLowerHex(tidHex) || tidHex == zeroTraceID {
		return TraceContext{}, fmt.Errorf("%w: invalid traceparent trace-id", ErrInvalidTraceContext)
	}
	if len(sidHex) != 16 || !isLowerHex(sidHex) || sidHex == zeroSpanID {
		return TraceContext{}, fmt.Errorf("%w: invalid traceparent parent-id", ErrInvalidTraceContext)
	}
	if len(flagsHex) != 2 || !isLowerHex(flagsHex) {
		return TraceContext{}, fmt.Errorf("%w: invalid traceparent flags", ErrInvalidTraceContext)
	}
	flagBytes, err := hex.DecodeString(flagsHex)
	if err != nil || len(flagBytes) != 1 {
		return TraceContext{}, fmt.Errorf("%w: invalid trace flags", ErrInvalidTraceContext)
	}
	return TraceContext{
		TraceID:    tidHex,
		SpanID:     sidHex,
		TraceFlags: flagBytes[0],
	}, nil
}

// FormatW3CTraceparent formats tc into canonical W3C traceparent format.
func FormatW3CTraceparent(tc TraceContext) (string, error) {
	if !tc.IsValid() {
		return "", fmt.Errorf("%w: invalid trace context", ErrInvalidTraceContext)
	}
	return fmt.Sprintf("00-%s-%s-%02x", tc.TraceID, tc.SpanID, tc.TraceFlags), nil
}

// ParseXRayTraceID parses an AWS X-Ray X-Amzn-Trace-Id header:
// "Root=1-<8hex>-<24hex>;Parent=<16hex>;Sampled=0|1".
func ParseXRayTraceID(raw string) (TraceContext, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return TraceContext{}, fmt.Errorf("%w: empty X-Amzn-Trace-Id", ErrInvalidTraceContext)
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
		return TraceContext{}, fmt.Errorf("%w: X-Amzn-Trace-Id missing Root", ErrInvalidTraceContext)
	}
	rootParts := strings.Split(rootVal, "-")
	if len(rootParts) != 3 || rootParts[0] != "1" || len(rootParts[1]) != 8 || len(rootParts[2]) != 24 {
		return TraceContext{}, fmt.Errorf("%w: invalid X-Ray Root %q", ErrInvalidTraceContext, rootVal)
	}
	tidHex := strings.ToLower(rootParts[1] + rootParts[2])
	if !isLowerHex(tidHex) || tidHex == zeroTraceID {
		return TraceContext{}, fmt.Errorf("%w: invalid or zero X-Ray TraceID", ErrInvalidTraceContext)
	}

	var sidHex string
	if parentVal != "" {
		pHex := strings.ToLower(parentVal)
		if len(pHex) != 16 || !isLowerHex(pHex) || pHex == zeroSpanID {
			return TraceContext{}, fmt.Errorf("%w: invalid X-Ray Parent %q", ErrInvalidTraceContext, parentVal)
		}
		sidHex = pHex
	} else {
		sidHex = deriveFallbackSpanID(tidHex)
	}

	var flags byte
	if hasSampled {
		switch sampledVal {
		case "1":
			flags = 0x01
		case "0", "?", "":
			flags = 0x00
		default:
			return TraceContext{}, fmt.Errorf("%w: invalid X-Ray Sampled=%q", ErrInvalidTraceContext, sampledVal)
		}
	}

	return TraceContext{
		TraceID:    tidHex,
		SpanID:     sidHex,
		TraceFlags: flags,
	}, nil
}

// FormatXRayTraceID formats tc into AWS X-Ray X-Amzn-Trace-Id format.
func FormatXRayTraceID(tc TraceContext) (string, error) {
	if !tc.IsValid() {
		return "", fmt.Errorf("%w: invalid trace context", ErrInvalidTraceContext)
	}
	sampled := 0
	if tc.IsSampled() {
		sampled = 1
	}
	return fmt.Sprintf("Root=1-%s-%s;Parent=%s;Sampled=%d", tc.TraceID[0:8], tc.TraceID[8:32], tc.SpanID, sampled), nil
}

// ParseAzureDiagnosticID parses either a modern W3C Azure Diagnostic-Id
// ("00-<32hex>-<16hex>-<2hex>") or a legacy hierarchical Application Insights
// Request-Id ("|<root>.<parent>." or "|<root>.<seg1>.<seg2>_").
func ParseAzureDiagnosticID(raw string) (TraceContext, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return TraceContext{}, fmt.Errorf("%w: empty Azure Diagnostic-Id", ErrInvalidTraceContext)
	}
	if !strings.HasPrefix(s, "|") {
		return ParseW3CTraceparent(s)
	}

	trimmed := strings.TrimPrefix(s, "|")
	trimmed = strings.TrimRight(trimmed, "._")
	if trimmed == "" {
		return TraceContext{}, fmt.Errorf("%w: empty hierarchical Azure Request-Id", ErrInvalidTraceContext)
	}

	segs := strings.Split(trimmed, ".")
	root := segs[0]
	if root == "" {
		return TraceContext{}, fmt.Errorf("%w: empty root in Azure Request-Id", ErrInvalidTraceContext)
	}

	var tidHex string
	if lowerRoot := strings.ToLower(root); len(lowerRoot) == 32 && isLowerHex(lowerRoot) && lowerRoot != zeroTraceID {
		tidHex = lowerRoot
	} else {
		h := sha256.Sum256([]byte(root))
		var b [16]byte
		copy(b[:], h[:16])
		if isAllZero(b[:]) {
			b[15] = 1
		}
		tidHex = hex.EncodeToString(b[:])
	}

	var sidHex string
	if len(segs) >= 2 {
		last := segs[len(segs)-1]
		if lowerLast := strings.ToLower(last); len(lowerLast) == 16 && isLowerHex(lowerLast) && lowerLast != zeroSpanID {
			sidHex = lowerLast
		}
	}
	if sidHex == "" {
		h := sha256.Sum256([]byte(s))
		var b [8]byte
		copy(b[:], h[:8])
		if isAllZero(b[:]) {
			b[7] = 1
		}
		sidHex = hex.EncodeToString(b[:])
	}

	return TraceContext{
		TraceID:    tidHex,
		SpanID:     sidHex,
		TraceFlags: 0x01,
	}, nil
}

// FormatAzureDiagnosticID formats tc into modern W3C Azure Diagnostic-Id format.
func FormatAzureDiagnosticID(tc TraceContext) (string, error) {
	return FormatW3CTraceparent(tc)
}

// FormatAzureLegacyRequestID formats tc into legacy Application Insights
// hierarchical format "|<32hex>.<16hex>.".
func FormatAzureLegacyRequestID(tc TraceContext) (string, error) {
	if !tc.IsValid() {
		return "", fmt.Errorf("%w: invalid trace context", ErrInvalidTraceContext)
	}
	return fmt.Sprintf("|%s.%s.", tc.TraceID, tc.SpanID), nil
}

// ParseCloudTraceContext parses a GCP X-Cloud-Trace-Context header:
// "<32hex>/<uint64-decimal-span>[;o=0|1]".
func ParseCloudTraceContext(raw string) (TraceContext, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return TraceContext{}, fmt.Errorf("%w: empty X-Cloud-Trace-Context", ErrInvalidTraceContext)
	}
	traceAndSpan, opts, hasOpts := strings.Cut(s, ";")
	tidHex, spanDec, ok := strings.Cut(traceAndSpan, "/")
	if !ok {
		return TraceContext{}, fmt.Errorf("%w: X-Cloud-Trace-Context missing '/'", ErrInvalidTraceContext)
	}
	tidHex = strings.ToLower(strings.TrimSpace(tidHex))
	if len(tidHex) != 32 || !isLowerHex(tidHex) || tidHex == zeroTraceID {
		return TraceContext{}, fmt.Errorf("%w: invalid Cloud Trace trace-id", ErrInvalidTraceContext)
	}

	spanU64, err := strconv.ParseUint(strings.TrimSpace(spanDec), 10, 64)
	if err != nil {
		return TraceContext{}, fmt.Errorf("%w: invalid Cloud Trace span-id %q", ErrInvalidTraceContext, spanDec)
	}
	var sidHex string
	if spanU64 == 0 {
		sidHex = deriveFallbackSpanID(tidHex)
	} else {
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], spanU64)
		sidHex = hex.EncodeToString(b[:])
	}

	var flags byte
	if hasOpts {
		for _, tok := range strings.Split(opts, ";") {
			tok = strings.TrimSpace(tok)
			if strings.HasPrefix(tok, "o=") {
				v := strings.TrimPrefix(tok, "o=")
				switch v {
				case "1":
					flags = 0x01
				case "0":
					flags = 0x00
				default:
					return TraceContext{}, fmt.Errorf("%w: invalid Cloud Trace option %q", ErrInvalidTraceContext, tok)
				}
			}
		}
	}

	return TraceContext{
		TraceID:    tidHex,
		SpanID:     sidHex,
		TraceFlags: flags,
	}, nil
}

// FormatCloudTraceContext formats tc into GCP X-Cloud-Trace-Context format:
// "<32hex>/<uint64-decimal-span>;o=0|1".
func FormatCloudTraceContext(tc TraceContext) (string, error) {
	if !tc.IsValid() {
		return "", fmt.Errorf("%w: invalid trace context", ErrInvalidTraceContext)
	}
	sidBytes, err := hex.DecodeString(tc.SpanID)
	if err != nil || len(sidBytes) != 8 {
		return "", fmt.Errorf("%w: invalid span-id", ErrInvalidTraceContext)
	}
	spanU64 := binary.BigEndian.Uint64(sidBytes)
	sampled := 0
	if tc.IsSampled() {
		sampled = 1
	}
	return fmt.Sprintf("%s/%d;o=%d", tc.TraceID, spanU64, sampled), nil
}

// ExtractTraceContext extracts a TraceContext from inbound headers in strict
// precedence order:
// traceparent -> X-Amzn-Trace-Id -> Diagnostic-Id -> Request-Id -> X-Cloud-Trace-Context.
// Header matching is case-insensitive and malformed higher-precedence headers
// fall through cleanly.
func ExtractTraceContext(headers map[string]string) (TraceContext, bool) {
	if len(headers) == 0 {
		return TraceContext{}, false
	}
	if v := getHeaderFold(headers, HeaderW3CTraceparent); v != "" {
		if tc, err := ParseW3CTraceparent(v); err == nil {
			return tc, true
		}
	}
	if v := getHeaderFold(headers, HeaderAWSXRayTraceID); v != "" {
		if tc, err := ParseXRayTraceID(v); err == nil {
			return tc, true
		}
	}
	if v := getHeaderFold(headers, HeaderAzureDiagnosticID); v != "" {
		if tc, err := ParseAzureDiagnosticID(v); err == nil {
			return tc, true
		}
	}
	if v := getHeaderFold(headers, HeaderAzureRequestID); v != "" {
		if tc, err := ParseAzureDiagnosticID(v); err == nil {
			return tc, true
		}
	}
	if v := getHeaderFold(headers, HeaderGCPCloudTraceCtx); v != "" {
		if tc, err := ParseCloudTraceContext(v); err == nil {
			return tc, true
		}
	}
	return TraceContext{}, false
}

// NormalizeTraceID accepts either a raw 32-hex trace ID or any supported
// trace header value (W3C, X-Ray, Azure, GCP Cloud Trace) and returns the
// normalized 32-lowercase-hex trace ID, or "" if empty/unrecognized.
func NormalizeTraceID(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if lower := strings.ToLower(s); len(lower) == 32 && isLowerHex(lower) && lower != zeroTraceID {
		return lower
	}
	if tc, err := ParseW3CTraceparent(s); err == nil {
		return tc.TraceID
	}
	if tc, err := ParseXRayTraceID(s); err == nil {
		return tc.TraceID
	}
	if tc, err := ParseAzureDiagnosticID(s); err == nil {
		return tc.TraceID
	}
	if tc, err := ParseCloudTraceContext(s); err == nil {
		return tc.TraceID
	}
	return ""
}

func getHeaderFold(headers map[string]string, key string) string {
	if v := headers[key]; v != "" {
		return v
	}
	if lower := strings.ToLower(key); lower != key {
		if v := headers[lower]; v != "" {
			return v
		}
	}
	for k, v := range headers {
		if strings.EqualFold(k, key) && v != "" {
			return v
		}
	}
	return ""
}

func deriveFallbackSpanID(tidHex string) string {
	sid := tidHex[16:32]
	if sid == zeroSpanID {
		return "0000000000000001"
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

func isAllZero(b []byte) bool {
	for _, x := range b {
		if x != 0 {
			return false
		}
	}
	return true
}
