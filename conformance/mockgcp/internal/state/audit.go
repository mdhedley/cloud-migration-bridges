package state

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
)

const defaultMaxAuditRecords = 4096

// AuditRecord represents either an HTTP/gRPC attribution capture recorded by
// mockgcp middleware or an ingested Layer 4 bridge.audit.v1 record.
type AuditRecord struct {
	SchemaVersion   string            `json:"schemaVersion,omitempty"`
	Timestamp       string            `json:"timestamp"`
	Severity        string            `json:"severity,omitempty"`
	Decision        string            `json:"decision,omitempty"`
	Category        string            `json:"category,omitempty"`
	AuthMode        string            `json:"authMode,omitempty"`
	ActorVerified   *bool             `json:"actorVerified,omitempty"`
	SourcePrincipal map[string]any    `json:"sourcePrincipal,omitempty"`
	GCPIdentity     map[string]any    `json:"gcpIdentity,omitempty"`
	SourceOperation map[string]any    `json:"sourceOperation,omitempty"`
	GCPTarget       map[string]any    `json:"gcpTarget,omitempty"`
	TraceID         string            `json:"traceId,omitempty"`
	Reason          string            `json:"reason,omitempty"`
	ErrorCode       string            `json:"errorCode,omitempty"`
	Method          string            `json:"method,omitempty"`
	Path            string            `json:"path,omitempty"`
	Service         string            `json:"service,omitempty"`
	StatusCode      int               `json:"statusCode,omitempty"`
	RequestReason   string            `json:"requestReason,omitempty"`
	Actor           string            `json:"actor,omitempty"`
	PrincipalSub    string            `json:"principalSubject,omitempty"`
	CustomAudit     map[string]string `json:"customAuditHeaders,omitempty"`
	Traceparent     string            `json:"traceparent,omitempty"`
	CloudTrace      string            `json:"cloudTraceContext,omitempty"`
	CloudEvents     map[string]string `json:"cloudEvents,omitempty"`
	RawRecord       json.RawMessage   `json:"rawRecord,omitempty"`
}

// AuditStore is a thread-safe bounded ring buffer of AuditRecord entries.
type AuditStore struct {
	mu        sync.RWMutex
	max       int
	records   []AuditRecord
	auditFile string
}

// NewAuditStore constructs an AuditStore keeping up to maxRecords in memory.
func NewAuditStore(maxRecords int, auditFile string) *AuditStore {
	if maxRecords <= 0 {
		maxRecords = defaultMaxAuditRecords
	}
	return &AuditStore{
		max:       maxRecords,
		records:   make([]AuditRecord, 0, 256),
		auditFile: auditFile,
	}
}

// Append stores a record and optionally flushes it to auditFile.
func (s *AuditStore) Append(rec AuditRecord) {
	if rec.Timestamp == "" {
		rec.Timestamp = time.Now().UTC().Format(time.RFC3339Nano)
	}
	s.mu.Lock()
	if len(s.records) >= s.max {
		copy(s.records, s.records[1:])
		s.records[len(s.records)-1] = rec
	} else {
		s.records = append(s.records, rec)
	}
	filePath := s.auditFile
	s.mu.Unlock()

	if filePath != "" {
		if raw, err := json.Marshal(rec); err == nil {
			f, err := os.OpenFile(filePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
			if err == nil {
				_, _ = f.Write(append(raw, '\n'))
				_ = f.Close()
			}
		}
	}
}

// List returns a snapshot copy of all recorded audit entries.
func (s *AuditStore) List() []AuditRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]AuditRecord, len(s.records))
	copy(out, s.records)
	return out
}

// Clear empties all recorded audit entries.
func (s *AuditStore) Clear() {
	s.mu.Lock()
	s.records = s.records[:0]
	s.mu.Unlock()
}

// CaptureHTTPRequest extracts Layer 1/2/3 audit attribution headers from an
// incoming HTTP request and appends an AuditRecord.
func (s *AuditStore) CaptureHTTPRequest(r *http.Request, service string, statusCode int) {
	custom := make(map[string]string)
	ce := make(map[string]string)
	var actor string

	for k, vals := range r.Header {
		if len(vals) == 0 {
			continue
		}
		lk := strings.ToLower(k)
		val := vals[0]
		if strings.HasPrefix(lk, "x-goog-custom-audit-") {
			custom[lk] = val
			if lk == "x-goog-custom-audit-actor" && actor == "" {
				actor = val
			}
		} else if strings.HasPrefix(lk, "ce-") {
			ce[lk] = val
			if lk == "ce-actorsubject" && actor == "" {
				actor = val
			}
		} else if lk == "x-bridge-audit-actor" {
			custom[lk] = val
			if actor == "" {
				actor = val
			}
		}
	}

	reqReason := r.Header.Get("X-Goog-Request-Reason")
	if actor == "" && reqReason != "" {
		for _, part := range strings.Split(reqReason, ";") {
			if strings.HasPrefix(part, "actor=") {
				actor = strings.TrimPrefix(part, "actor=")
				break
			}
		}
	}

	traceparent := r.Header.Get("traceparent")
	cloudTrace := r.Header.Get("X-Cloud-Trace-Context")
	traceID := extractTraceID(traceparent, cloudTrace, reqReason)
	principalSub := extractPrincipalFromAuth(r.Header.Get("Authorization"))
	if actor == "" && principalSub != "" {
		actor = principalSub
	}

	// Only emit when audit/trace attribution is present or for non-debug requests.
	isDebug := strings.HasPrefix(r.URL.Path, "/_debug/") ||
		strings.HasPrefix(r.URL.Path, "/_mockgcp/") ||
		r.URL.Path == "/audit/records"
	hasAttribution := reqReason != "" || actor != "" || principalSub != "" ||
		len(custom) > 0 || len(ce) > 0 || traceparent != "" || cloudTrace != ""
	if isDebug && !hasAttribution {
		return
	}

	rec := AuditRecord{
		Timestamp:     time.Now().UTC().Format(time.RFC3339Nano),
		Method:        r.Method,
		Path:          r.URL.Path,
		Service:       service,
		StatusCode:    statusCode,
		RequestReason: reqReason,
		Actor:         actor,
		PrincipalSub:  principalSub,
		TraceID:       traceID,
		Traceparent:   traceparent,
		CloudTrace:    cloudTrace,
	}
	if len(custom) > 0 {
		rec.CustomAudit = custom
	}
	if len(ce) > 0 {
		rec.CloudEvents = ce
	}
	s.Append(rec)
}

// CaptureGRPCRequest extracts Layer 1/2/3 audit attribution metadata from an
// incoming gRPC context and appends an AuditRecord.
func (s *AuditStore) CaptureGRPCRequest(ctx context.Context, fullMethod, service string, grpcCode codes.Code) {
	custom := make(map[string]string)
	ce := make(map[string]string)
	var actor, reqReason, traceparent, cloudTrace, authHeader string

	if md, ok := metadata.FromIncomingContext(ctx); ok {
		for k, vals := range md {
			if len(vals) == 0 {
				continue
			}
			lk := strings.ToLower(k)
			val := vals[0]
			switch {
			case lk == "x-goog-request-reason":
				reqReason = val
			case lk == "traceparent":
				traceparent = val
			case lk == "x-cloud-trace-context":
				cloudTrace = val
			case lk == "authorization":
				authHeader = val
			case strings.HasPrefix(lk, "x-goog-custom-audit-"):
				custom[lk] = val
				if lk == "x-goog-custom-audit-actor" && actor == "" {
					actor = val
				}
			case strings.HasPrefix(lk, "ce-"):
				ce[lk] = val
				if lk == "ce-actorsubject" && actor == "" {
					actor = val
				}
			case lk == "x-bridge-audit-actor":
				custom[lk] = val
				if actor == "" {
					actor = val
				}
			}
		}
	}

	if actor == "" && reqReason != "" {
		for _, part := range strings.Split(reqReason, ";") {
			if strings.HasPrefix(part, "actor=") {
				actor = strings.TrimPrefix(part, "actor=")
				break
			}
		}
	}

	traceID := extractTraceID(traceparent, cloudTrace, reqReason)
	principalSub := extractPrincipalFromAuth(authHeader)
	if actor == "" && principalSub != "" {
		actor = principalSub
	}

	httpStatus := http.StatusOK
	errCode := ""
	if grpcCode != codes.OK {
		errCode = strings.ToUpper(grpcCode.String())
		httpStatus = DefaultHTTPStatusForCode(grpcCodeToCanonicalName(grpcCode))
	}

	rec := AuditRecord{
		Timestamp:     time.Now().UTC().Format(time.RFC3339Nano),
		Method:        "GRPC",
		Path:          fullMethod,
		Service:       service,
		StatusCode:    httpStatus,
		ErrorCode:     errCode,
		RequestReason: reqReason,
		Actor:         actor,
		PrincipalSub:  principalSub,
		TraceID:       traceID,
		Traceparent:   traceparent,
		CloudTrace:    cloudTrace,
	}
	if len(custom) > 0 {
		rec.CustomAudit = custom
	}
	if len(ce) > 0 {
		rec.CloudEvents = ce
	}
	s.Append(rec)
}

func grpcCodeToCanonicalName(c codes.Code) string {
	switch c {
	case codes.Canceled:
		return "CANCELLED"
	case codes.Unknown:
		return "UNKNOWN"
	case codes.InvalidArgument:
		return "INVALID_ARGUMENT"
	case codes.DeadlineExceeded:
		return "DEADLINE_EXCEEDED"
	case codes.NotFound:
		return "NOT_FOUND"
	case codes.AlreadyExists:
		return "ALREADY_EXISTS"
	case codes.PermissionDenied:
		return "PERMISSION_DENIED"
	case codes.ResourceExhausted:
		return "RESOURCE_EXHAUSTED"
	case codes.FailedPrecondition:
		return "FAILED_PRECONDITION"
	case codes.Aborted:
		return "ABORTED"
	case codes.OutOfRange:
		return "OUT_OF_RANGE"
	case codes.Unimplemented:
		return "UNIMPLEMENTED"
	case codes.Internal:
		return "INTERNAL"
	case codes.Unavailable:
		return "UNAVAILABLE"
	case codes.DataLoss:
		return "DATA_LOSS"
	case codes.Unauthenticated:
		return "UNAUTHENTICATED"
	default:
		return "UNAVAILABLE"
	}
}

// IngestPayload parses either a single JSON object, a JSON array of records,
// or NDJSON lines (such as Layer 4 bridge.audit.v1 records) into the store.
func (s *AuditStore) IngestPayload(body []byte) (int, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return 0, nil
	}

	if trimmed[0] == '[' {
		var items []json.RawMessage
		if err := json.Unmarshal(trimmed, &items); err != nil {
			return 0, err
		}
		for _, item := range items {
			if err := s.ingestOne(item); err != nil {
				return 0, err
			}
		}
		return len(items), nil
	}

	// Try single JSON object first, then fallback to NDJSON lines.
	if trimmed[0] == '{' {
		if err := s.ingestOne(trimmed); err == nil {
			return 1, nil
		}
	}

	count := 0
	scanner := bufio.NewScanner(bytes.NewReader(trimmed))
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		if err := s.ingestOne(line); err != nil {
			return count, err
		}
		count++
	}
	if err := scanner.Err(); err != nil && err != io.EOF {
		return count, err
	}
	return count, nil
}

func (s *AuditStore) ingestOne(raw []byte) error {
	var rec AuditRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return err
	}
	rec.RawRecord = append(json.RawMessage(nil), raw...)
	if rec.Actor == "" && rec.SourcePrincipal != nil {
		if sub, ok := rec.SourcePrincipal["federatedSubject"].(string); ok {
			rec.Actor = sub
		} else if oid, ok := rec.SourcePrincipal["oid"].(string); ok {
			rec.Actor = oid
		}
	}
	if rec.PrincipalSub == "" && rec.GCPIdentity != nil {
		if sub, ok := rec.GCPIdentity["principalSubject"].(string); ok {
			rec.PrincipalSub = sub
		}
	}
	s.Append(rec)
	return nil
}

func extractTraceID(traceparent, cloudTrace, reqReason string) string {
	if parts := strings.Split(traceparent, "-"); len(parts) >= 2 && len(parts[1]) == 32 {
		return parts[1]
	}
	if cloudTrace != "" {
		head := strings.SplitN(cloudTrace, "/", 2)[0]
		if len(head) == 32 {
			return head
		}
	}
	for _, part := range strings.Split(reqReason, ";") {
		if strings.HasPrefix(part, "trace=") {
			return strings.TrimPrefix(part, "trace=")
		}
	}
	return ""
}

func extractPrincipalFromAuth(authHeader string) string {
	if authHeader == "" {
		return ""
	}
	tok := strings.TrimSpace(strings.TrimPrefix(authHeader, "Bearer"))
	tok = strings.TrimSpace(tok)
	if tok == "" {
		return ""
	}
	// If JWT, inspect claims payload without trusting signature (attribution capture only).
	parts := strings.Split(tok, ".")
	if len(parts) == 3 {
		if raw, err := base64.RawURLEncoding.DecodeString(parts[1]); err == nil {
			var claims map[string]any
			if json.Unmarshal(raw, &claims) == nil {
				for _, key := range []string{"email", "sub", "upn", "oid"} {
					if v, ok := claims[key].(string); ok && v != "" {
						return v
					}
				}
			}
		}
	}
	return ""
}
