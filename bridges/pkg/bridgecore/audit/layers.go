package audit

import (
	"context"
	"maps"
	"net/http"
	"strings"

	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/metadata"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

// Layer 1: GCP IAM Principal Identity Types.
type GCPIdentityType string

const (
	GCPIdentityWorkforceFederation GCPIdentityType = "WORKFORCE_FEDERATION"
	GCPIdentityWorkloadFederation  GCPIdentityType = "WORKLOAD_FEDERATION"
	GCPIdentitySAImpersonation     GCPIdentityType = "SA_IMPERSONATION"
	GCPIdentityWorkloadADC         GCPIdentityType = "WORKLOAD_ADC"
	GCPIdentityNone                GCPIdentityType = "NONE"
)

// DelegationHop mirrors Cloud Audit protoPayload.authenticationInfo.serviceAccountDelegationInfo.
type DelegationHop struct {
	PrincipalSubject    string `json:"principalSubject,omitempty"`
	ServiceAccountEmail string `json:"serviceAccountEmail,omitempty"`
}

// GCPIdentity captures Layer 1 GCP IAM attribution metadata.
type GCPIdentity struct {
	Type           GCPIdentityType `json:"type"`
	Principal      string          `json:"principal,omitempty"`
	DelegationInfo []DelegationHop `json:"delegationInfo,omitempty"`
}

// FormatWorkforcePrincipal builds the canonical GCP Workforce Identity principal:
// "principal://iam.googleapis.com/locations/global/workforcePools/<pool>/subject/<subject>".
func FormatWorkforcePrincipal(workforcePoolID, subject string) string {
	pool := strings.Trim(strings.TrimSpace(workforcePoolID), "/")
	sub := SanitizeHeaderValue(subject, 256)
	if pool == "" || sub == "" {
		return ""
	}
	if strings.HasPrefix(pool, "principal://") {
		if strings.Contains(pool, "/subject/") {
			return pool
		}
		return pool + "/subject/" + sub
	}
	if strings.HasPrefix(pool, "iam.googleapis.com/") {
		return "principal://" + pool + "/subject/" + sub
	}
	if strings.Contains(pool, "workforcePools/") {
		return "principal://iam.googleapis.com/" + pool + "/subject/" + sub
	}
	return "principal://iam.googleapis.com/locations/global/workforcePools/" + pool + "/subject/" + sub
}

// FormatWorkloadPrincipal builds the canonical GCP Workload Identity principal:
// "principal://iam.googleapis.com/<workloadPoolID>/subject/<subject>".
func FormatWorkloadPrincipal(workloadPoolID, subject string) string {
	pool := strings.Trim(strings.TrimSpace(workloadPoolID), "/")
	sub := SanitizeHeaderValue(subject, 256)
	if pool == "" || sub == "" {
		return ""
	}
	if strings.HasPrefix(pool, "principal://") {
		if strings.Contains(pool, "/subject/") {
			return pool
		}
		return pool + "/subject/" + sub
	}
	if strings.HasPrefix(pool, "iam.googleapis.com/") {
		return "principal://" + pool + "/subject/" + sub
	}
	return "principal://iam.googleapis.com/" + pool + "/subject/" + sub
}

// AttachLayer1Token attaches a federated/impersonated OAuth2 bearer token to ctx
// via gcpclient.WithBearerToken (no-op if token is empty).
func AttachLayer1Token(ctx context.Context, bearerToken string) context.Context {
	if strings.TrimSpace(bearerToken) == "" {
		return ctx
	}
	return gcpclient.WithBearerToken(ctx, bearerToken)
}

// Layer 2: Universal X-Goog-Request-Reason constants.
const (
	HeaderRequestReason   = "X-Goog-Request-Reason"
	MetadataRequestReason = "x-goog-request-reason"
)

// FormatRequestReason builds "actor=<actor>;src=<srcOp>;trace=<traceID>"
// bounded to DefaultMaxRequestReasonLen (256 bytes) with strict ASCII
// sanitization and delimiter scrubbing. When truncation is needed, actor is
// trimmed first so trace=<traceID> is preserved.
func FormatRequestReason(actor, srcOp, traceID string) string {
	return FormatRequestReasonWithMax(actor, srcOp, traceID, DefaultMaxRequestReasonLen)
}

// FormatRequestReasonWithMax builds X-Goog-Request-Reason bounded to maxLen
// (default 256, hard-capped at HardMaxRequestReasonLen = 512), preserving
// trace= ahead of src= ahead of actor=.
func FormatRequestReasonWithMax(actor, srcOp, traceID string, maxLen int) string {
	limit := clampRequestReasonMax(maxLen)

	cleanActor := SanitizeKVValue(actor, 0)
	cleanSrc := SanitizeKVValue(srcOp, 0)
	cleanTrace := SanitizeKVValue(traceID, 0)

	var tracePart, srcPart, actorPart string
	if cleanTrace != "" {
		tracePart = "trace=" + cleanTrace
	}
	if cleanSrc != "" {
		srcPart = "src=" + cleanSrc
	}
	if cleanActor != "" {
		actorPart = "actor=" + cleanActor
	}

	full := joinNonEmpty(";", actorPart, srcPart, tracePart)
	if len(full) <= limit {
		return full
	}

	// Preserve trace= first, then src=, trimming actor= to fit remaining budget.
	if len(tracePart) > limit {
		return tracePart[:limit]
	}

	tail := tracePart
	if srcPart != "" {
		candidate := joinNonEmpty(";", srcPart, tracePart)
		if len(candidate) <= limit {
			tail = candidate
		} else {
			sepLen := 0
			if tracePart != "" {
				sepLen = 1
			}
			availSrc := limit - len(tracePart) - sepLen
			if availSrc > len("src=") {
				tail = joinNonEmpty(";", srcPart[:availSrc], tracePart)
			}
		}
	}

	if actorPart == "" {
		return tail
	}

	sepLen := 0
	if tail != "" {
		sepLen = 1
	}
	availActor := limit - len(tail) - sepLen
	if availActor <= len("actor=") {
		// Not enough room for even 1 char of actor alongside src/trace.
		return tail
	}
	return joinNonEmpty(";", actorPart[:availActor], tail)
}

func joinNonEmpty(sep string, parts ...string) string {
	kept := make([]string, 0, len(parts))
	for _, p := range parts {
		if p != "" {
			kept = append(kept, p)
		}
	}
	return strings.Join(kept, sep)
}

// InjectHTTPRequestReason sanitizes and stamps X-Goog-Request-Reason on h (no-op if empty).
func InjectHTTPRequestReason(h http.Header, reason string) {
	if h == nil {
		return
	}
	clean := SanitizeHeaderValue(reason, HardMaxRequestReasonLen)
	if clean == "" {
		return
	}
	h.Set(HeaderRequestReason, clean)
}

// WithContextRequestReason sanitizes and attaches reason via gcpclient.WithRequestReason.
// Callers using gcpclient.BearerTokenCredentials receive x-goog-request-reason
// automatically via GetRequestMetadata without duplicating headers.
func WithContextRequestReason(ctx context.Context, reason string) context.Context {
	clean := SanitizeHeaderValue(reason, HardMaxRequestReasonLen)
	if clean == "" {
		return ctx
	}
	return gcpclient.WithRequestReason(ctx, clean)
}

// AppendGRPCRequestReason sanitizes and sets x-goog-request-reason in gRPC
// outgoing metadata (deduplicating any pre-existing key on a cloned metadata.MD)
// AND attaches gcpclient.WithRequestReason.
//
// Use this helper for raw gRPC clients (e.g. local emulators) that do not use
// gcpclient.BearerTokenCredentials; callers using BearerTokenCredentials should
// prefer WithContextRequestReason / Attribution.InjectContext to avoid sending
// the metadata key twice.
func AppendGRPCRequestReason(ctx context.Context, reason string) context.Context {
	clean := SanitizeHeaderValue(reason, HardMaxRequestReasonLen)
	if clean == "" {
		return ctx
	}
	ctx = gcpclient.WithRequestReason(ctx, clean)
	var md metadata.MD
	if existing, ok := metadata.FromOutgoingContext(ctx); ok {
		md = existing.Copy()
	} else {
		md = metadata.New(nil)
	}
	md.Set(MetadataRequestReason, clean)
	return metadata.NewOutgoingContext(ctx, md)
}

// Layer 3: Service-Native Audit Metadata constants.
const (
	HeaderGCSAuditActor  = "x-goog-custom-audit-actor"
	HeaderGCSAuditOID    = "x-goog-custom-audit-oid"
	HeaderGCSAuditSrcOp  = "x-goog-custom-audit-src-op"
	HeaderGCSAuditTenant = "x-goog-custom-audit-tenant"

	AttrCEActorSubject   = "ce-actorsubject"
	AttrBridgeAuditActor = codec.MetaHeaderAuditActor // "x-bridge-audit-actor"
)

// GCSAuditInfo holds the up to 4 Cloud Storage custom audit header fields.
type GCSAuditInfo struct {
	Actor  string
	OID    string
	SrcOp  string
	Tenant string
}

// GCSCustomAuditHeaders returns only non-empty, ASCII-sanitized, <=256B headers
// (strictly <= 4 keys, matching GCS's 4-header customAudit quota).
func GCSCustomAuditHeaders(info GCSAuditInfo) map[string]string {
	out := make(map[string]string, 4)
	if v := SanitizeHeaderValue(info.Actor, MaxGCSCustomAuditValueLen); v != "" {
		out[HeaderGCSAuditActor] = v
	}
	if v := SanitizeHeaderValue(info.OID, MaxGCSCustomAuditValueLen); v != "" {
		out[HeaderGCSAuditOID] = v
	}
	if v := SanitizeHeaderValue(info.SrcOp, MaxGCSCustomAuditValueLen); v != "" {
		out[HeaderGCSAuditSrcOp] = v
	}
	if v := SanitizeHeaderValue(info.Tenant, MaxGCSCustomAuditValueLen); v != "" {
		out[HeaderGCSAuditTenant] = v
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// InjectGCSCustomAuditHeaders stamps all non-empty GCS custom audit headers on h.
func InjectGCSCustomAuditHeaders(h http.Header, info GCSAuditInfo) {
	if h == nil {
		return
	}
	for k, v := range GCSCustomAuditHeaders(info) {
		h.Set(k, v)
	}
}

// AppendGCSCustomAuditGRPC attaches GCS custom audit headers to gRPC outgoing
// metadata (deduplicating on a cloned metadata.MD).
func AppendGCSCustomAuditGRPC(ctx context.Context, info GCSAuditInfo) context.Context {
	hdrs := GCSCustomAuditHeaders(info)
	if len(hdrs) == 0 {
		return ctx
	}
	var md metadata.MD
	if existing, ok := metadata.FromOutgoingContext(ctx); ok {
		md = existing.Copy()
	} else {
		md = metadata.New(nil)
	}
	for k, v := range hdrs {
		md.Set(k, v)
	}
	return metadata.NewOutgoingContext(ctx, md)
}

// SpannerTagInfo holds fields for Cloud Spanner RequestOptions.RequestTag.
type SpannerTagInfo struct {
	Actor      string
	Operation  string
	TraceID    string
	Table      string
	Collection string
}

// FormatSpannerRequestTag formats "actor=...;op=...;trace=...[;table=...][;coll=...]"
// bounded to MaxSpannerRequestTagLen (256 bytes).
func FormatSpannerRequestTag(info SpannerTagInfo) string {
	return FormatSpannerRequestTagWithMax(info, MaxSpannerRequestTagLen)
}

// FormatSpannerRequestTagWithMax formats a Spanner RequestTag bounded to maxLen.
func FormatSpannerRequestTagWithMax(info SpannerTagInfo, maxLen int) string {
	if maxLen <= 0 {
		maxLen = MaxSpannerRequestTagLen
	}
	parts := make([]string, 0, 5)
	if v := SanitizeKVValue(info.Actor, 0); v != "" {
		parts = append(parts, "actor="+v)
	}
	if v := SanitizeKVValue(info.Operation, 0); v != "" {
		parts = append(parts, "op="+v)
	}
	if v := SanitizeKVValue(info.TraceID, 0); v != "" {
		parts = append(parts, "trace="+v)
	}
	if v := SanitizeKVValue(info.Table, 0); v != "" {
		parts = append(parts, "table="+v)
	}
	if v := SanitizeKVValue(info.Collection, 0); v != "" {
		parts = append(parts, "coll="+v)
	}
	tag := strings.Join(parts, ";")
	if len(tag) > maxLen {
		tag = tag[:maxLen]
	}
	return tag
}

// PubSubAuditAttributes returns CloudEvents/bridge actor attributes for Pub/Sub
// and Eventarc (automatically excluded from SQS MD5OfMessageAttributes).
// Returns nil if sanitized actor is empty.
func PubSubAuditAttributes(actor string) map[string]string {
	clean := SanitizeHeaderValue(actor, MaxPubSubAuditAttrLen)
	if clean == "" {
		return nil
	}
	return map[string]string{
		AttrCEActorSubject:   clean,
		AttrBridgeAuditActor: clean,
	}
}

// InjectPubSubAuditAttributes returns a copy (or newly allocated map) of attrs
// with ce-actorsubject and x-bridge-audit-actor stamped when actor is non-empty.
func InjectPubSubAuditAttributes(attrs map[string]string, actor string) map[string]string {
	auditAttrs := PubSubAuditAttributes(actor)
	if len(auditAttrs) == 0 {
		if attrs == nil {
			return nil
		}
		return maps.Clone(attrs)
	}
	out := make(map[string]string, len(attrs)+len(auditAttrs))
	maps.Copy(out, attrs)
	maps.Copy(out, auditAttrs)
	return out
}

// ExtractPubSubActorSubject extracts ce-actorsubject (falling back to x-bridge-audit-actor).
func ExtractPubSubActorSubject(attrs map[string]string) string {
	if len(attrs) == 0 {
		return ""
	}
	if v := strings.TrimSpace(attrs[AttrCEActorSubject]); v != "" {
		return v
	}
	return strings.TrimSpace(attrs[AttrBridgeAuditActor])
}

// TraceIDFromContext extracts the hex OTel trace ID from ctx via
// trace.SpanContextFromContext(ctx), or returns "" if no valid span exists.
func TraceIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return ""
	}
	return sc.TraceID().String()
}

// AttributionInput gathers fields to construct simultaneous Layers 1–3 attribution.
type AttributionInput struct {
	Actor        string
	OID          string
	Tenant       string
	SourceOp     string
	GCSSrcOp     string
	Table        string
	Collection   string
	TraceID      string
	Layer1       GCPIdentity
	BearerToken  string
	MaxReasonLen int
}

// Attribution bundles simultaneous Layer 1, Layer 2, and Layer 3 metadata.
type Attribution struct {
	Layer1            GCPIdentity       `json:"layer1"`
	RequestReason     string            `json:"requestReason,omitempty"`
	GCSHeaders        map[string]string `json:"gcsHeaders,omitempty"`
	SpannerRequestTag string            `json:"spannerRequestTag,omitempty"`
	PubSubAttributes  map[string]string `json:"pubsubAttributes,omitempty"`
	TraceID           string            `json:"traceId,omitempty"`
	BearerToken       string            `json:"-"`
}

// BuildAttribution constructs a complete Layers 1–3 Attribution bundle from ctx and in.
func BuildAttribution(ctx context.Context, in AttributionInput) Attribution {
	traceID := SanitizeKVValue(in.TraceID, 64)
	if traceID == "" {
		traceID = TraceIDFromContext(ctx)
	}

	gcsSrcOp := in.GCSSrcOp
	if gcsSrcOp == "" {
		gcsSrcOp = in.SourceOp
	}

	return Attribution{
		Layer1:        in.Layer1,
		RequestReason: FormatRequestReasonWithMax(in.Actor, in.SourceOp, traceID, in.MaxReasonLen),
		GCSHeaders: GCSCustomAuditHeaders(GCSAuditInfo{
			Actor:  in.Actor,
			OID:    in.OID,
			SrcOp:  gcsSrcOp,
			Tenant: in.Tenant,
		}),
		SpannerRequestTag: FormatSpannerRequestTag(SpannerTagInfo{
			Actor:      in.Actor,
			Operation:  in.SourceOp,
			TraceID:    traceID,
			Table:      in.Table,
			Collection: in.Collection,
		}),
		PubSubAttributes: PubSubAuditAttributes(in.Actor),
		TraceID:          traceID,
		BearerToken:      in.BearerToken,
	}
}

// InjectContext attaches a to ctx along with Layer 2 gcpclient.WithRequestReason
// and (if present) Layer 1 gcpclient.WithBearerToken.
func (a Attribution) InjectContext(ctx context.Context) context.Context {
	ctx = WithAttribution(ctx, a)
	if a.RequestReason != "" {
		ctx = WithContextRequestReason(ctx, a.RequestReason)
	}
	if a.BearerToken != "" {
		ctx = AttachLayer1Token(ctx, a.BearerToken)
	}
	return ctx
}

// InjectHTTPHeaders stamps Layer 2 X-Goog-Request-Reason and optionally Layer 3
// GCS x-goog-custom-audit-* headers onto h.
func (a Attribution) InjectHTTPHeaders(h http.Header, includeGCS bool) {
	if h == nil {
		return
	}
	if a.RequestReason != "" {
		InjectHTTPRequestReason(h, a.RequestReason)
	}
	if includeGCS {
		for k, v := range a.GCSHeaders {
			h.Set(k, v)
		}
	}
}

type attributionContextKey struct{}

// WithAttribution stores a on ctx.
func WithAttribution(ctx context.Context, a Attribution) context.Context {
	return context.WithValue(ctx, attributionContextKey{}, a)
}

// AttributionFromContext retrieves Attribution from ctx, if present.
func AttributionFromContext(ctx context.Context) (Attribution, bool) {
	if ctx == nil {
		return Attribution{}, false
	}
	a, ok := ctx.Value(attributionContextKey{}).(Attribution)
	return a, ok
}
