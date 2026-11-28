package core

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"
)

// Audit length caps matching Stage 1 bridgecore/audit.
const (
	DefaultMaxRequestReasonLen = 256
	HardMaxRequestReasonLen    = 512
	MaxGCSCustomAuditValueLen  = 256
	MaxSpannerRequestTagLen    = 256
	MaxPubSubAuditAttrLen      = 256
)

// Layer 2 & Layer 3 header/attribute constants matching Stage 1 bridgecore/audit.
const (
	HeaderRequestReason   = "X-Goog-Request-Reason"
	MetadataRequestReason = "x-goog-request-reason"

	HeaderGCSAuditActor  = "x-goog-custom-audit-actor"
	HeaderGCSAuditOID    = "x-goog-custom-audit-oid"
	HeaderGCSAuditSrcOp  = "x-goog-custom-audit-src-op"
	HeaderGCSAuditTenant = "x-goog-custom-audit-tenant"

	AttrCEActorSubject   = "ce-actorsubject"
	AttrBridgeAuditActor = MetaHeaderAuditActor

	AuditSchemaVersionV1 = "bridge.audit.v1"
)

// ErrEmptySalt is returned when ComputeKeyHash is called with a non-empty rawKey and empty salt.
var ErrEmptySalt = errors.New("core: keyHash salt must be non-empty")

// AuthMode identifies the bridge identity & audit mode.
type AuthMode string

const (
	AuthModeFederatedPrincipal  AuthMode = "FEDERATED_PRINCIPAL"
	AuthModeVerifiedHMACMapping AuthMode = "VERIFIED_HMAC_MAPPING"
	AuthModeWorkloadPassthrough AuthMode = "WORKLOAD_PASSTHROUGH"
)

// AuditProfile controls Layer 4 bridge.audit.v1 emission volume while preserving
// 100% of DENY and admin activity records.
type AuditProfile string

const (
	AuditProfileMutationsAndDenials AuditProfile = "mutations_and_denials"
	AuditProfileComplianceStrict    AuditProfile = "compliance_strict"
	AuditProfileMinimal             AuditProfile = "minimal"
)

// ParseAuditProfile parses raw case-insensitively. Empty input defaults to
// AuditProfileMutationsAndDenials; invalid values fail closed.
func ParseAuditProfile(raw string) (AuditProfile, error) {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if trimmed == "" {
		return AuditProfileMutationsAndDenials, nil
	}
	switch AuditProfile(trimmed) {
	case AuditProfileMutationsAndDenials, AuditProfileComplianceStrict, AuditProfileMinimal:
		return AuditProfile(trimmed), nil
	default:
		return "", fmt.Errorf("core: invalid audit profile %q", raw)
	}
}

// AuditDecision indicates whether an audited operation was allowed or denied.
type AuditDecision string

const (
	DecisionAllow AuditDecision = "ALLOW"
	DecisionDeny  AuditDecision = "DENY"
)

// OperationCategory classifies audited operations for AUDIT_PROFILE filtering.
type OperationCategory string

const (
	CategoryDataRead   OperationCategory = "DATA_READ"
	CategoryDataWrite  OperationCategory = "DATA_WRITE"
	CategoryAdminRead  OperationCategory = "ADMIN_READ"
	CategoryAdminWrite OperationCategory = "ADMIN_WRITE"
	CategoryAuth       OperationCategory = "AUTH"
	CategoryDeny       OperationCategory = "DENY"
)

// GCPIdentityType classifies Layer 1 GCP IAM principal attribution.
type GCPIdentityType string

const (
	GCPIdentityWorkforceFederation GCPIdentityType = "WORKFORCE_FEDERATION"
	GCPIdentityWorkloadFederation  GCPIdentityType = "WORKLOAD_FEDERATION"
	GCPIdentitySAImpersonation     GCPIdentityType = "SA_IMPERSONATION"
	GCPIdentityWorkloadADC         GCPIdentityType = "WORKLOAD_ADC"
	GCPIdentityNone                GCPIdentityType = "NONE"
)

// AuditActor captures per-request caller identity and audit metadata.
// OIDCToken is strictly secret: it is excluded from JSON and redacted in String/GoString.
type AuditActor struct {
	Actor         string   `json:"actor,omitempty"`
	OID           string   `json:"oid,omitempty"`
	Reason        string   `json:"reason,omitempty"`
	OIDCToken     string   `json:"-"`
	Tenant        string   `json:"tenant,omitempty"`
	SrcOp         string   `json:"srcOp,omitempty"`
	TraceID       string   `json:"traceId,omitempty"`
	AuthMode      AuthMode `json:"authMode,omitempty"`
	ActorVerified bool     `json:"actorVerified"`
	Cloud         string   `json:"cloud,omitempty"`
	ARN           string   `json:"arn,omitempty"`
	AccessKeyID   string   `json:"accessKeyId,omitempty"`
}

func redactToken(tok string) string {
	if tok == "" {
		return ""
	}
	return "[REDACTED]"
}

// String formats AuditActor while redacting OIDCToken.
func (a AuditActor) String() string {
	mode := a.AuthMode
	if mode == "" {
		mode = AuthModeFederatedPrincipal
	}
	return fmt.Sprintf(
		"AuditActor{Actor:%q OID:%q Reason:%q OIDCToken:%q Tenant:%q SrcOp:%q TraceID:%q AuthMode:%q ActorVerified:%t Cloud:%q ARN:%q AccessKeyID:%q}",
		a.Actor, a.OID, a.Reason, redactToken(a.OIDCToken), a.Tenant, a.SrcOp, a.TraceID, mode, a.ActorVerified, a.Cloud, a.ARN, a.AccessKeyID,
	)
}

// GoString implements fmt.GoStringer while redacting OIDCToken.
func (a AuditActor) GoString() string {
	return a.String()
}

// SanitizeHeaderValue keeps only printable ASCII bytes [0x20..0x7E], strips
// control characters and non-ASCII bytes, trims leading/trailing spaces, and
// bounds output to maxLen bytes when maxLen > 0 (re-trimming trailing spaces).
func SanitizeHeaderValue(s string, maxLen int) string {
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 0x20 && c <= 0x7E {
			b.WriteByte(c)
		}
	}
	out := strings.Trim(b.String(), " ")
	if maxLen > 0 && len(out) > maxLen {
		out = out[:maxLen]
		out = strings.TrimRight(out, " ")
	}
	return out
}

// SanitizeKVValue sanitizes a value embedded inside a structured "k=v;k2=v2"
// string. Drops bytes < 0x20 or >= 0x7F, replaces ';', '=', and ' ' with '_'
// (without trimming spaces), and truncates to maxLen when maxLen > 0.
func SanitizeKVValue(s string, maxLen int) string {
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x20 || c >= 0x7F {
			continue
		}
		switch c {
		case ';', '=', ' ':
			b.WriteByte('_')
		default:
			b.WriteByte(c)
		}
	}
	out := b.String()
	if maxLen > 0 && len(out) > maxLen {
		out = out[:maxLen]
	}
	return out
}

func clampRequestReasonMax(maxLen int) int {
	if maxLen <= 0 {
		return DefaultMaxRequestReasonLen
	}
	if maxLen > HardMaxRequestReasonLen {
		return HardMaxRequestReasonLen
	}
	return maxLen
}

// FormatWorkforcePrincipal builds the canonical GCP Workforce Identity principal.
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

// FormatWorkloadPrincipal builds the canonical GCP Workload Identity principal.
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

// FormatRequestReason builds "actor=<actor>;src=<srcOp>;trace=<traceID>" bounded
// to DefaultMaxRequestReasonLen (256 bytes).
func FormatRequestReason(actor, srcOp, traceID string) string {
	return FormatRequestReasonWithMax(actor, srcOp, traceID, DefaultMaxRequestReasonLen)
}

// FormatRequestReasonWithMax builds X-Goog-Request-Reason bounded to maxLen
// (clamped to [1..512], default 256), preserving trace= ahead of src= ahead of actor=.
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

// GCSAuditInfo holds the up to 4 Cloud Storage custom audit header fields.
type GCSAuditInfo struct {
	Actor  string
	OID    string
	SrcOp  string
	Tenant string
}

// GCSCustomAuditHeaders returns non-empty, ASCII-sanitized, <=256B headers
// strictly bounded to the 4-header GCS custom audit quota.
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
	return out
}

// SpannerTagInfo holds fields for Cloud Spanner RequestOptions.RequestTag.
type SpannerTagInfo struct {
	Actor      string
	Operation  string
	TraceID    string
	Table      string
	Collection string
}

// FormatSpannerRequestTag formats "actor=...;op=...;trace=...;table=...;coll=..."
// bounded to MaxSpannerRequestTagLen (256 bytes).
func FormatSpannerRequestTag(info SpannerTagInfo) string {
	return FormatSpannerRequestTagWithMax(info, MaxSpannerRequestTagLen)
}

// FormatSpannerRequestTagWithMax formats a Spanner RequestTag right-truncated at maxLen.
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
// and Eventarc, or an empty map if the sanitized actor is empty.
func PubSubAuditAttributes(actor string) map[string]string {
	clean := SanitizeHeaderValue(actor, MaxPubSubAuditAttrLen)
	if clean == "" {
		return map[string]string{}
	}
	return map[string]string{
		AttrCEActorSubject:   clean,
		AttrBridgeAuditActor: clean,
	}
}

// InjectPubSubAuditAttributes returns a non-mutating copy of attrs with
// ce-actorsubject and x-bridge-audit-actor stamped when sanitized actor is non-empty.
func InjectPubSubAuditAttributes(attrs map[string]string, actor string) map[string]string {
	auditAttrs := PubSubAuditAttributes(actor)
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

// ComputeKeyHash computes salted HMAC-SHA256 matching Stage 1 bridgecore/audit:
// "sha256:" + lowerHex(HMAC_SHA256(salt, utf8(rawKey))).
// Empty rawKey returns ("", nil). Empty salt with non-empty rawKey fails closed with ErrEmptySalt.
func ComputeKeyHash(rawKey string, salt []byte) (string, error) {
	if rawKey == "" {
		return "", nil
	}
	if len(salt) == 0 {
		return "", ErrEmptySalt
	}
	mac := hmac.New(sha256.New, salt)
	_, _ = mac.Write([]byte(rawKey))
	return "sha256:" + hex.EncodeToString(mac.Sum(nil)), nil
}

// ShouldEmitAuditRecord decides whether an audit record should be emitted under profile.
// DENY records ALWAYS return true under every profile.
func ShouldEmitAuditRecord(
	profile AuditProfile,
	decision AuditDecision,
	category OperationCategory,
	forceEmit bool,
	dataReadSampleRate float64,
	randFloat64 func() float64,
) bool {
	if decision == DecisionDeny {
		return true
	}
	if forceEmit {
		return true
	}
	switch profile {
	case AuditProfileComplianceStrict:
		return true
	case AuditProfileMinimal:
		return category == CategoryAdminRead || category == CategoryAdminWrite
	default: // AuditProfileMutationsAndDenials
		switch category {
		case CategoryAdminRead, CategoryAdminWrite, CategoryDataWrite, CategoryAuth, CategoryDeny:
			return true
		case CategoryDataRead:
			if dataReadSampleRate <= 0 {
				return false
			}
			if dataReadSampleRate >= 1 {
				return true
			}
			if randFloat64 == nil {
				return false
			}
			return randFloat64() < dataReadSampleRate
		default:
			return true
		}
	}
}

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

// SourcePrincipal describes the caller identity in Layer 4 bridge.audit.v1 logs.
type SourcePrincipal struct {
	Cloud            string `json:"cloud,omitempty"`
	ARN              string `json:"arn,omitempty"`
	AccessKeyID      string `json:"accessKeyId,omitempty"`
	ObjectID         string `json:"oid,omitempty"`
	FederatedSubject string `json:"federatedSubject,omitempty"`
	TenantID         string `json:"tenantId,omitempty"`
}

// SourceOperation describes the translated source-cloud API call.
type SourceOperation struct {
	Service  string `json:"service"`
	Action   string `json:"action"`
	Resource string `json:"resource,omitempty"`
	KeyHash  string `json:"keyHash,omitempty"`
	RawKey   string `json:"rawKey,omitempty"`
}

// GCPTarget identifies the backing GCP service and resource.
type GCPTarget struct {
	Service  string `json:"service,omitempty"`
	Resource string `json:"resource,omitempty"`
}

// AuditRecord is the canonical Layer 4 Cloud Logging JSON schema ("bridge.audit.v1").
type AuditRecord struct {
	SchemaVersion   string            `json:"schemaVersion"`
	Timestamp       string            `json:"timestamp"`
	Severity        string            `json:"severity"`
	Decision        AuditDecision     `json:"decision"`
	Category        OperationCategory `json:"category,omitempty"`
	AuthMode        AuthMode          `json:"authMode"`
	ActorVerified   bool              `json:"actorVerified"`
	SourcePrincipal SourcePrincipal   `json:"sourcePrincipal"`
	GCPIdentity     GCPIdentity       `json:"gcpIdentity"`
	SourceOperation SourceOperation   `json:"sourceOperation"`
	GCPTarget       *GCPTarget        `json:"gcpTarget,omitempty"`
	TraceID         string            `json:"traceId,omitempty"`
	Reason          string            `json:"reason,omitempty"`
	ErrorCode       string            `json:"errorCode,omitempty"`
	CacheHit        bool              `json:"cacheHit,omitempty"`
	ForceEmit       bool              `json:"-"`
}

// AuditRecordOptions controls Layer 4 record finalization.
type AuditRecordOptions struct {
	Salt       []byte
	LogRawKeys bool
	Timestamp  string
}

// BuildAuditRecord normalizes a Layer 4 bridge.audit.v1 record, deriving salted
// keyHash from SourceOperation.RawKey (when KeyHash is empty), stripping RawKey
// unless LogRawKeys is true, forcing Severity="WARNING" on DENY, and omitting
// empty GCPTarget.
func BuildAuditRecord(rec AuditRecord, opts AuditRecordOptions) (AuditRecord, error) {
	rec.SchemaVersion = AuditSchemaVersionV1
	if rec.Decision == "" {
		rec.Decision = DecisionAllow
	}
	if rec.Timestamp == "" {
		if opts.Timestamp != "" {
			rec.Timestamp = opts.Timestamp
		} else {
			rec.Timestamp = time.Now().UTC().Format(time.RFC3339Nano)
		}
	}
	if rec.Decision == DecisionDeny {
		rec.Severity = "WARNING"
		if rec.Category == "" {
			rec.Category = CategoryDeny
		}
	} else if rec.Severity == "" {
		rec.Severity = "NOTICE"
	}
	if rec.AuthMode == "" {
		rec.AuthMode = AuthModeFederatedPrincipal
	}
	if rec.GCPIdentity.Type == "" {
		rec.GCPIdentity.Type = GCPIdentityNone
	}
	if rec.GCPTarget != nil && rec.GCPTarget.Service == "" && rec.GCPTarget.Resource == "" {
		rec.GCPTarget = nil
	}

	if rec.SourceOperation.RawKey != "" {
		if rec.SourceOperation.KeyHash == "" {
			h, err := ComputeKeyHash(rec.SourceOperation.RawKey, opts.Salt)
			if err != nil {
				return AuditRecord{}, err
			}
			rec.SourceOperation.KeyHash = h
		}
		if !opts.LogRawKeys {
			rec.SourceOperation.RawKey = ""
		}
	}
	return rec, nil
}

// MarshalJSONString serializes rec as compact UTF-8 JSON.
func (r AuditRecord) MarshalJSONString() (string, error) {
	b, err := json.Marshal(r)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// AuditHeaderOptions configures BuildAuditHeaders.
type AuditHeaderOptions struct {
	Actor        *AuditActor
	SrcOp        string
	GCSSrcOp     string
	TraceID      string
	Table        string
	Collection   string
	MaxReasonLen int
}

// AuditHeaders bundles synthesized Layers 2–3 GCP audit metadata.
// It NEVER carries OIDCToken or bearer secrets.
type AuditHeaders struct {
	RequestReason     string
	GCSHeaders        map[string]string
	SpannerRequestTag string
	PubSubAttributes  map[string]string
	TraceID           string
}

// ToHTTPHeaders returns HTTP headers to attach to outbound GCP calls.
func (h AuditHeaders) ToHTTPHeaders(includeGCS bool) map[string]string {
	out := make(map[string]string, 5)
	if h.RequestReason != "" {
		out[HeaderRequestReason] = h.RequestReason
	}
	if includeGCS {
		maps.Copy(out, h.GCSHeaders)
	}
	return out
}

// ToGRPCMetadata returns lowercase gRPC metadata entries for outbound GCP calls.
func (h AuditHeaders) ToGRPCMetadata(includeGCS bool) map[string]string {
	out := make(map[string]string, 5)
	if h.RequestReason != "" {
		out[MetadataRequestReason] = h.RequestReason
	}
	if includeGCS {
		maps.Copy(out, h.GCSHeaders)
	}
	return out
}

// BuildAuditHeaders synthesizes Layers 2–3 GCP audit metadata from opts.
func BuildAuditHeaders(opts AuditHeaderOptions) AuditHeaders {
	var actor AuditActor
	if opts.Actor != nil {
		actor = *opts.Actor
	}
	srcOp := opts.SrcOp
	if srcOp == "" {
		srcOp = actor.SrcOp
	}
	gcsSrcOp := opts.GCSSrcOp
	if gcsSrcOp == "" {
		gcsSrcOp = srcOp
	}
	rawTrace := opts.TraceID
	if rawTrace == "" {
		rawTrace = actor.TraceID
	}
	traceID := NormalizeTraceID(rawTrace)
	if traceID == "" {
		traceID = SanitizeKVValue(rawTrace, 64)
	}

	return AuditHeaders{
		RequestReason: FormatRequestReasonWithMax(actor.Actor, srcOp, traceID, opts.MaxReasonLen),
		GCSHeaders: GCSCustomAuditHeaders(GCSAuditInfo{
			Actor:  actor.Actor,
			OID:    actor.OID,
			SrcOp:  gcsSrcOp,
			Tenant: actor.Tenant,
		}),
		SpannerRequestTag: FormatSpannerRequestTag(SpannerTagInfo{
			Actor:      actor.Actor,
			Operation:  srcOp,
			TraceID:    traceID,
			Table:      opts.Table,
			Collection: opts.Collection,
		}),
		PubSubAttributes: PubSubAuditAttributes(actor.Actor),
		TraceID:          traceID,
	}
}
