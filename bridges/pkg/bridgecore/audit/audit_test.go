package audit_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/metadata"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func TestSanitizationAndInjectionDefense(t *testing.T) {
	maliciousActor := "alice@corp.com;src=fake=op\r\nX-Injected: evil\x00\t🚀"
	reason := audit.FormatRequestReason(maliciousActor, "dynamodb.PutItem", "4bf92f3577b34da6a3ce929d0e0e4736")

	if strings.ContainsAny(reason, "\r\n\x00\t") {
		t.Fatalf("reason contains control chars: %q", reason)
	}
	for i := 0; i < len(reason); i++ {
		if reason[i] < 0x20 || reason[i] >= 0x7F {
			t.Fatalf("reason contains non-ASCII byte 0x%02x at %d: %q", reason[i], i, reason)
		}
	}
	// Must have strictly 3 semicolon-separated key=value pairs (no injected ;src=fake=op).
	parts := strings.Split(reason, ";")
	if len(parts) != 3 {
		t.Fatalf("parts = %v (len %d), want 3 (delimiter injection not scrubbed)", parts, len(parts))
	}
	if parts[1] != "src=dynamodb.PutItem" || parts[2] != "trace=4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("unexpected src/trace segments: %v", parts)
	}

	// Length bounding: 1000-char actor must be trimmed first so trace= is preserved!
	longActor := strings.Repeat("a", 1000)
	traceID := "0123456789abcdef0123456789abcdef"
	bounded := audit.FormatRequestReason(longActor, "s3.GetObject", traceID)
	if len(bounded) > audit.DefaultMaxRequestReasonLen {
		t.Fatalf("bounded len = %d > %d", len(bounded), audit.DefaultMaxRequestReasonLen)
	}
	if !strings.HasSuffix(bounded, ";trace="+traceID) {
		t.Fatalf("trace= was not preserved after actor truncation: %q", bounded)
	}

	// Hard cap at 512 bytes even when caller asks for 2048.
	hardBounded := audit.FormatRequestReasonWithMax(longActor, "s3.GetObject", traceID, 2048)
	if len(hardBounded) > audit.HardMaxRequestReasonLen {
		t.Fatalf("hardBounded len = %d > %d", len(hardBounded), audit.HardMaxRequestReasonLen)
	}
	if !strings.HasSuffix(hardBounded, ";trace="+traceID) {
		t.Fatalf("trace= was not preserved at hard cap: %q", hardBounded)
	}

	// Empty actor omits actor= cleanly (WORKLOAD_PASSTHROUGH).
	noActor := audit.FormatRequestReason("", "sqs.SendMessage", traceID)
	if noActor != "src=sqs.SendMessage;trace="+traceID {
		t.Fatalf("noActor = %q, want src=sqs.SendMessage;trace=%s", noActor, traceID)
	}
}

func TestSimultaneousFourLayerAttributionAndSQSMD5Exclusion(t *testing.T) {
	// Attach a real OTel SpanContext to ctx so TraceIDFromContext extracts it automatically.
	tid, err := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	if err != nil {
		t.Fatalf("TraceIDFromHex: %v", err)
	}
	sid, err := trace.SpanIDFromHex("00f067aa0ba902b7")
	if err != nil {
		t.Fatalf("SpanIDFromHex: %v", err)
	}
	ctx := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    tid,
		SpanID:     sid,
		TraceFlags: trace.FlagsSampled,
	}))

	l1Principal := audit.FormatWorkforcePrincipal("corp-pool", "alice@corp.com")
	if l1Principal != "principal://iam.googleapis.com/locations/global/workforcePools/corp-pool/subject/alice@corp.com" {
		t.Fatalf("FormatWorkforcePrincipal = %q", l1Principal)
	}
	wlPrincipal := audit.FormatWorkloadPrincipal("projects/123/locations/global/workloadIdentityPools/aws-pool", "arn:aws:sts::123456789012:assumed-role/Orders/alice")
	if !strings.HasPrefix(wlPrincipal, "principal://iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/aws-pool/subject/") {
		t.Fatalf("FormatWorkloadPrincipal = %q", wlPrincipal)
	}

	attr := audit.BuildAttribution(ctx, audit.AttributionInput{
		Actor:       "alice@corp.com",
		OID:         "8f3b21c4-0000-4000-8000-000000000001",
		Tenant:      "tenant-contoso",
		SourceOp:    "azure-blob.GetBlob",
		GCSSrcOp:    "AzureBlob.GetBlob",
		Table:       "orders",
		BearerToken: "ya29.federated-alice-token",
		Layer1: audit.GCPIdentity{
			Type:      audit.GCPIdentityWorkforceFederation,
			Principal: l1Principal,
			DelegationInfo: []audit.DelegationHop{
				{PrincipalSubject: l1Principal, ServiceAccountEmail: "orders-sa@proj.iam.gserviceaccount.com"},
			},
		},
	})

	// Context propagation: L1 bearer token + L2 request reason + Attribution.
	ctx = attr.InjectContext(ctx)
	if tok, ok := gcpclient.BearerTokenFromContext(ctx); !ok || tok != "ya29.federated-alice-token" {
		t.Fatalf("BearerTokenFromContext = (%q, %v)", tok, ok)
	}
	if reason, ok := gcpclient.RequestReasonFromContext(ctx); !ok || !strings.Contains(reason, "actor=alice@corp.com") || !strings.Contains(reason, "trace=4bf92f3577b34da6a3ce929d0e0e4736") {
		t.Fatalf("RequestReasonFromContext = (%q, %v)", reason, ok)
	}
	if got, ok := audit.AttributionFromContext(ctx); !ok || got.TraceID != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("AttributionFromContext failed: ok=%v trace=%q", ok, got.TraceID)
	}

	// gRPC deduplication on AppendGRPCRequestReason.
	grpcCtx := audit.AppendGRPCRequestReason(ctx, "actor=old;src=a;trace=1")
	grpcCtx = audit.AppendGRPCRequestReason(grpcCtx, attr.RequestReason)
	grpcCtx = audit.AppendGCSCustomAuditGRPC(grpcCtx, audit.GCSAuditInfo{
		Actor:  "alice@corp.com",
		OID:    "8f3b21c4-0000-4000-8000-000000000001",
		SrcOp:  "AzureBlob.GetBlob",
		Tenant: "tenant-contoso",
	})
	md, ok := metadata.FromOutgoingContext(grpcCtx)
	if !ok {
		t.Fatalf("missing outgoing gRPC metadata")
	}
	if vals := md.Get(audit.MetadataRequestReason); len(vals) != 1 || vals[0] != attr.RequestReason {
		t.Fatalf("gRPC x-goog-request-reason values = %v, want single [%q]", vals, attr.RequestReason)
	}
	if vals := md.Get(audit.HeaderGCSAuditActor); len(vals) != 1 || vals[0] != "alice@corp.com" {
		t.Fatalf("gRPC GCS actor header = %v", vals)
	}

	// HTTP headers: L2 + L3 GCS (strictly <= 4 keys).
	hdr := make(http.Header)
	attr.InjectHTTPHeaders(hdr, true)
	if hdr.Get(audit.HeaderRequestReason) != attr.RequestReason {
		t.Errorf("HTTP X-Goog-Request-Reason = %q", hdr.Get(audit.HeaderRequestReason))
	}
	if len(attr.GCSHeaders) != 4 {
		t.Fatalf("GCS headers count = %d, want 4", len(attr.GCSHeaders))
	}
	if hdr.Get(audit.HeaderGCSAuditActor) != "alice@corp.com" || hdr.Get(audit.HeaderGCSAuditOID) == "" {
		t.Errorf("missing GCS custom audit headers: %v", hdr)
	}

	// L3 Spanner RequestTag.
	if !strings.Contains(attr.SpannerRequestTag, "actor=alice@corp.com") || !strings.Contains(attr.SpannerRequestTag, "table=orders") {
		t.Errorf("SpannerRequestTag = %q", attr.SpannerRequestTag)
	}

	// L3 Pub/Sub attributes MUST be excluded by protocol.SQSMessageAttributesMD5!
	userAttrs := map[string]protocol.SQSMessageAttribute{
		"env": {DataType: "String", StringValue: "prod"},
	}
	baseMD5 := protocol.SQSMessageAttributesMD5(userAttrs)

	withAudit := make(map[string]protocol.SQSMessageAttribute, len(userAttrs)+len(attr.PubSubAttributes))
	for k, v := range userAttrs {
		withAudit[k] = v
	}
	for k, v := range attr.PubSubAttributes {
		withAudit[k] = protocol.SQSMessageAttribute{DataType: "String", StringValue: v}
	}
	if gotMD5 := protocol.SQSMessageAttributesMD5(withAudit); gotMD5 != baseMD5 {
		t.Fatalf("Pub/Sub audit attrs polluted SQS MD5: got %s, want %s", gotMD5, baseMD5)
	}

	injected := audit.InjectPubSubAuditAttributes(map[string]string{"foo": "bar"}, "alice@corp.com")
	if audit.ExtractPubSubActorSubject(injected) != "alice@corp.com" {
		t.Errorf("ExtractPubSubActorSubject = %q", audit.ExtractPubSubActorSubject(injected))
	}
}

func TestAuditProfileMatrixAndUnconditionalDenyGuarantee(t *testing.T) {
	profiles := []audit.Profile{
		audit.ProfileComplianceStrict,
		audit.ProfileMutationsAndDenials,
		audit.ProfileMinimal,
	}
	categories := []audit.OperationCategory{
		audit.CategoryDataRead,
		audit.CategoryDataWrite,
		audit.CategoryAdminRead,
		audit.CategoryAdminWrite,
		audit.CategoryAuth,
		audit.CategoryDeny,
	}

	for _, prof := range profiles {
		sink := audit.NewMemorySink()
		emitter, err := audit.NewEmitter(audit.Config{
			Profile:            prof,
			DataReadSampleRate: 0.0,
			Sink:               sink,
		})
		if err != nil {
			t.Fatalf("NewEmitter(%s): %v", prof, err)
		}

		// DENY MUST ALWAYS BE EMITTED across every profile and category!
		for _, cat := range categories {
			if !emitter.ShouldEmit(audit.DecisionDeny, cat, false) {
				t.Fatalf("profile=%s category=%s: DENY was suppressed!", prof, cat)
			}
			if err := emitter.EmitDeny(context.Background(), audit.Record{
				Category: cat,
				AuthMode: "FEDERATED_PRINCIPAL",
				SourceOperation: audit.SourceOperation{
					Service: "dynamodb",
					Action:  "PutItem",
				},
				ErrorCode: "SignatureDoesNotMatch",
			}); err != nil {
				t.Fatalf("EmitDeny: %v", err)
			}
		}
		if sink.Len() != len(categories) {
			t.Fatalf("profile=%s: emitted %d DENY records, want %d", prof, sink.Len(), len(categories))
		}
		for _, r := range sink.Records() {
			if r.SchemaVersion != audit.SchemaVersionV1 || r.Decision != audit.DecisionDeny || r.Severity != "WARNING" {
				t.Errorf("unexpected DENY record: %+v", r)
			}
		}

		// Verify ALLOW filtering matrix.
		expectAllow := map[audit.OperationCategory]bool{
			audit.CategoryAdminRead:  true,
			audit.CategoryAdminWrite: true,
			audit.CategoryDataWrite:  prof != audit.ProfileMinimal,
			audit.CategoryAuth:       prof != audit.ProfileMinimal,
			audit.CategoryDataRead:   prof == audit.ProfileComplianceStrict,
		}
		for cat, want := range expectAllow {
			if got := emitter.ShouldEmit(audit.DecisionAllow, cat, false); got != want {
				t.Errorf("profile=%s ALLOW %s = %v, want %v", prof, cat, got, want)
			}
		}
	}

	// Verify DataReadSampleRate under mutations_and_denials.
	var sampleVal float64
	sink := audit.NewMemorySink()
	emitter, err := audit.NewEmitter(audit.Config{
		Profile:            audit.ProfileMutationsAndDenials,
		DataReadSampleRate: 0.25,
		Sink:               sink,
		RandFloat64:        func() float64 { return sampleVal },
	})
	if err != nil {
		t.Fatalf("NewEmitter sampled: %v", err)
	}
	sampleVal = 0.10
	if !emitter.ShouldEmit(audit.DecisionAllow, audit.CategoryDataRead, false) {
		t.Errorf("expected sample u=0.10 < 0.25 to emit")
	}
	sampleVal = 0.50
	if emitter.ShouldEmit(audit.DecisionAllow, audit.CategoryDataRead, false) {
		t.Errorf("expected sample u=0.50 >= 0.25 to suppress")
	}

	// Verify EmitCPGuardDeny works even under minimal profile.
	minSink := audit.NewMemorySink()
	minEmitter, _ := audit.NewEmitter(audit.Config{Profile: audit.ProfileMinimal, Sink: minSink})
	cpRes := cpguard.Result{
		Decision:  cpguard.DecisionDeny,
		Operation: "CreateTable",
		Class:     cpguard.ClassControlWrite,
		Resource:  "orders",
		Reason:    "control-plane writes managed by Terraform",
	}
	if err := minEmitter.EmitCPGuardDeny(
		context.Background(),
		cpRes,
		"FEDERATED_PRINCIPAL",
		audit.SourcePrincipal{Cloud: "aws", FederatedSubject: "alice@corp.com"},
		audit.GCPIdentity{Type: audit.GCPIdentityWorkforceFederation},
		"dynamodb",
	); err != nil {
		t.Fatalf("EmitCPGuardDeny: %v", err)
	}
	if minSink.Len() != 1 || minSink.Records()[0].Decision != audit.DecisionDeny || minSink.Records()[0].ErrorCode != "AccessDenied" {
		t.Fatalf("unexpected CPGuard DENY record: %+v", minSink.Records())
	}
}

func TestSaltedKeyHashAndLogRawKeysToggle(t *testing.T) {
	sinkA := audit.NewMemorySink()
	emitterA, err := audit.NewEmitter(audit.Config{
		Profile:     audit.ProfileComplianceStrict,
		LogRawKeys:  false,
		KeyHashSalt: []byte("salt-alpha-0123456789abcdef01234"),
		Sink:        sinkA,
	})
	if err != nil {
		t.Fatalf("NewEmitter A: %v", err)
	}

	sinkB := audit.NewMemorySink()
	emitterB, err := audit.NewEmitter(audit.Config{
		Profile:     audit.ProfileComplianceStrict,
		LogRawKeys:  true,
		KeyHashSalt: []byte("salt-beta--0123456789abcdef01234"),
		Sink:        sinkB,
	})
	if err != nil {
		t.Fatalf("NewEmitter B: %v", err)
	}

	rec := audit.Record{
		Category: audit.CategoryDataWrite,
		AuthMode: "FEDERATED_PRINCIPAL",
		SourceOperation: audit.SourceOperation{
			Service:  "dynamodb",
			Action:   "PutItem",
			Resource: "users",
			RawKey:   "ssn:123-45-6789",
		},
	}

	if _, err := emitterA.EmitAllow(context.Background(), rec); err != nil {
		t.Fatalf("EmitAllow A: %v", err)
	}
	if _, err := emitterB.EmitAllow(context.Background(), rec); err != nil {
		t.Fatalf("EmitAllow B: %v", err)
	}

	gotA := sinkA.Records()[0]
	gotB := sinkB.Records()[0]

	if gotA.SourceOperation.RawKey != "" {
		t.Fatalf("LogRawKeys=false leaked rawKey: %q", gotA.SourceOperation.RawKey)
	}
	if !strings.HasPrefix(gotA.SourceOperation.KeyHash, "sha256:") || len(gotA.SourceOperation.KeyHash) != 7+64 {
		t.Fatalf("unexpected keyHash format: %q", gotA.SourceOperation.KeyHash)
	}
	if gotB.SourceOperation.RawKey != "ssn:123-45-6789" {
		t.Fatalf("LogRawKeys=true omitted rawKey: %q", gotB.SourceOperation.RawKey)
	}
	if gotA.SourceOperation.KeyHash == gotB.SourceOperation.KeyHash {
		t.Fatalf("distinct salts produced identical keyHash: %q", gotA.SourceOperation.KeyHash)
	}
	if emitterA.HashKey("ssn:123-45-6789") != gotA.SourceOperation.KeyHash {
		t.Fatalf("HashKey not deterministic within same emitter")
	}
}

func TestConfigFromLookupAndFailClosed(t *testing.T) {
	cfg, err := audit.ConfigFromLookup(func(string) (string, bool) { return "", false })
	if err != nil || cfg.Profile != audit.ProfileMutationsAndDenials || cfg.LogRawKeys {
		t.Fatalf("default ConfigFromLookup = (%+v, %v)", cfg, err)
	}

	cfg, err = audit.ConfigFromLookup(func(k string) (string, bool) {
		switch k {
		case audit.EnvAuditProfile:
			return "COMPLIANCE_STRICT", true
		case audit.EnvAuditLogRawKeys:
			return "true", true
		case audit.EnvAuditReadSampleRate:
			return "0.5", true
		default:
			return "", false
		}
	})
	if err != nil || cfg.Profile != audit.ProfileComplianceStrict || !cfg.LogRawKeys || cfg.DataReadSampleRate != 0.5 {
		t.Fatalf("parsed ConfigFromLookup = (%+v, %v)", cfg, err)
	}

	if _, err := audit.ConfigFromLookup(func(k string) (string, bool) {
		if k == audit.EnvAuditProfile {
			return "bogus_profile", true
		}
		return "", false
	}); err == nil {
		t.Errorf("expected error for invalid AUDIT_PROFILE")
	}
	if _, err := audit.ConfigFromLookup(func(k string) (string, bool) {
		if k == audit.EnvAuditLogRawKeys {
			return "not-a-bool", true
		}
		return "", false
	}); err == nil {
		t.Errorf("expected error for invalid AUDIT_LOG_RAW_KEYS")
	}
}

func TestConcurrentJSONWriterSink(t *testing.T) {
	var buf bytes.Buffer
	sink := audit.NewJSONWriterSink(&buf)
	emitter, err := audit.NewEmitter(audit.Config{
		Profile: audit.ProfileComplianceStrict,
		Sink:    sink,
		Clock:   func() time.Time { return time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC) },
	})
	if err != nil {
		t.Fatalf("NewEmitter: %v", err)
	}

	const goroutines = 100
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func(id int) {
			defer wg.Done()
			_, err := emitter.EmitAllow(context.Background(), audit.Record{
				Category: audit.CategoryDataWrite,
				AuthMode: "FEDERATED_PRINCIPAL",
				SourcePrincipal: audit.SourcePrincipal{
					Cloud:            "aws",
					FederatedSubject: "alice@corp.com",
				},
				SourceOperation: audit.SourceOperation{
					Service: "s3",
					Action:  "PutObject",
					RawKey:  "bucket/object",
				},
			})
			if err != nil {
				t.Errorf("goroutine %d EmitAllow: %v", id, err)
			}
		}(i)
	}
	wg.Wait()

	scanner := bufio.NewScanner(&buf)
	lines := 0
	for scanner.Scan() {
		var rec audit.Record
		if err := json.Unmarshal(scanner.Bytes(), &rec); err != nil {
			t.Fatalf("line %d invalid JSON: %v (%s)", lines, err, scanner.Text())
		}
		if rec.SchemaVersion != audit.SchemaVersionV1 || rec.SourceOperation.RawKey != "" || rec.SourceOperation.KeyHash == "" {
			t.Fatalf("line %d malformed record: %+v", lines, rec)
		}
		lines++
	}
	if lines != goroutines {
		t.Fatalf("lines = %d, want %d", lines, goroutines)
	}
}

func TestEmitCPGuardDenyActorVerifiedWithAccessKeyID(t *testing.T) {
	sink := &audit.MemorySink{}
	emitter, err := audit.NewEmitter(audit.Config{
		Profile: audit.ProfileMinimal,
		Sink:    sink,
	})
	if err != nil {
		t.Fatalf("NewEmitter: %v", err)
	}
	err = emitter.EmitCPGuardDeny(
		context.Background(),
		cpguard.Result{Operation: "CreateTable", Resource: "orders", Reason: "blocked"},
		"VERIFIED_HMAC_MAPPING",
		audit.SourcePrincipal{Cloud: "aws", AccessKeyID: "AKIAIOSFODNN7EXAMPLE"},
		audit.GCPIdentity{Type: audit.GCPIdentitySAImpersonation, Principal: "sa@prod.iam.gserviceaccount.com"},
		"dynamodb",
	)
	if err != nil {
		t.Fatalf("EmitCPGuardDeny: %v", err)
	}
	recs := sink.Records()
	if len(recs) != 1 || !recs[0].ActorVerified || recs[0].Decision != audit.DecisionDeny {
		t.Fatalf("unexpected CPGuard DENY record: %+v", recs)
	}
}

func TestHTTPPostSinkForwardsRecordAndHeaders(t *testing.T) {
	var (
		gotPath     string
		gotReason   string
		gotTrace    string
		gotCEActor  string
		gotGCSActor string
		gotBody     audit.Record
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotReason = r.Header.Get("X-Goog-Request-Reason")
		gotTrace = r.Header.Get("traceparent")
		gotCEActor = r.Header.Get("ce-actorsubject")
		gotGCSActor = r.Header.Get("x-goog-custom-audit-actor")
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	sink, err := audit.NewHTTPPostSink(srv.URL)
	if err != nil {
		t.Fatalf("NewHTTPPostSink: %v", err)
	}
	emitter, err := audit.NewEmitter(audit.Config{
		Profile: audit.ProfileMutationsAndDenials,
		Sink:    sink,
	})
	if err != nil {
		t.Fatalf("NewEmitter: %v", err)
	}

	tid := "4bf92f3577b34da6a3ce929d0e0e4736"
	attr := audit.BuildAttribution(context.Background(), audit.AttributionInput{
		Actor:    "alice@corp.com",
		SourceOp: "dynamodb.PutItem",
		TraceID:  tid,
	})
	ctx := attr.InjectContext(context.Background())

	emitted, err := emitter.EmitAllow(ctx, audit.Record{
		Category:      audit.CategoryDataWrite,
		AuthMode:      "FEDERATED_PRINCIPAL",
		ActorVerified: true,
		TraceID:       tid,
		SourcePrincipal: audit.SourcePrincipal{
			Cloud:            "aws",
			FederatedSubject: "alice@corp.com",
		},
		SourceOperation: audit.SourceOperation{
			Service: "dynamodb",
			Action:  "PutItem",
			RawKey:  "pk#sk",
		},
	})
	if err != nil || !emitted {
		t.Fatalf("EmitAllow: emitted=%v err=%v", emitted, err)
	}
	if gotPath != "/_debug/audit-logs" {
		t.Errorf("path = %q, want /_debug/audit-logs", gotPath)
	}
	if !strings.Contains(gotReason, "actor=alice@corp.com") || !strings.Contains(gotReason, "trace="+tid) {
		t.Errorf("X-Goog-Request-Reason = %q", gotReason)
	}
	if !strings.Contains(gotTrace, tid) {
		t.Errorf("traceparent = %q, want trace %q", gotTrace, tid)
	}
	if gotCEActor != "alice@corp.com" || gotGCSActor != "alice@corp.com" {
		t.Errorf("L3 headers ce=%q gcs=%q", gotCEActor, gotGCSActor)
	}
	if gotBody.SchemaVersion != audit.SchemaVersionV1 || gotBody.SourceOperation.RawKey != "" || !strings.HasPrefix(gotBody.SourceOperation.KeyHash, "sha256:") {
		t.Errorf("unexpected posted record: %+v", gotBody)
	}
}
