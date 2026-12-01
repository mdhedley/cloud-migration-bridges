package bridgecore_test

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"
	"time"

	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

type stage2GoldenFile struct {
	SchemaVersion string `json:"schemaVersion"`
	BridgecoreRef string `json:"bridgecoreRef"`
	SchemaMode    struct {
		Parse []struct {
			Name        string `json:"name"`
			Input       string `json:"input"`
			Expected    string `json:"expected"`
			ExpectError bool   `json:"expectError"`
		} `json:"parse"`
		EnvPrecedence []struct {
			Name        string            `json:"name"`
			Env         map[string]string `json:"env"`
			Expected    string            `json:"expected"`
			ExpectError bool              `json:"expectError"`
		} `json:"envPrecedence"`
		MetadataKeys []struct {
			Key              string `json:"key"`
			IsBridgeMetadata bool   `json:"isBridgeMetadata"`
		} `json:"metadataKeys"`
		FormatBridgeHeader []struct {
			Input    string `json:"input"`
			Expected string `json:"expected"`
		} `json:"formatBridgeHeader"`
	} `json:"schemaMode"`
	Sanitization struct {
		HeaderValue []struct {
			Name     string `json:"name"`
			Input    string `json:"input"`
			MaxLen   int    `json:"maxLen"`
			Expected string `json:"expected"`
		} `json:"headerValue"`
		KVValue []struct {
			Name     string `json:"name"`
			Input    string `json:"input"`
			MaxLen   int    `json:"maxLen"`
			Expected string `json:"expected"`
		} `json:"kvValue"`
	} `json:"sanitization"`
	RequestReason []struct {
		Name     string `json:"name"`
		Actor    string `json:"actor"`
		SrcOp    string `json:"srcOp"`
		TraceID  string `json:"traceId"`
		MaxLen   int    `json:"maxLen"`
		Expected string `json:"expected"`
	} `json:"requestReason"`
	GCSCustomAuditHeaders []struct {
		Name  string `json:"name"`
		Input struct {
			Actor  string `json:"actor"`
			OID    string `json:"oid"`
			SrcOp  string `json:"srcOp"`
			Tenant string `json:"tenant"`
		} `json:"input"`
		Expected map[string]string `json:"expected"`
	} `json:"gcsCustomAuditHeaders"`
	SpannerRequestTag []struct {
		Name  string `json:"name"`
		Input struct {
			Actor      string `json:"actor"`
			Operation  string `json:"operation"`
			TraceID    string `json:"traceId"`
			Table      string `json:"table"`
			Collection string `json:"collection"`
		} `json:"input"`
		MaxLen   int    `json:"maxLen"`
		Expected string `json:"expected"`
	} `json:"spannerRequestTag"`
	PubSubAuditAttributes struct {
		Build []struct {
			Name     string            `json:"name"`
			Actor    string            `json:"actor"`
			Expected map[string]string `json:"expected"`
		} `json:"build"`
		Extract []struct {
			Name       string            `json:"name"`
			Attributes map[string]string `json:"attributes"`
			Expected   string            `json:"expected"`
		} `json:"extract"`
	} `json:"pubsubAuditAttributes"`
	Principals struct {
		Workforce []struct {
			Name     string `json:"name"`
			PoolID   string `json:"poolId"`
			Subject  string `json:"subject"`
			Expected string `json:"expected"`
		} `json:"workforce"`
		Workload []struct {
			Name     string `json:"name"`
			PoolID   string `json:"poolId"`
			Subject  string `json:"subject"`
			Expected string `json:"expected"`
		} `json:"workload"`
	} `json:"principals"`
	TraceNormalization struct {
		RoundTrip []struct {
			Name                 string `json:"name"`
			TraceID              string `json:"traceId"`
			SpanID               string `json:"spanId"`
			Flags                byte   `json:"flags"`
			W3CTraceparent       string `json:"w3cTraceparent"`
			AWSXRay              string `json:"awsXRay"`
			AzureDiagnosticID    string `json:"azureDiagnosticId"`
			AzureLegacyRequestID string `json:"azureLegacyRequestId"`
			GCPCloudTraceContext string `json:"gcpCloudTraceContext"`
		} `json:"roundTrip"`
		ParseEdgeCases []struct {
			Name     string `json:"name"`
			Format   string `json:"format"`
			Input    string `json:"input"`
			Expected struct {
				TraceID string `json:"traceId"`
				SpanID  string `json:"spanId"`
				Flags   byte   `json:"flags"`
			} `json:"expected"`
		} `json:"parseEdgeCases"`
		Invalid []struct {
			Format string `json:"format"`
			Input  string `json:"input"`
			Reason string `json:"reason"`
		} `json:"invalid"`
		ExtractPrecedence []struct {
			Name            string            `json:"name"`
			Headers         map[string]string `json:"headers"`
			ExpectedTraceID string            `json:"expectedTraceId"`
		} `json:"extractPrecedence"`
	} `json:"traceNormalization"`
	KeyHash []struct {
		Name     string `json:"name"`
		Salt     string `json:"salt"`
		RawKey   string `json:"rawKey"`
		Expected string `json:"expected"`
	} `json:"keyHash"`
	AuditProfileMatrix []struct {
		Profile            string  `json:"profile"`
		Decision           string  `json:"decision"`
		Category           string  `json:"category"`
		ForceEmit          bool    `json:"forceEmit"`
		DataReadSampleRate float64 `json:"dataReadSampleRate"`
		ExpectedEmit       bool    `json:"expectedEmit"`
	} `json:"auditProfileMatrix"`
	AuditRecordV1 struct {
		Salt                  string         `json:"salt"`
		Timestamp             string         `json:"timestamp"`
		AllowInputRawKey      string         `json:"allowInputRawKey"`
		AllowRedactedExpected map[string]any `json:"allowRedactedExpected"`
		DenyExpected          map[string]any `json:"denyExpected"`
	} `json:"auditRecordV1"`
}

func loadStage2Golden(t *testing.T) stage2GoldenFile {
	t.Helper()
	if p := os.Getenv("STAGE2_CORE_GOLDEN_PATH"); p != "" {
		return readStage2Golden(t, p)
	}
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	dir := filepath.Dir(file)
	searched := make([]string, 0, 10)
	for range 10 {
		candidate := filepath.Join(dir, "conformance", "vectors", "stage2-core.golden.json")
		searched = append(searched, candidate)
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			return readStage2Golden(t, candidate)
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	t.Fatalf("stage2-core.golden.json not found; searched: %v", searched)
	return stage2GoldenFile{}
}

func readStage2Golden(t *testing.T, path string) stage2GoldenFile {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden file %s: %v", path, err)
	}
	var g stage2GoldenFile
	if err := json.Unmarshal(raw, &g); err != nil {
		t.Fatalf("unmarshal golden file %s: %v", path, err)
	}
	return g
}

func TestStage1BridgecoreMatchesStage2CoreGoldenVectors(t *testing.T) {
	g := loadStage2Golden(t)
	if g.SchemaVersion != "stage2-core.vectors.v1" {
		t.Fatalf("unexpected schemaVersion %q", g.SchemaVersion)
	}

	t.Run("schemaMode", func(t *testing.T) {
		for _, tc := range g.SchemaMode.Parse {
			got, err := codec.ParseSchemaMode(tc.Input)
			if tc.ExpectError {
				if err == nil {
					t.Errorf("parse %s: expected error for %q, got %q", tc.Name, tc.Input, got)
				}
				continue
			}
			if err != nil {
				t.Errorf("parse %s: unexpected error: %v", tc.Name, err)
				continue
			}
			if string(got) != tc.Expected {
				t.Errorf("parse %s: got %q, want %q", tc.Name, got, tc.Expected)
			}
		}

		for _, tc := range g.SchemaMode.EnvPrecedence {
			got, err := codec.SchemaModeFromLookup(func(k string) (string, bool) {
				v, ok := tc.Env[k]
				return v, ok
			})
			if tc.ExpectError {
				if err == nil {
					t.Errorf("env %s: expected error, got %q", tc.Name, got)
				}
				continue
			}
			if err != nil {
				t.Errorf("env %s: unexpected error: %v", tc.Name, err)
				continue
			}
			if string(got) != tc.Expected {
				t.Errorf("env %s: got %q, want %q", tc.Name, got, tc.Expected)
			}
		}

		for _, tc := range g.SchemaMode.MetadataKeys {
			if got := codec.IsBridgeMetadataKey(tc.Key); got != tc.IsBridgeMetadata {
				t.Errorf("IsBridgeMetadataKey(%q) = %v, want %v", tc.Key, got, tc.IsBridgeMetadata)
			}
		}

		for _, tc := range g.SchemaMode.FormatBridgeHeader {
			if got := codec.FormatBridgeHeader(tc.Input); got != tc.Expected {
				t.Errorf("FormatBridgeHeader(%q) = %q, want %q", tc.Input, got, tc.Expected)
			}
		}
	})

	t.Run("sanitization", func(t *testing.T) {
		for _, tc := range g.Sanitization.HeaderValue {
			if got := audit.SanitizeHeaderValue(tc.Input, tc.MaxLen); got != tc.Expected {
				t.Errorf("headerValue %s: got %q, want %q", tc.Name, got, tc.Expected)
			}
		}
		for _, tc := range g.Sanitization.KVValue {
			if got := audit.SanitizeKVValue(tc.Input, tc.MaxLen); got != tc.Expected {
				t.Errorf("kvValue %s: got %q, want %q", tc.Name, got, tc.Expected)
			}
		}
	})

	t.Run("requestReason", func(t *testing.T) {
		for _, tc := range g.RequestReason {
			got := audit.FormatRequestReasonWithMax(tc.Actor, tc.SrcOp, tc.TraceID, tc.MaxLen)
			if got != tc.Expected {
				t.Errorf("requestReason %s: got %q (len=%d), want %q (len=%d)", tc.Name, got, len(got), tc.Expected, len(tc.Expected))
			}
		}
	})

	t.Run("gcsCustomAuditHeaders", func(t *testing.T) {
		for _, tc := range g.GCSCustomAuditHeaders {
			got := audit.GCSCustomAuditHeaders(audit.GCSAuditInfo{
				Actor:  tc.Input.Actor,
				OID:    tc.Input.OID,
				SrcOp:  tc.Input.SrcOp,
				Tenant: tc.Input.Tenant,
			})
			if len(tc.Expected) == 0 {
				if len(got) != 0 {
					t.Errorf("gcs %s: got %v, want empty", tc.Name, got)
				}
				continue
			}
			if !maps.Equal(got, tc.Expected) {
				t.Errorf("gcs %s: got %v, want %v", tc.Name, got, tc.Expected)
			}
		}
	})

	t.Run("spannerRequestTag", func(t *testing.T) {
		for _, tc := range g.SpannerRequestTag {
			got := audit.FormatSpannerRequestTagWithMax(audit.SpannerTagInfo{
				Actor:      tc.Input.Actor,
				Operation:  tc.Input.Operation,
				TraceID:    tc.Input.TraceID,
				Table:      tc.Input.Table,
				Collection: tc.Input.Collection,
			}, tc.MaxLen)
			if got != tc.Expected {
				t.Errorf("spanner %s: got %q, want %q", tc.Name, got, tc.Expected)
			}
		}
	})

	t.Run("pubsubAuditAttributes", func(t *testing.T) {
		for _, tc := range g.PubSubAuditAttributes.Build {
			got := audit.PubSubAuditAttributes(tc.Actor)
			if len(tc.Expected) == 0 {
				if len(got) != 0 {
					t.Errorf("pubsub build %s: got %v, want empty", tc.Name, got)
				}
				continue
			}
			if !maps.Equal(got, tc.Expected) {
				t.Errorf("pubsub build %s: got %v, want %v", tc.Name, got, tc.Expected)
			}
		}
		for _, tc := range g.PubSubAuditAttributes.Extract {
			if got := audit.ExtractPubSubActorSubject(tc.Attributes); got != tc.Expected {
				t.Errorf("pubsub extract %s: got %q, want %q", tc.Name, got, tc.Expected)
			}
		}
	})

	t.Run("principals", func(t *testing.T) {
		for _, tc := range g.Principals.Workforce {
			if got := audit.FormatWorkforcePrincipal(tc.PoolID, tc.Subject); got != tc.Expected {
				t.Errorf("workforce %s: got %q, want %q", tc.Name, got, tc.Expected)
			}
		}
		for _, tc := range g.Principals.Workload {
			if got := audit.FormatWorkloadPrincipal(tc.PoolID, tc.Subject); got != tc.Expected {
				t.Errorf("workload %s: got %q, want %q", tc.Name, got, tc.Expected)
			}
		}
	})

	t.Run("traceNormalization", func(t *testing.T) {
		for _, tc := range g.TraceNormalization.RoundTrip {
			checkSC := func(label string, sc trace.SpanContext, err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("%s/%s: parse error: %v", tc.Name, label, err)
				}
				if sc.TraceID().String() != tc.TraceID || sc.SpanID().String() != tc.SpanID || byte(sc.TraceFlags()) != tc.Flags {
					t.Errorf("%s/%s: got (%s,%s,%d), want (%s,%s,%d)",
						tc.Name, label, sc.TraceID(), sc.SpanID(), sc.TraceFlags(), tc.TraceID, tc.SpanID, tc.Flags)
				}
			}

			sc, err := telemetry.ParseW3CTraceparent(tc.W3CTraceparent)
			checkSC("w3c", sc, err)

			if got, err := telemetry.FormatW3CTraceparent(sc); err != nil || got != tc.W3CTraceparent {
				t.Errorf("%s FormatW3CTraceparent: got (%q, %v), want %q", tc.Name, got, err, tc.W3CTraceparent)
			}
			if got, err := telemetry.FormatXRayTraceID(sc); err != nil || got != tc.AWSXRay {
				t.Errorf("%s FormatXRayTraceID: got (%q, %v), want %q", tc.Name, got, err, tc.AWSXRay)
			}
			if got, err := telemetry.FormatAzureDiagnosticID(sc); err != nil || got != tc.AzureDiagnosticID {
				t.Errorf("%s FormatAzureDiagnosticID: got (%q, %v), want %q", tc.Name, got, err, tc.AzureDiagnosticID)
			}
			if got, err := telemetry.FormatAzureLegacyRequestID(sc); err != nil || got != tc.AzureLegacyRequestID {
				t.Errorf("%s FormatAzureLegacyRequestID: got (%q, %v), want %q", tc.Name, got, err, tc.AzureLegacyRequestID)
			}
			if got, err := telemetry.FormatCloudTraceContext(sc); err != nil || got != tc.GCPCloudTraceContext {
				t.Errorf("%s FormatCloudTraceContext: got (%q, %v), want %q", tc.Name, got, err, tc.GCPCloudTraceContext)
			}

			xr, err := telemetry.ParseXRayTraceID(tc.AWSXRay)
			checkSC("xray", xr, err)
			az, err := telemetry.ParseAzureDiagnosticID(tc.AzureDiagnosticID)
			checkSC("azureDiag", az, err)
			azLeg, err := telemetry.ParseAzureDiagnosticID(tc.AzureLegacyRequestID)
			if err != nil {
				t.Fatalf("%s/azureLegacy: parse error: %v", tc.Name, err)
			}
			if azLeg.TraceID().String() != tc.TraceID || azLeg.SpanID().String() != tc.SpanID || byte(azLeg.TraceFlags()) != 1 {
				t.Errorf("%s/azureLegacy: got (%s,%s,%d), want (%s,%s,1)",
					tc.Name, azLeg.TraceID(), azLeg.SpanID(), azLeg.TraceFlags(), tc.TraceID, tc.SpanID)
			}
			gcp, err := telemetry.ParseCloudTraceContext(tc.GCPCloudTraceContext)
			checkSC("gcp", gcp, err)
		}

		for _, tc := range g.TraceNormalization.ParseEdgeCases {
			var (
				sc  trace.SpanContext
				err error
			)
			switch tc.Format {
			case "w3c":
				sc, err = telemetry.ParseW3CTraceparent(tc.Input)
			case "xray":
				sc, err = telemetry.ParseXRayTraceID(tc.Input)
			case "azure":
				sc, err = telemetry.ParseAzureDiagnosticID(tc.Input)
			case "gcp":
				sc, err = telemetry.ParseCloudTraceContext(tc.Input)
			default:
				t.Fatalf("unknown format %q", tc.Format)
			}
			if err != nil {
				t.Errorf("edge %s: unexpected error: %v", tc.Name, err)
				continue
			}
			if sc.TraceID().String() != tc.Expected.TraceID || sc.SpanID().String() != tc.Expected.SpanID || byte(sc.TraceFlags()) != tc.Expected.Flags {
				t.Errorf("edge %s: got (%s,%s,%d), want (%s,%s,%d)",
					tc.Name, sc.TraceID(), sc.SpanID(), sc.TraceFlags(), tc.Expected.TraceID, tc.Expected.SpanID, tc.Expected.Flags)
			}
		}

		for _, tc := range g.TraceNormalization.Invalid {
			var err error
			switch tc.Format {
			case "w3c":
				_, err = telemetry.ParseW3CTraceparent(tc.Input)
			case "xray":
				_, err = telemetry.ParseXRayTraceID(tc.Input)
			case "azure":
				_, err = telemetry.ParseAzureDiagnosticID(tc.Input)
			case "gcp":
				_, err = telemetry.ParseCloudTraceContext(tc.Input)
			default:
				t.Fatalf("unknown format %q", tc.Format)
			}
			if err == nil {
				t.Errorf("invalid %s (%s): expected error for %q", tc.Format, tc.Reason, tc.Input)
			}
		}

		prop := telemetry.BridgePropagator{}
		for _, tc := range g.TraceNormalization.ExtractPrecedence {
			carrier := propagation.MapCarrier(tc.Headers)
			ctx := prop.Extract(context.Background(), carrier)
			sc := trace.SpanContextFromContext(ctx)
			if !sc.IsValid() || sc.TraceID().String() != tc.ExpectedTraceID {
				t.Errorf("extract %s: got traceID %q (valid=%v), want %q", tc.Name, sc.TraceID().String(), sc.IsValid(), tc.ExpectedTraceID)
			}
		}
	})

	t.Run("keyHash", func(t *testing.T) {
		for _, tc := range g.KeyHash {
			em, err := audit.NewEmitter(audit.Config{
				KeyHashSalt: []byte(tc.Salt),
				Sink:        audit.NewMemorySink(),
			})
			if err != nil {
				t.Fatalf("keyHash %s: NewEmitter: %v", tc.Name, err)
			}
			if got := em.HashKey(tc.RawKey); got != tc.Expected {
				t.Errorf("keyHash %s: got %q, want %q", tc.Name, got, tc.Expected)
			}
		}
	})

	t.Run("auditProfileMatrix", func(t *testing.T) {
		for i, tc := range g.AuditProfileMatrix {
			p, err := audit.ParseProfile(tc.Profile)
			if err != nil {
				t.Fatalf("matrix[%d]: ParseProfile(%q): %v", i, tc.Profile, err)
			}
			em, err := audit.NewEmitter(audit.Config{
				Profile:            p,
				DataReadSampleRate: tc.DataReadSampleRate,
				Sink:               audit.NewMemorySink(),
			})
			if err != nil {
				t.Fatalf("matrix[%d]: NewEmitter: %v", i, err)
			}
			got := em.ShouldEmit(audit.Decision(tc.Decision), audit.OperationCategory(tc.Category), tc.ForceEmit)
			if got != tc.ExpectedEmit {
				t.Errorf("matrix[%d] (%s/%s/%s): got %v, want %v", i, tc.Profile, tc.Decision, tc.Category, got, tc.ExpectedEmit)
			}
		}
	})

	t.Run("auditRecordV1", func(t *testing.T) {
		ts, err := time.Parse(time.RFC3339, g.AuditRecordV1.Timestamp)
		if err != nil {
			t.Fatalf("parse golden timestamp: %v", err)
		}
		var buf bytes.Buffer
		em, err := audit.NewEmitter(audit.Config{
			Profile:     audit.ProfileMutationsAndDenials,
			LogRawKeys:  false,
			KeyHashSalt: []byte(g.AuditRecordV1.Salt),
			Sink:        audit.NewJSONWriterSink(&buf),
			Clock:       func() time.Time { return ts },
		})
		if err != nil {
			t.Fatalf("NewEmitter: %v", err)
		}

		emitted, err := em.Emit(context.Background(), audit.Record{
			Decision:      audit.DecisionAllow,
			Category:      audit.CategoryDataWrite,
			AuthMode:      "FEDERATED_PRINCIPAL",
			ActorVerified: true,
			SourcePrincipal: audit.SourcePrincipal{
				Cloud:            "aws",
				ARN:              "arn:aws:sts::123456789012:assumed-role/ClinicalReader/dr.smith@hospital.org",
				FederatedSubject: "dr.smith@hospital.org",
				TenantID:         "clinic-west",
			},
			GCPIdentity: audit.GCPIdentity{
				Type:      audit.GCPIdentityWorkforceFederation,
				Principal: "principal://iam.googleapis.com/locations/global/workforcePools/entra-prod/subject/dr.smith@hospital.org",
			},
			SourceOperation: audit.SourceOperation{
				Service:  "dynamodb",
				Action:   "PutItem",
				Resource: "PatientCharts",
				RawKey:   g.AuditRecordV1.AllowInputRawKey,
			},
			GCPTarget: audit.GCPTarget{
				Service:  "spanner.googleapis.com",
				Resource: "projects/my-gcp-prod/instances/hipaa/databases/ehr/tables/PatientCharts",
			},
			TraceID: "4bf92f3577b34da6a3ce929d0e0e4736",
		})
		if err != nil || !emitted {
			t.Fatalf("allow emit: emitted=%v err=%v", emitted, err)
		}
		var allowGot map[string]any
		if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &allowGot); err != nil {
			t.Fatalf("unmarshal allow json: %v", err)
		}
		if !reflect.DeepEqual(allowGot, g.AuditRecordV1.AllowRedactedExpected) {
			t.Errorf("allow record mismatch:\ngot:  %#v\nwant: %#v", allowGot, g.AuditRecordV1.AllowRedactedExpected)
		}

		buf.Reset()
		if err := em.EmitDeny(context.Background(), audit.Record{
			AuthMode:      "FEDERATED_PRINCIPAL",
			ActorVerified: false,
			SourcePrincipal: audit.SourcePrincipal{
				Cloud: "aws",
			},
			SourceOperation: audit.SourceOperation{
				Service:  "dynamodb",
				Action:   "CreateTable",
				Resource: "orders",
			},
			Reason:    "control-plane writes managed by Terraform",
			ErrorCode: "AccessDenied",
		}); err != nil {
			t.Fatalf("deny emit: %v", err)
		}
		var denyGot map[string]any
		if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &denyGot); err != nil {
			t.Fatalf("unmarshal deny json: %v", err)
		}
		// Stage 1 audit.Record declares GCPTarget as a value struct with
		// json:"gcpTarget,omitempty", which encoding/json marshals as {}.
		// Stage 2 SDKs omit empty gcpTarget cleanly; verify it is empty here.
		if gt, ok := denyGot["gcpTarget"].(map[string]any); ok && len(gt) == 0 {
			delete(denyGot, "gcpTarget")
		}
		if !reflect.DeepEqual(denyGot, g.AuditRecordV1.DenyExpected) {
			t.Errorf("deny record mismatch:\ngot:  %#v\nwant: %#v", denyGot, g.AuditRecordV1.DenyExpected)
		}
	})
}
