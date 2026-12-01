package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
)

type stage2GoldenFile struct {
	SchemaVersion string `json:"schemaVersion"`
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

func loadGolden(t *testing.T) stage2GoldenFile {
	t.Helper()
	if p := os.Getenv("STAGE2_CORE_GOLDEN_PATH"); p != "" {
		return readGolden(t, p)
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
			return readGolden(t, candidate)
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

func readGolden(t *testing.T, path string) stage2GoldenFile {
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

func TestGoldenConformance(t *testing.T) {
	g := loadGolden(t)
	if g.SchemaVersion != "stage2-core.vectors.v1" {
		t.Fatalf("unexpected schemaVersion %q", g.SchemaVersion)
	}

	t.Run("schemaMode", func(t *testing.T) {
		for _, tc := range g.SchemaMode.Parse {
			got, err := core.ParseSchemaMode(tc.Input)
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
			got, err := core.SchemaModeFromLookup(func(k string) (string, bool) {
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
			if got := core.IsBridgeMetadataKey(tc.Key); got != tc.IsBridgeMetadata {
				t.Errorf("IsBridgeMetadataKey(%q) = %v, want %v", tc.Key, got, tc.IsBridgeMetadata)
			}
		}

		for _, tc := range g.SchemaMode.FormatBridgeHeader {
			if got := core.FormatBridgeHeader(tc.Input); got != tc.Expected {
				t.Errorf("FormatBridgeHeader(%q) = %q, want %q", tc.Input, got, tc.Expected)
			}
		}

		orig := map[string]string{
			"_bridge_meta":         "1",
			"_bridge_types":        "2",
			"X-Bridge-Actor-Token": "tok",
			"pk":                   "ORD#1",
		}
		stripped := core.StripBridgeMetadata(orig)
		if !maps.Equal(stripped, map[string]string{"pk": "ORD#1"}) {
			t.Errorf("StripBridgeMetadata got %v", stripped)
		}
		if len(orig) != 4 {
			t.Errorf("StripBridgeMetadata mutated input map: %v", orig)
		}
	})

	t.Run("sanitization", func(t *testing.T) {
		for _, tc := range g.Sanitization.HeaderValue {
			if got := core.SanitizeHeaderValue(tc.Input, tc.MaxLen); got != tc.Expected {
				t.Errorf("headerValue %s: got %q, want %q", tc.Name, got, tc.Expected)
			}
		}
		for _, tc := range g.Sanitization.KVValue {
			if got := core.SanitizeKVValue(tc.Input, tc.MaxLen); got != tc.Expected {
				t.Errorf("kvValue %s: got %q, want %q", tc.Name, got, tc.Expected)
			}
		}
	})

	t.Run("requestReason", func(t *testing.T) {
		for _, tc := range g.RequestReason {
			got := core.FormatRequestReasonWithMax(tc.Actor, tc.SrcOp, tc.TraceID, tc.MaxLen)
			if got != tc.Expected {
				t.Errorf("requestReason %s: got %q (len=%d), want %q (len=%d)", tc.Name, got, len(got), tc.Expected, len(tc.Expected))
			}
		}
	})

	t.Run("gcsCustomAuditHeaders", func(t *testing.T) {
		for _, tc := range g.GCSCustomAuditHeaders {
			got := core.GCSCustomAuditHeaders(core.GCSAuditInfo{
				Actor:  tc.Input.Actor,
				OID:    tc.Input.OID,
				SrcOp:  tc.Input.SrcOp,
				Tenant: tc.Input.Tenant,
			})
			if len(got) > 4 {
				t.Errorf("gcs %s: exceeded 4-header quota: %d", tc.Name, len(got))
			}
			if !maps.Equal(got, tc.Expected) {
				t.Errorf("gcs %s: got %v, want %v", tc.Name, got, tc.Expected)
			}
		}
	})

	t.Run("spannerRequestTag", func(t *testing.T) {
		for _, tc := range g.SpannerRequestTag {
			got := core.FormatSpannerRequestTagWithMax(core.SpannerTagInfo{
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
			got := core.PubSubAuditAttributes(tc.Actor)
			if !maps.Equal(got, tc.Expected) {
				t.Errorf("pubsub build %s: got %v, want %v", tc.Name, got, tc.Expected)
			}
		}
		for _, tc := range g.PubSubAuditAttributes.Extract {
			if got := core.ExtractPubSubActorSubject(tc.Attributes); got != tc.Expected {
				t.Errorf("pubsub extract %s: got %q, want %q", tc.Name, got, tc.Expected)
			}
		}
		base := map[string]string{"existing": "val"}
		injected := core.InjectPubSubAuditAttributes(base, "alice@corp.com")
		if len(base) != 1 || injected["ce-actorsubject"] != "alice@corp.com" || injected["existing"] != "val" {
			t.Errorf("InjectPubSubAuditAttributes failed: base=%v injected=%v", base, injected)
		}
	})

	t.Run("principals", func(t *testing.T) {
		for _, tc := range g.Principals.Workforce {
			if got := core.FormatWorkforcePrincipal(tc.PoolID, tc.Subject); got != tc.Expected {
				t.Errorf("workforce %s: got %q, want %q", tc.Name, got, tc.Expected)
			}
		}
		for _, tc := range g.Principals.Workload {
			if got := core.FormatWorkloadPrincipal(tc.PoolID, tc.Subject); got != tc.Expected {
				t.Errorf("workload %s: got %q, want %q", tc.Name, got, tc.Expected)
			}
		}
	})

	t.Run("traceNormalization", func(t *testing.T) {
		for _, tc := range g.TraceNormalization.RoundTrip {
			check := func(label string, got core.TraceContext, err error, wantFlags byte) {
				t.Helper()
				if err != nil {
					t.Fatalf("%s/%s: unexpected error: %v", tc.Name, label, err)
				}
				if got.TraceID != tc.TraceID || got.SpanID != tc.SpanID || got.TraceFlags != wantFlags {
					t.Errorf("%s/%s: got %+v, want (%s,%s,%d)", tc.Name, label, got, tc.TraceID, tc.SpanID, wantFlags)
				}
			}

			w3c, err := core.ParseW3CTraceparent(tc.W3CTraceparent)
			check("w3c", w3c, err, tc.Flags)

			if s, err := core.FormatW3CTraceparent(w3c); err != nil || s != tc.W3CTraceparent {
				t.Errorf("%s FormatW3CTraceparent: got (%q, %v), want %q", tc.Name, s, err, tc.W3CTraceparent)
			}
			if s, err := core.FormatXRayTraceID(w3c); err != nil || s != tc.AWSXRay {
				t.Errorf("%s FormatXRayTraceID: got (%q, %v), want %q", tc.Name, s, err, tc.AWSXRay)
			}
			if s, err := core.FormatAzureDiagnosticID(w3c); err != nil || s != tc.AzureDiagnosticID {
				t.Errorf("%s FormatAzureDiagnosticID: got (%q, %v), want %q", tc.Name, s, err, tc.AzureDiagnosticID)
			}
			if s, err := core.FormatAzureLegacyRequestID(w3c); err != nil || s != tc.AzureLegacyRequestID {
				t.Errorf("%s FormatAzureLegacyRequestID: got (%q, %v), want %q", tc.Name, s, err, tc.AzureLegacyRequestID)
			}
			if s, err := core.FormatCloudTraceContext(w3c); err != nil || s != tc.GCPCloudTraceContext {
				t.Errorf("%s FormatCloudTraceContext: got (%q, %v), want %q", tc.Name, s, err, tc.GCPCloudTraceContext)
			}

			xr, err := core.ParseXRayTraceID(tc.AWSXRay)
			check("xray", xr, err, tc.Flags)
			az, err := core.ParseAzureDiagnosticID(tc.AzureDiagnosticID)
			check("azureDiag", az, err, tc.Flags)
			azLeg, err := core.ParseAzureDiagnosticID(tc.AzureLegacyRequestID)
			check("azureLegacy", azLeg, err, 1)
			gcp, err := core.ParseCloudTraceContext(tc.GCPCloudTraceContext)
			check("gcp", gcp, err, tc.Flags)
		}

		for _, tc := range g.TraceNormalization.ParseEdgeCases {
			var (
				got core.TraceContext
				err error
			)
			switch tc.Format {
			case "w3c":
				got, err = core.ParseW3CTraceparent(tc.Input)
			case "xray":
				got, err = core.ParseXRayTraceID(tc.Input)
			case "azure":
				got, err = core.ParseAzureDiagnosticID(tc.Input)
			case "gcp":
				got, err = core.ParseCloudTraceContext(tc.Input)
			default:
				t.Fatalf("unknown format %q", tc.Format)
			}
			if err != nil {
				t.Errorf("edge %s: unexpected error: %v", tc.Name, err)
				continue
			}
			if got.TraceID != tc.Expected.TraceID || got.SpanID != tc.Expected.SpanID || got.TraceFlags != tc.Expected.Flags {
				t.Errorf("edge %s: got %+v, want %+v", tc.Name, got, tc.Expected)
			}
		}

		for _, tc := range g.TraceNormalization.Invalid {
			var err error
			switch tc.Format {
			case "w3c":
				_, err = core.ParseW3CTraceparent(tc.Input)
			case "xray":
				_, err = core.ParseXRayTraceID(tc.Input)
			case "azure":
				_, err = core.ParseAzureDiagnosticID(tc.Input)
			case "gcp":
				_, err = core.ParseCloudTraceContext(tc.Input)
			default:
				t.Fatalf("unknown format %q", tc.Format)
			}
			if err == nil {
				t.Errorf("invalid %s (%s): expected error for %q", tc.Format, tc.Reason, tc.Input)
			}
		}

		for _, tc := range g.TraceNormalization.ExtractPrecedence {
			got, ok := core.ExtractTraceContext(tc.Headers)
			if !ok || got.TraceID != tc.ExpectedTraceID {
				t.Errorf("extract %s: got (%+v, %v), want traceId=%q", tc.Name, got, ok, tc.ExpectedTraceID)
			}
		}
	})

	t.Run("keyHash", func(t *testing.T) {
		for _, tc := range g.KeyHash {
			got, err := core.ComputeKeyHash(tc.RawKey, []byte(tc.Salt))
			if err != nil {
				t.Errorf("keyHash %s: unexpected error: %v", tc.Name, err)
				continue
			}
			if got != tc.Expected {
				t.Errorf("keyHash %s: got %q, want %q", tc.Name, got, tc.Expected)
			}
		}
		if _, err := core.ComputeKeyHash("ssn:123", nil); !errors.Is(err, core.ErrEmptySalt) {
			t.Errorf("expected ErrEmptySalt for empty salt, got %v", err)
		}
	})

	t.Run("auditProfileMatrix", func(t *testing.T) {
		for i, tc := range g.AuditProfileMatrix {
			p, err := core.ParseAuditProfile(tc.Profile)
			if err != nil {
				t.Fatalf("matrix[%d]: %v", i, err)
			}
			got := core.ShouldEmitAuditRecord(p, core.AuditDecision(tc.Decision), core.OperationCategory(tc.Category), tc.ForceEmit, tc.DataReadSampleRate, nil)
			if got != tc.ExpectedEmit {
				t.Errorf("matrix[%d]: got %v, want %v", i, got, tc.ExpectedEmit)
			}
		}
	})

	t.Run("auditRecordV1", func(t *testing.T) {
		allowRec, err := core.BuildAuditRecord(core.AuditRecord{
			Decision:      core.DecisionAllow,
			Category:      core.CategoryDataWrite,
			AuthMode:      core.AuthModeFederatedPrincipal,
			ActorVerified: true,
			SourcePrincipal: core.SourcePrincipal{
				Cloud:            "aws",
				ARN:              "arn:aws:sts::123456789012:assumed-role/ClinicalReader/dr.smith@hospital.org",
				FederatedSubject: "dr.smith@hospital.org",
				TenantID:         "clinic-west",
			},
			GCPIdentity: core.GCPIdentity{
				Type:      core.GCPIdentityWorkforceFederation,
				Principal: "principal://iam.googleapis.com/locations/global/workforcePools/entra-prod/subject/dr.smith@hospital.org",
			},
			SourceOperation: core.SourceOperation{
				Service:  "dynamodb",
				Action:   "PutItem",
				Resource: "PatientCharts",
				RawKey:   g.AuditRecordV1.AllowInputRawKey,
			},
			GCPTarget: &core.GCPTarget{
				Service:  "spanner.googleapis.com",
				Resource: "projects/my-gcp-prod/instances/hipaa/databases/ehr/tables/PatientCharts",
			},
			TraceID: "4bf92f3577b34da6a3ce929d0e0e4736",
		}, core.AuditRecordOptions{
			Salt:       []byte(g.AuditRecordV1.Salt),
			LogRawKeys: false,
			Timestamp:  g.AuditRecordV1.Timestamp,
		})
		if err != nil {
			t.Fatalf("BuildAuditRecord allow: %v", err)
		}
		allowJSON, err := allowRec.MarshalJSONString()
		if err != nil {
			t.Fatalf("MarshalJSONString allow: %v", err)
		}
		if strings.Contains(allowJSON, g.AuditRecordV1.AllowInputRawKey) {
			t.Fatalf("rawKey leaked in redacted JSON: %s", allowJSON)
		}
		var allowGot map[string]any
		if err := json.Unmarshal([]byte(allowJSON), &allowGot); err != nil {
			t.Fatalf("unmarshal allow: %v", err)
		}
		if !reflect.DeepEqual(allowGot, g.AuditRecordV1.AllowRedactedExpected) {
			t.Errorf("allow mismatch:\ngot:  %#v\nwant: %#v", allowGot, g.AuditRecordV1.AllowRedactedExpected)
		}

		denyRec, err := core.BuildAuditRecord(core.AuditRecord{
			Decision:      core.DecisionDeny,
			AuthMode:      core.AuthModeFederatedPrincipal,
			ActorVerified: false,
			SourcePrincipal: core.SourcePrincipal{
				Cloud: "aws",
			},
			SourceOperation: core.SourceOperation{
				Service:  "dynamodb",
				Action:   "CreateTable",
				Resource: "orders",
			},
			Reason:    "control-plane writes managed by Terraform",
			ErrorCode: "AccessDenied",
		}, core.AuditRecordOptions{
			Salt:      []byte(g.AuditRecordV1.Salt),
			Timestamp: g.AuditRecordV1.Timestamp,
		})
		if err != nil {
			t.Fatalf("BuildAuditRecord deny: %v", err)
		}
		denyJSON, err := denyRec.MarshalJSONString()
		if err != nil {
			t.Fatalf("MarshalJSONString deny: %v", err)
		}
		var denyGot map[string]any
		if err := json.Unmarshal([]byte(denyJSON), &denyGot); err != nil {
			t.Fatalf("unmarshal deny: %v", err)
		}
		if !reflect.DeepEqual(denyGot, g.AuditRecordV1.DenyExpected) {
			t.Errorf("deny mismatch:\ngot:  %#v\nwant: %#v", denyGot, g.AuditRecordV1.DenyExpected)
		}
	})
}

type fakeNativeClient struct {
	id string
}

func TestBridgeClientEscapeHatchSchemaModeAndPrecedence(t *testing.T) {
	native := &fakeNativeClient{id: "spanner-client-1"}
	client, err := core.NewBridgeClient(native)
	if err != nil {
		t.Fatalf("NewBridgeClient: %v", err)
	}
	if client.Native() != native {
		t.Fatalf("Native() did not preserve exact pointer identity")
	}
	if client.SchemaMode() != core.BilingualNative {
		t.Fatalf("default SchemaMode = %q, want BILINGUAL_NATIVE", client.SchemaMode())
	}

	strictClient, err := core.NewBridgeClient(native, core.WithSchemaMode(core.StrictEnvelope))
	if err != nil || strictClient.SchemaMode() != core.StrictEnvelope {
		t.Fatalf("StrictEnvelope option failed: %v %q", err, strictClient.SchemaMode())
	}

	if _, err := core.NewBridgeClient(native, core.WithSchemaModeString("INVALID_MODE")); err == nil {
		t.Fatalf("expected fail-closed error on invalid schema mode")
	}

	// Nil context safety
	if _, ok := core.AuditActorFromContext(nil); ok {
		t.Fatal("expected false on nil context")
	}
	if _, ok := client.EffectiveAuditActor(nil); ok {
		t.Fatal("expected false with nil ctx and no bound actor")
	}

	// Bound actor view does not mutate original client
	bound := client.WithBoundAuditActor(core.AuditActor{Actor: "bound@corp.com", Tenant: "t1"})
	if _, ok := client.BoundAuditActor(); ok {
		t.Fatal("original client was mutated by WithBoundAuditActor")
	}
	if bound.Native() != native {
		t.Fatal("bound view did not preserve native pointer")
	}
	if eff, ok := bound.EffectiveAuditActor(nil); !ok || eff.Actor != "bound@corp.com" {
		t.Fatalf("bound EffectiveAuditActor(nil) = (%+v, %v)", eff, ok)
	}

	// Ambient context overrides bound actor and unwinds cleanly via nested contexts
	outerCtx := core.WithAuditActor(context.Background(), core.AuditActor{Actor: "outer@corp.com"})
	innerCtx := core.WithAuditActor(outerCtx, core.AuditActor{Actor: "inner@corp.com"})

	if eff, ok := bound.EffectiveAuditActor(innerCtx); !ok || eff.Actor != "inner@corp.com" {
		t.Fatalf("inner precedence failed: %+v %v", eff, ok)
	}
	if eff, ok := bound.EffectiveAuditActor(outerCtx); !ok || eff.Actor != "outer@corp.com" {
		t.Fatalf("outer precedence failed: %+v %v", eff, ok)
	}
	if eff, ok := bound.EffectiveAuditActor(context.Background()); !ok || eff.Actor != "bound@corp.com" {
		t.Fatalf("fallback to bound actor failed: %+v %v", eff, ok)
	}
}

func TestAuditActorSecretRedaction(t *testing.T) {
	secretJWT := "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJhbGljZSJ9.SUPER_SECRET_SIGNATURE_999"
	actor := core.AuditActor{
		Actor:     "alice@corp.com",
		OID:       "oid-123",
		OIDCToken: secretJWT,
		Tenant:    "clinic-west",
		SrcOp:     "dynamodb.PutItem",
		TraceID:   "4bf92f3577b34da6a3ce929d0e0e4736",
	}

	if strings.Contains(actor.String(), secretJWT) || !strings.Contains(actor.String(), "[REDACTED]") {
		t.Fatalf("String() leaked or failed to redact OIDCToken: %s", actor.String())
	}
	if strings.Contains(fmt.Sprintf("%#v", actor), secretJWT) {
		t.Fatalf("GoString() leaked OIDCToken: %#v", actor)
	}
	rawJSON, err := json.Marshal(actor)
	if err != nil {
		t.Fatalf("json.Marshal(actor): %v", err)
	}
	if strings.Contains(string(rawJSON), secretJWT) {
		t.Fatalf("JSON marshaling leaked OIDCToken: %s", rawJSON)
	}

	headers := core.BuildAuditHeaders(core.AuditHeaderOptions{Actor: &actor})
	for k, v := range headers.ToHTTPHeaders(true) {
		if strings.Contains(k, secretJWT) || strings.Contains(v, secretJWT) {
			t.Fatalf("HTTP header leaked OIDCToken: %s=%s", k, v)
		}
	}
	for k, v := range headers.ToGRPCMetadata(true) {
		if strings.Contains(k, secretJWT) || strings.Contains(v, secretJWT) {
			t.Fatalf("gRPC metadata leaked OIDCToken: %s=%s", k, v)
		}
	}
	if strings.Contains(headers.RequestReason, secretJWT) || strings.Contains(headers.SpannerRequestTag, secretJWT) {
		t.Fatalf("Reason or SpannerTag leaked OIDCToken")
	}
	for _, v := range headers.PubSubAttributes {
		if strings.Contains(v, secretJWT) {
			t.Fatalf("PubSubAttributes leaked OIDCToken")
		}
	}
}

func TestConcurrentGoroutineContextIsolation(t *testing.T) {
	client, err := core.NewBridgeClient(&fakeNativeClient{id: "shared"})
	if err != nil {
		t.Fatalf("NewBridgeClient: %v", err)
	}

	const workers = 64
	var wg sync.WaitGroup
	errs := make(chan error, workers)

	for i := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			actorName := fmt.Sprintf("user-%03d@corp.com", id)
			traceHex := fmt.Sprintf("%032x", id+1)
			ctx := core.WithAuditActor(context.Background(), core.AuditActor{
				Actor:  actorName,
				Tenant: fmt.Sprintf("tenant-%d", id),
			})
			ctx = core.WithTraceContext(ctx, core.TraceContext{
				TraceID:    traceHex,
				SpanID:     fmt.Sprintf("%016x", id+1),
				TraceFlags: 1,
			})
			hdrs := client.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "dynamodb.GetItem"})
			want := core.FormatRequestReason(actorName, "dynamodb.GetItem", traceHex)
			if hdrs.RequestReason != want {
				errs <- fmt.Errorf("worker %d: got %q, want %q", id, hdrs.RequestReason, want)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}
