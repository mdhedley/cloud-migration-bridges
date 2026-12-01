package core_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
)

func TestStage2SDKConfigDefaultsAndLoaders(t *testing.T) {
	def := core.DefaultStage2SDKConfig("aws-eventbridge")
	if def.BridgeSlug != "aws-eventbridge" {
		t.Fatalf("BridgeSlug = %q, want aws-eventbridge", def.BridgeSlug)
	}
	if def.Region != "us-central1" ||
		def.SchemaMode != string(core.BilingualNative) ||
		def.AuthMode != string(core.AuthModeFederatedPrincipal) ||
		def.AuditProfile != string(core.AuditProfileMutationsAndDenials) ||
		def.AuditSchemaVersion != core.AuditSchemaVersionV1 ||
		def.ImmutableAuditRetentionDays != 365 {
		t.Fatalf("unexpected defaults: %+v", def)
	}

	p := filepath.Join(t.TempDir(), "stage2.json")
	payload := `{
		"bridge_slug": "aws-kinesis",
		"project_id": "file-proj",
		"region": "us-east1",
		"schema_mode": "STRICT_ENVELOPE",
		"audit_log_raw_keys": true,
		"auto_provision_dev": true,
		"immutable_audit_retention_days": 730,
		"direct_path_enabled": true,
		"gcp_resource_ids": {"topic": "projects/file-proj/topics/events"},
		"labels": {"env": "staging"},
		"extra": {"shards": 4}
	}`
	if err := os.WriteFile(p, []byte(payload), 0o600); err != nil {
		t.Fatal(err)
	}
	fileCfg, err := core.LoadStage2SDKConfigFromFile(p)
	if err != nil {
		t.Fatalf("LoadStage2SDKConfigFromFile: %v", err)
	}
	if fileCfg.BridgeSlug != "aws-kinesis" || fileCfg.ProjectID != "file-proj" || fileCfg.Region != "us-east1" ||
		fileCfg.SchemaMode != "STRICT_ENVELOPE" || !fileCfg.AuditLogRawKeys || !fileCfg.AutoProvisionDev ||
		fileCfg.ImmutableAuditRetentionDays != 730 || !fileCfg.DirectPathEnabled ||
		fileCfg.GCPResourceIDs["topic"] != "projects/file-proj/topics/events" ||
		fileCfg.Labels["env"] != "staging" {
		t.Fatalf("unexpected fileCfg: %+v", fileCfg)
	}

	envMap := map[string]string{
		"BRIDGE_SLUG":                    "azure-eventgrid",
		"GCP_PROJECT_ID":                 "env-proj",
		"GCP_REGION":                     "europe-west1",
		"NAME_PREFIX":                    "orders",
		"BACKEND_PROFILE":                "pubsub",
		"SCHEMA_MODE":                    "BILINGUAL_NATIVE",
		"AUTH_MODE":                      "FEDERATED_PRINCIPAL",
		"AUDIT_PROFILE":                  "compliance_strict",
		"AUDIT_SCHEMA_VERSION":           "bridge.audit.v1",
		"AUDIT_LOG_RAW_KEYS":             "yes",
		"AUTO_PROVISION_DEV":             "1",
		"IMMUTABLE_AUDIT_RETENTION_DAYS": "90",
		"WORKLOAD_SA_EMAIL":              "svc@env-proj.iam.gserviceaccount.com",
		"WORKFORCE_IDENTITY_POOL_ID":     "wf-pool",
		"WORKLOAD_IDENTITY_POOL_ID":      "wl-pool",
		"WORKFORCE_PRINCIPAL_SET":        "principalSet://...",
		"OIDC_JWKS_URI":                  "https://issuer.example/.well-known/jwks.json",
		"OIDC_ISSUER":                    "https://issuer.example",
		"STS_SESSION_KMS_KEY_ID":         "projects/p/locations/l/keyRings/r/cryptoKeys/k",
		"DIRECT_PATH_ENABLED":            "true",
	}
	envCfg, err := core.LoadStage2SDKConfigFromEnv(func(k string) string { return envMap[k] })
	if err != nil {
		t.Fatalf("LoadStage2SDKConfigFromEnv: %v", err)
	}
	if envCfg.BridgeSlug != "azure-eventgrid" || envCfg.ProjectID != "env-proj" || envCfg.Region != "europe-west1" ||
		envCfg.NamePrefix != "orders" || envCfg.BackendProfile != "pubsub" || envCfg.AuditProfile != "compliance_strict" ||
		!envCfg.AuditLogRawKeys || !envCfg.AutoProvisionDev || envCfg.ImmutableAuditRetentionDays != 90 ||
		envCfg.WorkloadSAEmail != "svc@env-proj.iam.gserviceaccount.com" || !envCfg.DirectPathEnabled {
		t.Fatalf("unexpected envCfg: %+v", envCfg)
	}

	jsonEnvCfg, err := core.LoadStage2SDKConfigFromEnv(func(k string) string {
		if k == "STAGE2_SDK_CONFIG_JSON" {
			return `{"bridge_slug":"workflows-stepfunctions","project_id":"json-env-proj","direct_path_enabled":true}`
		}
		return ""
	})
	if err != nil {
		t.Fatalf("LoadStage2SDKConfigFromEnv JSON: %v", err)
	}
	if jsonEnvCfg.BridgeSlug != "workflows-stepfunctions" || jsonEnvCfg.ProjectID != "json-env-proj" ||
		jsonEnvCfg.Region != "us-central1" || !jsonEnvCfg.DirectPathEnabled {
		t.Fatalf("unexpected jsonEnvCfg: %+v", jsonEnvCfg)
	}

	if _, err := core.LoadStage2SDKConfigFromEnv(func(k string) string {
		if k == "STAGE2_SDK_CONFIG_JSON" {
			return `{bad-json`
		}
		return ""
	}); err == nil {
		t.Fatal("expected error for invalid STAGE2_SDK_CONFIG_JSON")
	}
}

func TestStage2EnvelopeNativeAndAudit(t *testing.T) {
	native := &fakeNativeClient{id: "pubsub-publisher"}
	cfg := core.DefaultStage2SDKConfig("aws-eventbridge")
	cfg.ProjectID = "demo-project"
	cfg.SchemaMode = string(core.StrictEnvelope)
	cfg.GCPResourceIDs = map[string]string{"bus": "default-bus"}

	env, err := core.NewStage2Envelope(native, cfg)
	if err != nil {
		t.Fatalf("NewStage2Envelope: %v", err)
	}
	if env.Native() != native {
		t.Fatal("Native() did not preserve pointer identity")
	}
	if env.SchemaMode() != core.StrictEnvelope {
		t.Fatalf("SchemaMode = %q, want STRICT_ENVELOPE", env.SchemaMode())
	}
	if env.Config.GCPResourceIDs["bus"] != "default-bus" {
		t.Fatalf("unexpected Config.GCPResourceIDs: %+v", env.Config.GCPResourceIDs)
	}

	ctx := core.WithAuditActor(context.Background(), core.AuditActor{
		Actor:  "user:alice@example.com",
		Reason: "stage2-core-test",
	})
	out, err := core.InvokeWithAudit(ctx, env, "PutEvents", "trace-1", func(n *fakeNativeClient, h core.AuditHeaders) (string, error) {
		return n.id + ":" + h.RequestReason, nil
	})
	if err != nil {
		t.Fatalf("InvokeWithAudit: %v", err)
	}
	if !strings.Contains(out, "pubsub-publisher:actor=user:alice@example.com") {
		t.Fatalf("unexpected InvokeWithAudit output: %q", out)
	}

	bound := env.WithBoundAuditActor(core.AuditActor{Actor: "bound@example.com", Reason: "bound"})
	hdrs := bound.AuditHeaders(context.Background(), core.AuditHeaderOptions{SrcOp: "Publish"})
	if !strings.Contains(hdrs.RequestReason, "actor=bound@example.com") {
		t.Fatalf("unexpected bound AuditHeaders: %q", hdrs.RequestReason)
	}
}
