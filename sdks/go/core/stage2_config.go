package core

import (
	"context"
	"encoding/json"
	"os"
	"strconv"
	"strings"
)

// Stage2SDKConfig mirrors terraform/modules/_shared locals.stage2_sdk_config.
type Stage2SDKConfig struct {
	BridgeSlug                  string            `json:"bridge_slug"`
	ProjectID                   string            `json:"project_id"`
	Region                      string            `json:"region"`
	NamePrefix                  string            `json:"name_prefix"`
	BackendProfile              string            `json:"backend_profile"`
	SchemaMode                  string            `json:"schema_mode"`
	AuthMode                    string            `json:"auth_mode"`
	AuditProfile                string            `json:"audit_profile"`
	AuditSchemaVersion          string            `json:"audit_schema_version"`
	AuditLogRawKeys             bool              `json:"audit_log_raw_keys"`
	AutoProvisionDev            bool              `json:"auto_provision_dev"`
	ImmutableAuditRetentionDays int               `json:"immutable_audit_retention_days"`
	WorkloadSAEmail             string            `json:"workload_sa_email"`
	WorkforceIdentityPoolID     string            `json:"workforce_identity_pool_id"`
	WorkloadIdentityPoolID      string            `json:"workload_identity_pool_id"`
	WorkforcePrincipalSet       string            `json:"workforce_principal_set"`
	OIDCJWKSURI                 string            `json:"oidc_jwks_uri"`
	OIDCIssuer                  string            `json:"oidc_issuer"`
	STSSessionKMSKeyID          string            `json:"sts_session_kms_key_id"`
	DirectPathEnabled           bool              `json:"direct_path_enabled"`
	GCPResourceIDs              map[string]string `json:"gcp_resource_ids"`
	Labels                      map[string]string `json:"labels"`
	Extra                       map[string]any    `json:"extra"`
}

// DefaultStage2SDKConfig returns default Stage 2 configuration values.
func DefaultStage2SDKConfig(bridgeSlug ...string) Stage2SDKConfig {
	slug := ""
	if len(bridgeSlug) > 0 {
		slug = bridgeSlug[0]
	}
	return Stage2SDKConfig{
		BridgeSlug:                  slug,
		Region:                      "us-central1",
		SchemaMode:                  string(BilingualNative),
		AuthMode:                    string(AuthModeFederatedPrincipal),
		AuditProfile:                string(AuditProfileMutationsAndDenials),
		AuditSchemaVersion:          AuditSchemaVersionV1,
		ImmutableAuditRetentionDays: 365,
	}
}

// LoadStage2SDKConfigFromJSON decodes stage2_sdk_config JSON bytes onto DefaultStage2SDKConfig.
func LoadStage2SDKConfigFromJSON(raw []byte) (Stage2SDKConfig, error) {
	cfg := DefaultStage2SDKConfig()
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return Stage2SDKConfig{}, err
	}
	return cfg, nil
}

// LoadStage2SDKConfigFromFile decodes stage2_sdk_config JSON from disk.
func LoadStage2SDKConfigFromFile(path string) (Stage2SDKConfig, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Stage2SDKConfig{}, err
	}
	return LoadStage2SDKConfigFromJSON(raw)
}

// LoadStage2SDKConfigFromEnv loads Stage2SDKConfig from STAGE2_SDK_CONFIG_JSON or env vars.
func LoadStage2SDKConfigFromEnv(lookup func(string) string) (Stage2SDKConfig, error) {
	if lookup == nil {
		lookup = os.Getenv
	}
	if raw := strings.TrimSpace(lookup("STAGE2_SDK_CONFIG_JSON")); raw != "" {
		return LoadStage2SDKConfigFromJSON([]byte(raw))
	}
	cfg := DefaultStage2SDKConfig()
	if v := lookup("BRIDGE_SLUG"); v != "" {
		cfg.BridgeSlug = v
	}
	cfg.ProjectID = lookup("GCP_PROJECT_ID")
	if v := lookup("GCP_REGION"); v != "" {
		cfg.Region = v
	}
	cfg.NamePrefix = lookup("NAME_PREFIX")
	cfg.BackendProfile = lookup("BACKEND_PROFILE")
	if v := lookup("SCHEMA_MODE"); v != "" {
		cfg.SchemaMode = v
	}
	if v := lookup("AUTH_MODE"); v != "" {
		cfg.AuthMode = v
	}
	if v := lookup("AUDIT_PROFILE"); v != "" {
		cfg.AuditProfile = v
	}
	if v := lookup("AUDIT_SCHEMA_VERSION"); v != "" {
		cfg.AuditSchemaVersion = v
	}
	cfg.AuditLogRawKeys = parseStage2EnvBool(lookup("AUDIT_LOG_RAW_KEYS"))
	cfg.AutoProvisionDev = parseStage2EnvBool(lookup("AUTO_PROVISION_DEV"))
	if v := strings.TrimSpace(lookup("IMMUTABLE_AUDIT_RETENTION_DAYS")); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.ImmutableAuditRetentionDays = n
		}
	}
	cfg.WorkloadSAEmail = lookup("WORKLOAD_SA_EMAIL")
	cfg.WorkforceIdentityPoolID = lookup("WORKFORCE_IDENTITY_POOL_ID")
	cfg.WorkloadIdentityPoolID = lookup("WORKLOAD_IDENTITY_POOL_ID")
	cfg.WorkforcePrincipalSet = lookup("WORKFORCE_PRINCIPAL_SET")
	cfg.OIDCJWKSURI = lookup("OIDC_JWKS_URI")
	cfg.OIDCIssuer = lookup("OIDC_ISSUER")
	cfg.STSSessionKMSKeyID = lookup("STS_SESSION_KMS_KEY_ID")
	cfg.DirectPathEnabled = parseStage2EnvBool(lookup("DIRECT_PATH_ENABLED"))
	return cfg, nil
}

func parseStage2EnvBool(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

// Stage2Envelope wraps BridgeClient with Stage2SDKConfig for Stage 1 -> Stage 3 graduation
// or generic Stage 2 native GCP client configuration and audit attribution.
type Stage2Envelope[TNative any] struct {
	*BridgeClient[TNative]
	Config Stage2SDKConfig
}

// NewStage2Envelope constructs a typed Stage 2 envelope wrapping nativeClient with cfg.
func NewStage2Envelope[TNative any](nativeClient TNative, cfg Stage2SDKConfig, opts ...ClientOption) (*Stage2Envelope[TNative], error) {
	if cfg.SchemaMode == "" {
		cfg.SchemaMode = string(BilingualNative)
	}
	baseOpts := append([]ClientOption{WithSchemaModeString(cfg.SchemaMode)}, opts...)
	base, err := NewBridgeClient(nativeClient, baseOpts...)
	if err != nil {
		return nil, err
	}
	return &Stage2Envelope[TNative]{
		BridgeClient: base,
		Config:       cfg,
	}, nil
}

// WithBoundAuditActor returns an immutable Stage2Envelope view sharing Native() and Config
// with actor pinned as its bound AuditActor.
func (e *Stage2Envelope[TNative]) WithBoundAuditActor(actor AuditActor) *Stage2Envelope[TNative] {
	return &Stage2Envelope[TNative]{
		BridgeClient: e.BridgeClient.WithBoundAuditActor(actor),
		Config:       e.Config,
	}
}

// AuditEnvelopeClient captures BridgeClient and Stage2Envelope capabilities for InvokeWithAudit.
type AuditEnvelopeClient[TNative any] interface {
	Native() TNative
	AuditHeaders(ctx context.Context, opts AuditHeaderOptions) AuditHeaders
}

// InvokeWithAudit builds Layers 2–3 GCP audit headers from client and invokes fn with client.Native().
func InvokeWithAudit[TNative any, TResult any](
	ctx context.Context,
	client AuditEnvelopeClient[TNative],
	operation string,
	traceID string,
	fn func(TNative, AuditHeaders) (TResult, error),
) (TResult, error) {
	headers := client.AuditHeaders(ctx, AuditHeaderOptions{
		SrcOp:   operation,
		TraceID: traceID,
	})
	return fn(client.Native(), headers)
}
