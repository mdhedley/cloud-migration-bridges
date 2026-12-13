package doctor

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/manifests"
)

// Status represents a single stage or overall doctor verdict.
type Status string

const (
	StatusPass Status = "PASS"
	StatusWarn Status = "WARN"
	StatusFail Status = "FAIL"
)

// Stage2Config models stage2_sdk_config.json emitted by terraform/modules/_shared.
type Stage2Config struct {
	BridgeSlug              string         `json:"bridge_slug"`
	ProjectID               string         `json:"project_id"`
	Region                  string         `json:"region"`
	NamePrefix              string         `json:"name_prefix"`
	BackendProfile          string         `json:"backend_profile"`
	SchemaMode              string         `json:"schema_mode"`
	AuthMode                string         `json:"auth_mode"`
	AuditProfile            string         `json:"audit_profile"`
	AuditLogBucket          string         `json:"audit_log_bucket,omitempty"`
	AuditLogSink            string         `json:"audit_log_sink,omitempty"`
	WorkloadSAEmail         string         `json:"workload_sa_email"`
	WorkforceIdentityPoolID string         `json:"workforce_identity_pool_id"`
	WorkloadIdentityPoolID  string         `json:"workload_identity_pool_id"`
	WorkforcePrincipalSet   string         `json:"workforce_principal_set"`
	OIDCJWKSURI             string         `json:"oidc_jwks_uri"`
	OIDCIssuer              string         `json:"oidc_issuer"`
	STSSessionKMSKeyID      string         `json:"sts_session_kms_key_id"`
	DirectPathEnabled       bool           `json:"direct_path_enabled"`
	GCPResourceIDs          map[string]any `json:"gcp_resource_ids"`
	Extra                   map[string]any `json:"extra,omitempty"`
}

// Options configures the 6-stage doctor pre-flight pipeline.
type Options struct {
	BridgeSlug       string
	BridgeURL        string
	ConfigPath       string
	ManifestsDir     string
	Strict           bool
	HTTPClient       *http.Client
	MockGCPEndpoint  string
	MetadataEndpoint string
	IAMEndpoint      string
	LoggingEndpoint  string
	STSEndpoint      string
	KMSEndpoint      string
	ResourceEndpoint string
}

// StageResult holds the outcome of one verification stage.
type StageResult struct {
	Stage   int      `json:"stage"`
	Name    string   `json:"name"`
	Status  Status   `json:"status"`
	Summary string   `json:"summary"`
	Details []string `json:"details,omitempty"`
}

// Report is the deterministic output of Run.
type Report struct {
	BridgeSlug    string        `json:"bridgeSlug"`
	BridgeURL     string        `json:"bridgeUrl"`
	ConfigPath    string        `json:"configPath"`
	Strict        bool          `json:"strict"`
	OverallStatus Status        `json:"overallStatus"`
	ExitCode      int           `json:"exitCode"`
	Stages        []StageResult `json:"stages"`
}

type resolvedEndpoints struct {
	metadata string
	iam      string
	logging  string
	sts      string
	kms      string
	resource string
}

// Run executes the 6-stage pre-flight verification pipeline.
func Run(ctx context.Context, opts Options) (*Report, error) {
	if strings.TrimSpace(opts.BridgeURL) == "" {
		return nil, fmt.Errorf("--bridge-url is required")
	}
	u, err := url.Parse(strings.TrimSpace(opts.BridgeURL))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("invalid --bridge-url %q (expected http:// or https:// URL)", opts.BridgeURL)
	}
	if strings.TrimSpace(opts.ConfigPath) == "" {
		return nil, fmt.Errorf("--config is required")
	}

	rawCfg, err := os.ReadFile(opts.ConfigPath)
	if err != nil {
		return nil, fmt.Errorf("read config %q: %w", opts.ConfigPath, err)
	}
	var cfg Stage2Config
	if err := json.Unmarshal(rawCfg, &cfg); err != nil {
		return nil, fmt.Errorf("parse config %q: %w", opts.ConfigPath, err)
	}

	bridgeSlug := strings.TrimSpace(opts.BridgeSlug)
	if bridgeSlug == "" {
		bridgeSlug = strings.TrimSpace(cfg.BridgeSlug)
	}
	if bridgeSlug == "" {
		return nil, fmt.Errorf("--bridge is required (or must be set in config bridge_slug)")
	}

	ms, err := manifests.Load(opts.ManifestsDir, opts.ConfigPath)
	if err != nil {
		return nil, fmt.Errorf("load manifests: %w", err)
	}
	manifest := findManifestForBridge(ms, bridgeSlug)

	eps := resolveEndpoints(opts)
	client := newGCPAuthClient(opts.HTTPClient, eps.metadata)

	stages := []StageResult{
		checkStage1Sidecar(ctx, client, strings.TrimRight(opts.BridgeURL, "/")),
		checkStage2Identity(ctx, client, cfg, eps),
		checkStage3KMS(ctx, client, cfg, eps),
		checkStage4IAM(ctx, client, bridgeSlug, cfg, manifest, eps),
		checkStage5Resources(ctx, client, bridgeSlug, cfg, eps),
		checkStage6AuditSink(ctx, client, cfg, eps),
	}

	overall := StatusPass
	exitCode := 0
	hasWarn := false
	hasFail := false
	for _, st := range stages {
		switch st.Status {
		case StatusFail:
			hasFail = true
		case StatusWarn:
			hasWarn = true
		}
	}
	switch {
	case hasFail:
		overall = StatusFail
		exitCode = 1
	case hasWarn && opts.Strict:
		overall = StatusFail
		exitCode = 1
	case hasWarn:
		overall = StatusWarn
		exitCode = 2
	}

	return &Report{
		BridgeSlug:    bridgeSlug,
		BridgeURL:     strings.TrimRight(opts.BridgeURL, "/"),
		ConfigPath:    opts.ConfigPath,
		Strict:        opts.Strict,
		OverallStatus: overall,
		ExitCode:      exitCode,
		Stages:        stages,
	}, nil
}

func resolveEndpoints(opts Options) resolvedEndpoints {
	mock := firstNonEmpty(opts.MockGCPEndpoint, os.Getenv("MOCKGCP_ENDPOINT"))
	mock = strings.TrimRight(mock, "/")

	meta := firstNonEmpty(opts.MetadataEndpoint, os.Getenv("GOOGLE_METADATA_ENDPOINT"), "http://metadata.google.internal")
	iam := firstNonEmpty(opts.IAMEndpoint, os.Getenv("GCP_IAM_ENDPOINT"), mock)
	logging := firstNonEmpty(opts.LoggingEndpoint, os.Getenv("GCP_LOGGING_ENDPOINT"), mock, "https://logging.googleapis.com")
	sts := firstNonEmpty(opts.STSEndpoint, os.Getenv("GCP_STS_ENDPOINT"), mock, "https://sts.googleapis.com")
	kms := firstNonEmpty(opts.KMSEndpoint, os.Getenv("GCP_KMS_ENDPOINT"), mock, "https://cloudkms.googleapis.com")
	res := firstNonEmpty(opts.ResourceEndpoint, os.Getenv("GCP_RESOURCE_ENDPOINT"), mock)

	return resolvedEndpoints{
		metadata: strings.TrimRight(meta, "/"),
		iam:      strings.TrimRight(iam, "/"),
		logging:  strings.TrimRight(logging, "/"),
		sts:      strings.TrimRight(sts, "/"),
		kms:      strings.TrimRight(kms, "/"),
		resource: strings.TrimRight(res, "/"),
	}
}

func checkStage1Sidecar(ctx context.Context, client *http.Client, baseURL string) StageResult {
	res := StageResult{Stage: 1, Name: "Sidecar Liveness, Readiness & Metrics"}
	var errs []string

	if code, _, err := httpGet(ctx, client, baseURL+"/healthz/live", nil); err != nil {
		errs = append(errs, fmt.Sprintf("GET /healthz/live failed: %v", err))
	} else if code != http.StatusOK {
		errs = append(errs, fmt.Sprintf("GET /healthz/live returned HTTP %d (expected 200)", code))
	}

	if code, _, err := httpGet(ctx, client, baseURL+"/healthz/ready", nil); err != nil {
		errs = append(errs, fmt.Sprintf("GET /healthz/ready failed: %v", err))
	} else if code != http.StatusOK {
		errs = append(errs, fmt.Sprintf("GET /healthz/ready returned HTTP %d (expected 200)", code))
	}

	if code, body, err := httpGet(ctx, client, baseURL+"/metrics", nil); err != nil {
		errs = append(errs, fmt.Sprintf("GET /metrics failed: %v", err))
	} else if code != http.StatusOK {
		errs = append(errs, fmt.Sprintf("GET /metrics returned HTTP %d (expected 200)", code))
	} else if !strings.Contains(string(body), "gcp_bridge_requests_total") {
		errs = append(errs, "GET /metrics response missing mandatory metric gcp_bridge_requests_total")
	}

	if len(errs) > 0 {
		res.Status = StatusFail
		res.Summary = fmt.Sprintf("sidecar health/metrics check failed (%d error(s))", len(errs))
		res.Details = errs
		return res
	}
	res.Status = StatusPass
	res.Summary = "sidecar /healthz/live (200), /healthz/ready (200), and /metrics (gcp_bridge_requests_total) passed"
	return res
}

func checkStage2Identity(ctx context.Context, client *http.Client, cfg Stage2Config, eps resolvedEndpoints) StageResult {
	res := StageResult{Stage: 2, Name: "ADC & Identity Federation"}
	var details []string
	var warns []string
	var fails []string

	// 1. Check ADC file or metadata server token.
	credOK := false
	if gac := strings.TrimSpace(os.Getenv("GOOGLE_APPLICATION_CREDENTIALS")); gac != "" {
		raw, err := os.ReadFile(gac)
		if err != nil {
			fails = append(fails, fmt.Sprintf("GOOGLE_APPLICATION_CREDENTIALS %q unreadable: %v", gac, err))
		} else if !json.Valid(raw) {
			fails = append(fails, fmt.Sprintf("GOOGLE_APPLICATION_CREDENTIALS %q is not valid JSON", gac))
		} else {
			credOK = true
			details = append(details, fmt.Sprintf("GOOGLE_APPLICATION_CREDENTIALS loaded from %s", gac))
		}
	} else if adcPath := gcloudADCPath(); adcPath != "" {
		if raw, err := os.ReadFile(adcPath); err == nil && json.Valid(raw) {
			credOK = true
			details = append(details, "ADC file present at "+adcPath)
		}
	}

	if !credOK && len(fails) == 0 {
		hdrs := map[string]string{"Metadata-Flavor": "Google"}
		code, body, err := httpGet(ctx, client, eps.metadata+"/computeMetadata/v1/instance/service-accounts/default/token", hdrs)
		if err == nil && code == http.StatusOK {
			var tok map[string]any
			if json.Unmarshal(body, &tok) == nil && tok["access_token"] != nil {
				credOK = true
				details = append(details, "metadata server ADC token endpoint reachable")
			}
		}
		if !credOK {
			if strings.EqualFold(strings.TrimSpace(cfg.AuthMode), "WORKLOAD_PASSTHROUGH") {
				warns = append(warns, "no ADC file or metadata server token reachable")
			} else {
				fails = append(fails, fmt.Sprintf("no ADC credentials found and metadata token check failed (%s)", eps.metadata))
			}
		}
	}

	// 2. Identity federation checks for FEDERATED_PRINCIPAL.
	if strings.EqualFold(strings.TrimSpace(cfg.AuthMode), "FEDERATED_PRINCIPAL") {
		if strings.TrimSpace(cfg.WorkforceIdentityPoolID) == "" && strings.TrimSpace(cfg.WorkloadIdentityPoolID) == "" {
			warns = append(warns, "FEDERATED_PRINCIPAL configured without workforce_identity_pool_id or workload_identity_pool_id")
		} else {
			details = append(details, "identity pool configured")
		}

		if jwksURI := strings.TrimSpace(cfg.OIDCJWKSURI); jwksURI != "" {
			jwksURL, parseErr := url.Parse(jwksURI)
			if parseErr != nil || (jwksURL.Scheme != "https" && !isLoopbackHost(jwksURL.Hostname())) {
				fails = append(fails, fmt.Sprintf("oidc_jwks_uri %q must use https (or loopback for testing)", jwksURI))
			} else {
				code, body, err := httpGet(ctx, client, jwksURI, nil)
				if err != nil {
					fails = append(fails, fmt.Sprintf("GET oidc_jwks_uri %q failed: %v", jwksURI, err))
				} else if code != http.StatusOK {
					fails = append(fails, fmt.Sprintf("GET oidc_jwks_uri %q returned HTTP %d", jwksURI, code))
				} else {
					var doc struct {
						Keys []map[string]any `json:"keys"`
					}
					if err := json.Unmarshal(body, &doc); err != nil || len(doc.Keys) == 0 {
						fails = append(fails, fmt.Sprintf("oidc_jwks_uri %q returned invalid or empty JWKS keys array", jwksURI))
					} else {
						details = append(details, fmt.Sprintf("OIDC JWKS verified (%d key(s))", len(doc.Keys)))
					}
				}
			}
		}

		// Verify STS /v1/token reachability.
		stsURL := eps.sts + "/v1/token"
		code, body, err := httpPostJSON(ctx, client, stsURL, map[string]any{
			"grantType": "urn:ietf:params:oauth:grant-type:token-exchange",
		})
		if err != nil {
			fails = append(fails, fmt.Sprintf("STS endpoint %s unreachable: %v", stsURL, err))
		} else if code == http.StatusOK || (code == http.StatusBadRequest && strings.Contains(string(body), "invalid_request")) {
			details = append(details, fmt.Sprintf("STS /v1/token reachable at %s (HTTP %d)", stsURL, code))
		} else {
			fails = append(fails, fmt.Sprintf("STS endpoint %s returned unexpected HTTP %d", stsURL, code))
		}
	}

	res.Details = append(details, append(warns, fails...)...)
	switch {
	case len(fails) > 0:
		res.Status = StatusFail
		res.Summary = strings.Join(fails, "; ")
	case len(warns) > 0:
		res.Status = StatusWarn
		res.Summary = strings.Join(warns, "; ")
	default:
		res.Status = StatusPass
		res.Summary = "ADC and identity federation checks passed"
	}
	return res
}

func checkStage3KMS(ctx context.Context, client *http.Client, cfg Stage2Config, eps resolvedEndpoints) StageResult {
	res := StageResult{Stage: 3, Name: "KMS Session Sealer AEAD Round-Trip"}
	if !strings.EqualFold(strings.TrimSpace(cfg.AuthMode), "FEDERATED_PRINCIPAL") || strings.TrimSpace(cfg.STSSessionKMSKeyID) == "" {
		res.Status = StatusPass
		res.Summary = "skipped (not required for current auth_mode / sts_session_kms_key_id)"
		return res
	}

	keyPath := strings.TrimPrefix(strings.TrimSpace(cfg.STSSessionKMSKeyID), "/")
	escapedKeyPath := escapeResourcePath(keyPath)
	probe := []byte("0123456789abcdef") // 16-byte AEAD round-trip probe
	probeB64 := base64.StdEncoding.EncodeToString(probe)

	encURL := fmt.Sprintf("%s/v1/%s:encrypt", eps.kms, escapedKeyPath)
	code, body, err := httpPostJSON(ctx, client, encURL, map[string]any{
		"plaintext": probeB64,
	})
	if err != nil {
		res.Status = StatusFail
		res.Summary = fmt.Sprintf("KMS encrypt failed: %v", err)
		return res
	}
	if code != http.StatusOK {
		res.Status = StatusFail
		res.Summary = fmt.Sprintf("KMS encrypt returned HTTP %d: %s", code, strings.TrimSpace(string(body)))
		return res
	}
	var encResp struct {
		Ciphertext string `json:"ciphertext"`
	}
	if err := json.Unmarshal(body, &encResp); err != nil || strings.TrimSpace(encResp.Ciphertext) == "" {
		res.Status = StatusFail
		res.Summary = "KMS encrypt response missing ciphertext"
		return res
	}

	decURL := fmt.Sprintf("%s/v1/%s:decrypt", eps.kms, escapedKeyPath)
	code, body, err = httpPostJSON(ctx, client, decURL, map[string]any{
		"ciphertext": encResp.Ciphertext,
	})
	if err != nil {
		res.Status = StatusFail
		res.Summary = fmt.Sprintf("KMS decrypt failed: %v", err)
		return res
	}
	if code != http.StatusOK {
		res.Status = StatusFail
		res.Summary = fmt.Sprintf("KMS decrypt returned HTTP %d: %s", code, strings.TrimSpace(string(body)))
		return res
	}
	var decResp struct {
		Plaintext string `json:"plaintext"`
	}
	if err := json.Unmarshal(body, &decResp); err != nil {
		res.Status = StatusFail
		res.Summary = fmt.Sprintf("decode KMS decrypt response: %v", err)
		return res
	}
	got, err := base64.StdEncoding.DecodeString(decResp.Plaintext)
	if err != nil || !bytes.Equal(got, probe) {
		res.Status = StatusFail
		res.Summary = "KMS AEAD round-trip plaintext mismatch"
		return res
	}

	res.Status = StatusPass
	res.Summary = fmt.Sprintf("KMS AEAD 16-byte encrypt/decrypt round-trip verified on %s", keyPath)
	return res
}

func checkStage4IAM(ctx context.Context, client *http.Client, bridgeSlug string, cfg Stage2Config, m *manifests.Manifest, eps resolvedEndpoints) StageResult {
	res := StageResult{Stage: 4, Name: "Least-Privilege IAM Dry-Run"}
	resources := flattenResources(cfg.GCPResourceIDs)
	if len(resources) == 0 {
		res.Status = StatusWarn
		res.Summary = "no gcp_resource_ids configured for :testIamPermissions dry-run"
		return res
	}

	manifestRoles := manifestRolesForProfile(m, cfg.BackendProfile)
	var details []string
	var fails []string

	for _, entry := range resources {
		normalizedID := normalizeResourceID(cfg.ProjectID, entry.key, entry.id)
		perms := requiredPermissionsForResource(bridgeSlug, entry.key, normalizedID, manifestRoles)
		if len(perms) == 0 {
			fails = append(fails, fmt.Sprintf("%s (%s): empty required permissions set", entry.key, normalizedID))
			continue
		}
		method, iamURL := testIAMPermissionsRequest(eps.iam, cfg.ProjectID, entry.key, normalizedID, perms)
		var (
			code int
			body []byte
			err  error
		)
		if method == http.MethodGet {
			code, body, err = httpGet(ctx, client, iamURL, nil)
		} else {
			code, body, err = httpPostJSON(ctx, client, iamURL, map[string]any{
				"permissions": perms,
			})
		}
		if err != nil {
			fails = append(fails, fmt.Sprintf("%s (%s): request error: %v", entry.key, normalizedID, err))
			continue
		}
		if code != http.StatusOK {
			fails = append(fails, fmt.Sprintf("%s (%s): HTTP %d from %s", entry.key, normalizedID, code, iamURL))
			continue
		}
		var iamResp struct {
			Permissions []string `json:"permissions"`
		}
		if err := json.Unmarshal(body, &iamResp); err != nil {
			fails = append(fails, fmt.Sprintf("%s (%s): invalid IAM response JSON: %v", entry.key, normalizedID, err))
			continue
		}
		granted := make(map[string]bool, len(iamResp.Permissions))
		for _, p := range iamResp.Permissions {
			if trimmed := strings.TrimSpace(p); trimmed != "" {
				granted[trimmed] = true
			}
		}
		if len(granted) == 0 {
			missing := append([]string(nil), perms...)
			sort.Strings(missing)
			fails = append(fails, fmt.Sprintf("%s (%s): empty granted permissions set (missing permissions [%s])", entry.key, normalizedID, strings.Join(missing, ", ")))
			continue
		}
		var missing []string
		for _, reqPerm := range perms {
			if !granted[reqPerm] {
				missing = append(missing, reqPerm)
			}
		}
		if len(missing) > 0 {
			sort.Strings(missing)
			fails = append(fails, fmt.Sprintf("%s (%s): missing permissions [%s]", entry.key, normalizedID, strings.Join(missing, ", ")))
		} else {
			details = append(details, fmt.Sprintf("%s: %d/%d permissions verified", entry.key, len(perms), len(perms)))
		}
	}

	res.Details = append(details, fails...)
	if len(fails) > 0 {
		res.Status = StatusFail
		res.Summary = fmt.Sprintf("IAM dry-run failed on %d resource(s)", len(fails))
		return res
	}
	res.Status = StatusPass
	res.Summary = fmt.Sprintf("least-privilege IAM verified across %d resource(s)", len(resources))
	return res
}

func checkStage5Resources(ctx context.Context, client *http.Client, bridgeSlug string, cfg Stage2Config, eps resolvedEndpoints) StageResult {
	res := StageResult{Stage: 5, Name: "Backing Resource Schema & Mode"}
	resources := flattenResources(cfg.GCPResourceIDs)
	if len(resources) == 0 {
		res.Status = StatusWarn
		res.Summary = "no gcp_resource_ids configured for resource metadata verification"
		return res
	}

	var details []string
	var warns []string
	var fails []string

	for _, entry := range resources {
		normalizedID := normalizeResourceID(cfg.ProjectID, entry.key, entry.id)
		metaURL := resourceMetadataURL(eps.resource, cfg.ProjectID, entry.key, normalizedID)
		code, body, err := httpGet(ctx, client, metaURL, nil)
		if err != nil {
			fails = append(fails, fmt.Sprintf("%s (%s): metadata GET error: %v", entry.key, normalizedID, err))
			continue
		}
		if code != http.StatusOK {
			fails = append(fails, fmt.Sprintf("%s (%s): metadata GET returned HTTP %d", entry.key, normalizedID, code))
			continue
		}

		var doc map[string]any
		if err := json.Unmarshal(body, &doc); err != nil {
			fails = append(fails, fmt.Sprintf("%s (%s): invalid metadata JSON: %v", entry.key, normalizedID, err))
			continue
		}

		kl := strings.ToLower(entry.key)
		il := strings.ToLower(normalizedID)
		switch {
		case strings.Contains(kl, "subscription") || strings.Contains(il, "/subscriptions/"):
			ordering, _ := doc["enableMessageOrdering"].(bool)
			needsOrdering := strings.Contains(kl, "fifo") ||
				strings.Contains(il, "fifo") ||
				strings.Contains(strings.ToLower(cfg.BackendProfile), "ordered")
			if needsOrdering && !ordering {
				fails = append(fails, fmt.Sprintf("%s (%s): Pub/Sub subscription enableMessageOrdering=false (required true for ordered/FIFO)", entry.key, normalizedID))
			} else {
				details = append(details, fmt.Sprintf("%s: Pub/Sub subscription verified (enableMessageOrdering=%v)", entry.key, ordering))
			}

		case isGCSBucketResource(entry.key, normalizedID):
			ublaEnabled := false
			if iamCfg, ok := doc["iamConfiguration"].(map[string]any); ok {
				if ubla, ok := iamCfg["uniformBucketLevelAccess"].(map[string]any); ok {
					ublaEnabled, _ = ubla["enabled"].(bool)
				}
			}
			if !ublaEnabled && (bridgeSlug == "aws-s3-advanced" || strings.Contains(strings.ToLower(cfg.BackendProfile), "ubla")) {
				warns = append(warns, fmt.Sprintf("%s (%s): GCS uniformBucketLevelAccess.enabled is false", entry.key, normalizedID))
			} else {
				details = append(details, fmt.Sprintf("%s: GCS bucket verified (uniformBucketLevelAccess=%v)", entry.key, ublaEnabled))
			}

		default:
			details = append(details, fmt.Sprintf("%s (%s): resource reachable", entry.key, normalizedID))
		}
	}

	res.Details = append(details, append(warns, fails...)...)
	switch {
	case len(fails) > 0:
		res.Status = StatusFail
		res.Summary = strings.Join(fails, "; ")
	case len(warns) > 0:
		res.Status = StatusWarn
		res.Summary = strings.Join(warns, "; ")
	default:
		res.Status = StatusPass
		res.Summary = fmt.Sprintf("verified %d backing resource(s)", len(resources))
	}
	return res
}

func checkStage6AuditSink(ctx context.Context, client *http.Client, cfg Stage2Config, eps resolvedEndpoints) StageResult {
	res := StageResult{Stage: 6, Name: "Audit Sink Verification"}
	if strings.EqualFold(strings.TrimSpace(cfg.AuditProfile), "minimal") {
		res.Status = StatusPass
		res.Summary = "skipped (audit_profile=minimal)"
		return res
	}

	sinkTarget := firstNonEmpty(
		cfg.AuditLogSink,
		cfg.AuditLogBucket,
		stringFromMap(cfg.Extra, "audit_log_sink"),
		stringFromMap(cfg.Extra, "audit_log_bucket"),
		stringFromMap(cfg.GCPResourceIDs, "audit_log_sink"),
		stringFromMap(cfg.GCPResourceIDs, "audit_log_bucket"),
	)
	if sinkTarget == "" {
		res.Status = StatusWarn
		res.Summary = fmt.Sprintf("audit_profile=%q requires an audit sink/bucket, but none is configured", cfg.AuditProfile)
		return res
	}

	probePath := strings.TrimPrefix(sinkTarget, "/")
	if !strings.HasPrefix(probePath, "projects/") && !strings.HasPrefix(probePath, "v2/") {
		proj := cfg.ProjectID
		if proj == "" {
			proj = "default"
		}
		if strings.Contains(strings.ToLower(sinkTarget), "bucket") || cfg.AuditLogBucket != "" {
			loc := cfg.Region
			if loc == "" {
				loc = "global"
			}
			probePath = fmt.Sprintf("projects/%s/locations/%s/buckets/%s", proj, loc, probePath)
		} else {
			probePath = fmt.Sprintf("projects/%s/sinks/%s", proj, probePath)
		}
	}
	probeURL := fmt.Sprintf("%s/v2/%s", eps.logging, escapeResourcePath(strings.TrimPrefix(probePath, "v2/")))
	code, _, err := httpGet(ctx, client, probeURL, nil)
	if err != nil {
		res.Status = StatusWarn
		res.Summary = fmt.Sprintf("audit sink %q unreachable via Logging API (%v)", sinkTarget, err)
		return res
	}
	if code == http.StatusOK {
		res.Status = StatusPass
		res.Summary = fmt.Sprintf("audit sink %q verified via Logging API", sinkTarget)
		return res
	}
	res.Status = StatusWarn
	res.Summary = fmt.Sprintf("audit sink %q check returned HTTP %d via Logging API", sinkTarget, code)
	return res
}

// Render formats the doctor Report as JSON or Markdown.
func Render(rep *Report, format string) ([]byte, error) {
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "json":
		b, err := json.MarshalIndent(rep, "", "  ")
		if err != nil {
			return nil, err
		}
		return append(b, '\n'), nil
	case "markdown", "md", "":
		return renderMarkdown(rep), nil
	default:
		return nil, fmt.Errorf("unsupported format %q (expected json or markdown)", format)
	}
}

func renderMarkdown(rep *Report) []byte {
	var buf bytes.Buffer
	buf.WriteString("# `bridge-compass` Pre-Cutover Doctor Report\n\n")
	fmt.Fprintf(&buf, "- **Bridge**: `%s`\n", rep.BridgeSlug)
	fmt.Fprintf(&buf, "- **Bridge URL**: `%s`\n", rep.BridgeURL)
	fmt.Fprintf(&buf, "- **Config**: `%s`\n", rep.ConfigPath)
	fmt.Fprintf(&buf, "- **Strict Mode**: `%v`\n", rep.Strict)
	fmt.Fprintf(&buf, "- **Overall Status**: `%s` (exit code `%d`)\n\n", rep.OverallStatus, rep.ExitCode)

	buf.WriteString("| Stage | Check | Status | Summary |\n")
	buf.WriteString("|---:|---|---|---|\n")
	for _, st := range rep.Stages {
		fmt.Fprintf(&buf, "| %d | %s | `%s` | %s |\n", st.Stage, st.Name, st.Status, st.Summary)
	}

	for _, st := range rep.Stages {
		if len(st.Details) == 0 {
			continue
		}
		fmt.Fprintf(&buf, "\n### Stage %d Details (%s)\n", st.Stage, st.Name)
		for _, d := range st.Details {
			fmt.Fprintf(&buf, "- %s\n", d)
		}
	}
	return buf.Bytes()
}

type resourceEntry struct {
	key string
	id  string
}

func flattenResources(m map[string]any) []resourceEntry {
	if len(m) == 0 {
		return nil
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		if strings.EqualFold(k, "audit_log_sink") || strings.EqualFold(k, "audit_log_bucket") {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var out []resourceEntry
	for _, k := range keys {
		switch v := m[k].(type) {
		case string:
			if strings.TrimSpace(v) != "" {
				out = append(out, resourceEntry{key: k, id: strings.TrimSpace(v)})
			}
		case []any:
			for _, elem := range v {
				if s, ok := elem.(string); ok && strings.TrimSpace(s) != "" {
					out = append(out, resourceEntry{key: k, id: strings.TrimSpace(s)})
				}
			}
		}
	}
	return out
}

func findManifestForBridge(ms []manifests.Manifest, slug string) *manifests.Manifest {
	norm := strings.ToLower(strings.TrimSpace(slug))
	for i := range ms {
		if strings.EqualFold(ms[i].BridgeID, norm) {
			return &ms[i]
		}
		for _, tf := range ms[i].TerraformModules {
			if strings.HasSuffix(strings.ToLower(tf), "/"+norm) {
				return &ms[i]
			}
		}
	}
	return nil
}

func manifestRolesForProfile(m *manifests.Manifest, profile string) []string {
	if m == nil {
		return nil
	}
	pLower := strings.ToLower(strings.TrimSpace(profile))
	if pLower != "" {
		for _, pp := range m.GCPTargets.PluggableProfiles {
			if strings.EqualFold(pp.ProfileID, pLower) || strings.Contains(strings.ToLower(pp.ProfileID), pLower) {
				return pp.LeastPrivilegeIAMRoles
			}
		}
	}
	return m.GCPTargets.DefaultProfile.LeastPrivilegeIAMRoles
}

var rolePermissionsMap = map[string][]string{
	"roles/datastore.user":                       {"datastore.entities.get", "datastore.entities.create", "datastore.entities.update", "datastore.entities.delete"},
	"roles/spanner.databaseUser":                 {"spanner.databases.select", "spanner.databases.write"},
	"roles/bigtable.user":                        {"bigtable.tables.readRows", "bigtable.tables.mutateRows"},
	"roles/pubsub.publisher":                     {"pubsub.topics.publish", "pubsub.topics.get"},
	"roles/pubsub.subscriber":                    {"pubsub.subscriptions.consume", "pubsub.subscriptions.get"},
	"roles/pubsub.viewer":                        {"pubsub.subscriptions.get"},
	"roles/storage.objectUser":                   {"storage.objects.get", "storage.objects.create", "storage.objects.delete", "storage.buckets.get"},
	"roles/secretmanager.secretAccessor":         {"secretmanager.versions.access"},
	"roles/cloudkms.cryptoKeyEncrypterDecrypter": {"cloudkms.cryptoKeyVersions.useToEncrypt", "cloudkms.cryptoKeyVersions.useToDecrypt"},
	"roles/workflows.invoker":                    {"workflows.executions.create", "workflows.executions.get"},
}

func requiredPermissionsForResource(bridgeSlug, key, id string, manifestRoles []string) []string {
	kl := strings.ToLower(key)
	il := strings.ToLower(id)

	var perms []string
	switch {
	case strings.Contains(kl, "firestore") || strings.Contains(il, "/databases/"):
		if strings.Contains(il, "/instances/") {
			perms = rolePermissionsMap["roles/spanner.databaseUser"]
		} else {
			perms = rolePermissionsMap["roles/datastore.user"]
		}
	case strings.Contains(kl, "spanner"):
		perms = rolePermissionsMap["roles/spanner.databaseUser"]
	case strings.Contains(kl, "bigtable"):
		perms = rolePermissionsMap["roles/bigtable.user"]
	case strings.Contains(kl, "subscription") || strings.Contains(il, "/subscriptions/"):
		perms = rolePermissionsMap["roles/pubsub.subscriber"]
	case strings.Contains(kl, "topic") || strings.Contains(il, "/topics/"):
		perms = rolePermissionsMap["roles/pubsub.publisher"]
	case isGCSBucketResource(key, id):
		perms = rolePermissionsMap["roles/storage.objectUser"]
	case strings.Contains(kl, "secret") || strings.Contains(il, "/secrets/"):
		perms = rolePermissionsMap["roles/secretmanager.secretAccessor"]
	case strings.Contains(kl, "kms") || strings.Contains(il, "/cryptokeys/") || strings.Contains(il, "/keyrings/"):
		perms = rolePermissionsMap["roles/cloudkms.cryptoKeyEncrypterDecrypter"]
	default:
		seen := make(map[string]bool)
		for _, role := range manifestRoles {
			for _, p := range rolePermissionsMap[role] {
				if !seen[p] {
					seen[p] = true
					perms = append(perms, p)
				}
			}
		}
		if len(perms) == 0 {
			_ = bridgeSlug
			perms = []string{"resourcemanager.projects.get"}
		}
	}
	out := append([]string(nil), perms...)
	sort.Strings(out)
	return out
}

func isGCSBucketResource(key, id string) bool {
	kl := strings.ToLower(key)
	il := strings.ToLower(id)
	return strings.Contains(kl, "bucket") ||
		strings.Contains(kl, "gcs") ||
		strings.Contains(il, "/b/") ||
		strings.Contains(il, "/buckets/") ||
		strings.HasPrefix(il, "gs://")
}

func extractBucketName(id string) string {
	s := strings.TrimSpace(id)
	s = strings.TrimPrefix(s, "gs://")
	s = strings.TrimPrefix(s, "/")
	s = strings.TrimRight(s, "/")
	for _, prefix := range []string{"storage/v1/b/", "b/"} {
		if strings.HasPrefix(s, prefix) {
			return strings.TrimPrefix(s, prefix)
		}
	}
	if strings.HasPrefix(s, "projects/") {
		if idx := strings.Index(s, "/buckets/"); idx >= 0 {
			return s[idx+len("/buckets/"):]
		}
	}
	return s
}

func escapePathSegment(seg string) string {
	switch seg {
	case ".":
		return "%2E"
	case "..":
		return "%2E%2E"
	default:
		return url.PathEscape(seg)
	}
}

func escapeResourcePath(raw string) string {
	trimmed := strings.TrimPrefix(strings.TrimSpace(raw), "/")
	if trimmed == "" {
		return ""
	}
	parts := strings.Split(trimmed, "/")
	escaped := make([]string, 0, len(parts))
	for _, seg := range parts {
		if seg == "" {
			continue
		}
		escaped = append(escaped, escapePathSegment(seg))
	}
	return strings.Join(escaped, "/")
}

func normalizeResourceID(projectID, key, id string) string {
	cleanID := strings.TrimPrefix(strings.TrimSpace(id), "/")
	if cleanID == "" {
		return ""
	}
	if !strings.Contains(strings.ToLower(key), "spanner") {
		return cleanID
	}
	return normalizeSpannerResourceID(projectID, key, cleanID)
}

func normalizeSpannerResourceID(projectID, key, cleanID string) string {
	if strings.HasPrefix(cleanID, "projects/") {
		return cleanID
	}
	parts := strings.Split(cleanID, "/")
	proj := strings.TrimSpace(projectID)
	if strings.Contains(strings.ToLower(key), "database") {
		switch len(parts) {
		case 3:
			if parts[0] != "" && parts[1] != "" && parts[2] != "" {
				return fmt.Sprintf("projects/%s/instances/%s/databases/%s", parts[0], parts[1], parts[2])
			}
		case 2:
			if proj != "" && parts[0] != "" && parts[1] != "" {
				return fmt.Sprintf("projects/%s/instances/%s/databases/%s", proj, parts[0], parts[1])
			}
		}
		return cleanID
	}
	switch len(parts) {
	case 3:
		if parts[0] != "" && parts[1] != "" && parts[2] != "" {
			return fmt.Sprintf("projects/%s/instances/%s/databases/%s", parts[0], parts[1], parts[2])
		}
	case 2:
		if parts[0] != "" && parts[1] != "" {
			return fmt.Sprintf("projects/%s/instances/%s", parts[0], parts[1])
		}
	case 1:
		if proj != "" && parts[0] != "" {
			return fmt.Sprintf("projects/%s/instances/%s", proj, parts[0])
		}
	}
	return cleanID
}

func gcpResourceServiceRoute(key, normalizedID string, includeFirestore bool) (host, version string) {
	kl := strings.ToLower(key)
	il := strings.ToLower(normalizedID)
	switch {
	case strings.Contains(kl, "subscription") || strings.Contains(kl, "topic") || strings.Contains(il, "/subscriptions/") || strings.Contains(il, "/topics/"):
		return "pubsub.googleapis.com", "v1"
	case strings.Contains(kl, "bigtable") || strings.Contains(il, "/tables/"):
		return "bigtableadmin.googleapis.com", "v2"
	case strings.Contains(kl, "spanner") || (strings.Contains(il, "/instances/") && strings.Contains(il, "/databases/")):
		return "spanner.googleapis.com", "v1"
	case strings.Contains(kl, "secret") || strings.Contains(il, "/secrets/"):
		return "secretmanager.googleapis.com", "v1"
	case strings.Contains(kl, "kms") || strings.Contains(il, "/cryptokeys/") || strings.Contains(il, "/keyrings/"):
		return "cloudkms.googleapis.com", "v1"
	case includeFirestore && (strings.Contains(kl, "firestore") || strings.Contains(il, "/databases/")):
		return "firestore.googleapis.com", "v1"
	default:
		return "cloudresourcemanager.googleapis.com", "v1"
	}
}

func testIAMPermissionsRequest(iamOverride, projectID, key, id string, perms []string) (string, string) {
	normalizedID := normalizeResourceID(projectID, key, id)
	if isGCSBucketResource(key, normalizedID) {
		bucket := escapePathSegment(extractBucketName(normalizedID))
		q := url.Values{}
		for _, p := range perms {
			q.Add("permissions", p)
		}
		base := "https://storage.googleapis.com"
		if iamOverride != "" {
			base = iamOverride
		}
		target := fmt.Sprintf("%s/storage/v1/b/%s/iam/testPermissions", base, bucket)
		if encoded := q.Encode(); encoded != "" {
			target += "?" + encoded
		}
		return http.MethodGet, target
	}

	escapedID := escapeResourcePath(normalizedID)
	if iamOverride != "" {
		return http.MethodPost, fmt.Sprintf("%s/v1/%s:testIamPermissions", iamOverride, escapedID)
	}
	host, ver := gcpResourceServiceRoute(key, normalizedID, false)
	return http.MethodPost, fmt.Sprintf("https://%s/%s/%s:testIamPermissions", host, ver, escapedID)
}

func resourceMetadataURL(resourceOverride, projectID, key, id string) string {
	normalizedID := normalizeResourceID(projectID, key, id)
	if isGCSBucketResource(key, normalizedID) {
		bucket := escapePathSegment(extractBucketName(normalizedID))
		base := "https://storage.googleapis.com"
		if resourceOverride != "" {
			base = resourceOverride
		}
		return fmt.Sprintf("%s/storage/v1/b/%s", base, bucket)
	}
	escapedID := escapeResourcePath(normalizedID)
	if resourceOverride != "" {
		return fmt.Sprintf("%s/v1/%s", resourceOverride, escapedID)
	}
	host, ver := gcpResourceServiceRoute(key, normalizedID, true)
	return fmt.Sprintf("https://%s/%s/%s", host, ver, escapedID)
}

func httpGet(ctx context.Context, client *http.Client, targetURL string, headers map[string]string) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return 0, nil, err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 2*1024*1024))
	return resp.StatusCode, body, err
}

func httpPostJSON(ctx context.Context, client *http.Client, targetURL string, payload any) (int, []byte, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return 0, nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(raw))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 2*1024*1024))
	return resp.StatusCode, body, err
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}

func stringFromMap(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	if s, ok := m[key].(string); ok {
		return strings.TrimSpace(s)
	}
	return ""
}
