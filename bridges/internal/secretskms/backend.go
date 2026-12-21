package secretskms

import (
	"context"
	"crypto/ecdsa"
	"crypto/rsa"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"golang.org/x/oauth2"
)

type smVersion struct {
	VersionID string
	Value     string
	Created   int64
	Stages    []string
}

type smSecret struct {
	Name        string
	GCPID       string
	ARN         string
	Description string
	Deleted     bool
	DeletionAt  int64
	Tags        map[string]string
	Versions    []*smVersion
}

type ssmParam struct {
	Name        string
	Type        string // String, StringList, SecureString
	Value       string
	Version     int64
	LastMod     int64
	Description string
	Tier        string
	KeyID       string
	Deleted     bool
}

type kmsKeyRecord struct {
	KeyID       string
	ARN         string
	Resource    string // projects/.../locations/global/keyRings/.../cryptoKeys/...
	KeySpec     string
	KeyUsage    string
	Enabled     bool
	PendingDel  bool
	DeletionAt  int64
	Aliases     []string
	PublicPEM   string
	LocalAES    []byte
	LocalEC     *ecdsa.PrivateKey
	LocalRSA    *rsa.PrivateKey
	Description string
}

type kvSecret struct {
	Name        string
	Value       string
	ContentType string
	Enabled     bool
	Version     string
	Created     int64
	Updated     int64
	Tags        map[string]string
}

type kvKey struct {
	Name    string
	Version string
	KMSName string
	EC      *ecdsa.PrivateKey
	RSA     *rsa.PrivateKey
	Enabled bool
	Created int64
	Updated int64
}

type kvCert struct {
	Name    string
	Version string
	CER     []byte
	X5T     []byte
	Created int64
	Updated int64
}

type appConfigKV struct {
	Key          string
	Label        string
	Value        string
	ContentType  string
	ETag         string
	Locked       bool
	LastModified string
	Tags         map[string]string
	Seq          int64
}

const (
	defaultSecretManagerEndpoint    = "https://secretmanager.googleapis.com"
	defaultCloudKMSEndpoint         = "https://cloudkms.googleapis.com"
	defaultParameterManagerEndpoint = "https://parametermanager.googleapis.com"
)

// BackendConfig configures Backend for mockgcp, live GCP REST+ADC, or in-memory parity mode.
type BackendConfig struct {
	MockGCPEndpoint          string
	ProjectID                string
	Region                   string
	DefaultKMSKeyResource    string
	SecretManagerEndpoint    string
	CloudKMSEndpoint         string
	ParameterManagerEndpoint string
	LiveGCP                  bool
	RequireDelegatedBearer   bool
	SeedFixtures             bool
	HTTPClient               *http.Client
	TokenProvider            func(context.Context) (string, error)
}

// Backend executes secrets, parameters, KMS, Key Vault, and App Config operations
// backed by mockgcp (when MOCKGCP_ENDPOINT != ""), live GCP REST+ADC APIs
// (Secret Manager, Cloud KMS, Parameter Manager), or local stateful parity.
type Backend struct {
	mockGCPEndpoint          string
	liveGCP                  bool
	requireDelegatedBearer   bool
	projectID                string
	region                   string
	defaultKMSKeyResource    string
	secretManagerEndpoint    string
	cloudKMSEndpoint         string
	parameterManagerEndpoint string
	httpClient               *http.Client
	tokenProvider            func(context.Context) (string, error)

	adcMu     sync.Mutex
	adcTried  bool
	adcSource oauth2.TokenSource

	mu           sync.RWMutex
	secrets      map[string]*smSecret     // key: awsName
	params       map[string]*ssmParam     // key: name
	kmsKeys      map[string]*kmsKeyRecord // key: keyID
	kmsAliases   map[string]string        // alias/... -> keyID
	kvSecrets    map[string]*kvSecret
	kvKeys       map[string]*kvKey
	kvCerts      map[string]*kvCert
	appConfig    map[string]*appConfigKV // key: key + "\x00" + label
	appSnapshots map[string]map[string]appConfigKV
	syncSeq      int64
	syncID       string
}

// NewBackend creates a Backend and optionally seeds canonical E2E fixtures when
// mockGCPEndpoint is configured.
func NewBackend(ctx context.Context, mockGCPEndpoint string, seedFixtures bool) *Backend {
	return NewBackendWithConfig(ctx, BackendConfig{
		MockGCPEndpoint: mockGCPEndpoint,
		SeedFixtures:    seedFixtures,
	})
}

// NewBackendWithConfig creates a Backend from BackendConfig.
func NewBackendWithConfig(ctx context.Context, cfg BackendConfig) *Backend {
	ep := strings.TrimRight(strings.TrimSpace(cfg.MockGCPEndpoint), "/")
	if ep != "" && !strings.HasPrefix(ep, "http://") && !strings.HasPrefix(ep, "https://") {
		ep = "http://" + ep
	}
	proj := strings.TrimSpace(cfg.ProjectID)
	if proj == "" {
		proj = defaultProject
	}
	reg := strings.TrimSpace(cfg.Region)
	if reg == "" {
		reg = "us-central1"
	}
	smEP := strings.TrimRight(strings.TrimSpace(cfg.SecretManagerEndpoint), "/")
	if smEP == "" {
		smEP = defaultSecretManagerEndpoint
	}
	kmsEP := strings.TrimRight(strings.TrimSpace(cfg.CloudKMSEndpoint), "/")
	if kmsEP == "" {
		kmsEP = defaultCloudKMSEndpoint
	}
	pmEP := strings.TrimRight(strings.TrimSpace(cfg.ParameterManagerEndpoint), "/")
	if pmEP == "" {
		pmEP = defaultParameterManagerEndpoint
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 10 * time.Second}
	}
	live := cfg.LiveGCP && ep == ""
	b := &Backend{
		mockGCPEndpoint:          ep,
		liveGCP:                  live,
		requireDelegatedBearer:   cfg.RequireDelegatedBearer,
		projectID:                proj,
		region:                   reg,
		defaultKMSKeyResource:    strings.TrimPrefix(strings.TrimSpace(cfg.DefaultKMSKeyResource), "/"),
		secretManagerEndpoint:    smEP,
		cloudKMSEndpoint:         kmsEP,
		parameterManagerEndpoint: pmEP,
		httpClient:               hc,
		tokenProvider:            cfg.TokenProvider,
		secrets:                  make(map[string]*smSecret),
		params:                   make(map[string]*ssmParam),
		kmsKeys:                  make(map[string]*kmsKeyRecord),
		kmsAliases:               make(map[string]string),
		kvSecrets:                make(map[string]*kvSecret),
		kvKeys:                   make(map[string]*kvKey),
		kvCerts:                  make(map[string]*kvCert),
		appConfig:                make(map[string]*appConfigKV),
		appSnapshots:             make(map[string]map[string]appConfigKV),
		syncID:                   "e2e-sync-0",
	}
	if b.defaultKMSKeyResource != "" {
		b.registerPreprovisionedKMSKey(b.defaultKMSKeyResource)
	}
	if cfg.SeedFixtures || ep != "" {
		b.seedDefaultE2EFixtures(ctx)
	}
	return b
}

func (b *Backend) registerPreprovisionedKMSKey(raw string) {
	res := strings.TrimPrefix(strings.TrimSpace(raw), "/")
	if res == "" {
		return
	}
	keyID := res
	if _, after, ok := strings.Cut(res, "/cryptoKeys/"); ok && after != "" {
		keyID = after
	} else if !strings.HasPrefix(res, "projects/") {
		res = fmt.Sprintf("projects/%s/locations/%s/keyRings/%s/cryptoKeys/%s", b.projectID, b.region, defaultKeyRing, keyID)
	}
	rec := &kmsKeyRecord{
		KeyID:       keyID,
		ARN:         fmt.Sprintf("arn:aws:kms:us-east-1:000000000000:key/%s", keyID),
		Resource:    res,
		KeySpec:     "SYMMETRIC_DEFAULT",
		KeyUsage:    "ENCRYPT_DECRYPT",
		Enabled:     true,
		Description: "Pre-provisioned GCP Cloud KMS key",
	}
	b.mu.Lock()
	b.kmsKeys[keyID] = rec
	b.kmsAliases["alias/e2e-sym-key"] = keyID
	b.kmsAliases["alias/e2e-key"] = keyID
	b.kmsAliases["alias/cohort-test-key"] = keyID
	b.mu.Unlock()
}

func (b *Backend) seedDefaultE2EFixtures(ctx context.Context) {
	_, _ = b.CreateSecret(ctx, "e2e/db-password", `{"username":"e2e","password":"secret-e2e-db-password"}`, "E2E DB password fixture", nil, "")
	_, _ = b.CreateSecret(ctx, "e2e/mutable-secret", `{"seed":true}`, "E2E mutable secret", nil, "")
	_, _ = b.CreateSecret(ctx, "e2e/tenant-a-secret", `{"tenant":"a","token":"secret-tenant-a-999"}`, "Tenant A isolated secret", nil, "")
	_, _ = b.PutParameter(ctx, "/e2e/tenant-a-param", "param-tenant-a-999", "SecureString", true, "")
	_, _ = b.PutParameter(ctx, "/e2e/genai/guardrail", "guardrail-enabled", "String", true, "")

	symRec, _ := b.CreateKMSKey(ctx, "SYMMETRIC_DEFAULT", "ENCRYPT_DECRYPT", "E2E symmetric key")
	if symRec != nil {
		b.CreateKMSAlias("alias/e2e-sym-key", symRec.KeyID)
		b.CreateKMSAlias("alias/e2e-key", symRec.KeyID)
	}
	signRec, _ := b.CreateKMSKey(ctx, "ECC_NIST_P256", "SIGN_VERIFY", "E2E ECDSA signing key")
	if signRec != nil {
		b.CreateKMSAlias("alias/e2e-sign-key", signRec.KeyID)
	}

	_, _ = b.EnsureKVKey(ctx, "e2e-signing-key", "EC")
	_, _ = b.EnsureKVCert(ctx, "e2e-tls-cert")
}

// CheckResourceExists reports whether a control-plane managed resource exists.
func (b *Backend) CheckResourceExists(kind, id string) bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	switch kind {
	case "secret":
		awsName, _ := NormalizeSecretName(id)
		s, ok := b.secrets[awsName]
		return ok && !s.Deleted
	case "kms":
		_, ok := b.resolveKMSLocked(id)
		return ok
	case "kv":
		return true
	default:
		return false
	}
}
