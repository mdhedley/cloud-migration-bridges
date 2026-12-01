package secretskms

import (
	"bytes"
	"context"
	"crypto"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math/big"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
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

// ---------------------------------------------------------------------------
// AWS Secrets Manager
// ---------------------------------------------------------------------------

func (b *Backend) CreateSecret(ctx context.Context, name, secretStr, desc string, tags map[string]string, clientToken string) (map[string]any, error) {
	awsName, gcpID := NormalizeSecretName(name)
	if awsName == "" {
		return nil, errInvalidRequest
	}
	b.mu.Lock()
	if existing, ok := b.secrets[awsName]; ok && !existing.Deleted {
		b.mu.Unlock()
		return nil, errAlreadyExists
	}
	b.mu.Unlock()

	if b.liveGCP {
		if err := b.liveGCPCreateSecret(ctx, gcpID, secretStr); err != nil {
			return nil, err
		}
	} else if b.mockGCPEndpoint != "" {
		_ = b.mockGCPCreateSecret(ctx, gcpID, secretStr)
	}

	verID := clientToken
	if verID == "" {
		verID = uuid.NewString()
	}
	now := time.Now().Unix()
	arn := randomARN("secretsmanager", "secret", awsName)
	sec := &smSecret{
		Name:        awsName,
		GCPID:       gcpID,
		ARN:         arn,
		Description: desc,
		Tags:        maps.Clone(tags),
		Versions: []*smVersion{{
			VersionID: verID,
			Value:     secretStr,
			Created:   now,
			Stages:    []string{"AWSCURRENT"},
		}},
	}
	b.mu.Lock()
	b.secrets[awsName] = sec
	b.mu.Unlock()
	return map[string]any{
		"ARN":       arn,
		"Name":      awsName,
		"VersionId": verID,
	}, nil
}

func (b *Backend) PutSecretValue(ctx context.Context, secretID, secretStr, clientToken string, stages []string) (map[string]any, error) {
	awsName, gcpID := NormalizeSecretName(secretID)
	if awsName == "" {
		return nil, errInvalidRequest
	}

	if b.liveGCP {
		if err := b.liveGCPAddSecretVersion(ctx, gcpID, secretStr); err != nil {
			return nil, err
		}
	} else {
		b.mu.RLock()
		sec, ok := b.secrets[awsName]
		b.mu.RUnlock()
		if !ok || sec.Deleted {
			return nil, errNotFound
		}
		if b.mockGCPEndpoint != "" {
			_ = b.mockGCPAddSecretVersion(ctx, gcpID, secretStr)
		}
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	sec, ok := b.secrets[awsName]
	if !ok {
		if !b.liveGCP {
			return nil, errNotFound
		}
		sec = &smSecret{
			Name:  awsName,
			GCPID: gcpID,
			ARN:   randomARN("secretsmanager", "secret", awsName),
		}
		b.secrets[awsName] = sec
	} else if sec.Deleted {
		if !b.liveGCP {
			return nil, errNotFound
		}
		sec.Deleted = false
	}
	verID := clientToken
	if verID == "" {
		verID = uuid.NewString()
	}
	if len(stages) == 0 {
		stages = []string{"AWSCURRENT"}
	}
	for _, v := range sec.Versions {
		var kept []string
		for _, st := range v.Stages {
			if st == "AWSCURRENT" {
				kept = append(kept, "AWSPREVIOUS")
			} else if st != "AWSPREVIOUS" {
				kept = append(kept, st)
			}
		}
		v.Stages = kept
	}
	nv := &smVersion{
		VersionID: verID,
		Value:     secretStr,
		Created:   time.Now().Unix(),
		Stages:    append([]string(nil), stages...),
	}
	sec.Versions = append([]*smVersion{nv}, sec.Versions...)
	return map[string]any{
		"ARN":           sec.ARN,
		"Name":          sec.Name,
		"VersionId":     verID,
		"VersionStages": nv.Stages,
	}, nil
}

func (b *Backend) GetSecretValue(ctx context.Context, secretID, versionID, stage string) (map[string]any, error) {
	awsName, gcpID := NormalizeSecretName(secretID)
	if awsName == "" {
		return nil, errInvalidRequest
	}
	if b.liveGCP {
		ver := "latest"
		wantStage := stage
		if wantStage == "" {
			wantStage = "AWSCURRENT"
		}
		b.mu.RLock()
		sec := b.secrets[awsName]
		arn := randomARN("secretsmanager", "secret", awsName)
		vid := versionID
		created := time.Now().Unix()
		stages := []string{wantStage}
		if sec != nil {
			arn = sec.ARN
			if versionID != "" {
				for idx, v := range sec.Versions {
					if v.VersionID == versionID {
						ver = strconv.Itoa(len(sec.Versions) - idx)
						created = v.Created
						stages = append([]string(nil), v.Stages...)
						break
					}
				}
			} else if wantStage == "AWSPREVIOUS" && len(sec.Versions) >= 2 {
				ver = strconv.Itoa(len(sec.Versions) - 1)
				vid = sec.Versions[1].VersionID
				created = sec.Versions[1].Created
				stages = append([]string(nil), sec.Versions[1].Stages...)
			} else if len(sec.Versions) > 0 {
				vid = sec.Versions[0].VersionID
				created = sec.Versions[0].Created
				stages = append([]string(nil), sec.Versions[0].Stages...)
			}
		}
		b.mu.RUnlock()

		remoteVal, err := b.liveGCPAccessSecretVersion(ctx, gcpID, ver)
		if err != nil {
			return nil, err
		}
		if vid == "" {
			vid = ver
		}
		return map[string]any{
			"ARN":           arn,
			"Name":          awsName,
			"SecretString":  remoteVal,
			"VersionId":     vid,
			"VersionStages": stages,
			"CreatedDate":   created,
		}, nil
	}

	b.mu.RLock()
	sec, ok := b.secrets[awsName]
	if !ok || sec.Deleted || len(sec.Versions) == 0 {
		b.mu.RUnlock()
		return nil, errNotFound
	}
	var match *smVersion
	if versionID != "" {
		for _, v := range sec.Versions {
			if v.VersionID == versionID {
				match = v
				break
			}
		}
	} else {
		wantStage := stage
		if wantStage == "" {
			wantStage = "AWSCURRENT"
		}
		for _, v := range sec.Versions {
			for _, st := range v.Stages {
				if st == wantStage {
					match = v
					break
				}
			}
			if match != nil {
				break
			}
		}
	}
	if match == nil {
		b.mu.RUnlock()
		return nil, errNotFound
	}
	val := match.Value
	arn := sec.ARN
	name := sec.Name
	vid := match.VersionID
	created := match.Created
	stages := append([]string(nil), match.Stages...)
	b.mu.RUnlock()

	// Exercise real mockgcp Secret Manager access path on cold load when stage == AWSCURRENT or default.
	if b.mockGCPEndpoint != "" && (stage == "" || stage == "AWSCURRENT") && versionID == "" {
		if remoteVal, err := b.mockGCPAccessSecretVersion(ctx, gcpID, "latest"); err == nil && remoteVal != "" {
			val = remoteVal
		}
	}

	return map[string]any{
		"ARN":           arn,
		"Name":          name,
		"SecretString":  val,
		"VersionId":     vid,
		"VersionStages": stages,
		"CreatedDate":   created,
	}, nil
}

func (b *Backend) DescribeSecret(secretID string) (map[string]any, error) {
	return b.DescribeSecretCtx(context.Background(), secretID)
}

func (b *Backend) DescribeSecretCtx(ctx context.Context, secretID string) (map[string]any, error) {
	awsName, gcpID := NormalizeSecretName(secretID)
	b.mu.RLock()
	sec, ok := b.secrets[awsName]
	b.mu.RUnlock()
	if !ok && b.liveGCP {
		if err := b.liveGCPDescribeSecret(ctx, gcpID); err != nil {
			return nil, err
		}
		return map[string]any{
			"ARN":                randomARN("secretsmanager", "secret", awsName),
			"Name":               awsName,
			"Description":        "",
			"VersionIdsToStages": map[string][]string{"latest": {"AWSCURRENT"}},
		}, nil
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	sec, ok = b.secrets[awsName]
	if !ok {
		return nil, errNotFound
	}
	v2s := make(map[string][]string, len(sec.Versions))
	for _, v := range sec.Versions {
		if len(v.Stages) > 0 {
			v2s[v.VersionID] = append([]string(nil), v.Stages...)
		}
	}
	out := map[string]any{
		"ARN":                sec.ARN,
		"Name":               sec.Name,
		"Description":        sec.Description,
		"VersionIdsToStages": v2s,
	}
	if sec.Deleted {
		out["DeletedDate"] = sec.DeletionAt
	}
	return out, nil
}

func (b *Backend) DeleteSecret(ctx context.Context, secretID string, force bool) (map[string]any, error) {
	awsName, gcpID := NormalizeSecretName(secretID)
	if b.liveGCP && force {
		if err := b.liveGCPDeleteSecret(ctx, gcpID); err != nil {
			return nil, err
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	sec, ok := b.secrets[awsName]
	if !ok || sec.Deleted {
		if !b.liveGCP {
			return nil, errNotFound
		}
		sec = &smSecret{
			Name:  awsName,
			GCPID: gcpID,
			ARN:   randomARN("secretsmanager", "secret", awsName),
		}
	}
	delAt := time.Now().Add(7 * 24 * time.Hour).Unix()
	if force {
		delAt = time.Now().Unix()
		delete(b.secrets, awsName)
		if b.mockGCPEndpoint != "" {
			_ = b.mockGCPDeleteSecret(ctx, gcpID)
		}
	} else {
		sec.Deleted = true
		sec.DeletionAt = delAt
	}
	return map[string]any{
		"ARN":          sec.ARN,
		"Name":         sec.Name,
		"DeletionDate": delAt,
	}, nil
}

func (b *Backend) ListSecrets() []map[string]any {
	return b.ListSecretsCtx(context.Background())
}

func (b *Backend) ListSecretsCtx(ctx context.Context) []map[string]any {
	if b.liveGCP {
		if remote, err := b.liveGCPListSecrets(ctx); err == nil {
			return remote
		}
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	var list []map[string]any
	for _, sec := range b.secrets {
		if sec.Deleted {
			continue
		}
		list = append(list, map[string]any{
			"ARN":         sec.ARN,
			"Name":        sec.Name,
			"Description": sec.Description,
		})
	}
	return list
}

// ---------------------------------------------------------------------------
// AWS SSM Parameter Store
// ---------------------------------------------------------------------------

func (b *Backend) PutParameter(ctx context.Context, name, value, pType string, overwrite bool, desc string) (map[string]any, error) {
	if strings.TrimSpace(name) == "" {
		return nil, errInvalidRequest
	}
	if pType == "" {
		pType = "String"
	}
	b.mu.Lock()
	if cur, ok := b.params[name]; ok && !cur.Deleted && !overwrite {
		b.mu.Unlock()
		return nil, errAlreadyExists
	}
	var ver int64 = 1
	if cur, ok := b.params[name]; ok {
		ver = cur.Version + 1
	}
	b.mu.Unlock()

	if b.liveGCP {
		if pType == "SecureString" {
			_, gcpID := NormalizeSecretName("ssm/" + strings.TrimPrefix(name, "/"))
			if err := b.liveGCPUpsertSecret(ctx, gcpID, value, overwrite); err != nil {
				return nil, err
			}
		} else {
			pmID := strings.ReplaceAll(strings.TrimPrefix(name, "/"), "/", doubleUnderscore)
			if err := b.liveGCPPutParameter(ctx, pmID, value, overwrite); err != nil {
				return nil, err
			}
		}
	} else if b.mockGCPEndpoint != "" {
		if pType == "SecureString" {
			_, gcpID := NormalizeSecretName("ssm/" + strings.TrimPrefix(name, "/"))
			_ = b.mockGCPCreateSecret(ctx, gcpID, value)
		} else {
			pmID := strings.ReplaceAll(strings.TrimPrefix(name, "/"), "/", doubleUnderscore)
			_ = b.mockGCPPutParameter(ctx, pmID, value)
		}
	}
	p := &ssmParam{
		Name:        name,
		Type:        pType,
		Value:       value,
		Version:     ver,
		LastMod:     time.Now().Unix(),
		Description: desc,
		Tier:        "Standard",
	}
	b.mu.Lock()
	b.params[name] = p
	b.mu.Unlock()
	return map[string]any{
		"Version": ver,
		"Tier":    "Standard",
	}, nil
}

func (b *Backend) GetParameter(ctx context.Context, name string, withDecryption bool) (map[string]any, error) {
	b.mu.RLock()
	p, ok := b.params[name]
	var cp ssmParam
	if ok && !p.Deleted {
		cp = *p
	}
	b.mu.RUnlock()

	if b.liveGCP {
		if !ok || p.Deleted {
			// Cold-start lookup: try Parameter Manager first, then Secret Manager SecureString.
			pmID := strings.ReplaceAll(strings.TrimPrefix(name, "/"), "/", doubleUnderscore)
			if val, err := b.liveGCPGetParameter(ctx, pmID); err == nil {
				cp = ssmParam{Name: name, Type: "String", Value: val, Version: 1, LastMod: time.Now().Unix(), Tier: "Standard"}
				return map[string]any{"Parameter": formatSSMParam(cp, val)}, nil
			}
			_, gcpID := NormalizeSecretName("ssm/" + strings.TrimPrefix(name, "/"))
			if remote, err := b.liveGCPAccessSecretVersion(ctx, gcpID, "latest"); err == nil {
				cp = ssmParam{Name: name, Type: "SecureString", Value: remote, Version: 1, LastMod: time.Now().Unix(), Tier: "Standard"}
				val := remote
				if !withDecryption {
					val = base64.StdEncoding.EncodeToString([]byte("AQICAHh+ENCRYPTED+" + cp.Name))
				}
				return map[string]any{"Parameter": formatSSMParam(cp, val)}, nil
			} else {
				return nil, err
			}
		}
		val := cp.Value
		if cp.Type == "SecureString" {
			if !withDecryption {
				val = base64.StdEncoding.EncodeToString([]byte("AQICAHh+ENCRYPTED+" + cp.Name))
			} else {
				_, gcpID := NormalizeSecretName("ssm/" + strings.TrimPrefix(name, "/"))
				remote, err := b.liveGCPAccessSecretVersion(ctx, gcpID, "latest")
				if err != nil {
					return nil, err
				}
				val = remote
			}
		} else {
			pmID := strings.ReplaceAll(strings.TrimPrefix(name, "/"), "/", doubleUnderscore)
			remote, err := b.liveGCPGetParameter(ctx, pmID)
			if err != nil {
				return nil, err
			}
			val = remote
		}
		return map[string]any{
			"Parameter": formatSSMParam(cp, val),
		}, nil
	}

	if !ok || p.Deleted {
		return nil, errNotFound
	}

	val := cp.Value
	if cp.Type == "SecureString" {
		if !withDecryption {
			val = base64.StdEncoding.EncodeToString([]byte("AQICAHh+ENCRYPTED+" + cp.Name))
		} else if b.mockGCPEndpoint != "" {
			_, gcpID := NormalizeSecretName("ssm/" + strings.TrimPrefix(name, "/"))
			if remote, err := b.mockGCPAccessSecretVersion(ctx, gcpID, "latest"); err == nil && remote != "" {
				val = remote
			}
		}
	}
	return map[string]any{
		"Parameter": formatSSMParam(cp, val),
	}, nil
}

func (b *Backend) GetParametersByPath(path string, recursive, withDecryption bool) []map[string]any {
	normPath := strings.TrimRight(path, "/")
	prefix := normPath + "/"
	if normPath == "" {
		prefix = "/"
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	var names []string
	for name, p := range b.params {
		if p.Deleted || !strings.HasPrefix(name, prefix) {
			continue
		}
		rest := strings.TrimPrefix(name, prefix)
		if !recursive && strings.Contains(rest, "/") {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]map[string]any, 0, len(names))
	for _, n := range names {
		p := b.params[n]
		val := p.Value
		if p.Type == "SecureString" && !withDecryption {
			val = base64.StdEncoding.EncodeToString([]byte("AQICAHh+ENCRYPTED+" + p.Name))
		}
		out = append(out, formatSSMParam(*p, val))
	}
	return out
}

func (b *Backend) DeleteParameter(name string) error {
	return b.DeleteParameterCtx(context.Background(), name)
}

func (b *Backend) DeleteParameterCtx(ctx context.Context, name string) error {
	b.mu.Lock()
	p, ok := b.params[name]
	if ok && !p.Deleted {
		delete(b.params, name)
	}
	b.mu.Unlock()

	if b.liveGCP {
		if ok && p.Type == "SecureString" {
			_, gcpID := NormalizeSecretName("ssm/" + strings.TrimPrefix(name, "/"))
			return b.liveGCPDeleteSecret(ctx, gcpID)
		}
		pmID := strings.ReplaceAll(strings.TrimPrefix(name, "/"), "/", doubleUnderscore)
		return b.liveGCPDeleteParameter(ctx, pmID)
	}
	if !ok || p.Deleted {
		return errNotFound
	}
	return nil
}

func formatSSMParam(p ssmParam, val string) map[string]any {
	return map[string]any{
		"Name":             p.Name,
		"Type":             p.Type,
		"Value":            val,
		"Version":          p.Version,
		"LastModifiedDate": p.LastMod,
		"ARN":              fmt.Sprintf("arn:aws:ssm:us-east-1:000000000000:parameter/%s", strings.TrimPrefix(p.Name, "/")),
		"DataType":         "text",
	}
}

// ---------------------------------------------------------------------------
// AWS KMS
// ---------------------------------------------------------------------------

func (b *Backend) CreateKMSKey(ctx context.Context, keySpec, keyUsage, desc string) (*kmsKeyRecord, error) {
	if keySpec == "" {
		keySpec = "SYMMETRIC_DEFAULT"
	}
	if keyUsage == "" {
		if strings.HasPrefix(keySpec, "SYMMETRIC") {
			keyUsage = "ENCRYPT_DECRYPT"
		} else {
			keyUsage = "SIGN_VERIFY"
		}
	}
	keyID := uuid.NewString()
	loc := "global"
	if b.liveGCP && b.region != "" {
		loc = b.region
	}
	resName := fmt.Sprintf("projects/%s/locations/%s/keyRings/%s/cryptoKeys/%s", b.projectID, loc, defaultKeyRing, keyID)
	rec := &kmsKeyRecord{
		KeyID:       keyID,
		ARN:         fmt.Sprintf("arn:aws:kms:us-east-1:000000000000:key/%s", keyID),
		Resource:    resName,
		KeySpec:     keySpec,
		KeyUsage:    keyUsage,
		Enabled:     true,
		Description: desc,
	}

	if b.liveGCP {
		purpose := "ENCRYPT_DECRYPT"
		alg := "GOOGLE_SYMMETRIC_ENCRYPTION"
		if keyUsage == "SIGN_VERIFY" {
			purpose = "ASYMMETRIC_SIGN"
			alg = "EC_SIGN_P256_SHA256"
			if strings.HasPrefix(keySpec, "RSA") {
				alg = "RSA_SIGN_PSS_2048_SHA256"
			}
		}
		if err := b.liveGCPCreateKMSKey(ctx, resName, purpose, alg); err != nil {
			return nil, err
		}
		if keyUsage == "SIGN_VERIFY" {
			pemStr, err := b.liveGCPGetKMSPublicKey(ctx, resName)
			if err != nil {
				return nil, err
			}
			rec.PublicPEM = pemStr
		}
	} else if b.mockGCPEndpoint != "" {
		purpose := "ENCRYPT_DECRYPT"
		alg := "GOOGLE_SYMMETRIC_ENCRYPTION"
		if keyUsage == "SIGN_VERIFY" {
			purpose = "ASYMMETRIC_SIGN"
			alg = "EC_SIGN_P256_SHA256"
			if strings.HasPrefix(keySpec, "RSA") {
				alg = "RSA_SIGN_PSS_2048_SHA256"
			}
		}
		_ = b.mockGCPCreateKMSKey(ctx, resName, purpose, alg)
		if keyUsage == "SIGN_VERIFY" {
			if pemStr, err := b.mockGCPGetKMSPublicKey(ctx, resName); err == nil {
				rec.PublicPEM = pemStr
			}
		}
	} else {
		if keyUsage == "ENCRYPT_DECRYPT" {
			aesKey := make([]byte, 32)
			_, _ = rand.Read(aesKey)
			rec.LocalAES = aesKey
		} else {
			ecKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
			rec.LocalEC = ecKey
			der, _ := x509.MarshalPKIXPublicKey(&ecKey.PublicKey)
			rec.PublicPEM = string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}))
		}
	}

	b.mu.Lock()
	b.kmsKeys[keyID] = rec
	b.mu.Unlock()
	return rec, nil
}

func (b *Backend) CreateKMSAlias(aliasName, keyID string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !strings.HasPrefix(aliasName, "alias/") {
		aliasName = "alias/" + aliasName
	}
	b.kmsAliases[aliasName] = keyID
}

func (b *Backend) resolveKMSLocked(idOrARN string) (*kmsKeyRecord, bool) {
	s := strings.TrimSpace(idOrARN)
	if strings.HasPrefix(s, "arn:aws:kms:") {
		if idx := strings.LastIndex(s, ":key/"); idx >= 0 {
			s = s[idx+len(":key/"):]
		} else if idx := strings.LastIndex(s, ":alias/"); idx >= 0 {
			s = "alias/" + s[idx+len(":alias/"):]
		}
	}
	if targetID, ok := b.kmsAliases[s]; ok {
		s = targetID
	}
	if rec, ok := b.kmsKeys[s]; ok {
		return rec, true
	}
	for _, rec := range b.kmsKeys {
		if rec.Resource == s {
			return rec, true
		}
	}
	if b.liveGCP && strings.HasPrefix(s, "projects/") && strings.Contains(s, "/cryptoKeys/") {
		_, shortID, _ := strings.Cut(s, "/cryptoKeys/")
		return &kmsKeyRecord{
			KeyID:    shortID,
			ARN:      fmt.Sprintf("arn:aws:kms:us-east-1:000000000000:key/%s", shortID),
			Resource: s,
			KeySpec:  "SYMMETRIC_DEFAULT",
			KeyUsage: "ENCRYPT_DECRYPT",
			Enabled:  true,
		}, true
	}
	return nil, false
}

func (b *Backend) DescribeKMSKey(keyID string) (*kmsKeyRecord, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	rec, ok := b.resolveKMSLocked(keyID)
	if !ok {
		return nil, errNotFound
	}
	cp := *rec
	return &cp, nil
}

func (b *Backend) SetKMSKeyEnabled(keyID string, enabled bool) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	rec, ok := b.resolveKMSLocked(keyID)
	if !ok {
		return errNotFound
	}
	rec.Enabled = enabled
	return nil
}

func (b *Backend) ScheduleKMSKeyDeletion(keyID string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	rec, ok := b.resolveKMSLocked(keyID)
	if !ok {
		return errNotFound
	}
	rec.PendingDel = true
	rec.Enabled = false
	rec.DeletionAt = time.Now().Add(7 * 24 * time.Hour).Unix()
	return nil
}

func (b *Backend) KMSEncrypt(ctx context.Context, keyID string, plaintext []byte, encCtx map[string]string) (arn string, wrappedB64 string, err error) {
	b.mu.RLock()
	recPtr, ok := b.resolveKMSLocked(keyID)
	var rec kmsKeyRecord
	if ok {
		rec = *recPtr
	}
	b.mu.RUnlock()
	if !ok {
		return "", "", errNotFound
	}
	if rec.PendingDel {
		return "", "", errInvalidKeyState
	}
	if !rec.Enabled {
		return "", "", errDisabledKey
	}
	if rec.KeyUsage != "ENCRYPT_DECRYPT" {
		return "", "", errInvalidKeyUsage
	}
	aad, err := CanonicalJCS(encCtx)
	if err != nil {
		return "", "", errInvalidRequest
	}

	var rawCT []byte
	if b.liveGCP {
		rawCT, err = b.liveGCPKMSEncrypt(ctx, rec.Resource, plaintext, aad)
		if err != nil {
			return "", "", err
		}
	} else if b.mockGCPEndpoint != "" {
		rawCT, err = b.mockGCPKMSEncrypt(ctx, rec.Resource, plaintext, aad)
		if err != nil {
			return "", "", err
		}
	} else {
		if len(rec.LocalAES) == 0 {
			return "", "", errInvalidKeyUsage
		}
		block, err := aes.NewCipher(rec.LocalAES)
		if err != nil {
			return "", "", errInvalidRequest
		}
		gcm, err := cipher.NewGCM(block)
		if err != nil {
			return "", "", errInvalidRequest
		}
		nonce := make([]byte, gcm.NonceSize())
		_, _ = rand.Read(nonce)
		rawCT = gcm.Seal(nonce, nonce, plaintext, aad)
	}

	env := WrapGKMS(rec.KeyID, rawCT)
	return rec.ARN, base64.StdEncoding.EncodeToString(env), nil
}

func (b *Backend) KMSDecrypt(ctx context.Context, keyIDHint string, ctBytes []byte, encCtx map[string]string) (arn, keyID string, plaintext []byte, err error) {
	var rawCT []byte
	var rec kmsKeyRecord
	var ok bool

	if bytes.HasPrefix(ctBytes, gkmsMagic) {
		embeddedKeyID, unwrappedCT, uerr := UnwrapGKMS(ctBytes)
		if uerr != nil {
			return "", "", nil, errInvalidCiphertext
		}
		rawCT = unwrappedCT
		b.mu.RLock()
		embRec, embOK := b.resolveKMSLocked(embeddedKeyID)
		if keyIDHint != "" {
			hintRec, hintOK := b.resolveKMSLocked(keyIDHint)
			if !hintOK {
				b.mu.RUnlock()
				if embOK {
					return "", "", nil, errIncorrectKey
				}
				return "", "", nil, errNotFound
			}
			if (embOK && hintRec.KeyID != embRec.KeyID) || (!embOK && hintRec.KeyID != embeddedKeyID) {
				b.mu.RUnlock()
				return "", "", nil, errIncorrectKey
			}
			rec = *hintRec
			ok = true
		} else if embOK {
			rec = *embRec
			ok = true
		}
		b.mu.RUnlock()
		if !ok {
			return "", "", nil, errInvalidCiphertext
		}
	} else {
		if keyIDHint == "" {
			return "", "", nil, errInvalidCiphertext
		}
		rawCT = ctBytes
		b.mu.RLock()
		hintRec, hintOK := b.resolveKMSLocked(keyIDHint)
		if hintOK {
			rec = *hintRec
			ok = true
		}
		b.mu.RUnlock()
		if !ok {
			return "", "", nil, errNotFound
		}
	}

	if rec.PendingDel {
		return "", "", nil, errInvalidKeyState
	}
	if !rec.Enabled {
		return "", "", nil, errDisabledKey
	}
	if rec.KeyUsage != "ENCRYPT_DECRYPT" {
		return "", "", nil, errInvalidKeyUsage
	}

	aad, err := CanonicalJCS(encCtx)
	if err != nil {
		return "", "", nil, errInvalidCiphertext
	}
	if b.liveGCP {
		pt, derr := b.liveGCPKMSDecrypt(ctx, rec.Resource, rawCT, aad)
		if derr != nil {
			return "", "", nil, errInvalidCiphertext
		}
		return rec.ARN, rec.KeyID, pt, nil
	}
	if b.mockGCPEndpoint != "" {
		pt, derr := b.mockGCPKMSDecrypt(ctx, rec.Resource, rawCT, aad)
		if derr != nil {
			return "", "", nil, errInvalidCiphertext
		}
		return rec.ARN, rec.KeyID, pt, nil
	}
	if len(rec.LocalAES) == 0 {
		return "", "", nil, errInvalidKeyUsage
	}
	block, err := aes.NewCipher(rec.LocalAES)
	if err != nil {
		return "", "", nil, errInvalidRequest
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", "", nil, errInvalidRequest
	}
	if len(rawCT) < gcm.NonceSize()+gcm.Overhead() {
		return "", "", nil, errInvalidCiphertext
	}
	pt, oerr := gcm.Open(nil, rawCT[:gcm.NonceSize()], rawCT[gcm.NonceSize():], aad)
	if oerr != nil {
		return "", "", nil, errInvalidCiphertext
	}
	return rec.ARN, rec.KeyID, pt, nil
}

func (b *Backend) KMSSign(ctx context.Context, keyID string, msg []byte, msgType, alg string) (arn string, sig []byte, err error) {
	b.mu.RLock()
	recPtr, ok := b.resolveKMSLocked(keyID)
	var rec kmsKeyRecord
	if ok {
		rec = *recPtr
	}
	b.mu.RUnlock()
	if !ok {
		return "", nil, errNotFound
	}
	digest, hashFunc := computeKMSDigest(msg, msgType, alg)
	_ = hashFunc
	if b.liveGCP {
		s, serr := b.liveGCPKMSSign(ctx, rec.Resource, digest, alg)
		return rec.ARN, s, serr
	}
	if b.mockGCPEndpoint != "" {
		s, serr := b.mockGCPKMSSign(ctx, rec.Resource, digest, alg)
		return rec.ARN, s, serr
	}
	if rec.LocalEC == nil {
		return "", nil, errInvalidRequest
	}
	s, serr := ecdsa.SignASN1(rand.Reader, rec.LocalEC, digest)
	return rec.ARN, s, serr
}

func (b *Backend) KMSVerify(ctx context.Context, keyID string, msg []byte, msgType, alg string, sig []byte) (arn string, valid bool, err error) {
	b.mu.RLock()
	recPtr, ok := b.resolveKMSLocked(keyID)
	var rec kmsKeyRecord
	if ok {
		rec = *recPtr
	}
	b.mu.RUnlock()
	if !ok {
		return "", false, errNotFound
	}
	pemStr := rec.PublicPEM
	if pemStr == "" && b.liveGCP {
		pemStr, err = b.liveGCPGetKMSPublicKey(ctx, rec.Resource)
		if err != nil {
			return "", false, err
		}
		b.mu.Lock()
		if cur, exists := b.kmsKeys[rec.KeyID]; exists {
			cur.PublicPEM = pemStr
		}
		b.mu.Unlock()
	} else if pemStr == "" && b.mockGCPEndpoint != "" {
		pemStr, err = b.mockGCPGetKMSPublicKey(ctx, rec.Resource)
		if err != nil {
			return "", false, err
		}
		b.mu.Lock()
		if cur, exists := b.kmsKeys[rec.KeyID]; exists {
			cur.PublicPEM = pemStr
		}
		b.mu.Unlock()
	}
	blk, _ := pem.Decode([]byte(pemStr))
	if blk == nil {
		return "", false, errInvalidSignature
	}
	pub, perr := x509.ParsePKIXPublicKey(blk.Bytes)
	if perr != nil {
		return "", false, errInvalidSignature
	}
	digest, hashFunc := computeKMSDigest(msg, msgType, alg)
	switch pk := pub.(type) {
	case *ecdsa.PublicKey:
		if !ecdsa.VerifyASN1(pk, digest, sig) {
			return rec.ARN, false, errInvalidSignature
		}
		return rec.ARN, true, nil
	case *rsa.PublicKey:
		if strings.Contains(alg, "PSS") {
			if err := rsa.VerifyPSS(pk, hashFunc, digest, sig, nil); err != nil {
				return rec.ARN, false, errInvalidSignature
			}
			return rec.ARN, true, nil
		}
		if err := rsa.VerifyPKCS1v15(pk, hashFunc, digest, sig); err != nil {
			return rec.ARN, false, errInvalidSignature
		}
		return rec.ARN, true, nil
	default:
		return "", false, errInvalidSignature
	}
}

func computeKMSDigest(msg []byte, msgType, alg string) ([]byte, crypto.Hash) {
	hType := crypto.SHA256
	if strings.Contains(alg, "384") {
		hType = crypto.SHA384
	} else if strings.Contains(alg, "512") {
		hType = crypto.SHA512
	}
	if strings.EqualFold(msgType, "DIGEST") {
		return msg, hType
	}
	switch hType {
	case crypto.SHA384:
		s := sha512.Sum384(msg)
		return s[:], hType
	case crypto.SHA512:
		s := sha512.Sum512(msg)
		return s[:], hType
	default:
		s := sha256.Sum256(msg)
		return s[:], hType
	}
}

// ---------------------------------------------------------------------------
// Azure Key Vault
// ---------------------------------------------------------------------------

func (b *Backend) PutKVSecret(ctx context.Context, name, value, contentType string, enabled bool, tags map[string]string) (*kvSecret, error) {
	_, gcpID := NormalizeSecretName("kv/" + name)
	if b.liveGCP {
		if err := b.liveGCPUpsertSecret(ctx, gcpID, value, true); err != nil {
			return nil, err
		}
	} else if b.mockGCPEndpoint != "" {
		_ = b.mockGCPCreateSecret(ctx, gcpID, value)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now().Unix()
	ver := uuid.NewString()
	s := &kvSecret{
		Name:        name,
		Value:       value,
		ContentType: contentType,
		Enabled:     enabled,
		Version:     ver,
		Created:     now,
		Updated:     now,
		Tags:        maps.Clone(tags),
	}
	b.kvSecrets[name] = s
	cp := *s
	return &cp, nil
}

func (b *Backend) GetKVSecret(name string) (*kvSecret, error) {
	return b.GetKVSecretCtx(context.Background(), name)
}

func (b *Backend) GetKVSecretCtx(ctx context.Context, name string) (*kvSecret, error) {
	if b.liveGCP {
		_, gcpID := NormalizeSecretName("kv/" + name)
		val, err := b.liveGCPAccessSecretVersion(ctx, gcpID, "latest")
		if err != nil {
			return nil, err
		}
		b.mu.RLock()
		existing := b.kvSecrets[name]
		b.mu.RUnlock()
		now := time.Now().Unix()
		if existing != nil {
			cp := *existing
			cp.Value = val
			return &cp, nil
		}
		return &kvSecret{
			Name:    name,
			Value:   val,
			Enabled: true,
			Version: "latest",
			Created: now,
			Updated: now,
		}, nil
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	s, ok := b.kvSecrets[name]
	if !ok {
		return nil, errNotFound
	}
	cp := *s
	return &cp, nil
}

func (b *Backend) EnsureKVKey(_ context.Context, name, kty string) (*kvKey, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if existing, ok := b.kvKeys[name]; ok {
		cp := *existing
		return &cp, nil
	}
	now := time.Now().Unix()
	ver := uuid.NewString()
	ec, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	k := &kvKey{
		Name:    name,
		Version: ver,
		EC:      ec,
		Enabled: true,
		Created: now,
		Updated: now,
	}
	if strings.EqualFold(kty, "RSA") {
		rk, _ := rsa.GenerateKey(rand.Reader, 2048)
		k.RSA = rk
		k.EC = nil
	}
	b.kvKeys[name] = k
	cp := *k
	return &cp, nil
}

func (b *Backend) EnsureKVCert(_ context.Context, name string) (*kvCert, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if existing, ok := b.kvCerts[name]; ok {
		cp := *existing
		return &cp, nil
	}
	ec, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(365 * 24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
	}
	der, _ := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &ec.PublicKey, ec)
	x5t := sha1.Sum(der)
	now := time.Now().Unix()
	c := &kvCert{
		Name:    name,
		Version: uuid.NewString(),
		CER:     der,
		X5T:     x5t[:],
		Created: now,
		Updated: now,
	}
	b.kvCerts[name] = c
	cp := *c
	return &cp, nil
}

// ---------------------------------------------------------------------------
// Azure App Configuration
// ---------------------------------------------------------------------------

func appCfgKey(key, label string) string {
	return key + "\x00" + label
}

func (b *Backend) ValidateSyncToken(raw string) error {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		var id string
		var sn int64 = -1
		for _, kv := range strings.Split(part, ";") {
			k, v, ok := strings.Cut(strings.TrimSpace(kv), "=")
			if !ok {
				continue
			}
			switch k {
			case "id":
				id = v
			case "sn":
				parsed, err := strconv.ParseInt(v, 10, 64)
				if err != nil {
					return errInvalidSyncToken
				}
				sn = parsed
			}
		}
		if id != b.syncID || sn > b.syncSeq {
			return errInvalidSyncToken
		}
	}
	return nil
}

func (b *Backend) CurrentSyncToken() string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return fmt.Sprintf("id=%s;sn=%d", b.syncID, b.syncSeq)
}

func (b *Backend) PutAppConfigKV(key, label, value, ct, ifMatch, ifNoneMatch string, tags map[string]string) (*appConfigKV, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	k := appCfgKey(key, label)
	cur, exists := b.appConfig[k]
	if exists && cur.Locked {
		return nil, errLocked
	}
	if ifMatch != "" {
		if !exists || (ifMatch != "*" && strings.Trim(ifMatch, `"`) != strings.Trim(cur.ETag, `"`)) {
			return nil, errPrecondition
		}
	}
	if ifNoneMatch == "*" && exists {
		return nil, errPrecondition
	}
	b.syncSeq++
	entry := &appConfigKV{
		Key:          key,
		Label:        label,
		Value:        value,
		ContentType:  ct,
		ETag:         uuid.NewString(),
		Locked:       false,
		LastModified: time.Now().UTC().Format(time.RFC3339),
		Tags:         maps.Clone(tags),
		Seq:          b.syncSeq,
	}
	b.appConfig[k] = entry
	cp := *entry
	return &cp, nil
}

func (b *Backend) GetAppConfigKV(key, label, ifNoneMatch string) (*appConfigKV, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	entry, ok := b.appConfig[appCfgKey(key, label)]
	if !ok {
		return nil, errNotFound
	}
	if ifNoneMatch != "" && (ifNoneMatch == "*" || strings.Trim(ifNoneMatch, `"`) == strings.Trim(entry.ETag, `"`)) {
		return nil, errNotModified
	}
	cp := *entry
	return &cp, nil
}

func (b *Backend) DeleteAppConfigKV(key, label string) (*appConfigKV, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	k := appCfgKey(key, label)
	entry, ok := b.appConfig[k]
	if !ok {
		return nil, errNotFound
	}
	if entry.Locked {
		return nil, errLocked
	}
	cp := *entry
	delete(b.appConfig, k)
	b.syncSeq++
	return &cp, nil
}

func (b *Backend) SetAppConfigLock(key, label string, locked bool) (*appConfigKV, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	entry, ok := b.appConfig[appCfgKey(key, label)]
	if !ok {
		return nil, errNotFound
	}
	entry.Locked = locked
	entry.ETag = uuid.NewString()
	b.syncSeq++
	cp := *entry
	return &cp, nil
}

func (b *Backend) ListAppConfigKVs(keyFilter, labelFilter string) []appConfigKV {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var out []appConfigKV
	for _, entry := range b.appConfig {
		if keyFilter != "" && keyFilter != "*" && !strings.HasPrefix(entry.Key, strings.TrimSuffix(keyFilter, "*")) {
			continue
		}
		if labelFilter != "" && labelFilter != "*" && entry.Label != labelFilter {
			continue
		}
		out = append(out, *entry)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

// ---------------------------------------------------------------------------
// mockgcp HTTP JSON REST helpers
// ---------------------------------------------------------------------------

func (b *Backend) doMockJSON(ctx context.Context, method, path string, body any) ([]byte, int, error) {
	var r io.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		r = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, b.mockGCPEndpoint+path, r)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := b.httpClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	return data, resp.StatusCode, nil
}

func (b *Backend) mockGCPCreateSecret(ctx context.Context, gcpID, payload string) error {
	_, _, err := b.doMockJSON(ctx, http.MethodPost,
		fmt.Sprintf("/v1/projects/%s/secrets?secretId=%s", b.projectID, url.QueryEscape(gcpID)),
		map[string]any{"replication": map[string]any{"automatic": map[string]any{}}})
	if err != nil {
		return err
	}
	return b.mockGCPAddSecretVersion(ctx, gcpID, payload)
}

func (b *Backend) mockGCPAddSecretVersion(ctx context.Context, gcpID, payload string) error {
	_, _, err := b.doMockJSON(ctx, http.MethodPost,
		fmt.Sprintf("/v1/projects/%s/secrets/%s:addVersion", b.projectID, url.PathEscape(gcpID)),
		map[string]any{"payload": map[string]any{"data": base64.StdEncoding.EncodeToString([]byte(payload))}})
	return err
}

func (b *Backend) mockGCPAccessSecretVersion(ctx context.Context, gcpID, ver string) (string, error) {
	data, code, err := b.doMockJSON(ctx, http.MethodGet,
		fmt.Sprintf("/v1/projects/%s/secrets/%s/versions/%s:access", b.projectID, url.PathEscape(gcpID), url.PathEscape(ver)), nil)
	if err != nil || code < 200 || code >= 300 {
		return "", fmt.Errorf("status %d", code)
	}
	var res struct {
		Payload struct {
			Data string `json:"data"`
		} `json:"payload"`
	}
	if err := json.Unmarshal(data, &res); err != nil {
		return "", err
	}
	raw, err := base64.StdEncoding.DecodeString(res.Payload.Data)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func (b *Backend) mockGCPDeleteSecret(ctx context.Context, gcpID string) error {
	_, _, err := b.doMockJSON(ctx, http.MethodDelete, fmt.Sprintf("/v1/projects/%s/secrets/%s", b.projectID, url.PathEscape(gcpID)), nil)
	return err
}

func (b *Backend) mockGCPPutParameter(ctx context.Context, paramID, payload string) error {
	_, _, _ = b.doMockJSON(ctx, http.MethodPost,
		fmt.Sprintf("/v1/projects/%s/locations/global/parameters?parameterId=%s", b.projectID, url.QueryEscape(paramID)),
		map[string]any{"format": "UNFORMATTED"})
	_, _, err := b.doMockJSON(ctx, http.MethodPost,
		fmt.Sprintf("/v1/projects/%s/locations/global/parameters/%s/versions?parameterVersionId=v%d", b.projectID, url.PathEscape(paramID), time.Now().UnixNano()),
		map[string]any{"payload": map[string]any{"data": base64.StdEncoding.EncodeToString([]byte(payload))}})
	return err
}

func (b *Backend) mockGCPCreateKMSKey(ctx context.Context, resName, purpose, alg string) error {
	// Key auto-creates on encrypt/sign/publicKey in mockgcp, or explicit create via parent path.
	parent, keyID, found := strings.Cut(resName, "/cryptoKeys/")
	if !found {
		return nil
	}
	_, _, err := b.doMockJSON(ctx, http.MethodPost,
		fmt.Sprintf("/v1/%s/cryptoKeys?cryptoKeyId=%s", parent, url.QueryEscape(keyID)),
		map[string]any{"purpose": purpose, "versionTemplate": map[string]any{"algorithm": alg}})
	return err
}

func (b *Backend) mockGCPGetKMSPublicKey(ctx context.Context, resName string) (string, error) {
	data, code, err := b.doMockJSON(ctx, http.MethodGet, fmt.Sprintf("/v1/%s/cryptoKeyVersions/1/publicKey", resName), nil)
	if err != nil || code < 200 || code >= 300 {
		return "", fmt.Errorf("kms publicKey status %d", code)
	}
	var res struct {
		Pem string `json:"pem"`
	}
	_ = json.Unmarshal(data, &res)
	return res.Pem, nil
}

func (b *Backend) mockGCPKMSEncrypt(ctx context.Context, resName string, pt, aad []byte) ([]byte, error) {
	body := map[string]any{
		"plaintext": base64.StdEncoding.EncodeToString(pt),
	}
	if len(aad) > 0 {
		body["additionalAuthenticatedData"] = base64.StdEncoding.EncodeToString(aad)
	}
	data, code, err := b.doMockJSON(ctx, http.MethodPost, fmt.Sprintf("/v1/%s:encrypt", resName), body)
	if err != nil || code < 200 || code >= 300 {
		return nil, fmt.Errorf("kms encrypt failed status %d", code)
	}
	var res struct {
		Ciphertext string `json:"ciphertext"`
	}
	if err := json.Unmarshal(data, &res); err != nil {
		return nil, err
	}
	return base64.StdEncoding.DecodeString(res.Ciphertext)
}

func (b *Backend) mockGCPKMSDecrypt(ctx context.Context, resName string, ct, aad []byte) ([]byte, error) {
	body := map[string]any{
		"ciphertext": base64.StdEncoding.EncodeToString(ct),
	}
	if len(aad) > 0 {
		body["additionalAuthenticatedData"] = base64.StdEncoding.EncodeToString(aad)
	}
	data, code, err := b.doMockJSON(ctx, http.MethodPost, fmt.Sprintf("/v1/%s:decrypt", resName), body)
	if err != nil || code < 200 || code >= 300 {
		return nil, errInvalidCiphertext
	}
	var res struct {
		Plaintext string `json:"plaintext"`
	}
	if err := json.Unmarshal(data, &res); err != nil {
		return nil, errInvalidCiphertext
	}
	return base64.StdEncoding.DecodeString(res.Plaintext)
}

func (b *Backend) mockGCPKMSSign(ctx context.Context, resName string, digest []byte, alg string) ([]byte, error) {
	digestField := "sha256"
	if strings.Contains(alg, "384") {
		digestField = "sha384"
	} else if strings.Contains(alg, "512") {
		digestField = "sha512"
	}
	body := map[string]any{
		"digest": map[string]any{
			digestField: base64.StdEncoding.EncodeToString(digest),
		},
	}
	data, code, err := b.doMockJSON(ctx, http.MethodPost, fmt.Sprintf("/v1/%s/cryptoKeyVersions/1:asymmetricSign", resName), body)
	if err != nil || code < 200 || code >= 300 {
		return nil, fmt.Errorf("kms sign status %d", code)
	}
	var res struct {
		Signature string `json:"signature"`
	}
	if err := json.Unmarshal(data, &res); err != nil {
		return nil, err
	}
	return base64.StdEncoding.DecodeString(res.Signature)
}

// ---------------------------------------------------------------------------
// Live GCP HTTP JSON REST + ADC helpers (Secret Manager, KMS, Parameter Manager)
// ---------------------------------------------------------------------------

func (b *Backend) resolveADCToken(ctx context.Context) string {
	if tok, ok := gcpclient.BearerTokenFromContext(ctx); ok && tok != "" {
		return tok
	}
	if b.tokenProvider != nil {
		if tok, err := b.tokenProvider(ctx); err == nil {
			return strings.TrimSpace(tok)
		}
		return ""
	}
	b.adcMu.Lock()
	if !b.adcTried {
		b.adcTried = true
		if ts, err := google.DefaultTokenSource(context.Background(), gcpclient.DefaultCloudPlatformScope); err == nil {
			b.adcSource = ts
		}
	}
	ts := b.adcSource
	b.adcMu.Unlock()
	if ts == nil {
		return ""
	}
	tok, err := ts.Token()
	if err != nil || tok == nil {
		return ""
	}
	return strings.TrimSpace(tok.AccessToken)
}

func (b *Backend) doGCPJSON(ctx context.Context, baseURL, method, path string, body any) ([]byte, int, error) {
	var r io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return nil, 0, err
		}
		r = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(baseURL, "/")+path, r)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	if tok := b.resolveADCToken(ctx); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	if attr, ok := audit.AttributionFromContext(ctx); ok {
		attr.InjectHTTPHeaders(req.Header, false)
	} else if reason, ok := gcpclient.RequestReasonFromContext(ctx); ok && reason != "" {
		req.Header.Set(audit.HeaderRequestReason, reason)
	}
	resp, err := b.httpClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if err != nil {
		return nil, resp.StatusCode, err
	}
	return data, resp.StatusCode, nil
}

func extractGCPUpstreamSnippet(body []byte) string {
	trimmed := strings.TrimSpace(string(body))
	if trimmed == "" {
		return ""
	}
	var googleErr struct {
		Error struct {
			Message string `json:"message"`
			Status  string `json:"status"`
		} `json:"error"`
		Message string `json:"message"`
	}
	msg := ""
	if json.Unmarshal(body, &googleErr) == nil {
		if googleErr.Error.Message != "" {
			if googleErr.Error.Status != "" {
				msg = googleErr.Error.Status + ": " + googleErr.Error.Message
			} else {
				msg = googleErr.Error.Message
			}
		} else if googleErr.Message != "" {
			msg = googleErr.Message
		}
	}
	if msg == "" {
		msg = trimmed
	}
	if len(msg) > 512 {
		msg = msg[:512]
	}
	return errmap.SanitizeWireMessage(msg)
}

func mapGCPHTTPStatus(op string, code int, body []byte) error {
	snippet := extractGCPUpstreamSnippet(body)
	switch code {
	case http.StatusNotFound:
		if snippet != "" {
			return fmt.Errorf("%w: %s: %s", errNotFound, op, snippet)
		}
		return errNotFound
	case http.StatusConflict:
		return errAlreadyExists
	case http.StatusForbidden, http.StatusUnauthorized:
		slog.Warn("secretskms: upstream GCP access denied", "op", op, "status", code, "detail", snippet)
		if snippet != "" {
			return fmt.Errorf("%w: %s (HTTP %d): %s", errAccessDenied, op, code, snippet)
		}
		return fmt.Errorf("%w: %s (HTTP %d)", errAccessDenied, op, code)
	case http.StatusBadRequest:
		if snippet != "" {
			return fmt.Errorf("%w: %s: %s", errInvalidRequest, op, snippet)
		}
		return errInvalidRequest
	default:
		slog.Warn("secretskms: upstream GCP request failed", "op", op, "status", code, "detail", snippet)
		if snippet != "" {
			return fmt.Errorf("gcp %s failed with status %d: %s", op, code, snippet)
		}
		return fmt.Errorf("gcp %s failed with status %d", op, code)
	}
}

func (b *Backend) liveGCPCreateSecret(ctx context.Context, gcpID, payload string) error {
	data, code, err := b.doGCPJSON(ctx, b.secretManagerEndpoint, http.MethodPost,
		fmt.Sprintf("/v1/projects/%s/secrets?secretId=%s", b.projectID, url.QueryEscape(gcpID)),
		map[string]any{"replication": map[string]any{"automatic": map[string]any{}}})
	if err != nil {
		return err
	}
	if code < 200 || code >= 300 {
		return mapGCPHTTPStatus("secretmanager.createSecret", code, data)
	}
	return b.liveGCPAddSecretVersion(ctx, gcpID, payload)
}

func (b *Backend) liveGCPUpsertSecret(ctx context.Context, gcpID, payload string, overwrite bool) error {
	data, code, err := b.doGCPJSON(ctx, b.secretManagerEndpoint, http.MethodPost,
		fmt.Sprintf("/v1/projects/%s/secrets?secretId=%s", b.projectID, url.QueryEscape(gcpID)),
		map[string]any{"replication": map[string]any{"automatic": map[string]any{}}})
	if err != nil {
		return err
	}
	if code == http.StatusConflict {
		if !overwrite {
			return errAlreadyExists
		}
	} else if code < 200 || code >= 300 {
		return mapGCPHTTPStatus("secretmanager.upsertSecret", code, data)
	}
	return b.liveGCPAddSecretVersion(ctx, gcpID, payload)
}

func (b *Backend) liveGCPAddSecretVersion(ctx context.Context, gcpID, payload string) error {
	data, code, err := b.doGCPJSON(ctx, b.secretManagerEndpoint, http.MethodPost,
		fmt.Sprintf("/v1/projects/%s/secrets/%s:addVersion", b.projectID, url.PathEscape(gcpID)),
		map[string]any{"payload": map[string]any{"data": base64.StdEncoding.EncodeToString([]byte(payload))}})
	if err != nil {
		return err
	}
	if code < 200 || code >= 300 {
		return mapGCPHTTPStatus("secretmanager.addVersion", code, data)
	}
	return nil
}

func (b *Backend) liveGCPAccessSecretVersion(ctx context.Context, gcpID, ver string) (string, error) {
	data, code, err := b.doGCPJSON(ctx, b.secretManagerEndpoint, http.MethodGet,
		fmt.Sprintf("/v1/projects/%s/secrets/%s/versions/%s:access", b.projectID, url.PathEscape(gcpID), url.PathEscape(ver)), nil)
	if err != nil {
		return "", err
	}
	if code < 200 || code >= 300 {
		return "", mapGCPHTTPStatus("secretmanager.access", code, data)
	}
	var res struct {
		Payload struct {
			Data string `json:"data"`
		} `json:"payload"`
	}
	if err := json.Unmarshal(data, &res); err != nil {
		return "", err
	}
	raw, err := base64.StdEncoding.DecodeString(res.Payload.Data)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func (b *Backend) liveGCPDescribeSecret(ctx context.Context, gcpID string) error {
	data, code, err := b.doGCPJSON(ctx, b.secretManagerEndpoint, http.MethodGet,
		fmt.Sprintf("/v1/projects/%s/secrets/%s", b.projectID, url.PathEscape(gcpID)), nil)
	if err != nil {
		return err
	}
	if code < 200 || code >= 300 {
		return mapGCPHTTPStatus("secretmanager.getSecret", code, data)
	}
	return nil
}

func (b *Backend) liveGCPListSecrets(ctx context.Context) ([]map[string]any, error) {
	data, code, err := b.doGCPJSON(ctx, b.secretManagerEndpoint, http.MethodGet,
		fmt.Sprintf("/v1/projects/%s/secrets", b.projectID), nil)
	if err != nil {
		return nil, err
	}
	if code < 200 || code >= 300 {
		return nil, mapGCPHTTPStatus("secretmanager.listSecrets", code, data)
	}
	var res struct {
		Secrets []struct {
			Name string `json:"name"`
		} `json:"secrets"`
	}
	if err := json.Unmarshal(data, &res); err != nil {
		return nil, err
	}
	out := make([]map[string]any, 0, len(res.Secrets))
	for _, s := range res.Secrets {
		short := s.Name
		if idx := strings.LastIndexByte(short, '/'); idx >= 0 {
			short = short[idx+1:]
		}
		awsName := strings.ReplaceAll(short, doubleUnderscore, "/")
		out = append(out, map[string]any{
			"ARN":         randomARN("secretsmanager", "secret", awsName),
			"Name":        awsName,
			"Description": "",
		})
	}
	return out, nil
}

func (b *Backend) liveGCPDeleteSecret(ctx context.Context, gcpID string) error {
	data, code, err := b.doGCPJSON(ctx, b.secretManagerEndpoint, http.MethodDelete,
		fmt.Sprintf("/v1/projects/%s/secrets/%s", b.projectID, url.PathEscape(gcpID)), nil)
	if err != nil {
		return err
	}
	if code < 200 || code >= 300 {
		return mapGCPHTTPStatus("secretmanager.deleteSecret", code, data)
	}
	return nil
}

func (b *Backend) liveGCPPutParameter(ctx context.Context, paramID, payload string, overwrite bool) error {
	data, code, err := b.doGCPJSON(ctx, b.parameterManagerEndpoint, http.MethodPost,
		fmt.Sprintf("/v1/projects/%s/locations/global/parameters?parameterId=%s", b.projectID, url.QueryEscape(paramID)),
		map[string]any{"format": "UNFORMATTED"})
	if err != nil {
		return err
	}
	if code == http.StatusConflict {
		if !overwrite {
			return errAlreadyExists
		}
	} else if code < 200 || code >= 300 {
		return mapGCPHTTPStatus("parametermanager.createParameter", code, data)
	}
	vData, vcode, err := b.doGCPJSON(ctx, b.parameterManagerEndpoint, http.MethodPost,
		fmt.Sprintf("/v1/projects/%s/locations/global/parameters/%s/versions?parameterVersionId=v%d", b.projectID, url.PathEscape(paramID), time.Now().UnixNano()),
		map[string]any{"payload": map[string]any{"data": base64.StdEncoding.EncodeToString([]byte(payload))}})
	if err != nil {
		return err
	}
	if vcode < 200 || vcode >= 300 {
		return mapGCPHTTPStatus("parametermanager.createParameterVersion", vcode, vData)
	}
	return nil
}

func (b *Backend) liveGCPGetParameter(ctx context.Context, paramID string) (string, error) {
	data, code, err := b.doGCPJSON(ctx, b.parameterManagerEndpoint, http.MethodGet,
		fmt.Sprintf("/v1/projects/%s/locations/global/parameters/%s/versions", b.projectID, url.PathEscape(paramID)), nil)
	if err != nil {
		return "", err
	}
	if code < 200 || code >= 300 {
		return "", mapGCPHTTPStatus("parametermanager.listParameterVersions", code, data)
	}
	var listRes struct {
		ParameterVersions []struct {
			Name    string `json:"name"`
			Payload struct {
				Data string `json:"data"`
			} `json:"payload"`
		} `json:"parameterVersions"`
	}
	if err := json.Unmarshal(data, &listRes); err != nil {
		return "", err
	}
	if len(listRes.ParameterVersions) == 0 {
		return "", errNotFound
	}
	latest := listRes.ParameterVersions[0]
	b64 := latest.Payload.Data
	if b64 == "" && latest.Name != "" {
		vData, vCode, vErr := b.doGCPJSON(ctx, b.parameterManagerEndpoint, http.MethodGet, "/v1/"+strings.TrimPrefix(latest.Name, "/"), nil)
		if vErr != nil {
			return "", vErr
		}
		if vCode < 200 || vCode >= 300 {
			return "", mapGCPHTTPStatus("parametermanager.getParameterVersion", vCode, vData)
		}
		var verDoc struct {
			Payload struct {
				Data string `json:"data"`
			} `json:"payload"`
		}
		if err := json.Unmarshal(vData, &verDoc); err != nil {
			return "", err
		}
		b64 = verDoc.Payload.Data
	}
	raw, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func (b *Backend) liveGCPDeleteParameter(ctx context.Context, paramID string) error {
	data, code, err := b.doGCPJSON(ctx, b.parameterManagerEndpoint, http.MethodDelete,
		fmt.Sprintf("/v1/projects/%s/locations/global/parameters/%s", b.projectID, url.PathEscape(paramID)), nil)
	if err != nil {
		return err
	}
	if code < 200 || code >= 300 {
		return mapGCPHTTPStatus("parametermanager.deleteParameter", code, data)
	}
	return nil
}

func (b *Backend) liveGCPCreateKMSKey(ctx context.Context, resName, purpose, alg string) error {
	parent, keyID, found := strings.Cut(resName, "/cryptoKeys/")
	if !found {
		return errInvalidRequest
	}
	createPath := fmt.Sprintf("/v1/%s/cryptoKeys?cryptoKeyId=%s", parent, url.QueryEscape(keyID))
	reqBody := map[string]any{"purpose": purpose, "versionTemplate": map[string]any{"algorithm": alg}}
	data, code, err := b.doGCPJSON(ctx, b.cloudKMSEndpoint, http.MethodPost, createPath, reqBody)
	if err != nil {
		return err
	}
	if code == http.StatusNotFound {
		// Ensure keyRing exists then retry cryptoKey creation once.
		locParent, krID, krFound := strings.Cut(parent, "/keyRings/")
		if krFound {
			_, krCode, krErr := b.doGCPJSON(ctx, b.cloudKMSEndpoint, http.MethodPost,
				fmt.Sprintf("/v1/%s/keyRings?keyRingId=%s", locParent, url.QueryEscape(krID)), map[string]any{})
			if krErr == nil && ((krCode >= 200 && krCode < 300) || krCode == http.StatusConflict) {
				data, code, err = b.doGCPJSON(ctx, b.cloudKMSEndpoint, http.MethodPost, createPath, reqBody)
				if err != nil {
					return err
				}
			}
		}
	}
	if code < 200 || code >= 300 {
		return mapGCPHTTPStatus("cloudkms.createCryptoKey", code, data)
	}
	return nil
}

func (b *Backend) liveGCPGetKMSPublicKey(ctx context.Context, resName string) (string, error) {
	data, code, err := b.doGCPJSON(ctx, b.cloudKMSEndpoint, http.MethodGet, fmt.Sprintf("/v1/%s/cryptoKeyVersions/1/publicKey", resName), nil)
	if err != nil {
		return "", err
	}
	if code < 200 || code >= 300 {
		return "", mapGCPHTTPStatus("cloudkms.getPublicKey", code, data)
	}
	var res struct {
		Pem string `json:"pem"`
	}
	if err := json.Unmarshal(data, &res); err != nil {
		return "", err
	}
	return res.Pem, nil
}

func (b *Backend) liveGCPKMSEncrypt(ctx context.Context, resName string, pt, aad []byte) ([]byte, error) {
	body := map[string]any{
		"plaintext": base64.StdEncoding.EncodeToString(pt),
	}
	if len(aad) > 0 {
		body["additionalAuthenticatedData"] = base64.StdEncoding.EncodeToString(aad)
	}
	data, code, err := b.doGCPJSON(ctx, b.cloudKMSEndpoint, http.MethodPost, fmt.Sprintf("/v1/%s:encrypt", resName), body)
	if err != nil {
		return nil, err
	}
	if code < 200 || code >= 300 {
		return nil, mapGCPHTTPStatus("cloudkms.encrypt", code, data)
	}
	var res struct {
		Ciphertext string `json:"ciphertext"`
	}
	if err := json.Unmarshal(data, &res); err != nil {
		return nil, err
	}
	return base64.StdEncoding.DecodeString(res.Ciphertext)
}

func (b *Backend) liveGCPKMSDecrypt(ctx context.Context, resName string, ct, aad []byte) ([]byte, error) {
	body := map[string]any{
		"ciphertext": base64.StdEncoding.EncodeToString(ct),
	}
	if len(aad) > 0 {
		body["additionalAuthenticatedData"] = base64.StdEncoding.EncodeToString(aad)
	}
	data, code, err := b.doGCPJSON(ctx, b.cloudKMSEndpoint, http.MethodPost, fmt.Sprintf("/v1/%s:decrypt", resName), body)
	if err != nil {
		return nil, err
	}
	if code < 200 || code >= 300 {
		return nil, errInvalidCiphertext
	}
	var res struct {
		Plaintext string `json:"plaintext"`
	}
	if err := json.Unmarshal(data, &res); err != nil {
		return nil, errInvalidCiphertext
	}
	return base64.StdEncoding.DecodeString(res.Plaintext)
}

func (b *Backend) liveGCPKMSSign(ctx context.Context, resName string, digest []byte, alg string) ([]byte, error) {
	digestField := "sha256"
	if strings.Contains(alg, "384") {
		digestField = "sha384"
	} else if strings.Contains(alg, "512") {
		digestField = "sha512"
	}
	body := map[string]any{
		"digest": map[string]any{
			digestField: base64.StdEncoding.EncodeToString(digest),
		},
	}
	data, code, err := b.doGCPJSON(ctx, b.cloudKMSEndpoint, http.MethodPost, fmt.Sprintf("/v1/%s/cryptoKeyVersions/1:asymmetricSign", resName), body)
	if err != nil {
		return nil, err
	}
	if code < 200 || code >= 300 {
		return nil, mapGCPHTTPStatus("cloudkms.asymmetricSign", code, data)
	}
	var res struct {
		Signature string `json:"signature"`
	}
	if err := json.Unmarshal(data, &res); err != nil {
		return nil, err
	}
	return base64.StdEncoding.DecodeString(res.Signature)
}
