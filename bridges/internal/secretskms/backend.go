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

// Backend executes secrets, parameters, KMS, Key Vault, and App Config operations
// backed by mockgcp (when MOCKGCP_ENDPOINT != "") plus local stateful parity.
type Backend struct {
	mockGCPEndpoint string
	projectID       string
	httpClient      *http.Client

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
	ep := strings.TrimRight(strings.TrimSpace(mockGCPEndpoint), "/")
	if ep != "" && !strings.HasPrefix(ep, "http://") && !strings.HasPrefix(ep, "https://") {
		ep = "http://" + ep
	}
	b := &Backend{
		mockGCPEndpoint: ep,
		projectID:       defaultProject,
		httpClient:      &http.Client{Timeout: 10 * time.Second},
		secrets:         make(map[string]*smSecret),
		params:          make(map[string]*ssmParam),
		kmsKeys:         make(map[string]*kmsKeyRecord),
		kmsAliases:      make(map[string]string),
		kvSecrets:       make(map[string]*kvSecret),
		kvKeys:          make(map[string]*kvKey),
		kvCerts:         make(map[string]*kvCert),
		appConfig:       make(map[string]*appConfigKV),
		appSnapshots:    make(map[string]map[string]appConfigKV),
		syncID:          "e2e-sync-0",
	}
	if seedFixtures || ep != "" {
		b.seedDefaultE2EFixtures(ctx)
	}
	return b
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
	defer b.mu.Unlock()
	if existing, ok := b.secrets[awsName]; ok && !existing.Deleted {
		return nil, errAlreadyExists
	}

	if b.mockGCPEndpoint != "" {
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
	b.secrets[awsName] = sec
	return map[string]any{
		"ARN":       arn,
		"Name":      awsName,
		"VersionId": verID,
	}, nil
}

func (b *Backend) PutSecretValue(ctx context.Context, secretID, secretStr, clientToken string, stages []string) (map[string]any, error) {
	awsName, gcpID := NormalizeSecretName(secretID)
	b.mu.Lock()
	defer b.mu.Unlock()
	sec, ok := b.secrets[awsName]
	if !ok || sec.Deleted {
		return nil, errNotFound
	}
	if b.mockGCPEndpoint != "" {
		_ = b.mockGCPAddSecretVersion(ctx, gcpID, secretStr)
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
	awsName, _ := NormalizeSecretName(secretID)
	b.mu.RLock()
	defer b.mu.RUnlock()
	sec, ok := b.secrets[awsName]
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
	b.mu.Lock()
	defer b.mu.Unlock()
	sec, ok := b.secrets[awsName]
	if !ok || sec.Deleted {
		return nil, errNotFound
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
	defer b.mu.Unlock()
	if cur, ok := b.params[name]; ok && !cur.Deleted && !overwrite {
		return nil, errAlreadyExists
	}
	var ver int64 = 1
	if cur, ok := b.params[name]; ok {
		ver = cur.Version + 1
	}
	if b.mockGCPEndpoint != "" {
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
	b.params[name] = p
	return map[string]any{
		"Version": ver,
		"Tier":    "Standard",
	}, nil
}

func (b *Backend) GetParameter(ctx context.Context, name string, withDecryption bool) (map[string]any, error) {
	b.mu.RLock()
	p, ok := b.params[name]
	if !ok || p.Deleted {
		b.mu.RUnlock()
		return nil, errNotFound
	}
	cp := *p
	b.mu.RUnlock()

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
	b.mu.Lock()
	defer b.mu.Unlock()
	p, ok := b.params[name]
	if !ok || p.Deleted {
		return errNotFound
	}
	delete(b.params, name)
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
	resName := fmt.Sprintf("projects/%s/locations/global/keyRings/%s/cryptoKeys/%s", b.projectID, defaultKeyRing, keyID)
	rec := &kmsKeyRecord{
		KeyID:       keyID,
		ARN:         fmt.Sprintf("arn:aws:kms:us-east-1:000000000000:key/%s", keyID),
		Resource:    resName,
		KeySpec:     keySpec,
		KeyUsage:    keyUsage,
		Enabled:     true,
		Description: desc,
	}

	if b.mockGCPEndpoint != "" {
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
	rec, ok := b.kmsKeys[s]
	return rec, ok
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
	if b.mockGCPEndpoint != "" {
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
	rec, ok := b.resolveKMSLocked(keyID)
	b.mu.RUnlock()
	if !ok {
		return "", nil, errNotFound
	}
	digest, hashFunc := computeKMSDigest(msg, msgType, alg)
	_ = hashFunc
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
	rec, ok := b.resolveKMSLocked(keyID)
	b.mu.RUnlock()
	if !ok {
		return "", false, errNotFound
	}
	pemStr := rec.PublicPEM
	if pemStr == "" && b.mockGCPEndpoint != "" {
		pemStr, err = b.mockGCPGetKMSPublicKey(ctx, rec.Resource)
		if err != nil {
			return "", false, err
		}
		b.mu.Lock()
		rec.PublicPEM = pemStr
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
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now().Unix()
	ver := uuid.NewString()
	_, gcpID := NormalizeSecretName("kv/" + name)
	if b.mockGCPEndpoint != "" {
		_ = b.mockGCPCreateSecret(ctx, gcpID, value)
	}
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
