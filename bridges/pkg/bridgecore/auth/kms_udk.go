package auth

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cache"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

const (
	// DefaultSecretManagerEndpoint is the production Google Cloud Secret Manager REST endpoint.
	DefaultSecretManagerEndpoint = "https://secretmanager.googleapis.com"
	maxSecretResponseBytes       = 1 << 20 // 1 MiB
	defaultUDKCacheTTL           = 5 * time.Minute
	defaultUDKCacheEntries       = 4096
)

var udkWrappedMasterAAD = []byte("bridgecore:azure-udk-master:v1")

// KMSMacUDKConfig configures a KMSMacUDKDeriver.
type KMSMacUDKConfig struct {
	Client              KMSMacClient
	PrimaryKeyVersion   string
	PreviousKeyVersions []string
	CacheTTL            time.Duration
	MaxCacheEntries     int
}

// KMSMacUDKDeriver derives deterministic Azure User Delegation signing keys via
// Cloud KMS MAC keys so replicas share signing keys without exposing raw master key bytes.
type KMSMacUDKDeriver struct {
	client     KMSMacClient
	primary    string
	previous   []string
	deriveCache *cache.Cache

	mu     sync.RWMutex
	closed bool
}

var _ UDKKeyDeriver = (*KMSMacUDKDeriver)(nil)

// NewKMSMacUDKDeriver constructs a KMSMacUDKDeriver. If PrimaryKeyVersion does
// not specify /cryptoKeyVersions/ and Client implements KMSVersionLister, enabled
// versions are resolved automatically (newest as primary, older enabled versions as
// rotation candidates).
func NewKMSMacUDKDeriver(ctx context.Context, cfg KMSMacUDKConfig) (*KMSMacUDKDeriver, error) {
	if cfg.Client == nil {
		return nil, errors.New("auth: KMSMacClient is required")
	}
	primary := strings.TrimPrefix(strings.TrimSpace(cfg.PrimaryKeyVersion), "/")
	if primary == "" {
		return nil, errors.New("auth: KMS UDK primary key version is required")
	}
	prevSet := make(map[string]struct{})
	var prev []string
	addPrev := func(v string) {
		v = strings.TrimPrefix(strings.TrimSpace(v), "/")
		if v == "" || v == primary {
			return
		}
		if _, ok := prevSet[v]; ok {
			return
		}
		prevSet[v] = struct{}{}
		prev = append(prev, v)
	}

	if !strings.Contains(primary, "/cryptoKeyVersions/") {
		lister, ok := cfg.Client.(KMSVersionLister)
		if !ok {
			return nil, errors.New("auth: KMS UDK key must include /cryptoKeyVersions/ when version listing is unavailable")
		}
		versions, err := lister.ListEnabledCryptoKeyVersions(ctx, primary)
		if err != nil {
			return nil, fmt.Errorf("auth: listing enabled KMS UDK versions for %q: %w", primary, err)
		}
		if len(versions) == 0 {
			return nil, fmt.Errorf("auth: no ENABLED KMS CryptoKeyVersions found for %q", primary)
		}
		primary = versions[0]
		for _, v := range versions[1:] {
			addPrev(v)
		}
	}
	for _, v := range cfg.PreviousKeyVersions {
		addPrev(v)
	}

	ttl := cfg.CacheTTL
	if ttl <= 0 {
		ttl = defaultUDKCacheTTL
	}
	maxEntries := cfg.MaxCacheEntries
	if maxEntries <= 0 {
		maxEntries = defaultUDKCacheEntries
	}
	c, err := cache.New(cache.Config{
		DefaultTTL:     ttl,
		MaxEntries:     maxEntries,
		DisableJitter:  true,
	})
	if err != nil {
		return nil, fmt.Errorf("auth: init KMS UDK cache: %w", err)
	}
	return &KMSMacUDKDeriver{
		client:      cfg.Client,
		primary:     primary,
		previous:    prev,
		deriveCache: c,
	}, nil
}

// DeriveUDK derives the active signing key using the primary KMS MAC key version.
func (d *KMSMacUDKDeriver) DeriveUDK(ctx context.Context, k UserDelegationKey) ([]byte, error) {
	return d.deriveWithVersion(ctx, d.primary, udkDerivationMessage(k))
}

// DeriveCandidateUDKs returns derived keys for the primary and all configured
// previous KMS MAC key versions so tokens remain valid across rotations.
func (d *KMSMacUDKDeriver) DeriveCandidateUDKs(ctx context.Context, k UserDelegationKey) ([][]byte, error) {
	msg := udkDerivationMessage(k)
	out := make([][]byte, 0, 1+len(d.previous))
	first, err := d.deriveWithVersion(ctx, d.primary, msg)
	if err != nil {
		return nil, err
	}
	out = append(out, first)
	for _, v := range d.previous {
		cand, err := d.deriveWithVersion(ctx, v, msg)
		if err != nil {
			return nil, err
		}
		out = append(out, cand)
	}
	return out, nil
}

func (d *KMSMacUDKDeriver) deriveWithVersion(ctx context.Context, version string, msg []byte) ([]byte, error) {
	d.mu.RLock()
	closed := d.closed
	d.mu.RUnlock()
	if closed {
		return nil, ErrSealerClosed
	}
	digest := sha256.Sum256(msg)
	ck := cache.Key{
		Principal: "azure-udk",
		Namespace: "kms-mac",
		Resource:  version,
		Alias:     base64.RawURLEncoding.EncodeToString(digest[:]),
	}
	val, _, err := d.deriveCache.GetOrLoad(ctx, ck, func(loadCtx context.Context) ([]byte, error) {
		mac, merr := d.client.MacSign(loadCtx, version, msg)
		if merr != nil {
			return nil, merr
		}
		if len(mac) == 0 {
			return nil, errors.New("auth: empty MAC returned by KMS")
		}
		return bytes.Clone(mac), nil
	})
	if err != nil {
		if errors.Is(err, cache.ErrCacheClosed) {
			return nil, ErrSealerClosed
		}
		return nil, err
	}
	return bytes.Clone(val), nil
}

// Close clears cached derived keys and prevents future derivations.
func (d *KMSMacUDKDeriver) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	d.mu.Unlock()
	return d.deriveCache.Close()
}

// SecretManagerClientConfig configures SecretManagerClient.
type SecretManagerClientConfig struct {
	Endpoint      string
	HTTPClient    *http.Client
	Credentials   *gcpclient.BearerTokenCredentials
	TokenProvider gcpclient.TokenProvider
}

// SecretManagerClient accesses Secret Manager secret versions via REST v1.
type SecretManagerClient struct {
	endpoint      string
	httpClient    *http.Client
	creds         *gcpclient.BearerTokenCredentials
	tokenProvider gcpclient.TokenProvider
}

// NewSecretManagerClient constructs a SecretManagerClient using ADC bearer credentials
// unless TokenProvider or Credentials is supplied.
func NewSecretManagerClient(cfg SecretManagerClientConfig) *SecretManagerClient {
	ep := strings.TrimRight(strings.TrimSpace(cfg.Endpoint), "/")
	if ep == "" {
		ep = DefaultSecretManagerEndpoint
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 10 * time.Second}
	}
	creds := cfg.Credentials
	if creds == nil && cfg.TokenProvider == nil {
		creds = gcpclient.NewADCBearerCredentials(gcpclient.TargetService("secretmanager"))
	}
	return &SecretManagerClient{
		endpoint:      ep,
		httpClient:    hc,
		creds:         creds,
		tokenProvider: cfg.TokenProvider,
	}
}

// AccessSecretVersion fetches and base64-decodes payload.data for a secret version resource name.
func (c *SecretManagerClient) AccessSecretVersion(ctx context.Context, name string) ([]byte, error) {
	trimmed := strings.TrimPrefix(strings.TrimSpace(name), "/")
	if trimmed == "" {
		return nil, errors.New("auth: secret manager version name is required")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/v1/%s:access", c.endpoint, trimmed), nil)
	if err != nil {
		return nil, fmt.Errorf("auth: build secret manager request: %w", err)
	}
	if c.tokenProvider != nil {
		tok, err := c.tokenProvider(ctx)
		if err != nil {
			return nil, fmt.Errorf("auth: secret manager token provider: %w", err)
		}
		tok = strings.TrimSpace(tok)
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
	} else if c.creds != nil {
		md, err := c.creds.GetRequestMetadata(ctx)
		if err != nil {
			return nil, fmt.Errorf("auth: secret manager credentials: %w", err)
		}
		if authz := md["authorization"]; authz != "" {
			req.Header.Set("Authorization", authz)
		}
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("auth: secret manager request failed: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxSecretResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("auth: read secret manager response: %w", err)
	}
	if len(body) > maxSecretResponseBytes {
		return nil, errors.New("auth: secret manager response exceeds 1 MiB limit")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("auth: secret manager returned HTTP %d", resp.StatusCode)
	}
	var out struct {
		Payload struct {
			Data string `json:"data"`
		} `json:"payload"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, fmt.Errorf("auth: decode secret manager response: %w", err)
	}
	decoded, err := base64.StdEncoding.DecodeString(out.Payload.Data)
	if err != nil {
		return nil, fmt.Errorf("auth: decode secret manager payload: %w", err)
	}
	return decoded, nil
}

// UDKEnvConfig configures NewUDKDeriverFromEnv.
type UDKEnvConfig struct {
	ListenAddr                     string
	RequirePersistentOnNonLoopback bool
	STSSessionKMSKeyID             string
	LookupEnv                      func(string) string
	KMSClient                      *CloudKMSClient
	SecretClient                   *SecretManagerClient
}

// HasPersistentUDKEnv reports whether any persistent AZURE_UDK_* environment variable is set.
func HasPersistentUDKEnv(lookup func(string) string) bool {
	if lookup == nil {
		lookup = os.Getenv
	}
	for _, k := range []string{
		EnvAzureUDKKMSKeyID,
		EnvAzureUDKWrappedMasterKey,
		EnvAzureUDKSecretName,
		EnvAzureUDKMasterKey,
	} {
		if strings.TrimSpace(lookup(k)) != "" {
			return true
		}
	}
	return false
}

// NewUDKDeriverFromEnv constructs a cluster-shared UDKKeyDeriver from environment variables.
// Precedence:
//  1. AZURE_UDK_KMS_KEY_ID (+ AZURE_UDK_KMS_PREVIOUS_KEY_IDS) via Cloud KMS :macSign
//  2. AZURE_UDK_WRAPPED_MASTER_KEY (+ AZURE_UDK_WRAPPED_PREVIOUS_KEYS) unwrapped via Cloud KMS :decrypt
//  3. AZURE_UDK_SECRET_NAME (+ AZURE_UDK_PREVIOUS_SECRET_NAMES) via Secret Manager :access
//  4. AZURE_UDK_MASTER_KEY (+ AZURE_UDK_PREVIOUS_KEYS) base64-encoded master key
//  5. Ephemeral in-process key on loopback only (refused on non-loopback when RequirePersistentOnNonLoopback is true).
func NewUDKDeriverFromEnv(ctx context.Context, cfg UDKEnvConfig) (UDKKeyDeriver, func(context.Context) error, error) {
	lookup := cfg.LookupEnv
	if lookup == nil {
		lookup = os.Getenv
	}
	kmsClient := cfg.KMSClient
	getKMSClient := func() *CloudKMSClient {
		if kmsClient == nil {
			kmsClient = NewCloudKMSClient(CloudKMSClientConfig{
				Endpoint: strings.TrimSpace(lookup("CLOUD_KMS_ENDPOINT")),
			})
		}
		return kmsClient
	}
	secretClient := cfg.SecretClient
	getSecretClient := func() *SecretManagerClient {
		if secretClient == nil {
			secretClient = NewSecretManagerClient(SecretManagerClientConfig{
				Endpoint: strings.TrimSpace(lookup("SECRET_MANAGER_ENDPOINT")),
			})
		}
		return secretClient
	}

	wrappedPrimary := strings.TrimSpace(lookup(EnvAzureUDKWrappedMasterKey))
	kmsKey := strings.TrimPrefix(strings.TrimSpace(lookup(EnvAzureUDKKMSKeyID)), "/")
	secretPrimary := strings.TrimSpace(lookup(EnvAzureUDKSecretName))
	rawPrimary := strings.TrimSpace(lookup(EnvAzureUDKMasterKey))

	// 1. KMS MAC signing key (skip if wrapped key mode explicitly requested).
	if kmsKey != "" && wrappedPrimary == "" {
		d, err := NewKMSMacUDKDeriver(ctx, KMSMacUDKConfig{
			Client:              getKMSClient(),
			PrimaryKeyVersion:   kmsKey,
			PreviousKeyVersions: splitTrimmedCSV(lookup(EnvAzureUDKKMSPreviousKeyIDs)),
		})
		if err != nil {
			return nil, nil, err
		}
		return d, func(context.Context) error { return d.Close() }, nil
	}

	// 2. KMS-wrapped master key(s).
	if wrappedPrimary != "" {
		unwrapKey := strings.TrimPrefix(strings.TrimSpace(cfg.STSSessionKMSKeyID), "/")
		if unwrapKey == "" {
			unwrapKey = kmsKey
		}
		if unwrapKey == "" {
			return nil, nil, fmt.Errorf("auth: %s requires %s or %s", EnvAzureUDKWrappedMasterKey, EnvSTSSessionKMSKeyID, EnvAzureUDKKMSKeyID)
		}
		client := getKMSClient()
		decryptKey := func(b64CT, envName string) ([]byte, error) {
			ct, err := base64.StdEncoding.DecodeString(b64CT)
			if err != nil || len(ct) == 0 {
				return nil, fmt.Errorf("auth: invalid base64 ciphertext in %s", envName)
			}
			pt, err := client.Decrypt(ctx, unwrapKey, ct, udkWrappedMasterAAD)
			if err != nil {
				return nil, fmt.Errorf("auth: decrypt %s: %w", envName, err)
			}
			if len(pt) < 16 {
				clear(pt)
				return nil, fmt.Errorf("auth: decrypted %s must be at least 16 bytes", envName)
			}
			return pt, nil
		}
		primary, err := decryptKey(wrappedPrimary, EnvAzureUDKWrappedMasterKey)
		if err != nil {
			return nil, nil, err
		}
		prevRaw := splitTrimmedCSV(lookup(EnvAzureUDKWrappedPreviousKeys))
		prevKeys := make([][]byte, 0, len(prevRaw))
		for _, item := range prevRaw {
			pk, derr := decryptKey(item, EnvAzureUDKWrappedPreviousKeys)
			if derr != nil {
				clear(primary)
				for _, prev := range prevKeys {
					clear(prev)
				}
				return nil, nil, derr
			}
			prevKeys = append(prevKeys, pk)
		}
		d, err := NewHMACUDKDeriver(primary, prevKeys...)
		clear(primary)
		for _, prev := range prevKeys {
			clear(prev)
		}
		if err != nil {
			return nil, nil, err
		}
		return d, func(context.Context) error { return d.Close() }, nil
	}

	// 3. Secret Manager secret version(s).
	if secretPrimary != "" {
		client := getSecretClient()
		loadSecret := func(name, envName string) ([]byte, error) {
			raw, err := client.AccessSecretVersion(ctx, name)
			if err != nil {
				return nil, fmt.Errorf("auth: load %s (%q): %w", envName, name, err)
			}
			key, kerr := decodeSecretUDKKey(raw)
			if kerr != nil {
				clear(raw)
				return nil, fmt.Errorf("auth: invalid %s (%q): %w", envName, name, kerr)
			}
			clear(raw)
			return key, nil
		}
		primary, err := loadSecret(secretPrimary, EnvAzureUDKSecretName)
		if err != nil {
			return nil, nil, err
		}
		prevNames := splitTrimmedCSV(lookup(EnvAzureUDKPreviousSecretNames))
		prevKeys := make([][]byte, 0, len(prevNames))
		for _, name := range prevNames {
			pk, derr := loadSecret(name, EnvAzureUDKPreviousSecretNames)
			if derr != nil {
				clear(primary)
				for _, prev := range prevKeys {
					clear(prev)
				}
				return nil, nil, derr
			}
			prevKeys = append(prevKeys, pk)
		}
		d, err := NewHMACUDKDeriver(primary, prevKeys...)
		clear(primary)
		for _, prev := range prevKeys {
			clear(prev)
		}
		if err != nil {
			return nil, nil, err
		}
		return d, func(context.Context) error { return d.Close() }, nil
	}

	// 4. Direct base64-encoded master key(s).
	if rawPrimary != "" {
		primary, err := decodeBase64UDKKey(rawPrimary, EnvAzureUDKMasterKey)
		if err != nil {
			return nil, nil, err
		}
		prevRaw := splitTrimmedCSV(lookup(EnvAzureUDKPreviousKeys))
		prevKeys := make([][]byte, 0, len(prevRaw))
		for _, item := range prevRaw {
			pk, derr := decodeBase64UDKKey(item, EnvAzureUDKPreviousKeys)
			if derr != nil {
				clear(primary)
				for _, prev := range prevKeys {
					clear(prev)
				}
				return nil, nil, derr
			}
			prevKeys = append(prevKeys, pk)
		}
		d, err := NewHMACUDKDeriver(primary, prevKeys...)
		clear(primary)
		for _, prev := range prevKeys {
			clear(prev)
		}
		if err != nil {
			return nil, nil, err
		}
		return d, func(context.Context) error { return d.Close() }, nil
	}

	// 5. Fallback: refuse ephemeral keys on non-loopback binds when required.
	if cfg.RequirePersistentOnNonLoopback {
		isLoopback, err := IsLoopbackListenAddr(cfg.ListenAddr)
		if err != nil {
			return nil, nil, err
		}
		if !isLoopback {
			return nil, nil, fmt.Errorf(
				"%w: listen_addr=%q; bind to 127.0.0.1:<port>, [::1]:<port>, or localhost:<port>, or configure %s, %s, %s, or %s",
				ErrNonLoopbackEphemeralUDK, cfg.ListenAddr,
				EnvAzureUDKKMSKeyID, EnvAzureUDKWrappedMasterKey, EnvAzureUDKSecretName, EnvAzureUDKMasterKey,
			)
		}
	}
	d, err := NewHMACUDKDeriver(nil)
	if err != nil {
		return nil, nil, err
	}
	return d, func(context.Context) error { return d.Close() }, nil
}

func splitTrimmedCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func decodeBase64UDKKey(raw, envName string) ([]byte, error) {
	key, err := base64.StdEncoding.DecodeString(strings.TrimSpace(raw))
	if err != nil {
		return nil, fmt.Errorf("auth: %s must be valid base64: %w", envName, err)
	}
	if len(key) < 16 {
		clear(key)
		return nil, fmt.Errorf("auth: %s must decode to at least 16 bytes, got %d", envName, len(key))
	}
	return key, nil
}

func decodeSecretUDKKey(raw []byte) ([]byte, error) {
	trimmed := strings.TrimSpace(string(raw))
	if decoded, err := base64.StdEncoding.DecodeString(trimmed); err == nil && len(decoded) >= 16 {
		return decoded, nil
	}
	if len(raw) >= 16 {
		return bytes.Clone(raw), nil
	}
	return nil, errors.New("UDK master key must be at least 16 bytes (raw or base64)")
}
