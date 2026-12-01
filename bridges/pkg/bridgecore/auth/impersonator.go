package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

// DefaultIAMCredentialsEndpoint is the GCP IAM Service Account Credentials API endpoint.
const DefaultIAMCredentialsEndpoint = "https://iamcredentials.googleapis.com"

// ImpersonateRequest specifies parameters for IAMCredentials GenerateAccessToken.
type ImpersonateRequest struct {
	TargetServiceAccount string
	Scopes               []string
	Delegates            []string
	Lifetime             time.Duration
}

// ServiceAccountImpersonator mints short-lived OAuth2 access tokens for mapped
// GCP service accounts in VERIFIED_HMAC_MAPPING mode.
type ServiceAccountImpersonator interface {
	GenerateAccessToken(ctx context.Context, req ImpersonateRequest) (CachedToken, error)
}

// IAMCredentialsClientConfig configures IAMCredentialsClient.
type IAMCredentialsClientConfig struct {
	Endpoint      string
	BaseToken     gcpclient.TokenProvider
	DefaultScopes []string
	HTTPClient    *http.Client
	Cache         *EncryptedTokenCache
	Clock         func() time.Time
}

// IAMCredentialsClient invokes IAM Credentials :generateAccessToken over HTTP
// and caches resulting tokens in EncryptedTokenCache with singleflight + 80%
// TTL proactive refresh.
type IAMCredentialsClient struct {
	cfg        IAMCredentialsClientConfig
	httpClient *http.Client
	cache      *EncryptedTokenCache
	ownsCache  bool
	clock      func() time.Time
}

// NewIAMCredentialsClient constructs an IAMCredentialsClient.
func NewIAMCredentialsClient(cfg IAMCredentialsClientConfig) (*IAMCredentialsClient, error) {
	if strings.TrimSpace(cfg.Endpoint) == "" {
		cfg.Endpoint = DefaultIAMCredentialsEndpoint
	}
	if len(cfg.DefaultScopes) == 0 {
		cfg.DefaultScopes = []string{DefaultGCPScope}
	}
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 10 * time.Second}
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}

	tokCache := cfg.Cache
	ownsCache := false
	if tokCache == nil {
		var err error
		tokCache, err = NewEncryptedTokenCache(TokenCacheConfig{Clock: clock})
		if err != nil {
			return nil, err
		}
		ownsCache = true
	}

	return &IAMCredentialsClient{
		cfg:        cfg,
		httpClient: httpClient,
		cache:      tokCache,
		ownsCache:  ownsCache,
		clock:      clock,
	}, nil
}

// Close closes the internally owned EncryptedTokenCache, if any.
func (c *IAMCredentialsClient) Close() error {
	if c.ownsCache && c.cache != nil {
		return c.cache.Close()
	}
	return nil
}

// GenerateAccessToken returns a cached or freshly minted impersonated GCP OAuth2
// access token for req.TargetServiceAccount.
func (c *IAMCredentialsClient) GenerateAccessToken(ctx context.Context, req ImpersonateRequest) (CachedToken, error) {
	target := strings.TrimSpace(req.TargetServiceAccount)
	if target == "" {
		return CachedToken{}, errors.New("auth: target service account is required")
	}
	scopes := req.Scopes
	if len(scopes) == 0 {
		scopes = c.cfg.DefaultScopes
	}
	lifetime := req.Lifetime
	if lifetime <= 0 {
		lifetime = time.Hour
	}

	rawKey := "iam_impersonate\x00" + target + "\x00" + strings.Join(scopes, ",") + "\x00" + strings.Join(req.Delegates, ",")
	return c.cache.GetOrFetch(ctx, rawKey, func(fetchCtx context.Context) (CachedToken, error) {
		return c.doGenerate(fetchCtx, target, scopes, req.Delegates, lifetime)
	})
}

func (c *IAMCredentialsClient) doGenerate(
	ctx context.Context,
	targetSA string,
	scopes, delegates []string,
	lifetime time.Duration,
) (CachedToken, error) {
	payload := map[string]any{
		"scope":    scopes,
		"lifetime": fmt.Sprintf("%ds", int(lifetime.Seconds())),
	}
	if len(delegates) > 0 {
		payload["delegates"] = delegates
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return CachedToken{}, err
	}

	endpoint := strings.TrimRight(c.cfg.Endpoint, "/") + "/v1/projects/-/serviceAccounts/" + url.PathEscape(targetSA) + ":generateAccessToken"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return CachedToken{}, errors.New("auth: failed to build IAMCredentials request")
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	if c.cfg.BaseToken != nil {
		baseTok, err := c.cfg.BaseToken(ctx)
		if err != nil {
			return CachedToken{}, errors.New("auth: failed to obtain base ADC token for impersonation")
		}
		if baseTok != "" {
			httpReq.Header.Set("Authorization", "Bearer "+strings.TrimPrefix(strings.TrimSpace(baseTok), "Bearer "))
		}
	}

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return CachedToken{}, errors.New("auth: IAMCredentials request failed")
	}
	defer resp.Body.Close()

	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, maxSTSResponseBytes+1))
	if err != nil {
		return CachedToken{}, errors.New("auth: failed reading IAMCredentials response")
	}
	if len(rawResp) > maxSTSResponseBytes {
		return CachedToken{}, errors.New("auth: IAMCredentials response exceeded 256 KiB limit")
	}
	if resp.StatusCode != http.StatusOK {
		return CachedToken{}, fmt.Errorf("auth: IAMCredentials generateAccessToken rejected (HTTP %d)", resp.StatusCode)
	}

	var parsed struct {
		AccessToken string `json:"accessToken"`
		ExpireTime  string `json:"expireTime"`
	}
	if err := json.Unmarshal(rawResp, &parsed); err != nil || strings.TrimSpace(parsed.AccessToken) == "" {
		return CachedToken{}, errors.New("auth: malformed IAMCredentials response")
	}
	now := c.clock()
	exp := now.Add(lifetime)
	if parsed.ExpireTime != "" {
		if t, perr := time.Parse(time.RFC3339Nano, parsed.ExpireTime); perr == nil {
			exp = t
		}
	}
	return CachedToken{
		AccessToken: parsed.AccessToken,
		TokenType:   "Bearer",
		IssuedAt:    now,
		ExpiresAt:   exp,
		Principal:   targetSA,
	}, nil
}
