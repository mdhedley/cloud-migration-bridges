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
)

const (
	// DefaultGCPSTSEndpoint is Google Cloud's RFC 8693 Security Token Service endpoint.
	DefaultGCPSTSEndpoint = "https://sts.googleapis.com/v1/token"
	// DefaultGCPScope is the default OAuth2 scope requested from GCP STS.
	DefaultGCPScope = "https://www.googleapis.com/auth/cloud-platform"

	grantTypeTokenExchange = "urn:ietf:params:oauth:grant-type:token-exchange"
	tokenTypeAccessToken   = "urn:ietf:params:oauth:token-type:access_token"
	tokenTypeJWT           = "urn:ietf:params:oauth:token-type:jwt"
	maxSTSResponseBytes    = 256 << 10 // 256 KiB
)

// TokenExchangeRequest carries parameters for RFC 8693 GCP STS token exchange.
type TokenExchangeRequest struct {
	SubjectToken     string
	SubjectTokenType string
	SubjectExpiry    time.Time
	Audience         string
	Scope            string
	UserProject      string
}

// TokenExchanger exchanges a verified external OIDC JWT for a federated GCP
// OAuth2 access token via RFC 8693 STS.
type TokenExchanger interface {
	ExchangeToken(ctx context.Context, req TokenExchangeRequest) (CachedToken, error)
}

// GCPSTSClientConfig configures GCPSTSClient.
type GCPSTSClientConfig struct {
	Endpoint       string
	Audience       string
	DefaultScope   string
	UserProject    string
	UseJSONRequest bool
	HTTPClient     *http.Client
	Cache          *EncryptedTokenCache
	Clock          func() time.Time
}

// GCPSTSClient performs RFC 8693 token exchanges against sts.googleapis.com/v1/token
// (or a configurable mock/emulator endpoint) backed by EncryptedTokenCache.
type GCPSTSClient struct {
	cfg        GCPSTSClientConfig
	httpClient *http.Client
	cache      *EncryptedTokenCache
	ownsCache  bool
	clock      func() time.Time
}

// NewGCPSTSClient constructs a GCPSTSClient.
func NewGCPSTSClient(cfg GCPSTSClientConfig) (*GCPSTSClient, error) {
	if strings.TrimSpace(cfg.Endpoint) == "" {
		cfg.Endpoint = DefaultGCPSTSEndpoint
	}
	if strings.TrimSpace(cfg.DefaultScope) == "" {
		cfg.DefaultScope = DefaultGCPScope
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

	return &GCPSTSClient{
		cfg:        cfg,
		httpClient: httpClient,
		cache:      tokCache,
		ownsCache:  ownsCache,
		clock:      clock,
	}, nil
}

// Close closes the internally owned EncryptedTokenCache, if any.
func (c *GCPSTSClient) Close() error {
	if c.ownsCache && c.cache != nil {
		return c.cache.Close()
	}
	return nil
}

// ExchangeToken exchanges req.SubjectToken for a cached federated GCP OAuth2
// access token with TTL clamped to min(jwt.exp, sts.exp) - safetyMargin.
func (c *GCPSTSClient) ExchangeToken(ctx context.Context, req TokenExchangeRequest) (CachedToken, error) {
	subjectToken := strings.TrimSpace(req.SubjectToken)
	if subjectToken == "" {
		return CachedToken{}, ErrInvalidIdentityToken
	}
	audience := strings.TrimSpace(req.Audience)
	if audience == "" {
		audience = c.cfg.Audience
	}
	if audience == "" {
		return CachedToken{}, errors.New("auth: GCP STS audience is required")
	}
	scope := strings.TrimSpace(req.Scope)
	if scope == "" {
		scope = c.cfg.DefaultScope
	}
	subjectType := strings.TrimSpace(req.SubjectTokenType)
	if subjectType == "" {
		subjectType = tokenTypeJWT
	}
	userProject := strings.TrimSpace(req.UserProject)
	if userProject == "" {
		userProject = c.cfg.UserProject
	}

	// Partition cache key by audience + scope + raw subject token (HMAC-hashed inside cache).
	rawCacheKey := "gcp_sts\x00" + audience + "\x00" + scope + "\x00" + subjectToken
	return c.cache.GetOrFetch(ctx, rawCacheKey, func(fetchCtx context.Context) (CachedToken, error) {
		return c.doExchange(fetchCtx, subjectToken, subjectType, audience, scope, userProject, req.SubjectExpiry)
	})
}

type stsTokenResponse struct {
	AccessToken     string `json:"access_token"`
	IssuedTokenType string `json:"issued_token_type"`
	TokenType       string `json:"token_type"`
	ExpiresIn       int64  `json:"expires_in"`
}

func (c *GCPSTSClient) doExchange(
	ctx context.Context,
	subjectToken, subjectType, audience, scope, userProject string,
	subjectExpiry time.Time,
) (CachedToken, error) {
	var (
		body        io.Reader
		contentType string
	)
	var optionsJSON string
	if userProject != "" {
		b, _ := json.Marshal(map[string]string{"userProject": userProject})
		optionsJSON = string(b)
	}

	if c.cfg.UseJSONRequest {
		payload := map[string]any{
			"grantType":          grantTypeTokenExchange,
			"audience":           audience,
			"scope":              scope,
			"requestedTokenType": tokenTypeAccessToken,
			"subjectToken":       subjectToken,
			"subjectTokenType":   subjectType,
		}
		if optionsJSON != "" {
			payload["options"] = optionsJSON
		}
		raw, err := json.Marshal(payload)
		if err != nil {
			return CachedToken{}, err
		}
		body = bytes.NewReader(raw)
		contentType = "application/json"
	} else {
		form := url.Values{}
		form.Set("grant_type", grantTypeTokenExchange)
		form.Set("audience", audience)
		form.Set("scope", scope)
		form.Set("requested_token_type", tokenTypeAccessToken)
		form.Set("subject_token", subjectToken)
		form.Set("subject_token_type", subjectType)
		if optionsJSON != "" {
			form.Set("options", optionsJSON)
		}
		body = strings.NewReader(form.Encode())
		contentType = "application/x-www-form-urlencoded"
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.Endpoint, body)
	if err != nil {
		return CachedToken{}, errors.New("auth: failed to build GCP STS request")
	}
	httpReq.Header.Set("Content-Type", contentType)
	httpReq.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return CachedToken{}, errors.New("auth: GCP STS request failed")
	}
	defer resp.Body.Close()

	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, maxSTSResponseBytes+1))
	if err != nil {
		return CachedToken{}, errors.New("auth: failed reading GCP STS response")
	}
	if len(rawResp) > maxSTSResponseBytes {
		return CachedToken{}, errors.New("auth: GCP STS response exceeded 256 KiB limit")
	}
	if resp.StatusCode != http.StatusOK {
		// Never leak subject_token or upstream secret material in errors.
		var errDoc struct {
			Error            string `json:"error"`
			ErrorDescription string `json:"error_description"`
		}
		if json.Unmarshal(rawResp, &errDoc) == nil && errDoc.Error != "" {
			return CachedToken{}, fmt.Errorf("auth: GCP STS rejected token exchange (%d %s)", resp.StatusCode, errDoc.Error)
		}
		return CachedToken{}, fmt.Errorf("auth: GCP STS rejected token exchange (HTTP %d)", resp.StatusCode)
	}

	var parsed stsTokenResponse
	if err := json.Unmarshal(rawResp, &parsed); err != nil || strings.TrimSpace(parsed.AccessToken) == "" {
		return CachedToken{}, errors.New("auth: malformed GCP STS token response")
	}

	now := c.clock()
	expiresIn := parsed.ExpiresIn
	if expiresIn <= 0 {
		expiresIn = 3600
	}
	exp := now.Add(time.Duration(expiresIn) * time.Second)
	if !subjectExpiry.IsZero() && subjectExpiry.Before(exp) {
		exp = subjectExpiry
	}
	tokType := parsed.TokenType
	if tokType == "" {
		tokType = "Bearer"
	}
	return CachedToken{
		AccessToken: parsed.AccessToken,
		TokenType:   tokType,
		IssuedAt:    now,
		ExpiresAt:   exp,
	}, nil
}
