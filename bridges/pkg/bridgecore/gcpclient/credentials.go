package gcpclient

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/credentials"
)

// DefaultCloudPlatformScope is the default OAuth2 scope requested for GCP ADC tokens.
const DefaultCloudPlatformScope = "https://www.googleapis.com/auth/cloud-platform"

// ErrMissingBearerToken is returned by BearerTokenCredentials.GetRequestMetadata
// when no bearer token is available and WithAllowEmptyToken(true) is not set.
var ErrMissingBearerToken = errors.New("gcpclient: bearer token missing")

// TokenProvider dynamically resolves a GCP OAuth2/STS bearer token for an RPC.
type TokenProvider func(ctx context.Context) (string, error)

type bearerTokenContextKey struct{}
type requestReasonContextKey struct{}

// WithBearerToken attaches a per-RPC bearer token to ctx (used by bridgecore/auth).
func WithBearerToken(ctx context.Context, token string) context.Context {
	return context.WithValue(ctx, bearerTokenContextKey{}, token)
}

// BearerTokenFromContext extracts the per-RPC bearer token from ctx, if present.
func BearerTokenFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	tok, ok := ctx.Value(bearerTokenContextKey{}).(string)
	tok = strings.TrimSpace(tok)
	if !ok || tok == "" {
		return "", false
	}
	return tok, true
}

// WithRequestReason attaches a Layer-2 Cloud Audit X-Goog-Request-Reason value to ctx.
func WithRequestReason(ctx context.Context, reason string) context.Context {
	return context.WithValue(ctx, requestReasonContextKey{}, reason)
}

// RequestReasonFromContext extracts the X-Goog-Request-Reason string from ctx, if present.
func RequestReasonFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	r, ok := ctx.Value(requestReasonContextKey{}).(string)
	r = strings.TrimSpace(r)
	if !ok || r == "" {
		return "", false
	}
	return r, true
}

type bearerConfig struct {
	allowInsecure bool
	allowEmpty    bool
	adcFallback   bool
	adcService    TargetService
	adcProvider   TokenProvider
	adcOpts       []ADCOption
}

// BearerOption configures BearerTokenCredentials.
type BearerOption func(*bearerConfig)

// WithAllowInsecureTransport permits sending bearer tokens over plaintext gRPC
// connections (e.g., local emulator / bufconn tests). Default is false (TLS required).
func WithAllowInsecureTransport(allow bool) BearerOption {
	return func(c *bearerConfig) { c.allowInsecure = allow }
}

// WithAllowEmptyToken allows RPCs without a bearer token to proceed without an
// authorization header instead of failing closed. Default is false.
func WithAllowEmptyToken(allow bool) BearerOption {
	return func(c *bearerConfig) { c.allowEmpty = allow }
}

// WithADCFallback enables Application Default Credentials fallback when
// BearerTokenFromContext(ctx) is empty and no emulator/MOCKGCP_ENDPOINT is active.
func WithADCFallback(enable bool) BearerOption {
	return func(c *bearerConfig) { c.adcFallback = enable }
}

// WithADCService scopes ADC fallback emulator detection to svc.
func WithADCService(svc TargetService) BearerOption {
	return func(c *bearerConfig) { c.adcService = svc }
}

// WithADCProvider configures an explicit fallback TokenProvider used when
// BearerTokenFromContext(ctx) and primary provider yield no token.
func WithADCProvider(provider TokenProvider) BearerOption {
	return func(c *bearerConfig) {
		c.adcProvider = provider
		if provider != nil {
			c.adcFallback = true
		}
	}
}

// WithADCOptions passes ADCOption customizations to the default ADC provider.
func WithADCOptions(opts ...ADCOption) BearerOption {
	return func(c *bearerConfig) {
		c.adcOpts = append(c.adcOpts, opts...)
	}
}

// BearerTokenCredentials implements google.golang.org/grpc/credentials.PerRPCCredentials
// for per-RPC principal multiplexing (Layer 1 IAM + Layer 2 X-Goog-Request-Reason).
type BearerTokenCredentials struct {
	provider    TokenProvider
	adcProvider TokenProvider
	cfg         bearerConfig
}

var _ credentials.PerRPCCredentials = (*BearerTokenCredentials)(nil)

// NewBearerTokenCredentials constructs PerRPCCredentials backed by provider.
// If a bearer token is explicitly attached to ctx via WithBearerToken, the
// context token takes precedence over provider.
func NewBearerTokenCredentials(provider TokenProvider, opts ...BearerOption) *BearerTokenCredentials {
	var cfg bearerConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	adcProv := cfg.adcProvider
	if adcProv == nil && cfg.adcFallback {
		adcOpts := append([]ADCOption{WithADCTargetService(cfg.adcService)}, cfg.adcOpts...)
		adcProv = NewADCTokenProvider(adcOpts...)
	}
	return &BearerTokenCredentials{
		provider:    provider,
		adcProvider: adcProv,
		cfg:         cfg,
	}
}

// NewContextBearerCredentials constructs PerRPCCredentials that reads the bearer
// token solely from the RPC context via WithBearerToken (unless ADC fallback
// options are explicitly enabled).
func NewContextBearerCredentials(opts ...BearerOption) *BearerTokenCredentials {
	return NewBearerTokenCredentials(nil, opts...)
}

// NewADCBearerCredentials constructs PerRPCCredentials for live GCP clients that
// prefers BearerTokenFromContext(ctx), falls back to ADC when no emulator or
// MOCKGCP_ENDPOINT is active, and preserves WithAllowEmptyToken(true) when
// neither bearer token nor ADC exists.
func NewADCBearerCredentials(svc TargetService, opts ...BearerOption) *BearerTokenCredentials {
	allOpts := make([]BearerOption, 0, len(opts)+3)
	allOpts = append(allOpts, WithAllowEmptyToken(true), WithADCFallback(true), WithADCService(svc))
	allOpts = append(allOpts, opts...)
	return NewBearerTokenCredentials(nil, allOpts...)
}

// GetRequestMetadata builds a fresh per-RPC metadata map with normalized
// "authorization": "Bearer <token>" and optional "x-goog-request-reason".
// Raw token values are never included in returned error messages.
func (c *BearerTokenCredentials) GetRequestMetadata(ctx context.Context, _ ...string) (map[string]string, error) {
	var token string
	if ctxTok, ok := BearerTokenFromContext(ctx); ok {
		token = ctxTok
	} else if c.provider != nil {
		provided, err := c.provider(ctx)
		if err != nil {
			// Do not interpolate any raw token value; return provider error cleanly.
			return nil, errors.New("gcpclient: token provider failed: " + sanitizeTokenError(err, provided))
		}
		token = strings.TrimSpace(provided)
	}

	token = stripBearerPrefix(token)

	if token == "" && c.adcProvider != nil {
		provided, err := c.adcProvider(ctx)
		if err == nil {
			token = stripBearerPrefix(provided)
		} else if !c.cfg.allowEmpty {
			return nil, errors.New("gcpclient: adc token fallback failed: " + sanitizeTokenError(err, provided))
		}
	}

	md := make(map[string]string, 2)
	if token == "" {
		if !c.cfg.allowEmpty {
			return nil, ErrMissingBearerToken
		}
	} else {
		md["authorization"] = "Bearer " + token
	}

	if reason, ok := RequestReasonFromContext(ctx); ok {
		md["x-goog-request-reason"] = reason
	}
	return md, nil
}

// RequireTransportSecurity reports whether TLS is required before transmitting credentials.
// Defaults to true unless WithAllowInsecureTransport(true) was explicitly configured.
func (c *BearerTokenCredentials) RequireTransportSecurity() bool {
	return !c.cfg.allowInsecure
}

func stripBearerPrefix(tok string) string {
	tok = strings.TrimSpace(tok)
	for {
		if strings.EqualFold(tok, "bearer") {
			return ""
		}
		if len(tok) >= 7 && strings.EqualFold(tok[:7], "bearer ") {
			tok = strings.TrimSpace(tok[7:])
			continue
		}
		if len(tok) > 6 && strings.EqualFold(tok[:6], "bearer") && (tok[6] == '\t' || tok[6] == '\r' || tok[6] == '\n') {
			tok = strings.TrimSpace(tok[6:])
			continue
		}
		return tok
	}
}

func sanitizeTokenError(err error, maybeToken string) string {
	msg := err.Error()
	trimmed := strings.TrimSpace(maybeToken)
	if trimmed != "" && strings.Contains(msg, trimmed) {
		return "[redacted]"
	}
	stripped := stripBearerPrefix(maybeToken)
	if stripped != "" && strings.Contains(msg, stripped) {
		return "[redacted]"
	}
	return msg
}

type adcConfig struct {
	scopes     []string
	service    TargetService
	lookup     func(string) (string, bool)
	httpClient *http.Client
	clock      func() time.Time
}

// ADCOption customizes NewADCTokenProvider.
type ADCOption func(*adcConfig)

// WithADCScopes overrides the OAuth2 scopes requested by ADC (default DefaultCloudPlatformScope).
func WithADCScopes(scopes ...string) ADCOption {
	return func(c *adcConfig) {
		var clean []string
		for _, s := range scopes {
			if st := strings.TrimSpace(s); st != "" {
				clean = append(clean, st)
			}
		}
		if len(clean) > 0 {
			c.scopes = clean
		}
	}
}

// WithADCTargetService scopes emulator suppression to svc.
func WithADCTargetService(svc TargetService) ADCOption {
	return func(c *adcConfig) { c.service = svc }
}

// WithADCEnvLookup overrides os.LookupEnv for ADC resolution (useful in tests).
func WithADCEnvLookup(lookup func(string) (string, bool)) ADCOption {
	return func(c *adcConfig) { c.lookup = lookup }
}

// WithADCHTTPClient overrides the HTTP client used for token exchange and metadata server queries.
func WithADCHTTPClient(hc *http.Client) ADCOption {
	return func(c *adcConfig) { c.httpClient = hc }
}

type adcTokenProvider struct {
	cfg adcConfig

	mu          sync.Mutex
	cachedToken string
	expiresAt   time.Time
}

// NewADCTokenProvider builds a TokenProvider that resolves GCP Application Default
// Credentials (GOOGLE_APPLICATION_CREDENTIALS service_account/authorized_user JSON
// or GCE/Cloud Run metadata server) with in-memory expiry caching.
// When MOCKGCP_ENDPOINT or the target service's emulator env var is active, it
// returns ("", nil) without contacting metadata/token servers.
func NewADCTokenProvider(opts ...ADCOption) TokenProvider {
	cfg := adcConfig{
		scopes: []string{DefaultCloudPlatformScope},
		lookup: os.LookupEnv,
		httpClient: &http.Client{
			Timeout: 2 * time.Second,
		},
		clock: time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.lookup == nil {
		cfg.lookup = func(string) (string, bool) { return "", false }
	}
	if cfg.httpClient == nil {
		cfg.httpClient = &http.Client{Timeout: 2 * time.Second}
	}
	if len(cfg.scopes) == 0 {
		cfg.scopes = []string{DefaultCloudPlatformScope}
	}
	p := &adcTokenProvider{cfg: cfg}
	return p.token
}

func (p *adcTokenProvider) emulatorOrMockActive() bool {
	em := EmulatorEndpointsFromLookup(p.cfg.lookup)
	if _, ok := em.Resolve(ServiceMockGCP); ok {
		return true
	}
	if p.cfg.service != "" {
		if _, ok := em.Resolve(p.cfg.service); ok {
			return true
		}
	}
	return false
}

func (p *adcTokenProvider) token(ctx context.Context) (string, error) {
	if p.emulatorOrMockActive() {
		return "", nil
	}

	now := p.cfg.clock().UTC()
	p.mu.Lock()
	if p.cachedToken != "" && now.Add(60*time.Second).Before(p.expiresAt) {
		tok := p.cachedToken
		p.mu.Unlock()
		return tok, nil
	}
	p.mu.Unlock()

	tok, ttl, err := p.fetchToken(ctx)
	if err != nil {
		return "", err
	}
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}

	p.mu.Lock()
	p.cachedToken = tok
	p.expiresAt = p.cfg.clock().UTC().Add(ttl)
	p.mu.Unlock()
	return tok, nil
}

func (p *adcTokenProvider) fetchToken(ctx context.Context) (string, time.Duration, error) {
	if credPath, ok := p.cfg.lookup("GOOGLE_APPLICATION_CREDENTIALS"); ok && strings.TrimSpace(credPath) != "" {
		raw, err := os.ReadFile(strings.TrimSpace(credPath))
		if err != nil {
			return "", 0, fmt.Errorf("read GOOGLE_APPLICATION_CREDENTIALS: %w", err)
		}
		return p.exchangeADCJSON(ctx, raw)
	}
	return p.fetchMetadataToken(ctx)
}

func (p *adcTokenProvider) exchangeADCJSON(ctx context.Context, raw []byte) (string, time.Duration, error) {
	var doc struct {
		Type         string `json:"type"`
		ClientEmail  string `json:"client_email"`
		PrivateKey   string `json:"private_key"`
		TokenURI     string `json:"token_uri"`
		ClientID     string `json:"client_id"`
		ClientSecret string `json:"client_secret"`
		RefreshToken string `json:"refresh_token"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "", 0, fmt.Errorf("parse adc json: %w", err)
	}
	tokenURI := strings.TrimSpace(doc.TokenURI)
	if tokenURI == "" {
		tokenURI = "https://oauth2.googleapis.com/token"
	}

	form := url.Values{}
	switch doc.Type {
	case "service_account":
		assertion, err := signJWTAssertion(doc.ClientEmail, doc.PrivateKey, tokenURI, strings.Join(p.cfg.scopes, " "), p.cfg.clock().UTC())
		if err != nil {
			return "", 0, err
		}
		form.Set("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer")
		form.Set("assertion", assertion)
	case "authorized_user":
		if doc.ClientID == "" || doc.RefreshToken == "" {
			return "", 0, errors.New("authorized_user credentials missing client_id or refresh_token")
		}
		form.Set("grant_type", "refresh_token")
		form.Set("client_id", doc.ClientID)
		form.Set("client_secret", doc.ClientSecret)
		form.Set("refresh_token", doc.RefreshToken)
	default:
		return "", 0, fmt.Errorf("unsupported adc credential type %q", doc.Type)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, tokenURI, strings.NewReader(form.Encode()))
	if err != nil {
		return "", 0, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return p.doTokenHTTP(req)
}

func (p *adcTokenProvider) fetchMetadataToken(ctx context.Context) (string, time.Duration, error) {
	host := "http://metadata.google.internal"
	if v, ok := p.cfg.lookup("GCE_METADATA_HOST"); ok && strings.TrimSpace(v) != "" {
		host = strings.TrimRight(strings.TrimSpace(v), "/")
		if !strings.HasPrefix(host, "http://") && !strings.HasPrefix(host, "https://") {
			host = "http://" + host
		}
	}
	u := fmt.Sprintf("%s/computeMetadata/v1/instance/service-accounts/default/token?scopes=%s",
		host, url.QueryEscape(strings.Join(p.cfg.scopes, ",")))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return "", 0, err
	}
	req.Header.Set("Metadata-Flavor", "Google")
	return p.doTokenHTTP(req)
}

func (p *adcTokenProvider) doTokenHTTP(req *http.Request) (string, time.Duration, error) {
	resp, err := p.cfg.httpClient.Do(req)
	if err != nil {
		return "", 0, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if err != nil {
		return "", 0, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", 0, fmt.Errorf("token endpoint status %d", resp.StatusCode)
	}
	var out struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int64  `json:"expires_in"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return "", 0, err
	}
	tok := strings.TrimSpace(out.AccessToken)
	if tok == "" {
		return "", 0, errors.New("empty access_token in response")
	}
	return tok, time.Duration(out.ExpiresIn) * time.Second, nil
}

func signJWTAssertion(issuer, pemKey, audience, scope string, now time.Time) (string, error) {
	blk, _ := pem.Decode([]byte(pemKey))
	if blk == nil {
		return "", errors.New("invalid service_account private_key PEM")
	}
	var rsaKey *rsa.PrivateKey
	if k, err := x509.ParsePKCS8PrivateKey(blk.Bytes); err == nil {
		var ok bool
		rsaKey, ok = k.(*rsa.PrivateKey)
		if !ok {
			return "", errors.New("service_account private_key is not RSA")
		}
	} else if k1, err1 := x509.ParsePKCS1PrivateKey(blk.Bytes); err1 == nil {
		rsaKey = k1
	} else {
		return "", fmt.Errorf("parse private_key: %w", err)
	}

	hdr, _ := json.Marshal(map[string]string{"alg": "RS256", "typ": "JWT"})
	claims, _ := json.Marshal(map[string]any{
		"iss":   issuer,
		"scope": scope,
		"aud":   audience,
		"iat":   now.Unix(),
		"exp":   now.Add(time.Hour).Unix(),
	})
	signingInput := base64.RawURLEncoding.EncodeToString(hdr) + "." + base64.RawURLEncoding.EncodeToString(claims)
	sum := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, rsaKey, crypto.SHA256, sum[:])
	if err != nil {
		return "", err
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}
