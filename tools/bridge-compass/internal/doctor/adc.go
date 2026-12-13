package doctor

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

const (
	defaultGoogleTokenURI = "https://oauth2.googleapis.com/token"
	cloudPlatformScope    = "https://www.googleapis.com/auth/cloud-platform"
)

// newGCPAuthClient wraps base (or a default 5s client) so HTTPS requests to
// *.googleapis.com (excluding oauth2 and sts token-exchange hosts) attach an
// ADC Bearer token without leaking credentials to sidecar, JWKS, or metadata URLs.
func newGCPAuthClient(base *http.Client, metadataEndpoint string) *http.Client {
	if base == nil {
		base = &http.Client{Timeout: 5 * time.Second}
	}
	baseRT := base.Transport
	if baseRT == nil {
		baseRT = http.DefaultTransport
	}
	tokenClient := *base
	tokenClient.Transport = baseRT

	authClient := *base
	authClient.Transport = &adcRoundTripper{
		base:        baseRT,
		tokenSource: newADCTokenSource(&tokenClient, metadataEndpoint),
	}
	return &authClient
}

func shouldAttachGCPAuth(u *url.URL) bool {
	if u == nil || !strings.EqualFold(u.Scheme, "https") {
		return false
	}
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	if host == "" || host == "oauth2.googleapis.com" || host == "sts.googleapis.com" {
		return false
	}
	return host == "googleapis.com" || strings.HasSuffix(host, ".googleapis.com")
}

type adcRoundTripper struct {
	base        http.RoundTripper
	tokenSource *adcTokenSource
}

func (rt *adcRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || !shouldAttachGCPAuth(req.URL) || req.Header.Get("Authorization") != "" {
		return rt.base.RoundTrip(req)
	}
	tok, quotaProject, err := rt.tokenSource.token(req.Context())
	if err != nil {
		return nil, fmt.Errorf("acquire GCP ADC token for %s: %w", req.URL.Host, err)
	}
	cloned := req.Clone(req.Context())
	cloned.Header.Set("Authorization", "Bearer "+tok)
	if quotaProject != "" && cloned.Header.Get("X-Goog-User-Project") == "" {
		cloned.Header.Set("X-Goog-User-Project", quotaProject)
	}
	return rt.base.RoundTrip(cloned)
}

type adcTokenSource struct {
	client           *http.Client
	metadataEndpoint string

	mu           sync.Mutex
	accessToken  string
	quotaProject string
	expiry       time.Time
}

func newADCTokenSource(client *http.Client, metadataEndpoint string) *adcTokenSource {
	return &adcTokenSource{
		client:           client,
		metadataEndpoint: strings.TrimRight(metadataEndpoint, "/"),
	}
}

func (s *adcTokenSource) token(ctx context.Context) (string, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.accessToken != "" && time.Now().Before(s.expiry.Add(-60*time.Second)) {
		return s.accessToken, s.quotaProject, nil
	}

	tok, quotaProject, exp, err := s.fetchToken(ctx)
	if err != nil {
		return "", "", err
	}
	if envQuota := strings.TrimSpace(os.Getenv("GOOGLE_CLOUD_QUOTA_PROJECT")); envQuota != "" {
		quotaProject = envQuota
	}
	s.accessToken = tok
	s.quotaProject = quotaProject
	s.expiry = exp
	return tok, quotaProject, nil
}

func gcloudADCPath() string {
	if cfgDir := strings.TrimSpace(os.Getenv("CLOUDSDK_CONFIG")); cfgDir != "" {
		return filepath.Join(cfgDir, "application_default_credentials.json")
	}
	if runtime.GOOS == "windows" {
		if appData := strings.TrimSpace(os.Getenv("APPDATA")); appData != "" {
			return filepath.Join(appData, "gcloud", "application_default_credentials.json")
		}
	}
	if home, err := os.UserHomeDir(); err == nil && strings.TrimSpace(home) != "" {
		return filepath.Join(home, ".config", "gcloud", "application_default_credentials.json")
	}
	return ""
}

func (s *adcTokenSource) fetchToken(ctx context.Context) (string, string, time.Time, error) {
	if gac := strings.TrimSpace(os.Getenv("GOOGLE_APPLICATION_CREDENTIALS")); gac != "" {
		raw, err := os.ReadFile(gac)
		if err != nil {
			return "", "", time.Time{}, fmt.Errorf("read GOOGLE_APPLICATION_CREDENTIALS %q: %w", gac, err)
		}
		return s.tokenFromADCJSON(ctx, raw, 0)
	}

	if adcPath := gcloudADCPath(); adcPath != "" {
		if raw, err := os.ReadFile(adcPath); err == nil {
			return s.tokenFromADCJSON(ctx, raw, 0)
		}
	}

	return s.tokenFromMetadata(ctx)
}

type adcCredentialFile struct {
	Type                           string          `json:"type"`
	ClientID                       string          `json:"client_id"`
	ClientSecret                   string          `json:"client_secret"`
	RefreshToken                   string          `json:"refresh_token"`
	QuotaProjectID                 string          `json:"quota_project_id"`
	TokenURI                       string          `json:"token_uri"`
	ClientEmail                    string          `json:"client_email"`
	PrivateKey                     string          `json:"private_key"`
	PrivateKeyID                   string          `json:"private_key_id"`
	ServiceAccountImpersonationURL string          `json:"service_account_impersonation_url"`
	SourceCredentials              json.RawMessage `json:"source_credentials"`
	Delegates                      []string        `json:"delegates"`
}

func (s *adcTokenSource) tokenFromADCJSON(ctx context.Context, raw []byte, depth int) (string, string, time.Time, error) {
	if depth > 2 {
		return "", "", time.Time{}, fmt.Errorf("ADC credential impersonation depth exceeded")
	}
	var cred adcCredentialFile
	if err := json.Unmarshal(raw, &cred); err != nil {
		return "", "", time.Time{}, fmt.Errorf("parse ADC JSON: %w", err)
	}
	tokenURI := strings.TrimSpace(cred.TokenURI)
	if tokenURI == "" {
		tokenURI = defaultGoogleTokenURI
	}

	switch strings.TrimSpace(cred.Type) {
	case "authorized_user":
		if cred.ClientID == "" || cred.ClientSecret == "" || cred.RefreshToken == "" {
			return "", "", time.Time{}, fmt.Errorf("authorized_user ADC missing client_id, client_secret, or refresh_token")
		}
		form := url.Values{
			"grant_type":    {"refresh_token"},
			"client_id":     {cred.ClientID},
			"client_secret": {cred.ClientSecret},
			"refresh_token": {cred.RefreshToken},
		}
		tok, exp, err := s.exchangeOAuthForm(ctx, tokenURI, form)
		if err != nil {
			return "", "", time.Time{}, err
		}
		return tok, strings.TrimSpace(cred.QuotaProjectID), exp, nil

	case "service_account":
		if cred.ClientEmail == "" || cred.PrivateKey == "" {
			return "", "", time.Time{}, fmt.Errorf("service_account ADC missing client_email or private_key")
		}
		assertion, err := buildServiceAccountJWT(cred.ClientEmail, cred.PrivateKey, cred.PrivateKeyID, tokenURI, time.Now())
		if err != nil {
			return "", "", time.Time{}, err
		}
		form := url.Values{
			"grant_type": {"urn:ietf:params:oauth:grant-type:jwt-bearer"},
			"assertion":  {assertion},
		}
		tok, exp, err := s.exchangeOAuthForm(ctx, tokenURI, form)
		if err != nil {
			return "", "", time.Time{}, err
		}
		return tok, strings.TrimSpace(cred.QuotaProjectID), exp, nil

	case "impersonated_service_account":
		if strings.TrimSpace(cred.ServiceAccountImpersonationURL) == "" || len(cred.SourceCredentials) == 0 {
			return "", "", time.Time{}, fmt.Errorf("impersonated_service_account ADC missing impersonation URL or source_credentials")
		}
		srcTok, _, _, err := s.tokenFromADCJSON(ctx, cred.SourceCredentials, depth+1)
		if err != nil {
			return "", "", time.Time{}, fmt.Errorf("acquire source credentials for impersonation: %w", err)
		}
		tok, exp, err := s.impersonateAccessToken(ctx, strings.TrimSpace(cred.ServiceAccountImpersonationURL), srcTok, cred.Delegates)
		if err != nil {
			return "", "", time.Time{}, err
		}
		return tok, strings.TrimSpace(cred.QuotaProjectID), exp, nil

	default:
		return "", "", time.Time{}, fmt.Errorf("unsupported ADC credential type %q", cred.Type)
	}
}

func (s *adcTokenSource) exchangeOAuthForm(ctx context.Context, tokenURI string, form url.Values) (string, time.Time, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, tokenURI, strings.NewReader(form.Encode()))
	if err != nil {
		return "", time.Time{}, fmt.Errorf("build token request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := s.client.Do(req)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("token exchange POST failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1024*1024))
	if err != nil {
		return "", time.Time{}, fmt.Errorf("read token exchange response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", time.Time{}, fmt.Errorf("token exchange returned HTTP %d", resp.StatusCode)
	}
	var tokResp struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int64  `json:"expires_in"`
	}
	if err := json.Unmarshal(body, &tokResp); err != nil || strings.TrimSpace(tokResp.AccessToken) == "" {
		return "", time.Time{}, fmt.Errorf("token exchange response missing access_token")
	}
	ttl := time.Duration(tokResp.ExpiresIn) * time.Second
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	return tokResp.AccessToken, time.Now().Add(ttl), nil
}

func (s *adcTokenSource) impersonateAccessToken(ctx context.Context, impURL, sourceToken string, delegates []string) (string, time.Time, error) {
	payload := map[string]any{
		"scope": []string{cloudPlatformScope},
	}
	if len(delegates) > 0 {
		payload["delegates"] = delegates
	}
	rawPayload, err := json.Marshal(payload)
	if err != nil {
		return "", time.Time{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, impURL, bytes.NewReader(rawPayload))
	if err != nil {
		return "", time.Time{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+sourceToken)
	resp, err := s.client.Do(req)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("impersonation request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1024*1024))
	if err != nil {
		return "", time.Time{}, fmt.Errorf("read impersonation response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", time.Time{}, fmt.Errorf("impersonation endpoint returned HTTP %d", resp.StatusCode)
	}
	var impResp struct {
		AccessToken string `json:"accessToken"`
		ExpireTime  string `json:"expireTime"`
	}
	if err := json.Unmarshal(body, &impResp); err != nil || strings.TrimSpace(impResp.AccessToken) == "" {
		return "", time.Time{}, fmt.Errorf("impersonation response missing accessToken")
	}
	exp := time.Now().Add(5 * time.Minute)
	if parsed, err := time.Parse(time.RFC3339, strings.TrimSpace(impResp.ExpireTime)); err == nil {
		exp = parsed
	}
	return impResp.AccessToken, exp, nil
}

func (s *adcTokenSource) tokenFromMetadata(ctx context.Context) (string, string, time.Time, error) {
	metaURL := s.metadataEndpoint + "/computeMetadata/v1/instance/service-accounts/default/token"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, metaURL, nil)
	if err != nil {
		return "", "", time.Time{}, err
	}
	req.Header.Set("Metadata-Flavor", "Google")
	resp, err := s.client.Do(req)
	if err != nil {
		return "", "", time.Time{}, fmt.Errorf("metadata token request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1024*1024))
	if err != nil {
		return "", "", time.Time{}, fmt.Errorf("read metadata token response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", "", time.Time{}, fmt.Errorf("metadata token endpoint returned HTTP %d", resp.StatusCode)
	}
	var tokResp struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int64  `json:"expires_in"`
	}
	if err := json.Unmarshal(body, &tokResp); err != nil || strings.TrimSpace(tokResp.AccessToken) == "" {
		return "", "", time.Time{}, fmt.Errorf("metadata token response missing access_token")
	}
	ttl := time.Duration(tokResp.ExpiresIn) * time.Second
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	return tokResp.AccessToken, "", time.Now().Add(ttl), nil
}

func buildServiceAccountJWT(clientEmail, privateKeyPEM, privateKeyID, tokenURI string, now time.Time) (string, error) {
	rsaKey, err := parseRSAPrivateKey(privateKeyPEM)
	if err != nil {
		return "", err
	}
	hdr := map[string]any{
		"alg": "RS256",
		"typ": "JWT",
	}
	if strings.TrimSpace(privateKeyID) != "" {
		hdr["kid"] = strings.TrimSpace(privateKeyID)
	}
	claims := map[string]any{
		"iss":   clientEmail,
		"scope": cloudPlatformScope,
		"aud":   tokenURI,
		"iat":   now.Unix(),
		"exp":   now.Add(time.Hour).Unix(),
	}
	hdrJSON, err := json.Marshal(hdr)
	if err != nil {
		return "", err
	}
	claimsJSON, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	signingInput := base64.RawURLEncoding.EncodeToString(hdrJSON) + "." + base64.RawURLEncoding.EncodeToString(claimsJSON)
	digest := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, rsaKey, crypto.SHA256, digest[:])
	if err != nil {
		return "", fmt.Errorf("sign service account JWT: %w", err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

func parseRSAPrivateKey(pemStr string) (*rsa.PrivateKey, error) {
	blk, _ := pem.Decode([]byte(pemStr))
	if blk == nil {
		return nil, fmt.Errorf("invalid service_account private_key PEM")
	}
	if key, err := x509.ParsePKCS8PrivateKey(blk.Bytes); err == nil {
		rsaKey, ok := key.(*rsa.PrivateKey)
		if !ok {
			return nil, fmt.Errorf("service_account private_key is not RSA")
		}
		return rsaKey, nil
	}
	if rsaKey, err := x509.ParsePKCS1PrivateKey(blk.Bytes); err == nil {
		return rsaKey, nil
	}
	return nil, fmt.Errorf("unsupported service_account private_key format")
}
