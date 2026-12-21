package auth

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

// DefaultCloudKMSEndpoint is the production Google Cloud KMS REST endpoint.
const DefaultCloudKMSEndpoint = "https://cloudkms.googleapis.com"

const maxKMSResponseBytes = 1 << 20 // 1 MiB

// CloudKMSClientConfig configures CloudKMSClient.
type CloudKMSClientConfig struct {
	Endpoint      string
	HTTPClient    *http.Client
	Credentials   *gcpclient.BearerTokenCredentials
	TokenProvider gcpclient.TokenProvider
}

// CloudKMSClient implements KMSCryptoClient against Google Cloud KMS REST v1
// (:encrypt and :decrypt) using ADC bearer credentials.
type CloudKMSClient struct {
	endpoint      string
	httpClient    *http.Client
	creds         *gcpclient.BearerTokenCredentials
	tokenProvider gcpclient.TokenProvider
}

// KMSMacClient is a minimal Cloud KMS MAC signing adapter implementable with
// Cloud KMS REST v1 or an emulator/mock server.
type KMSMacClient interface {
	MacSign(ctx context.Context, keyVersionName string, data []byte) (mac []byte, err error)
}

// KMSVersionLister optionally resolves enabled CryptoKeyVersion names for a CryptoKey.
type KMSVersionLister interface {
	ListEnabledCryptoKeyVersions(ctx context.Context, cryptoKeyName string) ([]string, error)
}

var (
	_ KMSCryptoClient  = (*CloudKMSClient)(nil)
	_ KMSMacClient     = (*CloudKMSClient)(nil)
	_ KMSVersionLister = (*CloudKMSClient)(nil)
)

// NewCloudKMSClient constructs a CloudKMSClient backed by Cloud KMS REST v1
// and ADC bearer credentials.
func NewCloudKMSClient(cfg CloudKMSClientConfig) *CloudKMSClient {
	ep := strings.TrimRight(strings.TrimSpace(cfg.Endpoint), "/")
	if ep == "" {
		ep = DefaultCloudKMSEndpoint
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 10 * time.Second}
	}
	creds := cfg.Credentials
	if creds == nil && cfg.TokenProvider == nil {
		creds = gcpclient.NewADCBearerCredentials(gcpclient.TargetService("cloudkms"))
	}
	return &CloudKMSClient{
		endpoint:      ep,
		httpClient:    hc,
		creds:         creds,
		tokenProvider: cfg.TokenProvider,
	}
}

// Encrypt encrypts plaintext under keyName via Cloud KMS v1 :encrypt.
func (c *CloudKMSClient) Encrypt(ctx context.Context, keyName string, plaintext, aad []byte) ([]byte, error) {
	trimmedKey := strings.TrimPrefix(strings.TrimSpace(keyName), "/")
	if trimmedKey == "" {
		return nil, errors.New("auth: cloud kms keyName is required")
	}
	reqBody := map[string]any{
		"plaintext": base64.StdEncoding.EncodeToString(plaintext),
	}
	if len(aad) > 0 {
		reqBody["additionalAuthenticatedData"] = base64.StdEncoding.EncodeToString(aad)
	}
	respBytes, err := c.doKMS(ctx, fmt.Sprintf("/v1/%s:encrypt", trimmedKey), reqBody)
	if err != nil {
		return nil, err
	}
	var out struct {
		Ciphertext string `json:"ciphertext"`
	}
	if err := json.Unmarshal(respBytes, &out); err != nil {
		return nil, fmt.Errorf("auth: decode cloud kms encrypt response: %w", err)
	}
	ct, err := base64.StdEncoding.DecodeString(out.Ciphertext)
	if err != nil || len(ct) == 0 {
		return nil, errors.New("auth: invalid ciphertext in cloud kms encrypt response")
	}
	return ct, nil
}

// Decrypt decrypts ciphertext under keyName via Cloud KMS v1 :decrypt.
func (c *CloudKMSClient) Decrypt(ctx context.Context, keyName string, ciphertext, aad []byte) ([]byte, error) {
	trimmedKey := strings.TrimPrefix(strings.TrimSpace(keyName), "/")
	if trimmedKey == "" {
		return nil, errors.New("auth: cloud kms keyName is required")
	}
	reqBody := map[string]any{
		"ciphertext": base64.StdEncoding.EncodeToString(ciphertext),
	}
	if len(aad) > 0 {
		reqBody["additionalAuthenticatedData"] = base64.StdEncoding.EncodeToString(aad)
	}
	respBytes, err := c.doKMS(ctx, fmt.Sprintf("/v1/%s:decrypt", trimmedKey), reqBody)
	if err != nil {
		return nil, err
	}
	var out struct {
		Plaintext string `json:"plaintext"`
	}
	if err := json.Unmarshal(respBytes, &out); err != nil {
		return nil, fmt.Errorf("auth: decode cloud kms decrypt response: %w", err)
	}
	pt, err := base64.StdEncoding.DecodeString(out.Plaintext)
	if err != nil || len(pt) == 0 {
		return nil, errors.New("auth: invalid plaintext in cloud kms decrypt response")
	}
	return pt, nil
}

// MacSign signs data using Cloud KMS REST v1 :macSign on keyVersionName.
func (c *CloudKMSClient) MacSign(ctx context.Context, keyVersionName string, data []byte) ([]byte, error) {
	trimmedKey := strings.TrimPrefix(strings.TrimSpace(keyVersionName), "/")
	if trimmedKey == "" {
		return nil, errors.New("auth: cloud kms keyVersionName is required")
	}
	reqBody := map[string]any{
		"data": base64.StdEncoding.EncodeToString(data),
	}
	respBytes, err := c.doKMS(ctx, fmt.Sprintf("/v1/%s:macSign", trimmedKey), reqBody)
	if err != nil {
		return nil, err
	}
	var out struct {
		Mac string `json:"mac"`
	}
	if err := json.Unmarshal(respBytes, &out); err != nil {
		return nil, fmt.Errorf("auth: decode cloud kms macSign response: %w", err)
	}
	mac, err := base64.StdEncoding.DecodeString(out.Mac)
	if err != nil || len(mac) == 0 {
		return nil, errors.New("auth: invalid mac in cloud kms macSign response")
	}
	return mac, nil
}

// ListEnabledCryptoKeyVersions lists ENABLED CryptoKeyVersions under cryptoKeyName,
// sorted newest-first by numeric version ID.
func (c *CloudKMSClient) ListEnabledCryptoKeyVersions(ctx context.Context, cryptoKeyName string) ([]string, error) {
	trimmedKey := strings.TrimPrefix(strings.TrimSpace(cryptoKeyName), "/")
	if trimmedKey == "" {
		return nil, errors.New("auth: cloud kms cryptoKeyName is required")
	}
	q := url.Values{}
	q.Set("filter", "state=ENABLED")
	respBytes, err := c.doKMSRequest(ctx, http.MethodGet, fmt.Sprintf("/v1/%s/cryptoKeyVersions?%s", trimmedKey, q.Encode()), nil)
	if err != nil {
		return nil, err
	}
	var out struct {
		CryptoKeyVersions []struct {
			Name  string `json:"name"`
			State string `json:"state"`
		} `json:"cryptoKeyVersions"`
	}
	if err := json.Unmarshal(respBytes, &out); err != nil {
		return nil, fmt.Errorf("auth: decode cloud kms cryptoKeyVersions response: %w", err)
	}
	versions := make([]string, 0, len(out.CryptoKeyVersions))
	for _, v := range out.CryptoKeyVersions {
		name := strings.TrimPrefix(strings.TrimSpace(v.Name), "/")
		if name == "" {
			continue
		}
		if v.State != "" && !strings.EqualFold(v.State, "ENABLED") {
			continue
		}
		versions = append(versions, name)
	}
	sort.Slice(versions, func(i, j int) bool {
		return cryptoKeyVersionNumber(versions[i]) > cryptoKeyVersionNumber(versions[j])
	})
	return versions, nil
}

func cryptoKeyVersionNumber(name string) int64 {
	idx := strings.LastIndex(name, "/cryptoKeyVersions/")
	if idx < 0 {
		return -1
	}
	numStr := name[idx+len("/cryptoKeyVersions/"):]
	n, err := strconv.ParseInt(numStr, 10, 64)
	if err != nil {
		return -1
	}
	return n
}

func (c *CloudKMSClient) doKMS(ctx context.Context, path string, payload any) ([]byte, error) {
	return c.doKMSRequest(ctx, http.MethodPost, path, payload)
}

func (c *CloudKMSClient) doKMSRequest(ctx context.Context, method, path string, payload any) ([]byte, error) {
	var bodyReader io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return nil, fmt.Errorf("auth: encode cloud kms request: %w", err)
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.endpoint+path, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("auth: build cloud kms request: %w", err)
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	if c.tokenProvider != nil {
		tok, err := c.tokenProvider(ctx)
		if err != nil {
			return nil, fmt.Errorf("auth: cloud kms token provider: %w", err)
		}
		tok = strings.TrimSpace(tok)
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
	} else if c.creds != nil {
		md, err := c.creds.GetRequestMetadata(ctx)
		if err != nil {
			return nil, fmt.Errorf("auth: cloud kms credentials: %w", err)
		}
		if authz := md["authorization"]; authz != "" {
			req.Header.Set("Authorization", authz)
		}
		if reason := md["x-goog-request-reason"]; reason != "" {
			req.Header.Set("X-Goog-Request-Reason", reason)
		}
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("auth: cloud kms request failed: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxKMSResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("auth: read cloud kms response: %w", err)
	}
	if len(body) > maxKMSResponseBytes {
		return nil, errors.New("auth: cloud kms response exceeds 1 MiB limit")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("auth: cloud kms returned HTTP %d", resp.StatusCode)
	}
	return body, nil
}
