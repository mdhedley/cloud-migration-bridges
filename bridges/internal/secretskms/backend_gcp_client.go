package secretskms

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"golang.org/x/oauth2/google"
)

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
	if attr, ok := audit.AttributionFromContext(ctx); ok && strings.TrimSpace(attr.RequestReason) != "" {
		attr.InjectHTTPHeaders(req.Header, false)
	} else if reason, ok := gcpclient.RequestReasonFromContext(ctx); ok && strings.TrimSpace(reason) != "" {
		req.Header.Set(audit.HeaderRequestReason, reason)
	} else if p, ok := ctx.Value(principalReasonKey{}).(string); ok && strings.TrimSpace(p) != "" {
		req.Header.Set(audit.HeaderRequestReason, p)
	}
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
	if err != nil {
		return "", err
	}
	if code == http.StatusForbidden || code == http.StatusUnauthorized {
		return "", errAccessDenied
	}
	if code < 200 || code >= 300 {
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
	if b.requireDelegatedBearer {
		return ""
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
	tok := b.resolveADCToken(ctx)
	if b.requireDelegatedBearer && tok == "" {
		return nil, http.StatusUnauthorized, errAccessDenied
	}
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
	if tok != "" {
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
