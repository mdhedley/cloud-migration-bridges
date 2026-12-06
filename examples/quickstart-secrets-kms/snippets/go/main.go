package main

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

func awsJSON11(client *http.Client, endpoint, target string, payload any) (map[string]any, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequest(http.MethodPost, endpoint+"/", bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-amz-json-1.1")
	req.Header.Set("X-Amz-Target", target)
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s HTTP %d: %s", target, resp.StatusCode, string(body))
	}
	if len(body) == 0 {
		return map[string]any{}, nil
	}
	var out map[string]any
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func restJSON(client *http.Client, method, url string, payload any, headers map[string]string) (int, map[string]any, error) {
	var r io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return 0, nil, err
		}
		r = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, url, r)
	if err != nil {
		return 0, nil, err
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil, err
	}
	var out map[string]any
	if len(body) > 0 {
		_ = json.Unmarshal(body, &out)
	}
	return resp.StatusCode, out, nil
}

func makeLocalTestJWT() string {
	now := time.Now().Unix()
	hdr, _ := json.Marshal(map[string]any{"alg": "HS256", "typ": "JWT", "kid": "e2e-test-key"})
	claims, _ := json.Marshal(map[string]any{
		"iss":   "https://issuer.e2e.local",
		"sub":   "quickstart@example.com",
		"email": "quickstart@example.com",
		"aud":   "cloud-migration-bridges",
		"iat":   now - 10,
		"exp":   now + 3600,
	})
	signingInput := base64.RawURLEncoding.EncodeToString(hdr) + "." + base64.RawURLEncoding.EncodeToString(claims)
	mac := hmac.New(sha256.New, []byte("e2e-test-hmac-secret"))
	mac.Write([]byte(signingInput))
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func main() {
	endpoint := strings.TrimRight(os.Getenv("SECRETS_KMS_ENDPOINT"), "/")
	if endpoint == "" {
		endpoint = "http://127.0.0.1:8091"
	}
	runID := os.Getenv("QUICKSTART_RUN_ID")
	if runID == "" {
		runID = fmt.Sprintf("go-%d", time.Now().UnixNano())
	}
	safeID := strings.ReplaceAll(runID, "_", "-")
	client := &http.Client{Timeout: 15 * time.Second}

	// 1. AWS Secrets Manager
	secretName := fmt.Sprintf("quickstart/%s/db-secret", safeID)
	if _, err := awsJSON11(client, endpoint, "secretsmanager.CreateSecret", map[string]any{
		"Name":         secretName,
		"SecretString": `{"user":"app","pass":"v1"}`,
	}); err != nil {
		panic(err)
	}
	if _, err := awsJSON11(client, endpoint, "secretsmanager.PutSecretValue", map[string]any{
		"SecretId":     secretName,
		"SecretString": `{"user":"app","pass":"v2"}`,
	}); err != nil {
		panic(err)
	}
	gotSec, err := awsJSON11(client, endpoint, "secretsmanager.GetSecretValue", map[string]any{
		"SecretId": secretName,
	})
	if err != nil {
		panic(err)
	}
	if gotSec["SecretString"] != `{"user":"app","pass":"v2"}` {
		panic(fmt.Sprintf("unexpected secret value: %v", gotSec))
	}
	if _, err := awsJSON11(client, endpoint, "secretsmanager.DeleteSecret", map[string]any{
		"SecretId":                   secretName,
		"ForceDeleteWithoutRecovery": true,
	}); err != nil {
		panic(err)
	}

	// 2. AWS SSM Parameter Store
	paramName := fmt.Sprintf("/quickstart/%s/api-key", safeID)
	if _, err := awsJSON11(client, endpoint, "AmazonSSM.PutParameter", map[string]any{
		"Name":      paramName,
		"Value":     "ssm-secret-v1",
		"Type":      "SecureString",
		"Overwrite": true,
	}); err != nil {
		panic(err)
	}
	gotParam, err := awsJSON11(client, endpoint, "AmazonSSM.GetParameter", map[string]any{
		"Name":           paramName,
		"WithDecryption": true,
	})
	if err != nil {
		panic(err)
	}
	paramObj, _ := gotParam["Parameter"].(map[string]any)
	if paramObj["Value"] != "ssm-secret-v1" {
		panic(fmt.Sprintf("unexpected SSM parameter: %v", gotParam))
	}
	if _, err := awsJSON11(client, endpoint, "AmazonSSM.DeleteParameter", map[string]any{
		"Name": paramName,
	}); err != nil {
		panic(err)
	}

	// 3. AWS KMS Encrypt / Decrypt
	plaintext := []byte("hello-kms-quickstart")
	enc, err := awsJSON11(client, endpoint, "TrentService.Encrypt", map[string]any{
		"KeyId":             "alias/e2e-sym-key",
		"Plaintext":         base64.StdEncoding.EncodeToString(plaintext),
		"EncryptionContext": map[string]string{"env": "quickstart"},
	})
	if err != nil {
		panic(err)
	}
	dec, err := awsJSON11(client, endpoint, "TrentService.Decrypt", map[string]any{
		"CiphertextBlob":    enc["CiphertextBlob"],
		"EncryptionContext": map[string]string{"env": "quickstart"},
	})
	if err != nil {
		panic(err)
	}
	decodedPT, err := base64.StdEncoding.DecodeString(fmt.Sprint(dec["Plaintext"]))
	if err != nil || !bytes.Equal(decodedPT, plaintext) {
		panic(fmt.Sprintf("KMS decrypt mismatch: %v %v", dec, err))
	}

	// 4. Azure App Configuration
	appCfgKey := fmt.Sprintf("quickstart:%s:feature", safeID)
	st, putKV, err := restJSON(client, http.MethodPut, fmt.Sprintf("%s/kv/%s?api-version=1.0", endpoint, appCfgKey), map[string]any{
		"value":        "enabled",
		"content_type": "text/plain",
	}, nil)
	if err != nil || st != http.StatusOK || putKV["value"] != "enabled" {
		panic(fmt.Sprintf("AppConfig PUT failed: st=%d body=%v err=%v", st, putKV, err))
	}
	st, getKV, err := restJSON(client, http.MethodGet, fmt.Sprintf("%s/kv/%s?api-version=1.0", endpoint, appCfgKey), nil, nil)
	if err != nil || st != http.StatusOK || getKV["value"] != "enabled" {
		panic(fmt.Sprintf("AppConfig GET failed: st=%d body=%v err=%v", st, getKV, err))
	}
	_, _, _ = restJSON(client, http.MethodDelete, fmt.Sprintf("%s/kv/%s?api-version=1.0", endpoint, appCfgKey), nil, nil)

	// 5. Azure Key Vault Secrets
	kvHeaders := map[string]string{"Authorization": "Bearer " + makeLocalTestJWT()}
	kvSecretName := "qs-" + safeID
	st, putAZ, err := restJSON(client, http.MethodPut, fmt.Sprintf("%s/secrets/%s?api-version=7.5", endpoint, kvSecretName), map[string]any{
		"value":       "kv-secret-123",
		"contentType": "text/plain",
		"attributes":  map[string]any{"enabled": true},
	}, kvHeaders)
	if err != nil || st != http.StatusOK || putAZ["value"] != "kv-secret-123" {
		panic(fmt.Sprintf("Key Vault PUT failed: st=%d body=%v err=%v", st, putAZ, err))
	}
	st, getAZ, err := restJSON(client, http.MethodGet, fmt.Sprintf("%s/secrets/%s?api-version=7.5", endpoint, kvSecretName), nil, kvHeaders)
	if err != nil || st != http.StatusOK || getAZ["value"] != "kv-secret-123" {
		panic(fmt.Sprintf("Key Vault GET failed: st=%d body=%v err=%v", st, getAZ, err))
	}

	fmt.Printf("Go Secrets/Config/KMS quickstart OK (run_id=%s)\n", safeID)
}
