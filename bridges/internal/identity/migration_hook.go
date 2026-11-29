package identity

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"
)

// MigrationHook calls an optional legacy IdP verification webhook during progressive
// zero-password-reset user migration when a user is not yet present in Identity Platform.
type MigrationHook struct {
	url        string
	secret     []byte
	httpClient *http.Client
}

// MigrationResult represents a verified legacy IdP user ready for 1:1 sub import.
type MigrationResult struct {
	Verified    bool              `json:"verified"`
	Sub         string            `json:"sub"`
	Email       string            `json:"email"`
	DisplayName string            `json:"displayName,omitempty"`
	PhoneNumber string            `json:"phoneNumber,omitempty"`
	Groups      []string          `json:"groups,omitempty"`
	Attributes  map[string]string `json:"attributes,omitempty"`
}

// NewMigrationHook constructs a MigrationHook (no-op if url is empty).
func NewMigrationHook(hookURL, secret string) *MigrationHook {
	return &MigrationHook{
		url:    strings.TrimSpace(hookURL),
		secret: []byte(secret),
		httpClient: &http.Client{
			Timeout: 5 * time.Second,
		},
	}
}

// Enabled reports whether progressive migration verification is configured.
func (m *MigrationHook) Enabled() bool {
	return m != nil && m.url != ""
}

// VerifyAndImport verifies username+password against the legacy IdP hook and, if
// verified, imports the user into backend preserving sub 1:1.
func (m *MigrationHook) VerifyAndImport(ctx context.Context, backend Backend, username, password string) (*UserRecord, bool, error) {
	if !m.Enabled() || strings.TrimSpace(username) == "" || password == "" {
		return nil, false, nil
	}

	payload, err := json.Marshal(map[string]string{
		"username": username,
		"password": password,
	})
	if err != nil {
		return nil, false, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, m.url, bytes.NewReader(payload))
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("Content-Type", "application/json")
	if len(m.secret) > 0 {
		mac := hmac.New(sha256.New, m.secret)
		_, _ = mac.Write(payload)
		req.Header.Set("X-Bridge-Migration-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	}

	resp, err := m.httpClient.Do(req)
	if err != nil {
		return nil, false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil, false, nil
	}

	var res MigrationResult
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&res); err != nil {
		return nil, false, err
	}
	if !res.Verified {
		return nil, false, nil
	}

	email := strings.TrimSpace(res.Email)
	if email == "" {
		email = strings.TrimSpace(username)
	}
	u, err := backend.AdminCreateUser(ctx, AdminCreateUserInput{
		LocalID:           strings.TrimSpace(res.Sub),
		Username:          username,
		Email:             email,
		TemporaryPassword: password,
		DisplayName:       res.DisplayName,
		PhoneNumber:       res.PhoneNumber,
		EmailVerified:     true,
		Attributes:        res.Attributes,
		Groups:            res.Groups,
	})
	if err != nil {
		return nil, false, err
	}
	return u, true, nil
}
