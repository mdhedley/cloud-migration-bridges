package identity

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
	"math/big"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
)

const (
	minRSAKeyBits          = 2048
	defaultTokenTTL        = time.Hour
	maxTrackedTokens       = 10000
	defaultRefreshTokenTTL = 30 * 24 * time.Hour
)

type refreshEntry struct {
	UID       string
	Email     string
	ClientID  string
	Scope     string
	IssuedAt  time.Time
	ExpiresAt time.Time
}

type authCodeEntry struct {
	Code        string
	UID         string
	Email       string
	ClientID    string
	RedirectURI string
	Scope       string
	Nonce       string
	ExpiresAt   time.Time
}

type challengeSessionEntry struct {
	Session       string
	ChallengeName string
	Username      string
	LocalID       string
	ClientID      string
	ExpiresAt     time.Time
}

// TokenSigner mints >=2048-bit RS256 JWTs, serves RFC 7517 JWKS, and performs
// strict cryptographic + validSince revocation verification.
type TokenSigner struct {
	priv             *rsa.PrivateKey
	kid              string
	jwksJSON         []byte
	localVerifier    *auth.JWKSVerifier
	externalVerifier *auth.JWKSVerifier

	mu                sync.RWMutex
	revokedAt         map[string]time.Time
	issuedAtByJTI     map[string]time.Time
	jtiOrder          []string
	refreshTokens     map[string]refreshEntry
	authCodes         map[string]authCodeEntry
	challengeSessions map[string]challengeSessionEntry
}

// NewTokenSigner constructs a TokenSigner from optional PEM key material (or
// generates an ephemeral 2048-bit RSA keypair when pemStr is empty).
func NewTokenSigner(pemStr string, externalVerifier *auth.JWKSVerifier) (*TokenSigner, error) {
	var priv *rsa.PrivateKey
	var err error
	if strings.TrimSpace(pemStr) != "" {
		priv, err = parseRSAPrivateKeyPEM(pemStr)
		if err != nil {
			return nil, err
		}
	} else {
		priv, err = rsa.GenerateKey(rand.Reader, minRSAKeyBits)
		if err != nil {
			return nil, fmt.Errorf("identity: generate RSA key: %w", err)
		}
	}
	if priv.N.BitLen() < minRSAKeyBits {
		return nil, fmt.Errorf("identity: RSA key modulus %d bits < required %d", priv.N.BitLen(), minRSAKeyBits)
	}

	nB64 := base64.RawURLEncoding.EncodeToString(priv.N.Bytes())
	eB64 := base64.RawURLEncoding.EncodeToString(big.NewInt(int64(priv.E)).Bytes())
	thumb := sha256.Sum256([]byte(fmt.Sprintf(`{"e":%q,"kty":"RSA","n":%q}`, eB64, nB64)))
	kid := base64.RawURLEncoding.EncodeToString(thumb[:16])

	jwksDoc := map[string]any{
		"keys": []map[string]any{
			{
				"kty": "RSA",
				"kid": kid,
				"use": "sig",
				"alg": "RS256",
				"n":   nB64,
				"e":   eB64,
			},
		},
	}
	jwksBytes, err := json.Marshal(jwksDoc)
	if err != nil {
		return nil, fmt.Errorf("identity: marshal JWKS: %w", err)
	}

	localVerifier, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		StaticJWKS:        jwksBytes,
		AllowedAlgorithms: []string{"RS256"},
		DisableBackground: true,
	})
	if err != nil {
		return nil, fmt.Errorf("identity: init local JWKS verifier: %w", err)
	}

	return &TokenSigner{
		priv:              priv,
		kid:               kid,
		jwksJSON:          jwksBytes,
		localVerifier:     localVerifier,
		externalVerifier:  externalVerifier,
		revokedAt:         make(map[string]time.Time),
		issuedAtByJTI:     make(map[string]time.Time),
		refreshTokens:     make(map[string]refreshEntry),
		authCodes:         make(map[string]authCodeEntry),
		challengeSessions: make(map[string]challengeSessionEntry),
	}, nil
}

// Close releases internal verifier resources.
func (s *TokenSigner) Close() error {
	if s == nil || s.localVerifier == nil {
		return nil
	}
	return s.localVerifier.Close()
}

// JWKSJSON returns the serialized RFC 7517 JWK Set.
func (s *TokenSigner) JWKSJSON() []byte {
	out := make([]byte, len(s.jwksJSON))
	copy(out, s.jwksJSON)
	return out
}

// KeyID returns the active JWK key identifier.
func (s *TokenSigner) KeyID() string {
	return s.kid
}

// MintCognitoTokens signs RS256 IdToken and AccessToken and registers a RefreshToken.
func (s *TokenSigner) MintCognitoTokens(
	u *UserRecord,
	issuer, clientID string,
	extraClaims map[string]any,
	ttl time.Duration,
) (idToken, accessToken, refreshToken string, err error) {
	if u == nil {
		return "", "", "", errors.New("identity: nil user for token minting")
	}
	if ttl <= 0 {
		ttl = defaultTokenTTL
	}
	if clientID == "" {
		clientID = DefaultE2EClientID
	}

	now := time.Now().UTC()
	exp := now.Add(ttl)

	username := u.Username
	if username == "" {
		username = u.Email
	}
	if username == "" {
		username = u.LocalID
	}

	idJTI := uuid.NewString()
	idClaims := map[string]any{
		"sub":              u.LocalID,
		"oid":              u.LocalID,
		"iss":              issuer,
		"aud":              clientID,
		"exp":              exp.Unix(),
		"iat":              now.Unix(),
		"auth_time":        now.Unix(),
		"jti":              idJTI,
		"token_use":        "id",
		"email":            u.Email,
		"email_verified":   u.EmailVerified,
		"cognito:username": username,
	}
	if u.TenantID != "" {
		idClaims["tid"] = u.TenantID
	}
	if u.DisplayName != "" {
		idClaims["name"] = u.DisplayName
	}
	if len(u.Groups) > 0 {
		idClaims["cognito:groups"] = slices.Clone(u.Groups)
	}
	for k, v := range u.CustomAttributes {
		if _, exists := idClaims[k]; !exists {
			idClaims[k] = v
		}
	}
	for k, v := range extraClaims {
		idClaims[k] = v
	}

	accessJTI := uuid.NewString()
	accessClaims := map[string]any{
		"sub":              u.LocalID,
		"oid":              u.LocalID,
		"iss":              issuer,
		"aud":              clientID,
		"client_id":        clientID,
		"exp":              exp.Unix(),
		"iat":              now.Unix(),
		"auth_time":        now.Unix(),
		"jti":              accessJTI,
		"token_use":        "access",
		"scope":            "aws.cognito.signin.user.admin openid profile email",
		"username":         username,
		"cognito:username": username,
		"email":            u.Email,
		"email_verified":   u.EmailVerified,
	}
	if u.TenantID != "" {
		accessClaims["tid"] = u.TenantID
	}
	if len(u.Groups) > 0 {
		accessClaims["cognito:groups"] = slices.Clone(u.Groups)
	}
	for k, v := range u.CustomAttributes {
		if _, exists := accessClaims[k]; !exists {
			accessClaims[k] = v
		}
	}
	for k, v := range extraClaims {
		accessClaims[k] = v
	}

	idToken, err = s.signMap(idClaims)
	if err != nil {
		return "", "", "", err
	}
	accessToken, err = s.signMap(accessClaims)
	if err != nil {
		return "", "", "", err
	}

	refreshToken = "rtok_" + uuid.NewString()

	s.mu.Lock()
	s.trackJTILocked(idJTI, now)
	s.trackJTILocked(accessJTI, now)
	if len(s.refreshTokens) >= maxTrackedTokens {
		// Evict expired or arbitrary oldest entry to keep map bounded.
		for k, v := range s.refreshTokens {
			if now.After(v.ExpiresAt) || len(s.refreshTokens) >= maxTrackedTokens {
				delete(s.refreshTokens, k)
				if len(s.refreshTokens) < maxTrackedTokens {
					break
				}
			}
		}
	}
	s.refreshTokens[refreshToken] = refreshEntry{
		UID:       u.LocalID,
		Email:     u.Email,
		ClientID:  clientID,
		Scope:     "aws.cognito.signin.user.admin openid profile email",
		IssuedAt:  now,
		ExpiresAt: now.Add(defaultRefreshTokenTTL),
	}
	s.mu.Unlock()

	return idToken, accessToken, refreshToken, nil
}

// MintClientCredentialsToken mints an RS256 access token for OAuth2 client_credentials.
func (s *TokenSigner) MintClientCredentialsToken(clientID, issuer, scope string, ttl time.Duration) (string, error) {
	if ttl <= 0 {
		ttl = defaultTokenTTL
	}
	now := time.Now().UTC()
	jti := uuid.NewString()
	claims := map[string]any{
		"sub":       clientID,
		"azp":       clientID,
		"client_id": clientID,
		"iss":       issuer,
		"aud":       clientID,
		"exp":       now.Add(ttl).Unix(),
		"iat":       now.Unix(),
		"jti":       jti,
		"token_use": "access",
		"scope":     scope,
	}
	tok, err := s.signMap(claims)
	if err != nil {
		return "", err
	}
	s.mu.Lock()
	s.trackJTILocked(jti, now)
	s.mu.Unlock()
	return tok, nil
}

// SignCustomClaimsJWT signs an arbitrary claims map as an RS256 JWT (used by blocking hooks).
func (s *TokenSigner) SignCustomClaimsJWT(claims map[string]any, issuer, audience string, ttl time.Duration) (string, error) {
	if ttl <= 0 {
		ttl = defaultTokenTTL
	}
	now := time.Now().UTC()
	jti := uuid.NewString()
	payload := make(map[string]any, len(claims)+6)
	for k, v := range claims {
		payload[k] = v
	}
	if _, ok := payload["iss"]; !ok && issuer != "" {
		payload["iss"] = issuer
	}
	if _, ok := payload["aud"]; !ok && audience != "" {
		payload["aud"] = audience
	}
	if _, ok := payload["exp"]; !ok {
		payload["exp"] = now.Add(ttl).Unix()
	}
	if _, ok := payload["iat"]; !ok {
		payload["iat"] = now.Unix()
	}
	if _, ok := payload["jti"]; !ok {
		payload["jti"] = jti
	}
	tok, err := s.signMap(payload)
	if err != nil {
		return "", err
	}
	s.mu.Lock()
	s.trackJTILocked(jti, now)
	s.mu.Unlock()
	return tok, nil
}

// CreateAuthCode creates a short-lived OAuth2 authorization code.
func (s *TokenSigner) CreateAuthCode(u *UserRecord, clientID, redirectURI, scope, nonce string) string {
	code := "ac_" + uuid.NewString()
	now := time.Now().UTC()
	s.mu.Lock()
	if len(s.authCodes) >= maxTrackedTokens {
		for k, v := range s.authCodes {
			if now.After(v.ExpiresAt) || len(s.authCodes) >= maxTrackedTokens {
				delete(s.authCodes, k)
				if len(s.authCodes) < maxTrackedTokens {
					break
				}
			}
		}
	}
	s.authCodes[code] = authCodeEntry{
		Code:        code,
		UID:         u.LocalID,
		Email:       u.Email,
		ClientID:    clientID,
		RedirectURI: redirectURI,
		Scope:       scope,
		Nonce:       nonce,
		ExpiresAt:   now.Add(5 * time.Minute),
	}
	s.mu.Unlock()
	return code
}

// CreateChallengeSession mints a single-use, time-bounded Cognito challenge session.
func (s *TokenSigner) CreateChallengeSession(challengeName, username, localID, clientID string, ttl time.Duration) string {
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	sess := "cs_" + uuid.NewString()
	now := time.Now().UTC()
	s.mu.Lock()
	if s.challengeSessions == nil {
		s.challengeSessions = make(map[string]challengeSessionEntry)
	}
	if len(s.challengeSessions) >= maxTrackedTokens {
		for k, v := range s.challengeSessions {
			if now.After(v.ExpiresAt) || len(s.challengeSessions) >= maxTrackedTokens {
				delete(s.challengeSessions, k)
				if len(s.challengeSessions) < maxTrackedTokens {
					break
				}
			}
		}
	}
	s.challengeSessions[sess] = challengeSessionEntry{
		Session:       sess,
		ChallengeName: strings.ToUpper(strings.TrimSpace(challengeName)),
		Username:      strings.TrimSpace(username),
		LocalID:       strings.TrimSpace(localID),
		ClientID:      strings.TrimSpace(clientID),
		ExpiresAt:     now.Add(ttl),
	}
	s.mu.Unlock()
	return sess
}

// ConsumeChallengeSession validates and atomically consumes a single-use challenge session.
func (s *TokenSigner) ConsumeChallengeSession(session, challengeName, username, localID, clientID string) error {
	sess := strings.TrimSpace(session)
	if sess == "" {
		return errors.New("missing challenge session")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.challengeSessions[sess]
	if !ok {
		return errors.New("invalid or already consumed challenge session")
	}
	if time.Now().UTC().After(entry.ExpiresAt) {
		delete(s.challengeSessions, sess)
		return errors.New("expired challenge session")
	}
	if !strings.EqualFold(entry.ChallengeName, strings.TrimSpace(challengeName)) {
		return errors.New("challenge name mismatch")
	}
	userMatched := false
	if localID != "" && entry.LocalID != "" && localID == entry.LocalID {
		userMatched = true
	} else if username != "" && entry.Username != "" && strings.EqualFold(strings.TrimSpace(username), entry.Username) {
		userMatched = true
	}
	if !userMatched {
		return errors.New("challenge session user mismatch")
	}
	if entry.ClientID != "" && strings.TrimSpace(clientID) != entry.ClientID {
		return errors.New("challenge session client mismatch")
	}
	delete(s.challengeSessions, sess)
	return nil
}

// ConsumeAuthCode atomically validates and deletes an OAuth2 authorization code.
func (s *TokenSigner) ConsumeAuthCode(code, clientID, redirectURI string) (authCodeEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.authCodes[code]
	if !ok {
		return authCodeEntry{}, errors.New("invalid authorization code")
	}
	delete(s.authCodes, code)
	if time.Now().UTC().After(entry.ExpiresAt) {
		return authCodeEntry{}, errors.New("expired authorization code")
	}
	if clientID != "" && entry.ClientID != "" && entry.ClientID != clientID {
		return authCodeEntry{}, errors.New("authorization code client_id mismatch")
	}
	if redirectURI != "" && entry.RedirectURI != "" && entry.RedirectURI != redirectURI {
		return authCodeEntry{}, errors.New("authorization code redirect_uri mismatch")
	}
	return entry, nil
}

// ValidateRefreshToken verifies a refresh token against expiration and revocation state.
func (s *TokenSigner) ValidateRefreshToken(tok string, validSinceForUID func(uid string) int64) (refreshEntry, error) {
	s.mu.RLock()
	entry, ok := s.refreshTokens[tok]
	revAt := s.revokedAt[entry.UID]
	s.mu.RUnlock()
	if !ok {
		return refreshEntry{}, errors.New("invalid refresh token")
	}
	if time.Now().UTC().After(entry.ExpiresAt) {
		return refreshEntry{}, errors.New("expired refresh token")
	}
	if !revAt.IsZero() && !entry.IssuedAt.After(revAt) {
		return refreshEntry{}, errors.New("revoked refresh token")
	}
	if validSinceForUID != nil {
		if vs := validSinceForUID(entry.UID); vs > 0 && entry.IssuedAt.Unix() < vs {
			return refreshEntry{}, errors.New("revoked refresh token")
		}
	}
	return entry, nil
}

// VerifyToken cryptographically validates rawJWT and enforces both validSince
// epoch revocation and sub-second in-memory revocation.
func (s *TokenSigner) VerifyToken(ctx context.Context, rawJWT string) (*auth.JWTClaims, error) {
	claims, err := s.localVerifier.Verify(ctx, rawJWT)
	if err != nil && s.externalVerifier != nil {
		if extClaims, extErr := s.externalVerifier.Verify(ctx, rawJWT); extErr == nil {
			claims = extClaims
			err = nil
		}
	}
	if err != nil {
		return nil, err
	}

	s.mu.RLock()
	revAt := s.revokedAt[claims.Subject]
	issuedExact, hasExact := s.issuedAtByJTI[claims.JWTID]
	s.mu.RUnlock()

	if !revAt.IsZero() {
		if hasExact {
			if !issuedExact.After(revAt) {
				return nil, auth.ErrExpiredToken
			}
		} else if claims.IssuedAt.IsZero() || claims.IssuedAt.Unix() <= revAt.Unix() {
			return nil, auth.ErrExpiredToken
		}
	}
	return claims, nil
}

// CheckValidSince rejects tokens issued before a user's validSince timestamp.
func (s *TokenSigner) CheckValidSince(claims *auth.JWTClaims, validSinceUnix int64) error {
	if claims == nil {
		return auth.ErrInvalidIdentityToken
	}
	if validSinceUnix > 0 {
		s.mu.RLock()
		revAt := s.revokedAt[claims.Subject]
		issuedExact, hasExact := s.issuedAtByJTI[claims.JWTID]
		s.mu.RUnlock()

		// If token was minted locally AFTER the most recent RevokeUser call, allow
		// even if validSinceUnix rounded up within the same second.
		if hasExact && !revAt.IsZero() && issuedExact.After(revAt) {
			return nil
		}
		if claims.IssuedAt.IsZero() || claims.IssuedAt.Unix() < validSinceUnix {
			return auth.ErrExpiredToken
		}
	}
	return nil
}

// RevokeUser invalidates all previously issued tokens and refresh tokens for uid.
func (s *TokenSigner) RevokeUser(uid string) {
	if uid == "" {
		return
	}
	now := time.Now().UTC()
	s.mu.Lock()
	if prev := s.revokedAt[uid]; !prev.IsZero() && !now.After(prev) {
		now = prev.Add(time.Nanosecond)
	}
	s.revokedAt[uid] = now
	for tok, entry := range s.refreshTokens {
		if entry.UID == uid {
			delete(s.refreshTokens, tok)
		}
	}
	s.mu.Unlock()
}

func (s *TokenSigner) trackJTILocked(jti string, issued time.Time) {
	if jti == "" {
		return
	}
	if len(s.jtiOrder) >= maxTrackedTokens {
		evict := s.jtiOrder[0]
		s.jtiOrder = s.jtiOrder[1:]
		delete(s.issuedAtByJTI, evict)
	}
	s.issuedAtByJTI[jti] = issued
	s.jtiOrder = append(s.jtiOrder, jti)
}

func (s *TokenSigner) signMap(claims map[string]any) (string, error) {
	hdrBytes, err := json.Marshal(map[string]string{
		"alg": "RS256",
		"typ": "JWT",
		"kid": s.kid,
	})
	if err != nil {
		return "", err
	}
	payloadBytes, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	signingInput := base64.RawURLEncoding.EncodeToString(hdrBytes) + "." + base64.RawURLEncoding.EncodeToString(payloadBytes)
	sum := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, s.priv, crypto.SHA256, sum[:])
	if err != nil {
		return "", fmt.Errorf("identity: sign JWT: %w", err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

func parseRSAPrivateKeyPEM(pemStr string) (*rsa.PrivateKey, error) {
	normalized := strings.ReplaceAll(pemStr, `\n`, "\n")
	block, _ := pem.Decode([]byte(normalized))
	if block == nil {
		return nil, errors.New("identity: invalid RSA_PRIVATE_KEY_PEM (no PEM block)")
	}
	if key, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
		return key, nil
	}
	if parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		rsaKey, ok := parsed.(*rsa.PrivateKey)
		if !ok {
			return nil, errors.New("identity: RSA_PRIVATE_KEY_PEM is not an RSA key")
		}
		return rsaKey, nil
	}
	return nil, errors.New("identity: unable to parse RSA private key PEM")
}
