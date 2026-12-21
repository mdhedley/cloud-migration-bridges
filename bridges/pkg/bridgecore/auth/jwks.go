package auth

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"math/big"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cache"
)

const (
	defaultJWKSRefreshInterval    = 15 * time.Minute
	defaultJWKSMaxStaleAge        = 24 * time.Hour
	defaultJWKSUnknownKIDCooldown = 10 * time.Second
	defaultJWKSClockSkew          = 30 * time.Second
	maxJWKSResponseBytes          = 2 << 20 // 2 MiB
	maxJWTRawLength               = 64 << 10
	minRSAModulusBits             = 2048
)

var defaultAllowedJWTAlgorithms = []string{"RS256", "PS256", "ES256"}

var supportedAsymmetricAlgorithms = map[string]struct{}{
	"RS256": {}, "RS384": {}, "RS512": {},
	"PS256": {}, "PS384": {}, "PS512": {},
	"ES256": {}, "ES384": {}, "ES512": {},
}

// JWTClaims holds validated standard and Entra ID / OIDC claims.
type JWTClaims struct {
	Subject           string
	Issuer            string
	Audience          []string
	Email             string
	UPN               string
	PreferredUsername string
	ObjectID          string
	TenantID          string
	AuthorizedParty   string
	ExpiresAt         time.Time
	NotBefore         time.Time
	IssuedAt          time.Time
	JWTID             string
	AuthMode          string // "jwks" or "test-hmac"
	Raw               map[string]any
}

// PrimarySubject returns the highest-fidelity human/workload identifier:
// email -> upn -> preferred_username -> sub.
func (c *JWTClaims) PrimarySubject() string {
	if c == nil {
		return ""
	}
	if c.Email != "" {
		return c.Email
	}
	if c.UPN != "" {
		return c.UPN
	}
	if c.PreferredUsername != "" {
		return c.PreferredUsername
	}
	return c.Subject
}

// JWKSVerifierConfig configures JWKSVerifier.
type JWKSVerifierConfig struct {
	JWKSURI            string
	AllowedIssuers     []string
	AllowedAudiences   []string
	AllowedAlgorithms  []string // Default: ["RS256", "PS256", "ES256"] (asymmetric only)
	RefreshInterval    time.Duration
	MaxStaleAge        time.Duration
	UnknownKIDCooldown time.Duration
	ClockSkew          time.Duration
	HTTPClient         *http.Client
	StaticJWKS         []byte
	Clock              func() time.Time
	DisableBackground  bool
	// TestHMACSecret & TestHMACKeyID enable opt-in HS256 verification ONLY when
	// populated by local mockgcp/E2E runners. Default production paths leave
	// these nil, keeping JWKSVerifier strictly asymmetric.
	TestHMACSecret        []byte
	TestHMACKeyID         string
	AllowTestHMACWithJWKS bool
}

type parsedJWK struct {
	kid string
	kty string
	alg string
	crv string
	pub crypto.PublicKey
}

type jwksSnapshot struct {
	byKID     map[string][]parsedJWK
	allKeys   []parsedJWK
	fetchedAt time.Time
}

// JWKSVerifier verifies asymmetric OIDC/Entra JWTs using pure Go 1.24 stdlib
// crypto with 15m background refresh, 24h stale-while-revalidate resilience,
// and a strict 1 req / 10s unknown-kid rate limiter.
type JWKSVerifier struct {
	cfg        JWKSVerifierConfig
	allowedAlg map[string]struct{}
	httpClient *http.Client
	clock      func() time.Time

	mu             sync.RWMutex
	snapshot       *jwksSnapshot
	nextKIDRefresh time.Time
	closed         bool

	fetchFG  cache.FlightGroup[*jwksSnapshot]
	bgCtx    context.Context
	bgCancel context.CancelFunc
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

// NewJWKSVerifier validates cfg, optionally loads StaticJWKS, and starts the
// background refresh loop unless DisableBackground is true.
func NewJWKSVerifier(cfg JWKSVerifierConfig) (*JWKSVerifier, error) {
	hasJWKS := strings.TrimSpace(cfg.JWKSURI) != "" || len(cfg.StaticJWKS) > 0
	hasTestHMAC := len(cfg.TestHMACSecret) > 0
	if !hasJWKS && !hasTestHMAC {
		return nil, errors.New("auth: JWKSVerifier requires JWKSURI or StaticJWKS")
	}
	if hasTestHMAC {
		if len(cfg.TestHMACSecret) < 32 {
			return nil, errors.New("auth: TestHMACSecret must be at least 32 bytes")
		}
		if hasJWKS && !cfg.AllowTestHMACWithJWKS {
			return nil, errors.New("auth: TestHMACSecret cannot coexist with JWKSURI or StaticJWKS")
		}
	}

	allowedAlg := make(map[string]struct{})
	if hasJWKS {
		algs := cfg.AllowedAlgorithms
		if len(algs) == 0 {
			algs = defaultAllowedJWTAlgorithms
		}
		for _, a := range algs {
			norm := strings.TrimSpace(a)
			if _, ok := supportedAsymmetricAlgorithms[norm]; !ok {
				return nil, fmt.Errorf("%w: %q is not a permitted asymmetric algorithm", ErrUnsupportedAlgorithm, a)
			}
			allowedAlg[norm] = struct{}{}
		}
	}
	if hasTestHMAC {
		allowedAlg["HS256"] = struct{}{}
	}

	if cfg.RefreshInterval <= 0 {
		cfg.RefreshInterval = defaultJWKSRefreshInterval
	}
	if cfg.MaxStaleAge <= 0 {
		cfg.MaxStaleAge = defaultJWKSMaxStaleAge
	}
	if cfg.UnknownKIDCooldown <= 0 {
		cfg.UnknownKIDCooldown = defaultJWKSUnknownKIDCooldown
	}
	if cfg.ClockSkew < 0 {
		cfg.ClockSkew = 0
	} else if cfg.ClockSkew == 0 {
		cfg.ClockSkew = defaultJWKSClockSkew
	}
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 10 * time.Second}
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}

	bgCtx, bgCancel := context.WithCancel(context.Background())
	v := &JWKSVerifier{
		cfg:        cfg,
		allowedAlg: allowedAlg,
		httpClient: httpClient,
		clock:      clock,
		fetchFG:    cache.FlightGroup[*jwksSnapshot]{Timeout: 10 * time.Second},
		bgCtx:      bgCtx,
		bgCancel:   bgCancel,
		stopCh:     make(chan struct{}),
	}

	if len(cfg.StaticJWKS) > 0 {
		snap, err := parseJWKS(cfg.StaticJWKS, clock())
		if err != nil {
			bgCancel()
			return nil, err
		}
		v.snapshot = snap
	}

	if strings.TrimSpace(cfg.JWKSURI) != "" && !cfg.DisableBackground {
		v.wg.Add(1)
		go v.refreshLoop()
	}
	return v, nil
}

// Close stops the background refresh goroutine. Idempotent.
func (v *JWKSVerifier) Close() error {
	v.mu.Lock()
	if v.closed {
		v.mu.Unlock()
		return nil
	}
	v.closed = true
	v.bgCancel()
	close(v.stopCh)
	v.mu.Unlock()
	v.wg.Wait()
	return nil
}

func (v *JWKSVerifier) refreshLoop() {
	defer v.wg.Done()
	ticker := time.NewTicker(v.cfg.RefreshInterval)
	defer ticker.Stop()
	for {
		select {
		case <-v.stopCh:
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(v.bgCtx, 10*time.Second)
			_ = v.RefreshNow(ctx)
			cancel()
		}
	}
}

// RefreshNow fetches and parses the remote JWKS, replacing the cached keyset on
// success and keeping any previous keyset intact on transient IdP outage.
func (v *JWKSVerifier) RefreshNow(ctx context.Context) error {
	if strings.TrimSpace(v.cfg.JWKSURI) == "" {
		return nil
	}
	_, err := v.fetchAndStore(ctx, true)
	return err
}

func (v *JWKSVerifier) fetchAndStore(ctx context.Context, force bool) (*jwksSnapshot, error) {
	if strings.TrimSpace(v.cfg.JWKSURI) == "" {
		v.mu.RLock()
		snap := v.snapshot
		v.mu.RUnlock()
		if snap != nil {
			return snap, nil
		}
		return nil, errors.New("auth: no JWKSURI configured")
	}

	snap, err, _ := v.fetchFG.Do(ctx, "jwks", func(fctx context.Context) (*jwksSnapshot, error) {
		if !force {
			v.mu.RLock()
			existing := v.snapshot
			v.mu.RUnlock()
			if existing != nil && v.clock().Sub(existing.fetchedAt) <= v.cfg.MaxStaleAge {
				return existing, nil
			}
		}
		req, err := http.NewRequestWithContext(fctx, http.MethodGet, v.cfg.JWKSURI, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Accept", "application/json")
		resp, err := v.httpClient.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("auth: JWKS endpoint returned HTTP %d", resp.StatusCode)
		}
		raw, err := io.ReadAll(io.LimitReader(resp.Body, maxJWKSResponseBytes+1))
		if err != nil {
			return nil, err
		}
		if len(raw) > maxJWKSResponseBytes {
			return nil, errors.New("auth: JWKS response exceeds 2 MiB limit")
		}
		parsed, err := parseJWKS(raw, v.clock())
		if err != nil {
			return nil, err
		}
		v.mu.Lock()
		v.snapshot = parsed
		nextCooldown := v.clock().Add(v.cfg.UnknownKIDCooldown)
		if nextCooldown.After(v.nextKIDRefresh) {
			v.nextKIDRefresh = nextCooldown
		}
		v.mu.Unlock()
		return parsed, nil
	})
	return snap, err
}

type jwtHeader struct {
	Alg string `json:"alg"`
	Kid string `json:"kid"`
	Typ string `json:"typ"`
}

// Verify validates rawJWT's signature, algorithm allowlist, exp/nbf/iss/aud
// claims, and JWKS freshness.
func (v *JWKSVerifier) Verify(ctx context.Context, rawJWT string) (*JWTClaims, error) {
	rawJWT = strings.TrimSpace(rawJWT)
	if rawJWT == "" || len(rawJWT) > maxJWTRawLength {
		return nil, ErrInvalidIdentityToken
	}

	parts := strings.Split(rawJWT, ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return nil, ErrInvalidIdentityToken
	}

	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, ErrInvalidIdentityToken
	}
	var hdr jwtHeader
	if err := json.Unmarshal(headerBytes, &hdr); err != nil {
		return nil, ErrInvalidIdentityToken
	}
	if _, ok := v.allowedAlg[hdr.Alg]; !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnsupportedAlgorithm, hdr.Alg)
	}

	if hdr.Alg == "HS256" && len(v.cfg.TestHMACSecret) > 0 {
		if v.cfg.TestHMACKeyID != "" && hdr.Kid != v.cfg.TestHMACKeyID {
			return nil, ErrUnknownKeyID
		}
		payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
		if err != nil {
			return nil, ErrInvalidIdentityToken
		}
		sigBytes, err := base64.RawURLEncoding.DecodeString(parts[2])
		if err != nil || len(sigBytes) == 0 {
			return nil, ErrInvalidIdentityToken
		}
		mac := hmac.New(sha256.New, v.cfg.TestHMACSecret)
		_, _ = mac.Write([]byte(parts[0] + "." + parts[1]))
		if !hmac.Equal(sigBytes, mac.Sum(nil)) {
			return nil, ErrSignatureDoesNotMatch
		}
		claims, err := parseJWTClaims(payloadBytes)
		if err != nil {
			return nil, err
		}
		if err := v.validateClaims(claims); err != nil {
			return nil, err
		}
		claims.AuthMode = "test-hmac"
		return claims, nil
	}

	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, ErrInvalidIdentityToken
	}
	sigBytes, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || len(sigBytes) == 0 {
		return nil, ErrInvalidIdentityToken
	}

	snap, err := v.getFreshSnapshot(ctx)
	if err != nil {
		return nil, err
	}

	candidates := selectCandidateKeys(snap, hdr.Kid, hdr.Alg)
	if len(candidates) == 0 && strings.TrimSpace(v.cfg.JWKSURI) != "" {
		// Unknown kid miss: consult strict 1 req / UnknownKIDCooldown token bucket.
		if v.allowUnknownKIDRefresh() {
			if refreshed, rerr := v.fetchAndStore(ctx, true); rerr == nil && refreshed != nil {
				candidates = selectCandidateKeys(refreshed, hdr.Kid, hdr.Alg)
			}
		}
	}
	if len(candidates) == 0 {
		return nil, ErrUnknownKeyID
	}

	signingInput := []byte(parts[0] + "." + parts[1])
	verified := false
	for _, key := range candidates {
		if verifyJWS(hdr.Alg, key, signingInput, sigBytes) == nil {
			verified = true
			break
		}
	}
	if !verified {
		return nil, ErrSignatureDoesNotMatch
	}

	claims, err := parseJWTClaims(payloadBytes)
	if err != nil {
		return nil, err
	}
	if err := v.validateClaims(claims); err != nil {
		return nil, err
	}
	claims.AuthMode = "jwks"
	return claims, nil
}

func (v *JWKSVerifier) getFreshSnapshot(ctx context.Context) (*jwksSnapshot, error) {
	now := v.clock()
	v.mu.RLock()
	snap := v.snapshot
	v.mu.RUnlock()

	if snap == nil {
		if strings.TrimSpace(v.cfg.JWKSURI) == "" {
			return nil, ErrUnknownKeyID
		}
		return v.fetchAndStore(ctx, false)
	}
	// Static-only JWKS never goes stale.
	if strings.TrimSpace(v.cfg.JWKSURI) == "" {
		return snap, nil
	}
	if now.Sub(snap.fetchedAt) > v.cfg.MaxStaleAge {
		refreshed, err := v.fetchAndStore(ctx, false)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrJWKSStale, err)
		}
		return refreshed, nil
	}
	return snap, nil
}

func (v *JWKSVerifier) allowUnknownKIDRefresh() bool {
	now := v.clock()
	v.mu.Lock()
	defer v.mu.Unlock()
	if now.Before(v.nextKIDRefresh) {
		return false
	}
	v.nextKIDRefresh = now.Add(v.cfg.UnknownKIDCooldown)
	return true
}

func selectCandidateKeys(snap *jwksSnapshot, kid, alg string) []parsedJWK {
	if snap == nil {
		return nil
	}
	var pool []parsedJWK
	if kid != "" {
		pool = snap.byKID[kid]
	} else if len(snap.allKeys) == 1 {
		pool = snap.allKeys
	} else {
		pool = snap.allKeys
	}
	var out []parsedJWK
	for _, k := range pool {
		if k.alg != "" && k.alg != alg {
			continue
		}
		if !keyCompatibleWithAlg(k, alg) {
			continue
		}
		out = append(out, k)
	}
	return out
}

func keyCompatibleWithAlg(k parsedJWK, alg string) bool {
	switch alg {
	case "RS256", "RS384", "RS512", "PS256", "PS384", "PS512":
		return k.kty == "RSA"
	case "ES256":
		return k.kty == "EC" && k.crv == "P-256"
	case "ES384":
		return k.kty == "EC" && k.crv == "P-384"
	case "ES512":
		return k.kty == "EC" && k.crv == "P-521"
	default:
		return false
	}
}

func verifyJWS(alg string, key parsedJWK, signingInput, sig []byte) error {
	var (
		h      hash.Hash
		hashID crypto.Hash
	)
	switch alg {
	case "RS256", "PS256", "ES256":
		h = sha256.New()
		hashID = crypto.SHA256
	case "RS384", "PS384", "ES384":
		h = sha512.New384()
		hashID = crypto.SHA384
	case "RS512", "PS512", "ES512":
		h = sha512.New()
		hashID = crypto.SHA512
	default:
		return ErrUnsupportedAlgorithm
	}
	_, _ = h.Write(signingInput)
	digest := h.Sum(nil)

	switch alg {
	case "RS256", "RS384", "RS512":
		pub, ok := key.pub.(*rsa.PublicKey)
		if !ok {
			return ErrSignatureDoesNotMatch
		}
		return rsa.VerifyPKCS1v15(pub, hashID, digest, sig)

	case "PS256", "PS384", "PS512":
		pub, ok := key.pub.(*rsa.PublicKey)
		if !ok {
			return ErrSignatureDoesNotMatch
		}
		return rsa.VerifyPSS(pub, hashID, digest, sig, &rsa.PSSOptions{
			SaltLength: rsa.PSSSaltLengthEqualsHash,
		})

	case "ES256", "ES384", "ES512":
		pub, ok := key.pub.(*ecdsa.PublicKey)
		if !ok {
			return ErrSignatureDoesNotMatch
		}
		coordLen := (pub.Curve.Params().BitSize + 7) / 8
		if len(sig) != 2*coordLen {
			return ErrSignatureDoesNotMatch
		}
		r := new(big.Int).SetBytes(sig[:coordLen])
		s := new(big.Int).SetBytes(sig[coordLen:])
		if !ecdsa.Verify(pub, digest, r, s) {
			return ErrSignatureDoesNotMatch
		}
		return nil

	default:
		return ErrUnsupportedAlgorithm
	}
}

type rawJWK struct {
	Kty string `json:"kty"`
	Use string `json:"use"`
	Kid string `json:"kid"`
	Alg string `json:"alg"`
	N   string `json:"n"`
	E   string `json:"e"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

type rawJWKS struct {
	Keys []rawJWK `json:"keys"`
}

func parseJWKS(raw []byte, fetchedAt time.Time) (*jwksSnapshot, error) {
	var doc rawJWKS
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("auth: invalid JWKS JSON: %w", err)
	}
	snap := &jwksSnapshot{
		byKID:     make(map[string][]parsedJWK),
		fetchedAt: fetchedAt,
	}
	for _, k := range doc.Keys {
		if k.Use != "" && k.Use != "sig" {
			continue
		}
		pk, err := parseSingleJWK(k)
		if err != nil {
			continue
		}
		snap.allKeys = append(snap.allKeys, pk)
		if pk.kid != "" {
			snap.byKID[pk.kid] = append(snap.byKID[pk.kid], pk)
		}
	}
	if len(snap.allKeys) == 0 {
		return nil, errors.New("auth: JWKS contained no valid asymmetric signing keys")
	}
	return snap, nil
}

func parseSingleJWK(k rawJWK) (parsedJWK, error) {
	switch k.Kty {
	case "RSA":
		nBytes, err := base64.RawURLEncoding.DecodeString(k.N)
		if err != nil || len(nBytes) == 0 {
			return parsedJWK{}, errors.New("invalid RSA n")
		}
		eBytes, err := base64.RawURLEncoding.DecodeString(k.E)
		if err != nil || len(eBytes) == 0 || len(eBytes) > 8 {
			return parsedJWK{}, errors.New("invalid RSA e")
		}
		n := new(big.Int).SetBytes(nBytes)
		if n.BitLen() < minRSAModulusBits {
			return parsedJWK{}, errors.New("RSA modulus below 2048 bits")
		}
		eBig := new(big.Int).SetBytes(eBytes)
		if !eBig.IsInt64() {
			return parsedJWK{}, errors.New("RSA exponent overflow")
		}
		e := int(eBig.Int64())
		if e < 3 || e%2 == 0 {
			return parsedJWK{}, errors.New("invalid RSA exponent")
		}
		return parsedJWK{
			kid: k.Kid,
			kty: "RSA",
			alg: k.Alg,
			pub: &rsa.PublicKey{N: n, E: e},
		}, nil

	case "EC":
		var curve elliptic.Curve
		switch k.Crv {
		case "P-256":
			curve = elliptic.P256()
		case "P-384":
			curve = elliptic.P384()
		case "P-521":
			curve = elliptic.P521()
		default:
			return parsedJWK{}, errors.New("unsupported EC curve")
		}
		xBytes, err := base64.RawURLEncoding.DecodeString(k.X)
		if err != nil || len(xBytes) == 0 {
			return parsedJWK{}, errors.New("invalid EC x")
		}
		yBytes, err := base64.RawURLEncoding.DecodeString(k.Y)
		if err != nil || len(yBytes) == 0 {
			return parsedJWK{}, errors.New("invalid EC y")
		}
		pub := &ecdsa.PublicKey{
			Curve: curve,
			X:     new(big.Int).SetBytes(xBytes),
			Y:     new(big.Int).SetBytes(yBytes),
		}
		// Go 1.24 stdlib curve-point membership validation via pub.ECDH().
		if _, err := pub.ECDH(); err != nil {
			return parsedJWK{}, errors.New("EC point not on curve")
		}
		return parsedJWK{
			kid: k.Kid,
			kty: "EC",
			alg: k.Alg,
			crv: k.Crv,
			pub: pub,
		}, nil

	default:
		return parsedJWK{}, errors.New("unsupported JWK kty")
	}
}

func parseJWTClaims(payload []byte) (*JWTClaims, error) {
	var raw map[string]any
	if err := json.Unmarshal(payload, &raw); err != nil {
		return nil, ErrInvalidIdentityToken
	}

	c := &JWTClaims{
		Subject:           stringClaim(raw, "sub"),
		Issuer:            stringClaim(raw, "iss"),
		Email:             stringClaim(raw, "email"),
		UPN:               stringClaim(raw, "upn"),
		PreferredUsername: stringClaim(raw, "preferred_username"),
		ObjectID:          stringClaim(raw, "oid"),
		TenantID:          stringClaim(raw, "tid"),
		JWTID:             stringClaim(raw, "jti"),
		Raw:               raw,
	}
	if azp := stringClaim(raw, "azp"); azp != "" {
		c.AuthorizedParty = azp
	} else {
		c.AuthorizedParty = stringClaim(raw, "appid")
	}

	switch audVal := raw["aud"].(type) {
	case string:
		if audVal != "" {
			c.Audience = []string{audVal}
		}
	case []any:
		for _, item := range audVal {
			if s, ok := item.(string); ok && s != "" {
				c.Audience = append(c.Audience, s)
			}
		}
	}

	if exp, ok := unixTimeClaim(raw, "exp"); ok {
		c.ExpiresAt = exp
	}
	if nbf, ok := unixTimeClaim(raw, "nbf"); ok {
		c.NotBefore = nbf
	}
	if iat, ok := unixTimeClaim(raw, "iat"); ok {
		c.IssuedAt = iat
	}
	return c, nil
}

func (v *JWKSVerifier) validateClaims(c *JWTClaims) error {
	now := v.clock()
	if c.ExpiresAt.IsZero() {
		return ErrTokenMissingExpiry
	}
	if now.After(c.ExpiresAt.Add(v.cfg.ClockSkew)) {
		return ErrExpiredToken
	}
	if !c.NotBefore.IsZero() && now.Add(v.cfg.ClockSkew).Before(c.NotBefore) {
		return ErrTokenNotYetValid
	}
	if len(v.cfg.AllowedIssuers) > 0 && !slices.Contains(v.cfg.AllowedIssuers, c.Issuer) {
		return ErrInvalidIssuer
	}
	if len(v.cfg.AllowedAudiences) > 0 {
		matched := false
		for _, aud := range c.Audience {
			if slices.Contains(v.cfg.AllowedAudiences, aud) {
				matched = true
				break
			}
		}
		if !matched {
			return ErrInvalidAudience
		}
	}
	return nil
}

func stringClaim(m map[string]any, key string) string {
	s, _ := m[key].(string)
	return s
}

func unixTimeClaim(m map[string]any, key string) (time.Time, bool) {
	v, ok := m[key]
	if !ok || v == nil {
		return time.Time{}, false
	}
	f, ok := v.(float64)
	if !ok {
		return time.Time{}, false
	}
	sec := int64(f)
	return time.Unix(sec, 0).UTC(), true
}
