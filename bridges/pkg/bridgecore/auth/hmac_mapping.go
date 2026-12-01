package auth

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"maps"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cache"
)

// HMACKeyRecord describes a static legacy credential verified in
// AUTH_MODE=VERIFIED_HMAC_MAPPING and mapped to a GCP Service Account.
type HMACKeyRecord struct {
	KeyID                string
	Secret               []byte
	TargetServiceAccount string
	Cloud                Cloud
	PrincipalLabel       string
	ExpiresAt            time.Time
	Metadata             map[string]string
}

func cloneHMACKeyRecord(in *HMACKeyRecord) *HMACKeyRecord {
	if in == nil {
		return nil
	}
	out := *in
	out.Secret = bytes.Clone(in.Secret)
	if in.Metadata != nil {
		out.Metadata = maps.Clone(in.Metadata)
	}
	return &out
}

// SecretVerifierProvider resolves static legacy HMAC/SAS/API keys (e.g., from
// GCP Secret Manager) for VERIFIED_HMAC_MAPPING mode.
type SecretVerifierProvider interface {
	LookupKey(ctx context.Context, keyID string) (*HMACKeyRecord, error)
}

// StaticSecretProvider is a thread-safe in-memory SecretVerifierProvider for
// static configuration and unit tests, zeroizing all secret bytes on Close.
type StaticSecretProvider struct {
	mu      sync.RWMutex
	closed  bool
	records map[string]*HMACKeyRecord
}

// NewStaticSecretProvider constructs a StaticSecretProvider with cloned records.
func NewStaticSecretProvider(records ...*HMACKeyRecord) *StaticSecretProvider {
	m := make(map[string]*HMACKeyRecord, len(records))
	for _, r := range records {
		if r != nil && r.KeyID != "" {
			m[r.KeyID] = cloneHMACKeyRecord(r)
		}
	}
	return &StaticSecretProvider{records: m}
}

// Put stores a cloned HMACKeyRecord.
func (p *StaticSecretProvider) Put(rec *HMACKeyRecord) {
	if rec == nil || rec.KeyID == "" {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	if old, ok := p.records[rec.KeyID]; ok {
		clear(old.Secret)
	}
	p.records[rec.KeyID] = cloneHMACKeyRecord(rec)
}

// LookupKey returns a cloned copy of the record for keyID, or ErrInvalidClientTokenId.
func (p *StaticSecretProvider) LookupKey(_ context.Context, keyID string) (*HMACKeyRecord, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return nil, ErrSealerClosed
	}
	rec, ok := p.records[keyID]
	if !ok {
		return nil, ErrInvalidClientTokenId
	}
	return cloneHMACKeyRecord(rec), nil
}

// Close zeroizes all stored secret byte slices.
func (p *StaticSecretProvider) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	for k, rec := range p.records {
		clear(rec.Secret)
		delete(p.records, k)
	}
	return nil
}

type cachedSecretEntry struct {
	rec       *HMACKeyRecord
	expiresAt time.Time
}

// CachedSecretProvider wraps any SecretVerifierProvider (e.g., GCP Secret Manager)
// with bounded TTL caching and singleflight coalescing.
type CachedSecretProvider struct {
	upstream SecretVerifierProvider
	ttl      time.Duration
	clock    func() time.Time

	mu      sync.RWMutex
	closed  bool
	entries map[string]*cachedSecretEntry
	fg      cache.FlightGroup[*HMACKeyRecord]
}

// NewCachedSecretProvider wraps upstream with TTL caching (default 60s).
func NewCachedSecretProvider(upstream SecretVerifierProvider, ttl time.Duration, clock func() time.Time) (*CachedSecretProvider, error) {
	if upstream == nil {
		return nil, errors.New("auth: upstream SecretVerifierProvider is required")
	}
	if ttl <= 0 {
		ttl = 60 * time.Second
	}
	if clock == nil {
		clock = time.Now
	}
	return &CachedSecretProvider{
		upstream: upstream,
		ttl:      ttl,
		clock:    clock,
		entries:  make(map[string]*cachedSecretEntry),
		fg:       cache.FlightGroup[*HMACKeyRecord]{Timeout: 10 * time.Second},
	}, nil
}

// LookupKey serves keyID from cache or coalesces upstream fetches via singleflight.
func (c *CachedSecretProvider) LookupKey(ctx context.Context, keyID string) (*HMACKeyRecord, error) {
	now := c.clock()
	c.mu.RLock()
	if c.closed {
		c.mu.RUnlock()
		return nil, ErrSealerClosed
	}
	if entry, ok := c.entries[keyID]; ok && now.Before(entry.expiresAt) {
		out := cloneHMACKeyRecord(entry.rec)
		c.mu.RUnlock()
		return out, nil
	}
	c.mu.RUnlock()

	rec, err, _ := c.fg.Do(ctx, keyID, func(lctx context.Context) (*HMACKeyRecord, error) {
		fetched, ferr := c.upstream.LookupKey(lctx, keyID)
		if ferr != nil {
			return nil, ferr
		}
		c.mu.Lock()
		if !c.closed {
			if old, ok := c.entries[keyID]; ok {
				clear(old.rec.Secret)
			}
			c.entries[keyID] = &cachedSecretEntry{
				rec:       cloneHMACKeyRecord(fetched),
				expiresAt: c.clock().Add(c.ttl),
			}
		}
		c.mu.Unlock()
		return fetched, nil
	})
	if err != nil {
		return nil, err
	}
	return cloneHMACKeyRecord(rec), nil
}

// Close zeroizes all cached secret records.
func (c *CachedSecretProvider) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	for k, e := range c.entries {
		clear(e.rec.Secret)
		delete(c.entries, k)
	}
	return nil
}

// VerifyAzureSharedKey verifies Azure Storage Authorization: SharedKey / SharedKeyLite
// requests with exact canonicalization (Content-Length "0" -> "" for sv >= 2015-02-21,
// Date -> "" when x-ms-date is present) and ±15m replay window enforcement.
func VerifyAzureSharedKey(
	ctx context.Context,
	r *http.Request,
	secrets SecretVerifierProvider,
	maxSkew time.Duration,
	clock func() time.Time,
) (*HMACKeyRecord, error) {
	if r == nil || secrets == nil {
		return nil, ErrInvalidSharedKey
	}
	if maxSkew <= 0 {
		maxSkew = 15 * time.Minute
	}
	if clock == nil {
		clock = time.Now
	}

	authHdr, err := ExtractSingleAuthorizationHeader(r.Header)
	if err != nil {
		return nil, ErrInvalidSharedKey
	}
	var (
		scheme string
		creds  string
	)
	switch {
	case strings.HasPrefix(authHdr, "SharedKey "):
		scheme = "SharedKey"
		creds = strings.TrimSpace(authHdr[len("SharedKey "):])
	case strings.HasPrefix(authHdr, "SharedKeyLite "):
		scheme = "SharedKeyLite"
		creds = strings.TrimSpace(authHdr[len("SharedKeyLite "):])
	default:
		return nil, ErrInvalidSharedKey
	}

	account, sigB64, ok := strings.Cut(creds, ":")
	if !ok || account == "" || sigB64 == "" {
		return nil, ErrInvalidSharedKey
	}

	// Enforce timestamp replay window on x-ms-date or Date.
	dateStr := strings.TrimSpace(r.Header.Get("x-ms-date"))
	if dateStr == "" {
		dateStr = strings.TrimSpace(r.Header.Get("Date"))
	}
	if dateStr == "" {
		return nil, ErrInvalidSharedKey
	}
	reqTime, err := http.ParseTime(dateStr)
	if err != nil {
		return nil, ErrInvalidSharedKey
	}
	now := clock().UTC()
	diff := now.Sub(reqTime.UTC())
	if diff < 0 {
		diff = -diff
	}
	if diff > maxSkew {
		return nil, ErrRequestTimeTooSkewed
	}

	rec, err := secrets.LookupKey(ctx, account)
	if err != nil || rec == nil {
		return nil, ErrInvalidSharedKey
	}
	if !rec.ExpiresAt.IsZero() && now.After(rec.ExpiresAt) {
		return nil, ErrExpiredToken
	}
	rawSig, err := base64.StdEncoding.DecodeString(sigB64)
	if err != nil || len(rawSig) != 32 {
		return nil, ErrInvalidSharedKey
	}

	var sts string
	if scheme == "SharedKey" {
		sts = BuildAzureSharedKeyStringToSign(r, account)
	} else {
		sts = buildAzureSharedKeyLiteStringToSign(r, account)
	}
	expected := hmacSHA256(rec.Secret, []byte(sts))
	if subtle.ConstantTimeCompare(expected, rawSig) != 1 {
		return nil, ErrInvalidSharedKey
	}
	return rec, nil
}

// BuildAzureSharedKeyStringToSign builds the canonical Azure Storage SharedKey
// string-to-sign (2015-02-21..2026-10-06 rules).
func BuildAzureSharedKeyStringToSign(r *http.Request, account string) string {
	contentLength := strings.TrimSpace(r.Header.Get("Content-Length"))
	if contentLength == "" && r.ContentLength > 0 {
		contentLength = strconv.FormatInt(r.ContentLength, 10)
	}
	// Azure sv >= 2015-02-21: empty string when Content-Length is 0 or absent.
	if contentLength == "0" {
		contentLength = ""
	}
	// Date line is empty when x-ms-date is present.
	dateHdr := r.Header.Get("Date")
	if r.Header.Get("x-ms-date") != "" {
		dateHdr = ""
	}

	lines := []string{
		r.Method,
		r.Header.Get("Content-Encoding"),
		r.Header.Get("Content-Language"),
		contentLength,
		r.Header.Get("Content-MD5"),
		r.Header.Get("Content-Type"),
		dateHdr,
		r.Header.Get("If-Modified-Since"),
		r.Header.Get("If-Match"),
		r.Header.Get("If-None-Match"),
		r.Header.Get("If-Unmodified-Since"),
		r.Header.Get("Range"),
	}
	return strings.Join(lines, "\n") + "\n" +
		canonicalizeAzureHeaders(r.Header) +
		canonicalizeAzureResource(r, account)
}

func buildAzureSharedKeyLiteStringToSign(r *http.Request, account string) string {
	dateHdr := r.Header.Get("Date")
	if r.Header.Get("x-ms-date") != "" {
		dateHdr = ""
	}
	lines := []string{
		r.Method,
		r.Header.Get("Content-MD5"),
		r.Header.Get("Content-Type"),
		dateHdr,
	}
	escapedPath := r.URL.EscapedPath()
	if escapedPath == "" {
		escapedPath = "/"
	}
	canonRes := "/" + strings.ToLower(account) + escapedPath
	if comp := r.URL.Query().Get("comp"); comp != "" {
		canonRes += "?comp=" + comp
	}
	return strings.Join(lines, "\n") + "\n" + canonicalizeAzureHeaders(r.Header) + canonRes
}

func canonicalizeAzureHeaders(h http.Header) string {
	keys := make([]string, 0)
	byLower := make(map[string][]string)
	for k, vals := range h {
		lk := strings.ToLower(k)
		if !strings.HasPrefix(lk, "x-ms-") {
			continue
		}
		if _, exists := byLower[lk]; !exists {
			keys = append(keys, lk)
		}
		byLower[lk] = append(byLower[lk], vals...)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		cleaned := make([]string, len(byLower[k]))
		for i, v := range byLower[k] {
			cleaned[i] = strings.TrimSpace(v)
		}
		b.WriteString(k)
		b.WriteByte(':')
		b.WriteString(strings.Join(cleaned, ","))
		b.WriteByte('\n')
	}
	return b.String()
}

func canonicalizeAzureResource(r *http.Request, account string) string {
	var b strings.Builder
	b.WriteByte('/')
	b.WriteString(strings.ToLower(account))
	escapedPath := r.URL.EscapedPath()
	if escapedPath == "" {
		escapedPath = "/"
	}
	b.WriteString(escapedPath)

	q := r.URL.Query()
	if len(q) == 0 {
		return b.String()
	}
	keys := make([]string, 0, len(q))
	byLower := make(map[string][]string, len(q))
	for k, vals := range q {
		lk := strings.ToLower(k)
		if _, exists := byLower[lk]; !exists {
			keys = append(keys, lk)
		}
		byLower[lk] = append(byLower[lk], vals...)
	}
	sort.Strings(keys)
	for _, k := range keys {
		vals := append([]string(nil), byLower[k]...)
		sort.Strings(vals)
		b.WriteByte('\n')
		b.WriteString(k)
		b.WriteByte(':')
		b.WriteString(strings.Join(vals, ","))
	}
	return b.String()
}

// VerifyAzureSharedAccessSignature verifies Azure Service Bus / Event Hubs
// Authorization: SharedAccessSignature sr=<uri>&sig=<sig>&se=<epoch>&skn=<keyName>
// (and Event Grid aeg-sas-token).
func VerifyAzureSharedAccessSignature(
	ctx context.Context,
	tokenHeader string,
	secrets SecretVerifierProvider,
	clock func() time.Time,
) (*HMACKeyRecord, error) {
	if secrets == nil {
		return nil, ErrInvalidSAS
	}
	if clock == nil {
		clock = time.Now
	}

	raw := strings.TrimSpace(tokenHeader)
	raw = strings.TrimPrefix(raw, "SharedAccessSignature ")
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, ErrInvalidSAS
	}

	// Preserve raw sr encoding because Azure signs the exact sr token value.
	var srRaw, sigEncoded, seRaw, skn string
	for _, part := range strings.Split(raw, "&") {
		k, v, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(k)) {
		case "sr":
			srRaw = v
		case "sig":
			sigEncoded = v
		case "se":
			seRaw = v
		case "skn":
			skn = v
		}
	}
	if srRaw == "" || sigEncoded == "" || seRaw == "" {
		return nil, ErrInvalidSAS
	}
	seEpoch, err := strconv.ParseInt(seRaw, 10, 64)
	if err != nil {
		return nil, ErrInvalidSAS
	}
	now := clock().UTC()
	if now.Unix() > seEpoch {
		return nil, ErrExpiredToken
	}

	keyID := skn
	if keyID == "" {
		keyID = "default"
	}
	rec, err := secrets.LookupKey(ctx, keyID)
	if err != nil || rec == nil {
		return nil, ErrInvalidSAS
	}
	if !rec.ExpiresAt.IsZero() && now.After(rec.ExpiresAt) {
		return nil, ErrExpiredToken
	}

	sigUnescaped, err := url.PathUnescape(sigEncoded)
	if err != nil {
		return nil, ErrInvalidSAS
	}
	rawSig, err := base64.StdEncoding.DecodeString(sigUnescaped)
	if err != nil || len(rawSig) != 32 {
		return nil, ErrInvalidSAS
	}

	sts := srRaw + "\n" + seRaw
	expected := hmacSHA256(rec.Secret, []byte(sts))
	if subtle.ConstantTimeCompare(expected, rawSig) != 1 {
		return nil, ErrInvalidSAS
	}
	return rec, nil
}

// VerifyCosmosMasterKey verifies Azure Cosmos DB Authorization headers of the
// form "type=master&ver=1.0&sig=<base64>" (URL-encoded or raw).
func VerifyCosmosMasterKey(
	ctx context.Context,
	r *http.Request,
	accountName string,
	secrets SecretVerifierProvider,
	maxSkew time.Duration,
	clock func() time.Time,
) (*HMACKeyRecord, error) {
	if r == nil || secrets == nil {
		return nil, ErrInvalidSharedKey
	}
	if maxSkew <= 0 {
		maxSkew = 15 * time.Minute
	}
	if clock == nil {
		clock = time.Now
	}

	authHdr, err := ExtractSingleAuthorizationHeader(r.Header)
	if err != nil {
		return nil, ErrInvalidSharedKey
	}
	if authHdr == "" {
		return nil, ErrInvalidSharedKey
	}
	unescaped, err := url.PathUnescape(authHdr)
	if err != nil {
		return nil, ErrInvalidSharedKey
	}
	var authType, sigB64 string
	var typeCount int
	for _, part := range strings.Split(unescaped, "&") {
		k, v, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(k)) {
		case "type":
			typeCount++
			authType = strings.TrimSpace(v)
		case "sig":
			sigB64 = strings.TrimSpace(v)
		}
	}
	if typeCount != 1 || !strings.EqualFold(authType, "master") || sigB64 == "" {
		return nil, ErrInvalidSharedKey
	}

	dateStr := strings.TrimSpace(r.Header.Get("x-ms-date"))
	if dateStr == "" {
		dateStr = strings.TrimSpace(r.Header.Get("Date"))
	}
	if dateStr == "" {
		return nil, ErrInvalidSharedKey
	}
	reqTime, err := http.ParseTime(dateStr)
	if err != nil {
		return nil, ErrInvalidSharedKey
	}
	now := clock().UTC()
	diff := now.Sub(reqTime.UTC())
	if diff < 0 {
		diff = -diff
	}
	if diff > maxSkew {
		return nil, ErrRequestTimeTooSkewed
	}

	keyID := accountName
	if keyID == "" {
		keyID = "cosmos"
	}
	rec, err := secrets.LookupKey(ctx, keyID)
	if err != nil || rec == nil {
		return nil, ErrInvalidSharedKey
	}
	if !rec.ExpiresAt.IsZero() && now.After(rec.ExpiresAt) {
		return nil, ErrExpiredToken
	}

	rawSig, err := base64.StdEncoding.DecodeString(sigB64)
	if err != nil || len(rawSig) != 32 {
		return nil, ErrInvalidSharedKey
	}

	resType, resLink := parseCosmosResourceLink(r.URL.Path)
	sts := strings.ToLower(r.Method) + "\n" +
		strings.ToLower(resType) + "\n" +
		resLink + "\n" +
		strings.ToLower(dateStr) + "\n\n"
	expected := hmacSHA256(rec.Secret, []byte(sts))
	if subtle.ConstantTimeCompare(expected, rawSig) != 1 {
		return nil, ErrInvalidSharedKey
	}
	return rec, nil
}

func parseCosmosResourceLink(p string) (resType, resLink string) {
	trimmed := strings.Trim(p, "/")
	if trimmed == "" {
		return "", ""
	}
	segs := strings.Split(trimmed, "/")
	if len(segs)%2 == 1 {
		// Collection/feed endpoint: /dbs/<db>/colls/<coll>/docs -> resType="docs", resLink="dbs/<db>/colls/<coll>"
		return segs[len(segs)-1], strings.Join(segs[:len(segs)-1], "/")
	}
	// Item endpoint: /dbs/<db>/colls/<coll>/docs/<id> -> resType="docs", resLink="dbs/<db>/colls/<coll>/docs/<id>"
	return segs[len(segs)-2], trimmed
}

// VerifyAPIKey compares an inbound API key header (e.g., aeg-sas-key) in constant time.
func VerifyAPIKey(ctx context.Context, keyID, provided string, secrets SecretVerifierProvider) (*HMACKeyRecord, error) {
	return verifyAPIKeyWithClock(ctx, keyID, provided, secrets, time.Now)
}

func verifyAPIKeyWithClock(ctx context.Context, keyID, provided string, secrets SecretVerifierProvider, clock func() time.Time) (*HMACKeyRecord, error) {
	if secrets == nil || provided == "" {
		return nil, ErrInvalidSharedKey
	}
	if clock == nil {
		clock = time.Now
	}
	if keyID == "" {
		keyID = "aeg-sas-key"
	}
	rec, err := secrets.LookupKey(ctx, keyID)
	if err != nil || rec == nil {
		return nil, ErrInvalidSharedKey
	}
	if !rec.ExpiresAt.IsZero() && clock().UTC().After(rec.ExpiresAt) {
		return nil, ErrExpiredToken
	}
	if subtle.ConstantTimeCompare(rec.Secret, []byte(provided)) != 1 {
		return nil, ErrInvalidSharedKey
	}
	return rec, nil
}
