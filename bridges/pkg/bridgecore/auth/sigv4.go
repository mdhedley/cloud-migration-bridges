package auth

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

const (
	defaultSigV4ClockSkew   = 5 * time.Minute
	defaultSigV4MaxBodySize = 16 << 20 // 16 MiB for non-streaming bodies without x-amz-content-sha256
	sigV4Algorithm          = "AWS4-HMAC-SHA256"
	sigV4Terminator         = "aws4_request"
	maxPresignedSeconds     = 604800 // 7 days

	// HeaderBridgeForwardedHost is the forwarded host header sent by an
	// IAM-protected reverse proxy (such as BridgeProxyServer) when Cloud Run
	// routing requires rewriting Host to the service domain while the client
	// signed the local loopback proxy host:port.
	HeaderBridgeForwardedHost = "X-Bridge-Forwarded-Host"

	// EnvTrustForwardedHost is the opt-in environment variable ("true") that
	// allows SigV4 verification to fall back to X-Bridge-Forwarded-Host when
	// r.Host verification does not match. Strictly false by default.
	EnvTrustForwardedHost = "BRIDGE_TRUST_FORWARDED_HOST"
)

// SigV4Credential represents a resolved signing credential (either an unsealed
// ASIA... STS session or a static AKIA... HMAC key record).
type SigV4Credential struct {
	AccessKeyID     string
	SecretAccessKey string
	Session         *STSSession
	HMACRecord      *HMACKeyRecord
}

// SigV4CredentialResolver resolves signing material from an AccessKeyID and
// optional X-Amz-Security-Token.
type SigV4CredentialResolver interface {
	ResolveSigV4Credential(ctx context.Context, accessKeyID, sessionToken string) (*SigV4Credential, error)
}

// CompositeSigV4Resolver resolves ASIA... sealed STS sessions via Sealer and
// static AKIA... credentials via SecretVerifierProvider.
type CompositeSigV4Resolver struct {
	Sealer  Sealer
	Secrets SecretVerifierProvider
	Clock   func() time.Time
}

// ResolveSigV4Credential unseals STS sessions (binding AccessKeyID in constant
// time and checking expiry) or looks up static HMAC keys.
func (r *CompositeSigV4Resolver) ResolveSigV4Credential(ctx context.Context, accessKeyID, sessionToken string) (*SigV4Credential, error) {
	now := time.Now()
	if r.Clock != nil {
		now = r.Clock()
	}

	if sessionToken != "" {
		if r.Sealer == nil {
			return nil, ErrInvalidClientTokenId
		}
		raw, err := r.Sealer.Open(ctx, sessionToken, stsSessionAAD)
		if err != nil {
			return nil, ErrInvalidClientTokenId
		}
		defer clear(raw)

		var sess STSSession
		if err := json.Unmarshal(raw, &sess); err != nil {
			return nil, ErrInvalidClientTokenId
		}
		// Constant-time AKID-to-STSSession binding defeats AKID/token swap attacks.
		if subtle.ConstantTimeCompare([]byte(sess.AccessKeyID), []byte(accessKeyID)) != 1 {
			return nil, ErrInvalidClientTokenId
		}
		if sess.ExpiresAt > 0 && now.Unix() > sess.ExpiresAt {
			return nil, ErrExpiredToken
		}
		return &SigV4Credential{
			AccessKeyID:     sess.AccessKeyID,
			SecretAccessKey: sess.SecretAccessKey,
			Session:         &sess,
		}, nil
	}

	if r.Secrets == nil {
		return nil, ErrInvalidClientTokenId
	}
	rec, err := r.Secrets.LookupKey(ctx, accessKeyID)
	if err != nil || rec == nil {
		return nil, ErrInvalidClientTokenId
	}
	if !rec.ExpiresAt.IsZero() && now.After(rec.ExpiresAt) {
		return nil, ErrExpiredToken
	}
	return &SigV4Credential{
		AccessKeyID:     rec.KeyID,
		SecretAccessKey: string(rec.Secret),
		HMACRecord:      rec,
	}, nil
}

// SigV4Config configures SigV4Verifier.
type SigV4Config struct {
	Resolver           SigV4CredentialResolver
	MaxClockSkew       time.Duration // Default: 5m (±5m replay window)
	MaxBodyBytes       int64         // Default: 16 MiB
	Clock              func() time.Time
	TrustForwardedHost bool // Opt-in: allow X-Bridge-Forwarded-Host fallback when r.Host differs (default: false)
}

// SigV4Result holds verified AWS SigV4 authentication output.
type SigV4Result struct {
	Credential    *SigV4Credential
	Region        string
	Service       string
	AmzDate       string
	Scope         string
	SeedSignature string
	SigningKey    []byte
	ContentSHA256 string
	IsPresigned   bool
	Streaming     *StreamingSigV4Verifier
}

// SigV4Verifier verifies AWS Signature Version 4 header and presigned URL
// requests with S3 vs non-S3 URI canonicalization, ±5m replay enforcement,
// O(1) streaming body SHA-256 verification, and aws-chunked streaming setup.
type SigV4Verifier struct {
	resolver           SigV4CredentialResolver
	maxClockSkew       time.Duration
	maxBodyBytes       int64
	clock              func() time.Time
	trustForwardedHost bool
}

// NewSigV4Verifier constructs a SigV4Verifier.
func NewSigV4Verifier(cfg SigV4Config) (*SigV4Verifier, error) {
	if cfg.Resolver == nil {
		return nil, errors.New("auth: SigV4Verifier requires a Resolver")
	}
	skew := cfg.MaxClockSkew
	if skew <= 0 {
		skew = defaultSigV4ClockSkew
	}
	maxBody := cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = defaultSigV4MaxBodySize
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	return &SigV4Verifier{
		resolver:           cfg.Resolver,
		maxClockSkew:       skew,
		maxBodyBytes:       maxBody,
		clock:              clock,
		trustForwardedHost: cfg.TrustForwardedHost,
	}, nil
}

// IsSigV4Request reports whether r carries AWS SigV4 header or presigned URL auth.
func IsSigV4Request(r *http.Request) bool {
	if r == nil {
		return false
	}
	for _, v := range r.Header.Values("Authorization") {
		if strings.HasPrefix(strings.TrimSpace(v), sigV4Algorithm+" ") {
			return true
		}
	}
	if r.URL != nil && strings.EqualFold(r.URL.Query().Get("X-Amz-Algorithm"), sigV4Algorithm) {
		return true
	}
	return false
}

type parsedSigV4Params struct {
	accessKeyID   string
	dateStamp     string
	region        string
	service       string
	scope         string
	signedHeaders []string
	signature     string
	sessionToken  string
	amzDateRaw    string
	amzDate       time.Time
	isPresigned   bool
	presignExpSec int64
}

// VerifyRequest authenticates r via AWS SigV4 (header or presigned URL).
func (v *SigV4Verifier) VerifyRequest(ctx context.Context, r *http.Request) (*SigV4Result, error) {
	if r == nil || r.URL == nil {
		return nil, ErrMissingAuthToken
	}

	var (
		params *parsedSigV4Params
		err    error
	)
	authHdr, hdrErr := ExtractSingleAuthorizationHeader(r.Header)
	if hdrErr != nil {
		return nil, hdrErr
	}
	if strings.HasPrefix(authHdr, sigV4Algorithm+" ") {
		params, err = v.parseHeaderParams(r, authHdr)
	} else if r.URL.Query().Get("X-Amz-Algorithm") != "" {
		params, err = v.parsePresignedParams(r)
	} else {
		return nil, ErrMissingAuthToken
	}
	if err != nil {
		return nil, err
	}

	// Enforce replay window and expiry.
	now := v.clock().UTC()
	if params.dateStamp != params.amzDate.UTC().Format("20060102") {
		return nil, ErrIncompleteSignature
	}
	if params.isPresigned {
		if params.amzDate.After(now.Add(v.maxClockSkew)) {
			return nil, ErrRequestTimeTooSkewed
		}
		if now.After(params.amzDate.Add(time.Duration(params.presignExpSec) * time.Second)) {
			return nil, ErrExpiredToken
		}
	} else {
		diff := now.Sub(params.amzDate)
		if diff < 0 {
			diff = -diff
		}
		if diff > v.maxClockSkew {
			return nil, ErrRequestTimeTooSkewed
		}
	}

	cred, err := v.resolver.ResolveSigV4Credential(ctx, params.accessKeyID, params.sessionToken)
	if err != nil {
		return nil, err
	}

	// Compute payload hash (O(1) streaming wrapper for S3 hex digest; zero read for STREAMING-*).
	payloadHash, err := v.resolvePayloadHash(r, params.isPresigned, params.service == "s3")
	if err != nil {
		return nil, err
	}

	canonURI := canonicalizeURI(r.URL, params.service == "s3")
	canonQuery := canonicalizeQuery(r.URL.RawQuery, params.isPresigned)
	signingKey := DeriveSigV4SigningKey(cred.SecretAccessKey, params.dateStamp, params.region, params.service)

	computeExpectedSig := func(hostOverride string) string {
		canonHeaders, signedHdrsStr := canonicalizeHeadersWithHost(r, params.signedHeaders, hostOverride)
		canonReq := r.Method + "\n" +
			canonURI + "\n" +
			canonQuery + "\n" +
			canonHeaders + "\n" +
			signedHdrsStr + "\n" +
			payloadHash
		canonReqHash := sha256.Sum256([]byte(canonReq))
		stringToSign := sigV4Algorithm + "\n" +
			params.amzDateRaw + "\n" +
			params.scope + "\n" +
			hex.EncodeToString(canonReqHash[:])
		return hex.EncodeToString(hmacSHA256(signingKey, []byte(stringToSign)))
	}

	providedSig := strings.ToLower(params.signature)
	expectedSig := computeExpectedSig("")
	if subtle.ConstantTimeCompare([]byte(expectedSig), []byte(providedSig)) != 1 {
		matched := false
		if v.trustForwardedHost {
			if fwdHost, ok := sanitizeForwardedHost(r); ok {
				fwdSig := computeExpectedSig(fwdHost)
				if subtle.ConstantTimeCompare([]byte(fwdSig), []byte(providedSig)) == 1 {
					expectedSig = fwdSig
					matched = true
				}
			}
		}
		if !matched {
			return nil, ErrSignatureDoesNotMatch
		}
	}

	res := &SigV4Result{
		Credential:    cred,
		Region:        params.region,
		Service:       params.service,
		AmzDate:       params.amzDateRaw,
		Scope:         params.scope,
		SeedSignature: expectedSig,
		SigningKey:    signingKey,
		ContentSHA256: payloadHash,
		IsPresigned:   params.isPresigned,
	}

	upperPayload := strings.ToUpper(payloadHash)
	if upperPayload == protocol.ContentSHA256StreamingHMAC || upperPayload == protocol.ContentSHA256StreamingHMACTrailer {
		var declaredTrailers []string
		for _, raw := range r.Header.Values("x-amz-trailer") {
			for _, tok := range strings.Split(raw, ",") {
				if t := strings.ToLower(strings.TrimSpace(tok)); t != "" {
					declaredTrailers = append(declaredTrailers, t)
				}
			}
		}
		res.Streaming = NewStreamingSigV4Verifier(
			signingKey,
			params.amzDateRaw,
			params.scope,
			expectedSig,
			upperPayload == protocol.ContentSHA256StreamingHMACTrailer,
			declaredTrailers,
		)
	}

	return res, nil
}

func (v *SigV4Verifier) parseHeaderParams(r *http.Request, authHdr string) (*parsedSigV4Params, error) {
	rest := strings.TrimSpace(authHdr[len(sigV4Algorithm):])
	var credRaw, signedRaw, sigRaw string
	for _, field := range strings.Split(rest, ",") {
		field = strings.TrimSpace(field)
		k, val, ok := strings.Cut(field, "=")
		if !ok {
			return nil, ErrIncompleteSignature
		}
		switch strings.TrimSpace(k) {
		case "Credential":
			credRaw = strings.TrimSpace(val)
		case "SignedHeaders":
			signedRaw = strings.TrimSpace(val)
		case "Signature":
			sigRaw = strings.TrimSpace(val)
		}
	}
	if credRaw == "" || signedRaw == "" || len(sigRaw) != 64 {
		return nil, ErrIncompleteSignature
	}

	akid, dateStamp, region, service, scope, err := parseCredentialScope(credRaw)
	if err != nil {
		return nil, err
	}
	signedHeaders, err := parseSignedHeaders(signedRaw, false)
	if err != nil {
		return nil, err
	}

	amzDateRaw, amzTime, err := parseRequestTimestamp(r)
	if err != nil {
		return nil, err
	}

	return &parsedSigV4Params{
		accessKeyID:   akid,
		dateStamp:     dateStamp,
		region:        region,
		service:       service,
		scope:         scope,
		signedHeaders: signedHeaders,
		signature:     sigRaw,
		sessionToken:  strings.TrimSpace(r.Header.Get("X-Amz-Security-Token")),
		amzDateRaw:    amzDateRaw,
		amzDate:       amzTime,
		isPresigned:   false,
	}, nil
}

func (v *SigV4Verifier) parsePresignedParams(r *http.Request) (*parsedSigV4Params, error) {
	q := r.URL.Query()
	if q.Get("X-Amz-Algorithm") != sigV4Algorithm {
		return nil, ErrIncompleteSignature
	}
	credRaw := q.Get("X-Amz-Credential")
	amzDateRaw := q.Get("X-Amz-Date")
	expiresRaw := q.Get("X-Amz-Expires")
	signedRaw := q.Get("X-Amz-SignedHeaders")
	sigRaw := q.Get("X-Amz-Signature")

	if credRaw == "" || amzDateRaw == "" || expiresRaw == "" || signedRaw == "" || len(sigRaw) != 64 {
		return nil, ErrIncompleteSignature
	}
	expSec, err := strconv.ParseInt(expiresRaw, 10, 64)
	if err != nil || expSec < 1 || expSec > maxPresignedSeconds {
		return nil, ErrIncompleteSignature
	}
	amzTime, err := time.Parse("20060102T150405Z", amzDateRaw)
	if err != nil {
		return nil, ErrIncompleteSignature
	}
	akid, dateStamp, region, service, scope, err := parseCredentialScope(credRaw)
	if err != nil {
		return nil, err
	}
	signedHeaders, err := parseSignedHeaders(signedRaw, true)
	if err != nil {
		return nil, err
	}

	return &parsedSigV4Params{
		accessKeyID:   akid,
		dateStamp:     dateStamp,
		region:        region,
		service:       service,
		scope:         scope,
		signedHeaders: signedHeaders,
		signature:     sigRaw,
		sessionToken:  strings.TrimSpace(q.Get("X-Amz-Security-Token")),
		amzDateRaw:    amzDateRaw,
		amzDate:       amzTime.UTC(),
		isPresigned:   true,
		presignExpSec: expSec,
	}, nil
}

func parseCredentialScope(raw string) (akid, dateStamp, region, service, scope string, err error) {
	parts := strings.Split(raw, "/")
	if len(parts) != 5 || parts[0] == "" || len(parts[1]) != 8 || parts[2] == "" || parts[3] == "" || parts[4] != sigV4Terminator {
		return "", "", "", "", "", ErrIncompleteSignature
	}
	return parts[0], parts[1], parts[2], parts[3], strings.Join(parts[1:], "/"), nil
}

func parseSignedHeaders(raw string, isPresigned bool) ([]string, error) {
	parts := strings.Split(raw, ";")
	if len(parts) == 0 {
		return nil, ErrIncompleteSignature
	}
	seen := make(map[string]struct{}, len(parts))
	hasHost := false
	hasDate := false
	for i, h := range parts {
		if h == "" || h != strings.ToLower(h) {
			return nil, ErrIncompleteSignature
		}
		if i > 0 && parts[i-1] >= h {
			// Must be strictly sorted with no duplicates.
			return nil, ErrIncompleteSignature
		}
		if _, dup := seen[h]; dup {
			return nil, ErrIncompleteSignature
		}
		seen[h] = struct{}{}
		if h == "host" {
			hasHost = true
		}
		if h == "x-amz-date" || h == "date" {
			hasDate = true
		}
	}
	if !hasHost || (!isPresigned && !hasDate) {
		return nil, ErrIncompleteSignature
	}
	return parts, nil
}

func parseRequestTimestamp(r *http.Request) (string, time.Time, error) {
	if raw := strings.TrimSpace(r.Header.Get("X-Amz-Date")); raw != "" {
		t, err := time.Parse("20060102T150405Z", raw)
		if err != nil {
			return "", time.Time{}, ErrIncompleteSignature
		}
		return raw, t.UTC(), nil
	}
	if raw := strings.TrimSpace(r.Header.Get("Date")); raw != "" {
		t, err := http.ParseTime(raw)
		if err != nil {
			return "", time.Time{}, ErrIncompleteSignature
		}
		t = t.UTC()
		return t.Format("20060102T150405Z"), t, nil
	}
	return "", time.Time{}, ErrIncompleteSignature
}

func (v *SigV4Verifier) resolvePayloadHash(r *http.Request, isPresigned, isS3 bool) (string, error) {
	if isPresigned && isS3 {
		return protocol.ContentSHA256UnsignedPayload, nil
	}
	hdr := strings.TrimSpace(r.Header.Get("X-Amz-Content-Sha256"))
	if hdr != "" {
		upper := strings.ToUpper(hdr)
		if upper == protocol.ContentSHA256UnsignedPayload || protocol.IsStreamingContentSHA256(upper) {
			return hdr, nil
		}
		lower := strings.ToLower(hdr)
		if isHex64(lower) {
			// Wrap r.Body in O(1)-memory verifying reader instead of buffering multi-GB uploads!
			if r.Body != nil {
				r.Body = newSHA256VerifyingReadCloser(r.Body, lower)
			} else if lower != emptySHA256Hex {
				return "", ErrContentSHA256Mismatch
			}
			return lower, nil
		}
		return "", ErrIncompleteSignature
	}

	// No x-amz-content-sha256 header (e.g. DynamoDB, SQS, STS, KMS): read bounded body and restore.
	if r.Body == nil {
		return emptySHA256Hex, nil
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, v.maxBodyBytes+1))
	if err != nil {
		return "", fmt.Errorf("auth: reading request body for SigV4: %w", err)
	}
	if int64(len(raw)) > v.maxBodyBytes {
		return "", fmt.Errorf("%w: body exceeds %d byte SigV4 limit", ErrIncompleteSignature, v.maxBodyBytes)
	}
	_ = r.Body.Close()
	r.Body = io.NopCloser(bytes.NewReader(raw))
	r.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(raw)), nil
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

type sha256VerifyingReadCloser struct {
	rc       io.ReadCloser
	hasher   hash.Hash
	expected string
	verified bool
}

func newSHA256VerifyingReadCloser(rc io.ReadCloser, expectedHex string) *sha256VerifyingReadCloser {
	return &sha256VerifyingReadCloser{
		rc:       rc,
		hasher:   sha256.New(),
		expected: strings.ToLower(expectedHex),
	}
}

func (v *sha256VerifyingReadCloser) Read(p []byte) (int, error) {
	n, err := v.rc.Read(p)
	if n > 0 {
		_, _ = v.hasher.Write(p[:n])
	}
	if err == io.EOF && !v.verified {
		v.verified = true
		got := hex.EncodeToString(v.hasher.Sum(nil))
		if subtle.ConstantTimeCompare([]byte(got), []byte(v.expected)) != 1 {
			return n, ErrContentSHA256Mismatch
		}
	}
	return n, err
}

func (v *sha256VerifyingReadCloser) Close() error {
	return v.rc.Close()
}

// DeriveSigV4SigningKey computes the AWS SigV4 kSigning 32-byte derived key.
func DeriveSigV4SigningKey(secretAccessKey, dateStamp, region, service string) []byte {
	kDate := hmacSHA256([]byte("AWS4"+secretAccessKey), []byte(dateStamp))
	kRegion := hmacSHA256(kDate, []byte(region))
	kService := hmacSHA256(kRegion, []byte(service))
	return hmacSHA256(kService, []byte(sigV4Terminator))
}

func canonicalizeURI(u *url.URL, isS3 bool) string {
	raw := u.RawPath
	fromRaw := raw != ""
	if !fromRaw {
		raw = u.Path
	}
	if raw == "" {
		return "/"
	}
	if !strings.HasPrefix(raw, "/") {
		raw = "/" + raw
	}

	if isS3 {
		// S3: do NOT normalize "." / ".." or collapse "//"; preserve exact wire-escaped path
		// (matching aws-sdk-go-v2 DisableURIPathEscaping=true and aws-c-auth unnormalized fixtures).
		escaped := u.EscapedPath()
		if escaped == "" {
			return "/"
		}
		if !strings.HasPrefix(escaped, "/") {
			escaped = "/" + escaped
		}
		return escaped
	}

	// Non-S3: clean escaped path segments without decoding %2F into / before normalization,
	// preserving trailing /, then apply the second SigV4 URI-encoding pass over each segment.
	escaped := u.RawPath
	if escaped == "" {
		escaped = u.EscapedPath()
	}
	if escaped == "" {
		return "/"
	}
	if !strings.HasPrefix(escaped, "/") {
		escaped = "/" + escaped
	}
	hasTrailingSlash := len(escaped) > 1 && strings.HasSuffix(escaped, "/")
	rawSegs := strings.Split(escaped, "/")
	cleanSegs := make([]string, 0, len(rawSegs))
	for _, seg := range rawSegs {
		if seg == "" || seg == "." {
			continue
		}
		if seg == ".." {
			if len(cleanSegs) > 0 {
				cleanSegs = cleanSegs[:len(cleanSegs)-1]
			}
			continue
		}
		cleanSegs = append(cleanSegs, seg)
	}
	if len(cleanSegs) == 0 {
		return "/"
	}
	for i, seg := range cleanSegs {
		cleanSegs[i] = awsURIEncode(seg, false)
	}
	res := "/" + strings.Join(cleanSegs, "/")
	if hasTrailingSlash {
		res += "/"
	}
	return res
}

func canonicalizeQuery(rawQuery string, omitSignature bool) string {
	if rawQuery == "" {
		return ""
	}
	type kv struct{ k, v string }
	parts := strings.Split(rawQuery, "&")
	pairs := make([]kv, 0, len(parts))
	for _, part := range parts {
		if part == "" {
			continue
		}
		rk, rv, _ := strings.Cut(part, "=")
		dk, err := url.QueryUnescape(rk)
		if err != nil {
			dk = rk
		}
		if omitSignature && dk == "X-Amz-Signature" {
			continue
		}
		dv, err := url.QueryUnescape(rv)
		if err != nil {
			dv = rv
		}
		pairs = append(pairs, kv{
			k: awsURIEncode(dk, false),
			v: awsURIEncode(dv, false),
		})
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].k != pairs[j].k {
			return pairs[i].k < pairs[j].k
		}
		return pairs[i].v < pairs[j].v
	})
	var b strings.Builder
	for i, p := range pairs {
		if i > 0 {
			b.WriteByte('&')
		}
		b.WriteString(p.k)
		b.WriteByte('=')
		b.WriteString(p.v)
	}
	return b.String()
}

func canonicalizeHeaders(r *http.Request, signedHeaders []string) (string, string) {
	return canonicalizeHeadersWithHost(r, signedHeaders, "")
}

func canonicalizeHeadersWithHost(r *http.Request, signedHeaders []string, hostOverride string) (string, string) {
	var b strings.Builder
	for _, h := range signedHeaders {
		b.WriteString(h)
		b.WriteByte(':')
		if h == "host" {
			host := hostOverride
			if host == "" {
				host = r.Host
				if host == "" && r.URL != nil {
					host = r.URL.Host
				}
			}
			b.WriteString(collapseHeaderWhitespace(host))
		} else {
			vals := r.Header.Values(h)
			if h == "content-length" && len(vals) == 0 && r.ContentLength >= 0 {
				vals = []string{strconv.FormatInt(r.ContentLength, 10)}
			}
			cleaned := make([]string, len(vals))
			for i, v := range vals {
				cleaned[i] = collapseHeaderWhitespace(v)
			}
			b.WriteString(strings.Join(cleaned, ","))
		}
		b.WriteByte('\n')
	}
	return b.String(), strings.Join(signedHeaders, ";")
}

// SanitizeForwardedHost extracts a single sanitized host[:port] value from
// X-Bridge-Forwarded-Host, failing closed on empty, multi-valued, comma-list,
// control-character, path/userinfo, or invalid host/port inputs.
func SanitizeForwardedHost(r *http.Request) (string, bool) {
	return sanitizeForwardedHost(r)
}

// sanitizeForwardedHost extracts a single sanitized host[:port] value from
// X-Bridge-Forwarded-Host, failing closed on empty, multi-valued, comma-list,
// control-character, path/userinfo, or invalid host/port inputs.
func sanitizeForwardedHost(r *http.Request) (string, bool) {
	if r == nil || r.Header == nil {
		return "", false
	}
	vals := r.Header.Values(HeaderBridgeForwardedHost)
	var found string
	for _, v := range vals {
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			continue
		}
		if found != "" {
			return "", false
		}
		found = trimmed
	}
	return SanitizeHost(found)
}

// SanitizeHost validates a single host[:port] value, failing closed on empty,
// comma-list, control-character, path/userinfo, or invalid host/port inputs.
func SanitizeHost(raw string) (string, bool) {
	found := strings.TrimSpace(raw)
	if found == "" {
		return "", false
	}
	for i := 0; i < len(found); i++ {
		c := found[i]
		if c <= 0x20 || c >= 0x7f {
			return "", false
		}
		switch c {
		case ',', ';', '/', '\\', '@', '?', '#':
			return "", false
		}
	}
	if host, port, err := net.SplitHostPort(found); err == nil {
		if host == "" || port == "" {
			return "", false
		}
		for i := 0; i < len(port); i++ {
			if port[i] < '0' || port[i] > '9' {
				return "", false
			}
		}
		p, err := strconv.Atoi(port)
		if err != nil || p < 1 || p > 65535 {
			return "", false
		}
		if !isValidHostPart(host) {
			return "", false
		}
		return found, true
	}
	host := found
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		ip, err := netip.ParseAddr(host[1 : len(host)-1])
		if err != nil || ip.Zone() != "" {
			return "", false
		}
		return found, true
	}
	if strings.ContainsAny(host, ":[]") {
		return "", false
	}
	if !isValidHostPart(host) {
		return "", false
	}
	return found, true
}

func isValidHostPart(host string) bool {
	if host == "" || len(host) > 253 {
		return false
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.Zone() == ""
	}
	if strings.ContainsAny(host, ":[]") {
		return false
	}
	if strings.HasPrefix(host, ".") || strings.HasSuffix(host, ".") {
		return false
	}
	for _, label := range strings.Split(host, ".") {
		if label == "" || len(label) > 63 {
			return false
		}
		if label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for i := 0; i < len(label); i++ {
			c := label[i]
			isOK := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_'
			if !isOK {
				return false
			}
		}
	}
	return true
}

func collapseHeaderWhitespace(s string) string {
	s = strings.TrimSpace(s)
	var b strings.Builder
	b.Grow(len(s))
	inSpace := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == ' ' || c == '\t' || c == '\r' || c == '\n' {
			if !inSpace {
				b.WriteByte(' ')
				inSpace = true
			}
		} else {
			b.WriteByte(c)
			inSpace = false
		}
	}
	return b.String()
}

// awsURIEncode encodes s per AWS SigV4 rules (unreserved: A-Z a-z 0-9 - _ . ~).
func awsURIEncode(s string, keepSlash bool) string {
	const hexChars = "0123456789ABCDEF"
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.' || c == '~' || (keepSlash && c == '/') {
			b.WriteByte(c)
		} else {
			b.WriteByte('%')
			b.WriteByte(hexChars[c>>4])
			b.WriteByte(hexChars[c&0x0F])
		}
	}
	return b.String()
}

func percentDecode(s string) (string, error) {
	return url.PathUnescape(s)
}

func isHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// SignAWSV4Request signs an outbound *http.Request using AWS SigV4 headers,
// returning the seed signature and derived signing key (useful for streaming
// aws-chunked uploads and conformance tests).
func SignAWSV4Request(
	r *http.Request,
	body []byte,
	accessKeyID, secretAccessKey, sessionToken, region, service string,
	now time.Time,
) (seedSig string, signingKey []byte) {
	amzDate := now.UTC().Format("20060102T150405Z")
	dateStamp := now.UTC().Format("20060102")
	scope := dateStamp + "/" + region + "/" + service + "/" + sigV4Terminator

	if r.Host == "" && r.URL != nil {
		r.Host = r.URL.Host
	}
	r.Header.Set("X-Amz-Date", amzDate)
	if sessionToken != "" {
		r.Header.Set("X-Amz-Security-Token", sessionToken)
	}

	payloadHash := strings.TrimSpace(r.Header.Get("X-Amz-Content-Sha256"))
	if payloadHash == "" {
		sum := sha256.Sum256(body)
		payloadHash = hex.EncodeToString(sum[:])
		if service == "s3" {
			r.Header.Set("X-Amz-Content-Sha256", payloadHash)
		}
	}

	hdrSet := map[string]struct{}{
		"host":       {},
		"x-amz-date": {},
	}
	for k := range r.Header {
		lk := strings.ToLower(k)
		if lk == "authorization" || lk == "user-agent" || lk == "accept-encoding" {
			continue
		}
		if strings.HasPrefix(lk, "x-amz-") || lk == "content-type" || lk == "content-encoding" {
			hdrSet[lk] = struct{}{}
		}
	}
	signedHeaders := make([]string, 0, len(hdrSet))
	for k := range hdrSet {
		signedHeaders = append(signedHeaders, k)
	}
	sort.Strings(signedHeaders)

	canonURI := canonicalizeURI(r.URL, service == "s3")
	canonQuery := canonicalizeQuery(r.URL.RawQuery, false)
	canonHeaders, signedHdrsStr := canonicalizeHeaders(r, signedHeaders)

	canonReq := r.Method + "\n" +
		canonURI + "\n" +
		canonQuery + "\n" +
		canonHeaders + "\n" +
		signedHdrsStr + "\n" +
		payloadHash

	canonReqHash := sha256.Sum256([]byte(canonReq))
	sts := sigV4Algorithm + "\n" +
		amzDate + "\n" +
		scope + "\n" +
		hex.EncodeToString(canonReqHash[:])

	signingKey = DeriveSigV4SigningKey(secretAccessKey, dateStamp, region, service)
	seedSig = hex.EncodeToString(hmacSHA256(signingKey, []byte(sts)))

	r.Header.Set("Authorization", fmt.Sprintf(
		"%s Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		sigV4Algorithm, accessKeyID, scope, signedHdrsStr, seedSig,
	))
	return seedSig, signingKey
}

// PresignAWSV4Request adds AWS SigV4 presigned query parameters to r.URL.
func PresignAWSV4Request(
	r *http.Request,
	accessKeyID, secretAccessKey, sessionToken, region, service string,
	expiresSeconds int64,
	now time.Time,
) {
	amzDate := now.UTC().Format("20060102T150405Z")
	dateStamp := now.UTC().Format("20060102")
	scope := dateStamp + "/" + region + "/" + service + "/" + sigV4Terminator

	if r.Host == "" && r.URL != nil {
		r.Host = r.URL.Host
	}

	q := r.URL.Query()
	q.Set("X-Amz-Algorithm", sigV4Algorithm)
	q.Set("X-Amz-Credential", accessKeyID+"/"+scope)
	q.Set("X-Amz-Date", amzDate)
	q.Set("X-Amz-Expires", strconv.FormatInt(expiresSeconds, 10))
	q.Set("X-Amz-SignedHeaders", "host")
	if sessionToken != "" {
		q.Set("X-Amz-Security-Token", sessionToken)
	}
	r.URL.RawQuery = q.Encode()

	canonURI := canonicalizeURI(r.URL, service == "s3")
	canonQuery := canonicalizeQuery(r.URL.RawQuery, true)
	canonHeaders, signedHdrsStr := canonicalizeHeaders(r, []string{"host"})

	payloadHash := emptySHA256Hex
	if service == "s3" {
		payloadHash = protocol.ContentSHA256UnsignedPayload
	} else if hdr := strings.TrimSpace(r.Header.Get("X-Amz-Content-Sha256")); hdr != "" {
		payloadHash = hdr
	} else if r.Body != nil {
		if raw, err := io.ReadAll(r.Body); err == nil {
			_ = r.Body.Close()
			r.Body = io.NopCloser(bytes.NewReader(raw))
			sum := sha256.Sum256(raw)
			payloadHash = hex.EncodeToString(sum[:])
		}
	}

	canonReq := r.Method + "\n" +
		canonURI + "\n" +
		canonQuery + "\n" +
		canonHeaders + "\n" +
		signedHdrsStr + "\n" +
		payloadHash

	canonReqHash := sha256.Sum256([]byte(canonReq))
	sts := sigV4Algorithm + "\n" +
		amzDate + "\n" +
		scope + "\n" +
		hex.EncodeToString(canonReqHash[:])

	signingKey := DeriveSigV4SigningKey(secretAccessKey, dateStamp, region, service)
	sig := hex.EncodeToString(hmacSHA256(signingKey, []byte(sts)))

	q.Set("X-Amz-Signature", sig)
	r.URL.RawQuery = q.Encode()
}
