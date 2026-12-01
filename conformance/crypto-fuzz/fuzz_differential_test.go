package cryptofuzz

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/sas"
	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

const emptySHA256Hex = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

// --- Byte-cursor helper for deterministic fuzz generation ---

type byteCursor struct {
	b []byte
	i int
}

func (c *byteCursor) u8() byte {
	if len(c.b) == 0 {
		return 0
	}
	v := c.b[c.i%len(c.b)]
	c.i++
	return v
}

func (c *byteCursor) pick(n int) int {
	if n <= 0 {
		return 0
	}
	return int(c.u8()) % n
}

func (c *byteCursor) bool() bool {
	return c.u8()&1 == 1
}

func (c *byteCursor) bytesN(n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = c.u8()
	}
	return out
}

func (c *byteCursor) ident(maxLen int) string {
	const alpha = "abcdefghijklmnopqrstuvwxyz0123456789-_.~"
	n := 1 + c.pick(maxLen)
	var b strings.Builder
	b.Grow(n)
	for i := 0; i < n; i++ {
		b.WriteByte(alpha[c.pick(len(alpha))])
	}
	return b.String()
}

func safeSegment(c *byteCursor) string {
	templates := []string{
		"alpha",
		"hello world",
		"résumé",
		"data+2026",
		"user~profile_1.json",
		"part%2Fsub",
		"utf8-ሴ-item",
		"items_09-AZ",
	}
	base := templates[c.pick(len(templates))]
	if c.bool() {
		return base + "-" + c.ident(5)
	}
	return base
}

func buildTestAuthStack(t testing.TB, clock func() time.Time) (*auth.Authenticator, *auth.SigV4Verifier, *auth.SoftwareAEADSealer, *auth.StaticSecretProvider, string, string) {
	t.Helper()
	sealerKey := bytes.Repeat([]byte{0x21}, 32)
	sealer, err := auth.NewSoftwareAEADSealer("v1-fuzz", map[string][]byte{"v1-fuzz": sealerKey})
	if err != nil {
		t.Fatalf("NewSoftwareAEADSealer: %v", err)
	}

	secrets := auth.NewStaticSecretProvider(
		&auth.HMACKeyRecord{
			KeyID:                "AKIAFUZZSTATIC000001",
			Secret:               []byte("wJalrXUtnFEMI/K7MDENG/bPxRfiCYFUZZSTATIC"),
			TargetServiceAccount: "fuzz-aws@test.iam.gserviceaccount.com",
			Cloud:                auth.CloudAWS,
			PrincipalLabel:       "fuzz-akia",
		},
		&auth.HMACKeyRecord{
			KeyID:                "fuzzacct",
			Secret:               bytes.Repeat([]byte{0x42}, 32),
			TargetServiceAccount: "fuzz-azure@test.iam.gserviceaccount.com",
			Cloud:                auth.CloudAzure,
			PrincipalLabel:       "fuzz-az",
		},
	)

	sessPayload, err := json.Marshal(auth.STSSession{
		AccessKeyID:      "ASIAFUZZSESSION00001",
		SecretAccessKey:  "session-secret-key-fuzz-0123456789abcdef",
		FederatedSubject: "fuzz-user@corp.example",
		ExpiresAt:        clock().Add(2 * time.Hour).Unix(),
	})
	if err != nil {
		t.Fatalf("marshal STSSession: %v", err)
	}
	stsToken, err := sealer.Seal(context.Background(), sessPayload, []byte("bridgecore:aws-sts-session:v1"))
	if err != nil {
		t.Fatalf("Seal STSSession: %v", err)
	}

	altPayload, _ := json.Marshal(auth.STSSession{
		AccessKeyID:      "ASIAFUZZALT000000002",
		SecretAccessKey:  "other-secret-key-fuzz-0123456789abcdef",
		FederatedSubject: "alt-user@corp.example",
		ExpiresAt:        clock().Add(2 * time.Hour).Unix(),
	})
	altToken, err := sealer.Seal(context.Background(), altPayload, []byte("bridgecore:aws-sts-session:v1"))
	if err != nil {
		t.Fatalf("Seal alt STSSession: %v", err)
	}

	resolver := &auth.CompositeSigV4Resolver{
		Sealer:  sealer,
		Secrets: secrets,
		Clock:   clock,
	}
	verifier, err := auth.NewSigV4Verifier(auth.SigV4Config{
		Resolver: resolver,
		Clock:    clock,
	})
	if err != nil {
		t.Fatalf("NewSigV4Verifier: %v", err)
	}
	authenticator, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
		Mode:             auth.AuthModeVerifiedHMACMapping,
		AzureAccountName: "fuzzacct",
		Sealer:           sealer,
		SecretProvider:   secrets,
		SigV4Verifier:    verifier,
		Clock:            clock,
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}
	return authenticator, verifier, sealer, secrets, stsToken, altToken
}

func assertAuthRejectionOrigin(t testing.TB, authN *auth.Authenticator, req *http.Request, service, label string) {
	t.Helper()
	// Run both direct Authenticate and Middleware to verify error + X-Bridge-Error-Origin: bridge-auth.
	rCheck := req.Clone(context.Background())
	var bodyCopy []byte
	if req.Body != nil {
		var rerr error
		bodyCopy, rerr = io.ReadAll(req.Body)
		if rerr != nil {
			t.Fatalf("[%s] read body: %v", label, rerr)
		}
		rCheck.Body = io.NopCloser(bytes.NewReader(bodyCopy))
	}
	_, _, err := authN.Authenticate(context.Background(), rCheck)
	if err == nil {
		if rCheck.Body != nil {
			// Streaming body SHA-256 verification may be deferred until io.ReadAll on rCheck.Body.
			_, rerr := io.ReadAll(rCheck.Body)
			if rerr == nil {
				t.Fatalf("[%s] expected auth rejection, but Authenticate and body read both succeeded", label)
			}
			ae := auth.AsAuthError(rerr)
			if de := ae.ToDomainError(auth.CloudAWS); de.Origin != errmap.OriginBridgeAuth {
				t.Fatalf("[%s] error origin = %q, want %q", label, de.Origin, errmap.OriginBridgeAuth)
			}
			return
		}
		t.Fatalf("[%s] expected auth rejection, got nil error", label)
	}
	if !errors.Is(err, auth.ErrSignatureDoesNotMatch) &&
		!errors.Is(err, auth.ErrInvalidClientTokenId) &&
		!errors.Is(err, auth.ErrExpiredToken) &&
		!errors.Is(err, auth.ErrRequestTimeTooSkewed) &&
		!errors.Is(err, auth.ErrIncompleteSignature) &&
		!errors.Is(err, auth.ErrContentSHA256Mismatch) {
		t.Fatalf("[%s] unexpected SigV4 rejection error type: %v", label, err)
	}

	cls := protocol.Classification{Service: service, Protocol: protocol.ProtocolAWSJSON10}
	if service == "s3" {
		cls.Protocol = protocol.ProtocolAWSS3RESTXML
	} else if service == "sqs" {
		cls.Protocol = protocol.ProtocolAWSQuery
	}
	wrapped := authN.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body != nil {
			if _, rerr := io.ReadAll(r.Body); rerr != nil {
				_ = auth.WriteAuthError(w, r, cls, rerr)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
	}))
	rr := httptest.NewRecorder()
	ctx := protocol.WithClassification(context.Background(), cls)
	rMid := req.Clone(ctx)
	if bodyCopy != nil {
		rMid.Body = io.NopCloser(bytes.NewReader(bodyCopy))
	}
	wrapped.ServeHTTP(rr, rMid)
	if rr.Code < 400 {
		t.Fatalf("[%s] middleware status = %d, want >= 400", label, rr.Code)
	}
	if got := rr.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeAuth) {
		t.Fatalf("[%s] middleware %s = %q, want %q (status=%d body=%s)", label, errmap.HeaderBridgeErrorOrigin, got, errmap.OriginBridgeAuth, rr.Code, rr.Body.String())
	}
}

// --- 1. FuzzSigV4Differential ---

func runSigV4DifferentialCase(t testing.TB, raw []byte) {
	t.Helper()
	c := &byteCursor{b: raw}
	baseNow := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	var currentClock time.Time
	clock := func() time.Time { return currentClock }

	services := []string{"s3", "dynamodb", "sqs"}
	service := services[c.pick(len(services))]
	methods := []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodHead}
	method := methods[c.pick(len(methods))]
	presigned := c.bool()
	useSTS := c.bool()
	skewMinutes := []int{-4, 0, 4}[c.pick(3)]
	signingTime := baseNow.Add(time.Duration(skewMinutes) * time.Minute)
	currentClock = baseNow

	authN, _, sealer, secrets, stsToken, altToken := buildTestAuthStack(t, clock)
	defer sealer.Close()
	defer secrets.Close()

	// Build multi-segment path (including %2F, spaces, UTF-8, +, ~).
	segCount := c.pick(5)
	var rawSegs []string
	var decSegs []string
	for i := 0; i < segCount; i++ {
		s := safeSegment(c)
		rawSegs = append(rawSegs, s)
		if d, err := url.PathUnescape(s); err == nil {
			decSegs = append(decSegs, d)
		} else {
			decSegs = append(decSegs, s)
		}
	}
	rawPath := "/"
	decPath := "/"
	if len(rawSegs) > 0 {
		// Encode spaces/UTF-8 per wire escaping while preserving %2F inside rawSegs.
		escSegs := make([]string, len(rawSegs))
		for i, s := range rawSegs {
			if strings.Contains(s, "%2F") {
				escSegs[i] = s
			} else {
				escSegs[i] = url.PathEscape(s)
			}
		}
		rawPath = "/" + strings.Join(escSegs, "/")
		decPath = "/" + strings.Join(decSegs, "/")
		if c.bool() {
			rawPath += "/"
			decPath += "/"
		}
	}

	// Build 0..10 query params (including duplicates).
	qVals := url.Values{}
	qCount := c.pick(11)
	var customQKeys []string
	for i := 0; i < qCount; i++ {
		k := "qp" + fmt.Sprintf("%d", c.pick(4))
		v := ""
		if c.bool() {
			v = safeSegment(c)
		}
		qVals.Add(k, v)
		customQKeys = append(customQKeys, k)
	}
	if presigned {
		qVals.Set("X-Amz-Expires", "300")
	}

	host := service + ".us-east-1.amazonaws.com"
	if c.bool() {
		host += ":8443"
	}
	u := &url.URL{
		Scheme:   "https",
		Host:     host,
		Path:     decPath,
		RawPath:  rawPath,
		RawQuery: strings.ReplaceAll(qVals.Encode(), "+", "%20"),
	}

	var body []byte
	if method == http.MethodPost || method == http.MethodPut {
		if c.bool() {
			body = c.bytesN(1 + c.pick(64))
		}
	}
	var bodyReader io.Reader
	if len(body) > 0 {
		bodyReader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, "https://"+host+"/", bodyReader)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.URL = u
	req.Host = host
	if len(body) > 0 {
		req.ContentLength = int64(len(body))
	}

	// Add 0..8 X-Amz-Meta-* headers with whitespace padding.
	metaCount := c.pick(9)
	var metaKeys []string
	for i := 0; i < metaCount; i++ {
		mk := fmt.Sprintf("X-Amz-Meta-K%d", i)
		mv := "  val-" + c.ident(6) + "   end  "
		req.Header.Add(mk, mv)
		metaKeys = append(metaKeys, mk)
	}
	if len(body) > 0 {
		req.Header.Set("Content-Type", "application/octet-stream")
	}

	creds := aws.Credentials{
		AccessKeyID:     "AKIAFUZZSTATIC000001",
		SecretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYFUZZSTATIC",
	}
	if useSTS {
		creds = aws.Credentials{
			AccessKeyID:     "ASIAFUZZSESSION00001",
			SecretAccessKey: "session-secret-key-fuzz-0123456789abcdef",
			SessionToken:    stsToken,
		}
	}

	bodySum := sha256.Sum256(body)
	bodyHex := hex.EncodeToString(bodySum[:])
	payloadHash := bodyHex
	if service == "s3" {
		if presigned {
			payloadHash = protocol.ContentSHA256UnsignedPayload
		} else {
			req.Header.Set("X-Amz-Content-Sha256", payloadHash)
		}
	}

	signer := v4.NewSigner(func(o *v4.SignerOptions) {
		o.DisableURIPathEscaping = (service == "s3")
	})

	var signedReq *http.Request
	if presigned {
		signedURI, signedHdrs, err := signer.PresignHTTP(context.Background(), creds, req, payloadHash, service, "us-east-1", signingTime)
		if err != nil {
			t.Fatalf("PresignHTTP: %v", err)
		}
		su, err := url.Parse(signedURI)
		if err != nil {
			t.Fatalf("url.Parse(signedURI): %v", err)
		}
		var br io.Reader
		if len(body) > 0 {
			br = bytes.NewReader(body)
		}
		signedReq, err = http.NewRequest(method, "https://"+host+"/", br)
		if err != nil {
			t.Fatalf("NewRequest signed: %v", err)
		}
		signedReq.URL = su
		signedReq.Host = host
		if len(body) > 0 {
			signedReq.ContentLength = int64(len(body))
		}
		for hk, hvs := range signedHdrs {
			for _, hv := range hvs {
				signedReq.Header.Add(hk, hv)
			}
		}
	} else {
		if err := signer.SignHTTP(context.Background(), creds, req, payloadHash, service, "us-east-1", signingTime); err != nil {
			t.Fatalf("SignHTTP: %v", err)
		}
		signedReq = req
	}

	// Invariant 1: 100% Completeness within ±5m clock skew.
	checkReq := signedReq.Clone(context.Background())
	if len(body) > 0 {
		checkReq.Body = io.NopCloser(bytes.NewReader(body))
	}
	p, _, err := authN.Authenticate(context.Background(), checkReq)
	if err != nil {
		t.Fatalf("Completeness violation (svc=%s method=%s presigned=%v sts=%v path=%q rawPath=%q query=%q hdrs=%v): %v",
			service, method, presigned, useSTS, signedReq.URL.Path, signedReq.URL.RawPath, signedReq.URL.RawQuery, signedReq.Header, err)
	}
	if p == nil || !p.ActorVerified {
		t.Fatalf("expected verified principal, got %+v", p)
	}
	if checkReq.Body != nil {
		if _, err := io.ReadAll(checkReq.Body); err != nil {
			t.Fatalf("body SHA-256 verification failed on untampered body: %v", err)
		}
	}

	// Invariant 2: 1-Bit Tamper Soundness (6 deterministic tamper classes).
	cloneWithBody := func() *http.Request {
		r2 := signedReq.Clone(context.Background())
		if len(body) > 0 {
			r2.Body = io.NopCloser(bytes.NewReader(body))
		}
		return r2
	}

	// (a) 1-byte tamper in URL.RawPath / Path
	pathTamper := cloneWithBody()
	if pathTamper.URL.RawPath != "" && len(pathTamper.URL.RawPath) > 1 {
		b := []byte(pathTamper.URL.RawPath)
		b[len(b)-1] ^= 0x01
		if b[len(b)-1] == '/' || b[len(b)-1] == '?' || b[len(b)-1] == '%' {
			b[len(b)-1] = 'Z'
		}
		pathTamper.URL.RawPath = string(b)
		if d, err := url.PathUnescape(pathTamper.URL.RawPath); err == nil {
			pathTamper.URL.Path = d
		} else {
			pathTamper.URL.Path = pathTamper.URL.RawPath
		}
	} else {
		pathTamper.URL.Path += "tamper"
		pathTamper.URL.RawPath = pathTamper.URL.Path
	}
	assertAuthRejectionOrigin(t, authN, pathTamper, service, "path_tamper")

	// (b) 1-byte tamper in query param
	qTamper := cloneWithBody()
	if len(customQKeys) > 0 {
		qv := qTamper.URL.Query()
		k := customQKeys[0]
		qv.Set(k, qv.Get(k)+"X")
		qTamper.URL.RawQuery = strings.ReplaceAll(qv.Encode(), "+", "%20")
	} else {
		if qTamper.URL.RawQuery != "" {
			qTamper.URL.RawQuery += "&tamper=1"
		} else {
			qTamper.URL.RawQuery = "tamper=1"
		}
	}
	assertAuthRejectionOrigin(t, authN, qTamper, service, "query_tamper")

	// (c) 1-byte tamper in signed header
	hdrTamper := cloneWithBody()
	if len(metaKeys) > 0 {
		hdrTamper.Header.Set(metaKeys[0], hdrTamper.Header.Get(metaKeys[0])+"X")
	} else {
		hdrTamper.Host = "evil." + hdrTamper.Host
	}
	assertAuthRejectionOrigin(t, authN, hdrTamper, service, "header_tamper")

	// (d) 1-byte tamper in body (for non-S3 or S3 non-presigned with SHA256 header)
	if !(service == "s3" && presigned) {
		bodyTamper := signedReq.Clone(context.Background())
		tb := append([]byte(nil), body...)
		if len(tb) > 0 {
			tb[0] ^= 0x01
		} else {
			tb = []byte("x")
		}
		bodyTamper.Body = io.NopCloser(bytes.NewReader(tb))
		bodyTamper.ContentLength = int64(len(tb))
		if bodyTamper.Header.Get("Content-Length") != "" {
			bodyTamper.Header.Set("Content-Length", fmt.Sprintf("%d", len(tb)))
		}
		assertAuthRejectionOrigin(t, authN, bodyTamper, service, "body_tamper")
	}

	// (e) AKID / X-Amz-Security-Token swap
	if useSTS {
		swapReq := cloneWithBody()
		if presigned {
			qv := swapReq.URL.Query()
			qv.Set("X-Amz-Security-Token", altToken)
			swapReq.URL.RawQuery = strings.ReplaceAll(qv.Encode(), "+", "%20")
		} else {
			swapReq.Header.Set("X-Amz-Security-Token", altToken)
		}
		assertAuthRejectionOrigin(t, authN, swapReq, service, "sts_token_swap")
	} else {
		akidSwap := cloneWithBody()
		if presigned {
			qv := akidSwap.URL.Query()
			qv.Set("X-Amz-Credential", strings.Replace(qv.Get("X-Amz-Credential"), "AKIAFUZZSTATIC000001", "AKIAOTHERKEY00000002", 1))
			akidSwap.URL.RawQuery = strings.ReplaceAll(qv.Encode(), "+", "%20")
		} else {
			akidSwap.Header.Set("Authorization", strings.Replace(akidSwap.Header.Get("Authorization"), "AKIAFUZZSTATIC000001", "AKIAOTHERKEY00000002", 1))
		}
		assertAuthRejectionOrigin(t, authN, akidSwap, service, "akid_swap")
	}

	// (f) +6m clock skew (> defaultSigV4ClockSkew 5m / past Expires=300)
	currentClock = signingTime.Add(6 * time.Minute)
	assertAuthRejectionOrigin(t, authN, cloneWithBody(), service, "clock_skew_6m")
	currentClock = baseNow
}

func FuzzSigV4Differential(f *testing.F) {
	seeds := [][]byte{
		{0, 0, 0, 1, 2, 3, 4, 5},
		{1, 1, 1, 7, 2, 1, 3, 9, 10},
		{2, 2, 0, 3, 5, 4, 2, 11, 12},
		{0, 3, 1, 0, 1, 0, 8, 99},
		{1, 4, 1, 2, 6, 3, 4, 55, 66},
	}
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) == 0 {
			return
		}
		runSigV4DifferentialCase(t, data)
	})
}

func TestSigV4DifferentialSeedSuite(t *testing.T) {
	for i := byte(0); i < 24; i++ {
		runSigV4DifferentialCase(t, []byte{i % 3, i % 5, i, i + 1, i + 2, i + 3, i + 4, i + 5})
	}
}

// --- 2. FuzzAWSChunkedSigV4Differential ---

func runAWSChunkedDifferentialCase(t testing.TB, raw []byte) {
	t.Helper()
	c := &byteCursor{b: raw}
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	authN, _, sealer, secrets, _, _ := buildTestAuthStack(t, clock)
	defer sealer.Close()
	defer secrets.Close()

	checksumKinds := []struct {
		header string
		fn     func([]byte) string
	}{
		{"x-amz-checksum-crc32", protocol.ChecksumCRC32Base64},
		{"x-amz-checksum-crc32c", protocol.ChecksumCRC32CBase64},
		{"x-amz-checksum-sha256", protocol.ChecksumSHA256Base64},
	}
	ck := checksumKinds[c.pick(len(checksumKinds))]

	chunkCount := 1 + c.pick(6)
	chunks := make([][]byte, chunkCount)
	var decodedAll bytes.Buffer
	for i := 0; i < chunkCount; i++ {
		sz := 1 + c.pick(128)
		chunks[i] = c.bytesN(sz)
		decodedAll.Write(chunks[i])
	}

	req := httptest.NewRequest(http.MethodPut, "https://s3.us-east-1.amazonaws.com/fuzz-bucket/stream.bin", nil)
	req.Header.Set("Content-Encoding", "aws-chunked")
	req.Header.Set("X-Amz-Content-Sha256", protocol.ContentSHA256StreamingHMACTrailer)
	req.Header.Set("X-Amz-Decoded-Content-Length", fmt.Sprintf("%d", decodedAll.Len()))
	req.Header.Set("X-Amz-Trailer", ck.header)

	signer := v4.NewSigner(func(o *v4.SignerOptions) {
		o.DisableURIPathEscaping = true
	})
	creds := aws.Credentials{
		AccessKeyID:     "AKIAFUZZSTATIC000001",
		SecretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYFUZZSTATIC",
	}
	if err := signer.SignHTTP(context.Background(), creds, req, protocol.ContentSHA256StreamingHMACTrailer, "s3", "us-east-1", now); err != nil {
		t.Fatalf("SignHTTP streaming: %v", err)
	}

	// Extract seed signature produced by official v4.Signer.
	authHdr := req.Header.Get("Authorization")
	idx := strings.Index(authHdr, "Signature=")
	if idx < 0 {
		t.Fatalf("missing Signature= in %q", authHdr)
	}
	seedSig := authHdr[idx+len("Signature="):]

	amzDate := now.UTC().Format("20060102T150405Z")
	dateStamp := now.UTC().Format("20060102")
	scope := dateStamp + "/us-east-1/s3/aws4_request"
	signingKey := auth.DeriveSigV4SigningKey(creds.SecretAccessKey, dateStamp, "us-east-1", "s3")

	chunkSigs := make([]string, chunkCount)
	prev := seedSig
	for i, ch := range chunks {
		sig := auth.ComputeChunkSignature(signingKey, amzDate, scope, prev, ch)
		chunkSigs[i] = sig
		prev = sig
	}
	sig0 := auth.ComputeChunkSignature(signingKey, amzDate, scope, prev, nil)
	checksumVal := ck.fn(decodedAll.Bytes())
	trailerHdr := http.Header{http.CanonicalHeaderKey(ck.header): []string{checksumVal}}
	trailerSig := auth.ComputeTrailerSignature(signingKey, amzDate, scope, sig0, trailerHdr)

	buildStream := func(order []int, includeZero, includeTrailers bool, tVal, tSig string) []byte {
		var buf bytes.Buffer
		for _, idx := range order {
			fmt.Fprintf(&buf, "%x;chunk-signature=%s\r\n", len(chunks[idx]), chunkSigs[idx])
			buf.Write(chunks[idx])
			buf.WriteString("\r\n")
		}
		if includeZero {
			fmt.Fprintf(&buf, "0;chunk-signature=%s\r\n", sig0)
		}
		if includeTrailers {
			fmt.Fprintf(&buf, "%s:%s\r\n", ck.header, tVal)
			fmt.Fprintf(&buf, "x-amz-trailer-signature:%s\r\n\r\n", tSig)
		}
		return buf.Bytes()
	}

	order := make([]int, chunkCount)
	for i := range order {
		order[i] = i
	}
	validStream := buildStream(order, true, true, checksumVal, trailerSig)

	verifyStream := func(payload []byte) error {
		r := req.Clone(context.Background())
		r.Body = io.NopCloser(bytes.NewReader(payload))
		_, sv, err := authN.Authenticate(context.Background(), r)
		if err != nil {
			return err
		}
		opts, err := protocol.AWSChunkedOptionsFromRequest(r)
		if err != nil {
			return err
		}
		sv.WireOptions(&opts)
		dec := protocol.NewAWSChunkedDecoder(r.Body, opts)
		out, err := io.ReadAll(dec)
		if err != nil {
			return err
		}
		if !bytes.Equal(out, decodedAll.Bytes()) {
			return fmt.Errorf("decoded mismatch: got %d bytes want %d", len(out), decodedAll.Len())
		}
		return nil
	}

	// 1. Valid stream must succeed byte-identically.
	if err := verifyStream(validStream); err != nil {
		t.Fatalf("valid aws-chunked stream failed: %v", err)
	}

	// 2. Chunk reordering must fail.
	if chunkCount >= 2 {
		reordered := append([]int(nil), order...)
		reordered[0], reordered[1] = reordered[1], reordered[0]
		if err := verifyStream(buildStream(reordered, true, true, checksumVal, trailerSig)); err == nil {
			t.Fatalf("reordered chunks unexpectedly succeeded")
		}
	}

	// 3. Truncation mid-stream must fail.
	if len(validStream) > 4 {
		trunc := validStream[:len(validStream)/2]
		if err := verifyStream(trunc); err == nil {
			t.Fatalf("truncated stream unexpectedly succeeded")
		}
	}

	// 4. Dropped final 0-byte chunk must fail.
	noZero := buildStream(order, false, true, checksumVal, trailerSig)
	if err := verifyStream(noZero); err == nil {
		t.Fatalf("stream without final 0-chunk unexpectedly succeeded")
	}

	// 5. 1-bit trailer value mutation must fail (signature or checksum mismatch).
	mutVal := []byte(checksumVal)
	mutVal[0] ^= 0x01
	if string(mutVal) == checksumVal {
		mutVal[0] = '!'
	}
	if err := verifyStream(buildStream(order, true, true, string(mutVal), trailerSig)); err == nil {
		t.Fatalf("1-bit mutated trailer value unexpectedly succeeded")
	}

	// 6. 1-bit trailer signature mutation must fail.
	mutSig := []byte(trailerSig)
	if mutSig[0] == '0' {
		mutSig[0] = '1'
	} else {
		mutSig[0] = '0'
	}
	if err := verifyStream(buildStream(order, true, true, checksumVal, string(mutSig))); !errors.Is(err, auth.ErrSignatureDoesNotMatch) {
		t.Fatalf("mutated trailer sig err = %v, want ErrSignatureDoesNotMatch", err)
	}

	// 7. Missing chunk-signature must return ErrChunkSignatureRequired.
	noSigStream := fmt.Sprintf("%x\r\n%s\r\n0\r\n\r\n", len(chunks[0]), chunks[0])
	if err := verifyStream([]byte(noSigStream)); !errors.Is(err, protocol.ErrChunkSignatureRequired) && !errors.Is(err, protocol.ErrInvalidAWSChunked) {
		t.Fatalf("missing chunk-signature err = %v, want ErrChunkSignatureRequired", err)
	}
}

func FuzzAWSChunkedSigV4Differential(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 4, 5, 6, 7})
	f.Add([]byte{1, 4, 10, 20, 30, 40, 50})
	f.Add([]byte{2, 5, 99, 88, 77, 66, 55, 44})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) == 0 {
			return
		}
		runAWSChunkedDifferentialCase(t, data)
	})
}

func TestAWSChunkedDifferentialSeedSuite(t *testing.T) {
	for i := byte(0); i < 12; i++ {
		runAWSChunkedDifferentialCase(t, []byte{i % 3, i, i + 3, i + 7, i + 11, i + 19, i + 23})
	}
}

// --- 3. FuzzAzureSASAndSharedKeyDifferential ---

type captureTransport struct {
	captured *http.Request
}

func (ct *captureTransport) Do(req *http.Request) (*http.Response, error) {
	ct.captured = req.Clone(context.Background())
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader("")),
		Request:    req,
	}, nil
}

func runAzureDifferentialCase(t testing.TB, raw []byte) {
	t.Helper()
	c := &byteCursor{b: raw}
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	currentNow := now
	clock := func() time.Time { return currentNow }

	acct := "fuzzacct"
	acctKey := bytes.Repeat([]byte{0x42}, 32)
	acctKeyB64 := base64.StdEncoding.EncodeToString(acctKey)
	secrets := auth.NewStaticSecretProvider(&auth.HMACKeyRecord{
		KeyID:                acct,
		Secret:               acctKey,
		TargetServiceAccount: "fuzz-az@test.iam.gserviceaccount.com",
		Cloud:                auth.CloudAzure,
	})
	defer secrets.Close()

	// Rotation test: oldMaster minted UDK, newDeriver holds (newMaster, oldMaster).
	oldMaster := bytes.Repeat([]byte{0xAA}, 32)
	newMaster := bytes.Repeat([]byte{0xBB}, 32)
	oldDeriver, err := auth.NewHMACUDKDeriver(oldMaster)
	if err != nil {
		t.Fatalf("NewHMACUDKDeriver old: %v", err)
	}
	defer oldDeriver.Close()
	rotatedDeriver, err := auth.NewHMACUDKDeriver(newMaster, oldMaster)
	if err != nil {
		t.Fatalf("NewHMACUDKDeriver rotated: %v", err)
	}
	defer rotatedDeriver.Close()

	// A. Official azure-sdk-for-go SharedKeyCredential differential test!
	ct := &captureTransport{}
	skCred, err := azblob.NewSharedKeyCredential(acct, acctKeyB64)
	if err != nil {
		t.Fatalf("azblob.NewSharedKeyCredential: %v", err)
	}
	client, err := azblob.NewClientWithSharedKeyCredential(
		fmt.Sprintf("https://%s.blob.core.windows.net/", acct),
		skCred,
		&azblob.ClientOptions{
			ClientOptions: azcore.ClientOptions{Transport: ct},
		},
	)
	if err != nil {
		t.Fatalf("NewClientWithSharedKeyCredential: %v", err)
	}
	blobName := strings.TrimPrefix(safeSegment(c), "/")
	if strings.Contains(blobName, "%2F") {
		blobName = "folder/sub-item"
	}
	strPtr := func(s string) *string { return &s }
	meta := map[string]*string{
		"note": strPtr("alpha  beta"),
		"k1":   strPtr(c.ident(6)),
	}
	_, _ = client.UploadBuffer(context.Background(), "docs", blobName, c.bytesN(1+c.pick(32)), &azblob.UploadBufferOptions{
		Metadata: meta,
	})
	if ct.captured == nil {
		t.Fatalf("azure-sdk-for-go UploadBuffer did not issue HTTP request")
	}
	// Verify with VerifyAzureSharedKey using SDK's x-ms-date as reference clock!
	sdkTime, err := http.ParseTime(ct.captured.Header.Get("x-ms-date"))
	if err != nil {
		t.Fatalf("parse SDK x-ms-date %q: %v", ct.captured.Header.Get("x-ms-date"), err)
	}
	if _, err := auth.VerifyAzureSharedKey(context.Background(), ct.captured, secrets, 15*time.Minute, func() time.Time { return sdkTime }); err != nil {
		t.Fatalf("VerifyAzureSharedKey failed on official azblob SharedKeyCredential request (path=%q rawPath=%q hdrs=%v sts=%q): %v",
			ct.captured.URL.Path, ct.captured.URL.RawPath, ct.captured.Header, auth.BuildAzureSharedKeyStringToSign(ct.captured, acct), err)
	}
	// Tamper canonical resource path -> must reject!
	skTamper := ct.captured.Clone(context.Background())
	skTamper.URL.Path += "-tampered"
	skTamper.URL.RawPath = ""
	if _, err := auth.VerifyAzureSharedKey(context.Background(), skTamper, secrets, 15*time.Minute, func() time.Time { return sdkTime }); !errors.Is(err, auth.ErrInvalidSharedKey) {
		t.Fatalf("tampered SharedKey path err = %v, want ErrInvalidSharedKey", err)
	}

	// B. Official azure-sdk-for-go sas.BlobSignatureValues differential test (Service SAS + sp=r on PUT rejection)!
	svList := []string{"2020-12-06", "2022-11-02", "2024-11-04", "2025-05-05"}
	sv := svList[c.pick(len(svList))]
	isContainer := c.bool()
	sasBlob := blobName
	perms := "r"
	if isContainer {
		sasBlob = ""
		perms = "rl"
	}
	sasValues := sas.BlobSignatureValues{
		Version:       sv,
		Protocol:      sas.ProtocolHTTPS,
		StartTime:     now.Add(-5 * time.Minute),
		ExpiryTime:    now.Add(1 * time.Hour),
		Permissions:   perms,
		IPRange:       sas.IPRange{Start: net.ParseIP("10.0.0.1"), End: net.ParseIP("10.0.0.20")},
		ContainerName: "docs",
		BlobName:      sasBlob,
	}
	if sv >= "2020-12-06" && c.bool() {
		sasValues.EncryptionScope = "enc-fuzz"
	}
	qp, err := sasValues.SignWithSharedKey(skCred)
	if err != nil {
		t.Fatalf("BlobSignatureValues.SignWithSharedKey: %v", err)
	}
	segs := strings.Split(blobName, "/")
	for i, s := range segs {
		segs[i] = url.PathEscape(s)
	}
	reqPath := "/docs/" + strings.Join(segs, "/")
	sasURL := fmt.Sprintf("https://%s.blob.core.windows.net%s?%s", acct, reqPath, qp.Encode())
	sasReq := httptest.NewRequest(http.MethodGet, sasURL, nil)
	sasReq.RemoteAddr = "10.0.0.10:12345"

	authN, _, sealer, _, _, _ := buildTestAuthStack(t, clock)
	defer sealer.Close()

	// Must accept valid GET request through Authenticator + Middleware!
	p, _, err := authN.Authenticate(context.Background(), sasReq)
	if err != nil {
		t.Fatalf("VerifyAccountOrServiceSAS failed on official azblob SAS (sv=%s): %v", sv, err)
	}
	// Also verify single-encoded '%2F' blob path matching azure-sdk-for-go's url.PathEscape(blobName) wire behavior.
	if strings.Contains(blobName, "/") {
		escapedReq := httptest.NewRequest(http.MethodGet, fmt.Sprintf("https://%s.blob.core.windows.net/docs/%s?%s", acct, url.PathEscape(blobName), qp.Encode()), nil)
		escapedReq.RemoteAddr = "10.0.0.10:12345"
		if _, _, err := authN.Authenticate(context.Background(), escapedReq); err != nil {
			t.Fatalf("VerifyAccountOrServiceSAS failed on single-encoded %%2F azblob SAS (sv=%s, blob=%q): %v", sv, blobName, err)
		}
	}
	if auth.HasSASPermission(p.SASPermissions, 'w') {
		t.Fatalf("unexpected write permission in %q", p.SASPermissions)
	}

	// Permission rejection: sp=r/rl used for PUT!
	if auth.HasSASPermission(p.SASPermissions, 'w') {
		t.Fatalf("sp=%q should not grant write", p.SASPermissions)
	}
	// Verify HTTP Middleware + azblob-style origin error on sp=r PUT, sip mismatch, spr mismatch, expiry, resource tamper!
	putSASReq := httptest.NewRequest(http.MethodPut, sasURL, strings.NewReader("denied"))
	putSASReq.RemoteAddr = "10.0.0.10:12345"
	if pPut, _, err := authN.Authenticate(context.Background(), putSASReq); err != nil {
		t.Fatalf("auth for PUT SAS failed unexpectedly: %v", err)
	} else if strings.ContainsAny(pPut.SASPermissions, "wcwa") {
		t.Fatalf("sp=%q unexpectedly allowed PUT", pPut.SASPermissions)
	}

	// sip mismatch -> ErrInvalidSAS + bridge-auth
	badIPReq := httptest.NewRequest(http.MethodGet, sasURL, nil)
	badIPReq.RemoteAddr = "10.0.0.99:12345"
	if _, _, err := authN.Authenticate(context.Background(), badIPReq); !errors.Is(err, auth.ErrInvalidSAS) {
		t.Fatalf("sip mismatch err = %v, want ErrInvalidSAS", err)
	}
	// spr=https over plain HTTP -> ErrInvalidSAS
	badProtoReq := httptest.NewRequest(http.MethodGet, strings.Replace(sasURL, "https://", "http://", 1), nil)
	badProtoReq.RemoteAddr = "10.0.0.10:12345"
	if _, _, err := authN.Authenticate(context.Background(), badProtoReq); !errors.Is(err, auth.ErrInvalidSAS) {
		t.Fatalf("spr=https over http err = %v, want ErrInvalidSAS", err)
	}
	// se expired -> ErrExpiredToken
	currentNow = now.Add(2 * time.Hour)
	if _, _, err := authN.Authenticate(context.Background(), sasReq); !errors.Is(err, auth.ErrExpiredToken) {
		t.Fatalf("expired SAS err = %v, want ErrExpiredToken", err)
	}
	currentNow = now
	// Canonical resource tamper -> ErrInvalidSAS
	tamperResReq := httptest.NewRequest(http.MethodGet, fmt.Sprintf("https://%s.blob.core.windows.net/othercontainer/%s?%s", acct, url.PathEscape(blobName), qp.Encode()), nil)
	tamperResReq.RemoteAddr = "10.0.0.10:12345"
	if _, _, err := authN.Authenticate(context.Background(), tamperResReq); !errors.Is(err, auth.ErrInvalidSAS) {
		t.Fatalf("resource tamper err = %v, want ErrInvalidSAS", err)
	}

	// C. UDK SAS with HMACUDKDeriver previousKeys rotation (including sv=2026-04-06).
	udk := auth.UserDelegationKey{
		SignedOid:     "oid-fuzz",
		SignedTid:     "tid-fuzz",
		SignedStart:   now.Add(-10 * time.Minute).Format("2006-01-02T15:04:05Z"),
		SignedExpiry:  now.Add(2 * time.Hour).Format("2006-01-02T15:04:05Z"),
		SignedService: "b",
		SignedVersion: "2024-11-04",
	}
	udkBytes, err := oldDeriver.DeriveUDK(context.Background(), udk)
	if err != nil {
		t.Fatalf("oldDeriver.DeriveUDK: %v", err)
	}
	udk.Value = base64.StdEncoding.EncodeToString(udkBytes)
	udkParams := map[string]string{
		"sv":  "2026-04-06",
		"sr":  "b",
		"sp":  "r",
		"st":  now.Add(-5 * time.Minute).Format("2006-01-02T15:04:05Z"),
		"se":  now.Add(1 * time.Hour).Format("2006-01-02T15:04:05Z"),
		"sip": "192.0.2.10",
		"spr": "https",
		"srh": "x-ms-meta-k",
		"srq": "comp",
	}
	udkSig, err := auth.SignUserDelegationSAS(udk, acct, "docs", blobName, udkParams)
	if err != nil {
		t.Fatalf("SignUserDelegationSAS: %v", err)
	}
	uq := url.Values{
		"sv": {"2026-04-06"}, "sr": {"b"}, "sp": {"r"}, "st": {udkParams["st"]}, "se": {udkParams["se"]},
		"sip": {"192.0.2.10"}, "spr": {"https"}, "srh": {"x-ms-meta-k"}, "srq": {"comp"},
		"skoid": {udk.SignedOid}, "sktid": {udk.SignedTid}, "skt": {udk.SignedStart},
		"ske": {udk.SignedExpiry}, "sks": {udk.SignedService}, "skv": {udk.SignedVersion},
		"sig": {udkSig},
	}
	udkReq := httptest.NewRequest(http.MethodGet, fmt.Sprintf("https://%s.blob.core.windows.net%s?%s", acct, reqPath, uq.Encode()), nil)
	udkReq.RemoteAddr = "192.0.2.10:443"
	udkReq.TLS = &tls.ConnectionState{}
	if _, err := auth.VerifyUserDelegationSAS(context.Background(), udkReq, acct, rotatedDeriver, clock); err != nil {
		t.Fatalf("VerifyUserDelegationSAS with rotated previousKeys failed: %v", err)
	}

	// D. Queue & Table SAS verification + resource tamper rejection.
	signRaw := func(sts string) string {
		m := hmac.New(sha256.New, acctKey)
		m.Write([]byte(sts))
		return base64.StdEncoding.EncodeToString(m.Sum(nil))
	}
	qSTS := strings.Join([]string{"raup", udkParams["st"], udkParams["se"], "/queue/" + acct + "/jobs", "", "192.0.2.10", "https", sv}, "\n")
	qq := url.Values{"sv": {sv}, "sr": {"q"}, "sp": {"raup"}, "st": {udkParams["st"]}, "se": {udkParams["se"]}, "sip": {"192.0.2.10"}, "spr": {"https"}, "sig": {signRaw(qSTS)}}
	qReq := httptest.NewRequest(http.MethodGet, "https://127.0.0.1/queue/"+acct+"/jobs?"+qq.Encode(), nil)
	qReq.RemoteAddr = "192.0.2.10:1234"
	qReq.TLS = &tls.ConnectionState{}
	if sasP, _, err := auth.VerifyAccountOrServiceSAS(context.Background(), qReq, acct, secrets, clock); err != nil || sasP.ResourceType != "q" {
		t.Fatalf("Queue SAS failed: sasP=%+v err=%v", sasP, err)
	}
	qTamper := httptest.NewRequest(http.MethodGet, "https://127.0.0.1/queue/"+acct+"/otherq?"+qq.Encode(), nil)
	qTamper.RemoteAddr = "192.0.2.10:1234"
	qTamper.TLS = &tls.ConnectionState{}
	if _, _, err := auth.VerifyAccountOrServiceSAS(context.Background(), qTamper, acct, secrets, clock); !errors.Is(err, auth.ErrInvalidSAS) {
		t.Fatalf("Queue SAS tamper err = %v, want ErrInvalidSAS", err)
	}

	tSTS := strings.Join([]string{"r", udkParams["st"], udkParams["se"], "/table/" + acct + "/orders", "", "192.0.2.10", "https", sv, "pk1", "rk1", "pk2", "rk9"}, "\n")
	tq := url.Values{"sv": {sv}, "tn": {"Orders"}, "sp": {"r"}, "st": {udkParams["st"]}, "se": {udkParams["se"]}, "sip": {"192.0.2.10"}, "spr": {"https"}, "spk": {"pk1"}, "srk": {"rk1"}, "epk": {"pk2"}, "erk": {"rk9"}, "sig": {signRaw(tSTS)}}
	tReq := httptest.NewRequest(http.MethodGet, "https://127.0.0.1/table/"+acct+"/Orders?"+tq.Encode(), nil)
	tReq.RemoteAddr = "192.0.2.10:1234"
	tReq.TLS = &tls.ConnectionState{}
	if sasP, _, err := auth.VerifyAccountOrServiceSAS(context.Background(), tReq, acct, secrets, clock); err != nil || sasP.ResourceType != "t" {
		t.Fatalf("Table SAS failed: sasP=%+v err=%v", sasP, err)
	}
	tTamper := httptest.NewRequest(http.MethodGet, "https://127.0.0.1/table/"+acct+"/Other?"+tq.Encode(), nil)
	tTamper.RemoteAddr = "192.0.2.10:1234"
	tTamper.TLS = &tls.ConnectionState{}
	if _, _, err := auth.VerifyAccountOrServiceSAS(context.Background(), tTamper, acct, secrets, clock); !errors.Is(err, auth.ErrInvalidSAS) {
		t.Fatalf("Table SAS tamper err = %v, want ErrInvalidSAS", err)
	}
}

func FuzzAzureSASAndSharedKeyDifferential(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 4, 5})
	f.Add([]byte{1, 0, 7, 2, 9, 11})
	f.Add([]byte{2, 1, 3, 4, 5, 6})
	f.Add([]byte{3, 0, 5, 6, 7, 8})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) == 0 {
			return
		}
		runAzureDifferentialCase(t, data)
	})
}

func TestAzureSASAndSharedKeyDifferentialSeedSuite(t *testing.T) {
	for i := byte(0); i < 16; i++ {
		runAzureDifferentialCase(t, []byte{i, i + 1, i + 2, i + 3, i + 4, i + 5})
	}
}
