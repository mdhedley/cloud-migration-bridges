package s3adv

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/gcsstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func newTestS3Handler(t *testing.T) *Handler {
	t.Helper()
	store := gcsstore.NewMemoryBackend()
	if _, err := store.CreateBucket(context.Background(), "test-bucket", true); err != nil {
		t.Fatal(err)
	}
	return NewHandler(HandlerOptions{Store: store})
}

func doS3Req(h http.Handler, method, target string, hdrs map[string]string, body []byte) *httptest.ResponseRecorder {
	var r io.Reader
	if body != nil {
		r = bytes.NewReader(body)
	}
	req := httptest.NewRequest(method, target, r)
	req.Host = "127.0.0.1:8090"
	for k, v := range hdrs {
		req.Header.Set(k, v)
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func TestS3ChecksumsUntaggedBucketAndBatchDelete(t *testing.T) {
	h := newTestS3Handler(t)

	// 1. Untagged bucket GetBucketTagging must return 200 <TagSet/>.
	tagRes := doS3Req(h, http.MethodGet, "/test-bucket?tagging", nil, nil)
	if tagRes.Code != http.StatusOK || !strings.Contains(tagRes.Body.String(), "<TagSet>") {
		t.Fatalf("GetBucketTagging untagged = %d body=%s", tagRes.Code, tagRes.Body.String())
	}

	// 2. CRC32C and CRC64NVME BE round-trip.
	vec := []byte("123456789")
	c32c := protocol.ChecksumCRC32CBase64(vec)
	c64 := protocol.ChecksumCRC64NVMEBase64(vec)
	if c64 != "rosUhgp5mIg=" {
		t.Fatalf("CRC64NVME = %q, want rosUhgp5mIg=", c64)
	}

	put := doS3Req(h, http.MethodPut, "/test-bucket/vec.bin", map[string]string{
		"x-amz-sdk-checksum-algorithm": "CRC64NVME",
		"x-amz-checksum-crc64nvme":     c64,
	}, vec)
	if put.Code != http.StatusOK || put.Header().Get("x-amz-checksum-crc64nvme") != c64 {
		t.Fatalf("PutObject CRC64NVME = %d hdr=%v", put.Code, put.Header())
	}

	putC := doS3Req(h, http.MethodPut, "/test-bucket/c32c.bin", map[string]string{
		"x-amz-sdk-checksum-algorithm": "CRC32C",
		"x-amz-checksum-crc32c":        c32c,
	}, vec)
	if putC.Code != http.StatusOK {
		t.Fatalf("PutObject CRC32C = %d", putC.Code)
	}

	// 3. Batch DeleteObjects with missing key stays idempotent.
	delXML := `<Delete><Object><Key>vec.bin</Key></Object><Object><Key>never-existed.bin</Key></Object></Delete>`
	delRes := doS3Req(h, http.MethodPost, "/test-bucket?delete", nil, []byte(delXML))
	if delRes.Code != http.StatusOK || strings.Count(delRes.Body.String(), "<Deleted>") != 2 {
		t.Fatalf("DeleteObjects = %d body=%s", delRes.Code, delRes.Body.String())
	}
}

func TestS3MultipartOrderSmallAndObjectLock(t *testing.T) {
	h := newTestS3Handler(t)

	// 1. COMPLIANCE Object Lock blocks delete even with bypass header.
	until := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	lockPut := doS3Req(h, http.MethodPut, "/test-bucket/worm.txt", map[string]string{
		"x-amz-object-lock-mode":              "COMPLIANCE",
		"x-amz-object-lock-retain-until-date": until,
	}, []byte("immutable"))
	if lockPut.Code != http.StatusOK {
		t.Fatalf("PutObject locked = %d", lockPut.Code)
	}
	vid := lockPut.Header().Get("x-amz-version-id")
	delLock := doS3Req(h, http.MethodDelete, "/test-bucket/worm.txt?versionId="+vid, map[string]string{
		"x-amz-bypass-governance-retention": "true",
	}, nil)
	if delLock.Code != http.StatusForbidden || !strings.Contains(delLock.Body.String(), "<Code>AccessDenied</Code>") {
		t.Fatalf("Delete COMPLIANCE = %d body=%s", delLock.Code, delLock.Body.String())
	}

	// 2. Multipart InvalidPartOrder & EntityTooSmall.
	initRes := doS3Req(h, http.MethodPost, "/test-bucket/mpu.bin?uploads", nil, nil)
	if initRes.Code != http.StatusOK {
		t.Fatalf("CreateMPU = %d", initRes.Code)
	}
	_, after, _ := strings.Cut(initRes.Body.String(), "<UploadId>")
	uploadID, _, _ := strings.Cut(after, "</UploadId>")

	p1 := doS3Req(h, http.MethodPut, fmt.Sprintf("/test-bucket/mpu.bin?partNumber=1&uploadId=%s", uploadID), nil, bytes.Repeat([]byte("A"), 1024))
	p2 := doS3Req(h, http.MethodPut, fmt.Sprintf("/test-bucket/mpu.bin?partNumber=2&uploadId=%s", uploadID), nil, bytes.Repeat([]byte("B"), 1024))
	e1, e2 := p1.Header().Get("ETag"), p2.Header().Get("ETag")

	revBody := fmt.Sprintf(`<CompleteMultipartUpload><Part><PartNumber>2</PartNumber><ETag>%s</ETag></Part><Part><PartNumber>1</PartNumber><ETag>%s</ETag></Part></CompleteMultipartUpload>`, e2, e1)
	revRes := doS3Req(h, http.MethodPost, "/test-bucket/mpu.bin?uploadId="+uploadID, nil, []byte(revBody))
	if revRes.Code != http.StatusBadRequest || !strings.Contains(revRes.Body.String(), "InvalidPartOrder") {
		t.Fatalf("reversed parts = %d body=%s", revRes.Code, revRes.Body.String())
	}

	smallBody := fmt.Sprintf(`<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>%s</ETag></Part><Part><PartNumber>2</PartNumber><ETag>%s</ETag></Part></CompleteMultipartUpload>`, e1, e2)
	smallRes := doS3Req(h, http.MethodPost, "/test-bucket/mpu.bin?uploadId="+uploadID, nil, []byte(smallBody))
	if smallRes.Code != http.StatusBadRequest || !strings.Contains(smallRes.Body.String(), "EntityTooSmall") {
		t.Fatalf("small parts = %d body=%s", smallRes.Code, smallRes.Body.String())
	}
}

func TestS3UnsignedAWSChunkedTrailer(t *testing.T) {
	h := newTestS3Handler(t)
	payload := []byte("hello-aws-chunked-trailer")
	c32c := protocol.ChecksumCRC32CBase64(payload)
	framed := fmt.Sprintf("%x\r\n%s\r\n0\r\nx-amz-checksum-crc32c:%s\r\n\r\n", len(payload), string(payload), c32c)

	put := doS3Req(h, http.MethodPut, "/test-bucket/chunked.txt", map[string]string{
		"Content-Encoding":             "aws-chunked, gzip",
		"x-amz-content-sha256":         protocol.ContentSHA256StreamingUnsignedTrailer,
		"x-amz-decoded-content-length": fmt.Sprintf("%d", len(payload)),
		"x-amz-trailer":                "x-amz-checksum-crc32c",
		"x-amz-sdk-checksum-algorithm": "CRC32C",
	}, []byte(framed))
	if put.Code != http.StatusOK {
		t.Fatalf("PutObject aws-chunked = %d body=%s", put.Code, put.Body.String())
	}
	get := doS3Req(h, http.MethodGet, "/test-bucket/chunked.txt", map[string]string{"x-amz-checksum-mode": "ENABLED"}, nil)
	if get.Code != http.StatusOK || get.Body.String() != string(payload) {
		t.Fatalf("GetObject decoded = %d body=%q", get.Code, get.Body.String())
	}
	if ce := get.Header().Get("Content-Encoding"); ce != "gzip" {
		t.Fatalf("Content-Encoding = %q, want gzip (aws-chunked stripped)", ce)
	}
}

func TestS3MultipartAbortRaceAndCrossBucketKeyValidation(t *testing.T) {
	store := gcsstore.NewMemoryBackend()
	for _, bkt := range []string{"test-bucket", "other-bucket"} {
		if _, err := store.CreateBucket(context.Background(), bkt, false); err != nil {
			t.Fatal(err)
		}
	}
	h := NewHandler(HandlerOptions{Store: store})

	// 1. Cross-bucket and cross-key AbortMultipartUpload & ListParts MUST return 404 NoSuchUpload
	//    without corrupting or deleting the original upload.
	initRes := doS3Req(h, http.MethodPost, "/test-bucket/secret.bin?uploads", nil, nil)
	if initRes.Code != http.StatusOK {
		t.Fatalf("CreateMPU = %d body=%s", initRes.Code, initRes.Body.String())
	}
	_, after, _ := strings.Cut(initRes.Body.String(), "<UploadId>")
	uploadID, _, _ := strings.Cut(after, "</UploadId>")
	if uploadID == "" {
		t.Fatalf("missing UploadId in %s", initRes.Body.String())
	}

	up1 := doS3Req(h, http.MethodPut, fmt.Sprintf("/test-bucket/secret.bin?partNumber=1&uploadId=%s", uploadID), nil, []byte("part-1-data"))
	if up1.Code != http.StatusOK {
		t.Fatalf("UploadPart 1 = %d body=%s", up1.Code, up1.Body.String())
	}

	for _, tc := range []struct {
		name   string
		method string
		target string
	}{
		{"abort_wrong_bucket", http.MethodDelete, "/other-bucket/secret.bin?uploadId=" + uploadID},
		{"abort_wrong_key", http.MethodDelete, "/test-bucket/wrong-key.bin?uploadId=" + uploadID},
		{"list_wrong_bucket", http.MethodGet, "/other-bucket/secret.bin?uploadId=" + uploadID},
		{"list_wrong_key", http.MethodGet, "/test-bucket/wrong-key.bin?uploadId=" + uploadID},
	} {
		res := doS3Req(h, tc.method, tc.target, nil, nil)
		if res.Code != http.StatusNotFound || !strings.Contains(res.Body.String(), "<Code>NoSuchUpload</Code>") {
			t.Fatalf("%s = %d body=%s, want 404 NoSuchUpload", tc.name, res.Code, res.Body.String())
		}
	}

	// Original upload and its part MUST still exist intact.
	listOK := doS3Req(h, http.MethodGet, "/test-bucket/secret.bin?uploadId="+uploadID, nil, nil)
	if listOK.Code != http.StatusOK || !strings.Contains(listOK.Body.String(), "<PartNumber>1</PartNumber>") {
		t.Fatalf("original ListParts after cross-bucket/key abort = %d body=%s", listOK.Code, listOK.Body.String())
	}

	// Valid abort succeeds with 204 and removes the upload.
	abortOK := doS3Req(h, http.MethodDelete, "/test-bucket/secret.bin?uploadId="+uploadID, nil, nil)
	if abortOK.Code != http.StatusNoContent {
		t.Fatalf("valid AbortMultipartUpload = %d body=%s", abortOK.Code, abortOK.Body.String())
	}
	listGone := doS3Req(h, http.MethodGet, "/test-bucket/secret.bin?uploadId="+uploadID, nil, nil)
	if listGone.Code != http.StatusNotFound {
		t.Fatalf("ListParts after valid abort = %d, want 404", listGone.Code)
	}

	// 2. Concurrent UploadPart + AbortMultipartUpload + ListParts under -race MUST be race-free.
	for iter := 0; iter < 25; iter++ {
		res := doS3Req(h, http.MethodPost, "/test-bucket/race.bin?uploads", nil, nil)
		if res.Code != http.StatusOK {
			t.Fatalf("iter %d CreateMPU = %d", iter, res.Code)
		}
		_, a, _ := strings.Cut(res.Body.String(), "<UploadId>")
		uid, _, _ := strings.Cut(a, "</UploadId>")

		start := make(chan struct{})
		var wg sync.WaitGroup
		for p := 1; p <= 4; p++ {
			partNum := p
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				r := doS3Req(h, http.MethodPut, fmt.Sprintf("/test-bucket/race.bin?partNumber=%d&uploadId=%s", partNum, uid), nil, []byte("payload"))
				if r.Code != http.StatusOK && r.Code != http.StatusNotFound {
					t.Errorf("concurrent UploadPart status=%d body=%s", r.Code, r.Body.String())
				}
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			r := doS3Req(h, http.MethodGet, "/test-bucket/race.bin?uploadId="+uid, nil, nil)
			if r.Code != http.StatusOK && r.Code != http.StatusNotFound {
				t.Errorf("concurrent ListParts status=%d body=%s", r.Code, r.Body.String())
			}
		}()
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			r := doS3Req(h, http.MethodDelete, "/test-bucket/race.bin?uploadId="+uid, nil, nil)
			if r.Code != http.StatusNoContent {
				t.Errorf("concurrent AbortMultipartUpload status=%d body=%s", r.Code, r.Body.String())
			}
		}()
		close(start)
		wg.Wait()
	}
}

func TestS3SignedAWSChunkedWorkloadPassthroughAndVerifiedSigV4(t *testing.T) {
	store := gcsstore.NewMemoryBackend()
	if _, err := store.CreateBucket(context.Background(), "test-bucket", false); err != nil {
		t.Fatal(err)
	}

	hmacSHA256Hex := func(key []byte, msg string) string {
		m := hmac.New(sha256.New, key)
		_, _ = m.Write([]byte(msg))
		return hex.EncodeToString(m.Sum(nil))
	}
	emptyHash := sha256.Sum256(nil)
	emptyHex := hex.EncodeToString(emptyHash[:])

	buildChunkedReq := func(ctx context.Context, target, akid, secret string, payload []byte, tamperChunkSig bool) *http.Request {
		now := time.Now().UTC()
		amzDate := now.Format("20060102T150405Z")
		dateStamp := now.Format("20060102")
		scope := dateStamp + "/us-east-1/s3/aws4_request"

		req := httptest.NewRequest(http.MethodPut, target, nil)
		req = req.WithContext(ctx)
		req.Host = "127.0.0.1:8090"
		req.Header.Set("Content-Encoding", "aws-chunked")
		req.Header.Set("x-amz-content-sha256", protocol.ContentSHA256StreamingHMAC)
		req.Header.Set("x-amz-decoded-content-length", fmt.Sprintf("%d", len(payload)))
		seedSig, signingKey := auth.SignAWSV4Request(req, nil, akid, secret, "", "us-east-1", "s3", now)

		chunkHash := sha256.Sum256(payload)
		chunk1STS := "AWS4-HMAC-SHA256-PAYLOAD\n" + amzDate + "\n" + scope + "\n" + seedSig + "\n" + emptyHex + "\n" + hex.EncodeToString(chunkHash[:])
		sig1 := hmacSHA256Hex(signingKey, chunk1STS)
		if tamperChunkSig {
			sig1 = strings.Repeat("0", 64)
		}
		finalSTS := "AWS4-HMAC-SHA256-PAYLOAD\n" + amzDate + "\n" + scope + "\n" + sig1 + "\n" + emptyHex + "\n" + emptyHex
		sigFinal := hmacSHA256Hex(signingKey, finalSTS)

		framed := fmt.Sprintf("%x;chunk-signature=%s\r\n%s\r\n0;chunk-signature=%s\r\n\r\n", len(payload), sig1, string(payload), sigFinal)
		req.Body = io.NopCloser(strings.NewReader(framed))
		req.ContentLength = int64(len(framed))
		return req
	}

	// 1. WORKLOAD_PASSTHROUGH with non-nil SigV4Verifier (Secrets == nil) MUST accept
	//    AWS SDK v2 default STREAMING-AWS4-HMAC-SHA256-PAYLOAD with dummy test/test creds.
	passthroughVerifier, err := auth.NewSigV4Verifier(auth.SigV4Config{
		Resolver: &auth.CompositeSigV4Resolver{},
	})
	if err != nil {
		t.Fatal(err)
	}
	hPassthrough := NewHandler(HandlerOptions{
		Store:         store,
		SigV4Verifier: passthroughVerifier,
	})
	payload := []byte("aws-chunked-passthrough-payload")
	ptCtx := auth.ContextWithPrincipal(context.Background(), &auth.CallerPrincipal{
		AuthMode:    auth.AuthModeWorkloadPassthrough,
		AccessKeyID: "dev-passthrough",
	})
	ptReq := buildChunkedReq(ptCtx, "/test-bucket/pt-chunked.txt", "test", "test", payload, false)
	ptRR := httptest.NewRecorder()
	hPassthrough.ServeHTTP(ptRR, ptReq)
	if ptRR.Code != http.StatusOK {
		t.Fatalf("WORKLOAD_PASSTHROUGH aws-chunked PutObject = %d body=%s", ptRR.Code, ptRR.Body.String())
	}
	ptGet := doS3Req(hPassthrough, http.MethodGet, "/test-bucket/pt-chunked.txt", nil, nil)
	if ptGet.Code != http.StatusOK || !bytes.Equal(ptGet.Body.Bytes(), payload) {
		t.Fatalf("GetObject after passthrough aws-chunked = %d body=%q", ptGet.Code, ptGet.Body.String())
	}
	if ce := ptGet.Header().Get("Content-Encoding"); ce != "" {
		t.Fatalf("Content-Encoding = %q, want empty (aws-chunked stripped)", ce)
	}

	// 1b. WORKLOAD_PASSTHROUGH with AEAD Sealer + STSBroker + X-Amz-Security-Token MUST enforce
	//     chunk and trailer signatures for STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER.
	jwtSecret := []byte("e2e-test-hmac-secret-0123456789abcdef")
	jwks, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		TestHMACSecret:   jwtSecret,
		TestHMACKeyID:    "e2e-test-key",
		AllowedAudiences: []string{"cloud-migration-bridges"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer jwks.Close()
	sealer, err := auth.NewSoftwareAEADSealer("sts-s3adv-test", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer sealer.Close()
	broker, err := auth.NewSTSBroker(auth.STSBrokerConfig{
		Mode:         auth.AuthModeWorkloadPassthrough,
		AccountID:    "000000000000",
		Sealer:       sealer,
		JWKSVerifier: jwks,
	})
	if err != nil {
		t.Fatal(err)
	}
	b64u := func(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }
	nowUnix := time.Now().UTC().Unix()
	jwtHdr := b64u([]byte(`{"alg":"HS256","typ":"JWT","kid":"e2e-test-key"}`))
	jwtClaims := b64u([]byte(fmt.Sprintf(`{"sub":"alice@corp.com","aud":"cloud-migration-bridges","iat":%d,"exp":%d}`, nowUnix-10, nowUnix+3600)))
	jwtMac := hmac.New(sha256.New, jwtSecret)
	_, _ = jwtMac.Write([]byte(jwtHdr + "." + jwtClaims))
	jwtTok := jwtHdr + "." + jwtClaims + "." + b64u(jwtMac.Sum(nil))

	stsForm := url.Values{
		"Action":           {"AssumeRoleWithWebIdentity"},
		"Version":          {"2011-06-15"},
		"RoleArn":          {"arn:aws:iam::000000000000:role/S3Role"},
		"RoleSessionName":  {"s3-trailer-test"},
		"WebIdentityToken": {jwtTok},
	}.Encode()
	stsReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8090/", strings.NewReader(stsForm))
	stsReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	stsRR := httptest.NewRecorder()
	broker.ServeHTTP(stsRR, stsReq)
	if stsRR.Code != http.StatusOK {
		t.Fatalf("STS AssumeRoleWithWebIdentity status=%d body=%s", stsRR.Code, stsRR.Body.String())
	}
	var stsOut struct {
		Result struct {
			Credentials struct {
				AccessKeyId     string `xml:"AccessKeyId"`
				SecretAccessKey string `xml:"SecretAccessKey"`
				SessionToken    string `xml:"SessionToken"`
			} `xml:"Credentials"`
		} `xml:"AssumeRoleWithWebIdentityResult"`
	}
	if err := xml.Unmarshal(stsRR.Body.Bytes(), &stsOut); err != nil {
		t.Fatalf("xml.Unmarshal STS: %v", err)
	}

	stsVerifier, err := auth.NewSigV4Verifier(auth.SigV4Config{
		Resolver: &auth.CompositeSigV4Resolver{Sealer: sealer},
	})
	if err != nil {
		t.Fatal(err)
	}
	hSTSPassthrough := NewHandler(HandlerOptions{
		Store:         store,
		SigV4Verifier: stsVerifier,
	})

	flipHexChar := func(s string) string {
		if s == "" {
			return "0"
		}
		last := s[len(s)-1]
		rep := "0"
		if last == '0' {
			rep = "1"
		}
		return s[:len(s)-1] + rep
	}

	buildTrailerChunkedReq := func(target, akid, secret, sessionToken string, data []byte, tamperChunk, tamperTrailer bool) *http.Request {
		now := time.Now().UTC()
		amzDate := now.Format("20060102T150405Z")
		scope := now.Format("20060102") + "/us-east-1/s3/aws4_request"

		crcSum := crc32.Checksum(data, crc32.MakeTable(crc32.Castagnoli))
		crcB64 := base64.StdEncoding.EncodeToString([]byte{
			byte(crcSum >> 24), byte(crcSum >> 16), byte(crcSum >> 8), byte(crcSum),
		})

		req := httptest.NewRequest(http.MethodPut, target, nil)
		req = req.WithContext(ptCtx)
		req.Host = "127.0.0.1:8090"
		req.Header.Set("Content-Encoding", "aws-chunked")
		req.Header.Set("x-amz-content-sha256", protocol.ContentSHA256StreamingHMACTrailer)
		req.Header.Set("x-amz-decoded-content-length", fmt.Sprintf("%d", len(data)))
		req.Header.Set("x-amz-trailer", "x-amz-checksum-crc32c")
		seedSig, signingKey := auth.SignAWSV4Request(req, nil, akid, secret, sessionToken, "us-east-1", "s3", now)

		sig1 := auth.ComputeChunkSignature(signingKey, amzDate, scope, seedSig, data)
		if tamperChunk {
			sig1 = flipHexChar(sig1)
		}
		sigFinal := auth.ComputeChunkSignature(signingKey, amzDate, scope, sig1, nil)
		trailerHdr := http.Header{"x-amz-checksum-crc32c": []string{crcB64}}
		trailerSig := auth.ComputeTrailerSignature(signingKey, amzDate, scope, sigFinal, trailerHdr)
		if tamperTrailer {
			trailerSig = flipHexChar(trailerSig)
		}

		framed := fmt.Sprintf(
			"%x;chunk-signature=%s\r\n%s\r\n0;chunk-signature=%s\r\nx-amz-checksum-crc32c:%s\r\nx-amz-trailer-signature:%s\r\n\r\n",
			len(data), sig1, string(data), sigFinal, crcB64, trailerSig,
		)
		req.Body = io.NopCloser(strings.NewReader(framed))
		req.ContentLength = int64(len(framed))
		return req
	}

	creds := stsOut.Result.Credentials
	trailerPayload := []byte("sts-workload-passthrough-streaming-trailer")

	// 1b-i: Valid signed chunk + trailer under WORKLOAD_PASSTHROUGH -> 200 OK.
	stsValidReq := buildTrailerChunkedReq("/test-bucket/sts-trailer-ok.txt", creds.AccessKeyId, creds.SecretAccessKey, creds.SessionToken, trailerPayload, false, false)
	stsValidRR := httptest.NewRecorder()
	hSTSPassthrough.ServeHTTP(stsValidRR, stsValidReq)
	if stsValidRR.Code != http.StatusOK {
		t.Fatalf("WORKLOAD_PASSTHROUGH STS trailer valid PutObject = %d body=%s", stsValidRR.Code, stsValidRR.Body.String())
	}
	stsValidGet := doS3Req(hSTSPassthrough, http.MethodGet, "/test-bucket/sts-trailer-ok.txt", nil, nil)
	if stsValidGet.Code != http.StatusOK || !bytes.Equal(stsValidGet.Body.Bytes(), trailerPayload) {
		t.Fatalf("GetObject after STS trailer PutObject = %d body=%q", stsValidGet.Code, stsValidGet.Body.String())
	}

	// 1b-ii: Tampered chunk-signature -> 403 SignatureDoesNotMatch + uncommitted (404).
	stsBadChunkReq := buildTrailerChunkedReq("/test-bucket/sts-trailer-bad-chunk.txt", creds.AccessKeyId, creds.SecretAccessKey, creds.SessionToken, trailerPayload, true, false)
	stsBadChunkRR := httptest.NewRecorder()
	hSTSPassthrough.ServeHTTP(stsBadChunkRR, stsBadChunkReq)
	if stsBadChunkRR.Code != http.StatusForbidden || !strings.Contains(stsBadChunkRR.Body.String(), "SignatureDoesNotMatch") {
		t.Fatalf("WORKLOAD_PASSTHROUGH STS tampered chunk = %d body=%s, want 403 SignatureDoesNotMatch", stsBadChunkRR.Code, stsBadChunkRR.Body.String())
	}
	if orig := stsBadChunkRR.Header().Get("X-Bridge-Error-Origin"); orig != "bridge-auth" {
		t.Fatalf("X-Bridge-Error-Origin = %q, want bridge-auth", orig)
	}
	if getMissing := doS3Req(hSTSPassthrough, http.MethodGet, "/test-bucket/sts-trailer-bad-chunk.txt", nil, nil); getMissing.Code != http.StatusNotFound {
		t.Fatalf("tampered chunk object GetObject = %d, want 404", getMissing.Code)
	}

	// 1b-iii: Tampered x-amz-trailer-signature -> 403 SignatureDoesNotMatch + uncommitted (404).
	stsBadTrailerReq := buildTrailerChunkedReq("/test-bucket/sts-trailer-bad-sig.txt", creds.AccessKeyId, creds.SecretAccessKey, creds.SessionToken, trailerPayload, false, true)
	stsBadTrailerRR := httptest.NewRecorder()
	hSTSPassthrough.ServeHTTP(stsBadTrailerRR, stsBadTrailerReq)
	if stsBadTrailerRR.Code != http.StatusForbidden || !strings.Contains(stsBadTrailerRR.Body.String(), "SignatureDoesNotMatch") {
		t.Fatalf("WORKLOAD_PASSTHROUGH STS tampered trailer = %d body=%s, want 403 SignatureDoesNotMatch", stsBadTrailerRR.Code, stsBadTrailerRR.Body.String())
	}
	if orig := stsBadTrailerRR.Header().Get("X-Bridge-Error-Origin"); orig != "bridge-auth" {
		t.Fatalf("X-Bridge-Error-Origin = %q, want bridge-auth", orig)
	}
	if getMissing := doS3Req(hSTSPassthrough, http.MethodGet, "/test-bucket/sts-trailer-bad-sig.txt", nil, nil); getMissing.Code != http.StatusNotFound {
		t.Fatalf("tampered trailer object GetObject = %d, want 404", getMissing.Code)
	}

	// 1b-iv: Tampered/malformed X-Amz-Security-Token -> 403 SignatureDoesNotMatch + uncommitted (404).
	stsBadTokReq := buildTrailerChunkedReq("/test-bucket/sts-trailer-bad-tok.txt", creds.AccessKeyId, creds.SecretAccessKey, "malformed-security-token", trailerPayload, false, false)
	stsBadTokRR := httptest.NewRecorder()
	hSTSPassthrough.ServeHTTP(stsBadTokRR, stsBadTokReq)
	if stsBadTokRR.Code != http.StatusForbidden || !strings.Contains(stsBadTokRR.Body.String(), "SignatureDoesNotMatch") {
		t.Fatalf("WORKLOAD_PASSTHROUGH STS malformed token = %d body=%s, want 403 SignatureDoesNotMatch", stsBadTokRR.Code, stsBadTokRR.Body.String())
	}
	if orig := stsBadTokRR.Header().Get("X-Bridge-Error-Origin"); orig != "bridge-auth" {
		t.Fatalf("X-Bridge-Error-Origin = %q, want bridge-auth", orig)
	}
	if getMissing := doS3Req(hSTSPassthrough, http.MethodGet, "/test-bucket/sts-trailer-bad-tok.txt", nil, nil); getMissing.Code != http.StatusNotFound {
		t.Fatalf("malformed token object GetObject = %d, want 404", getMissing.Code)
	}

	// 2. VERIFIED_HMAC_MAPPING / FEDERATED_PRINCIPAL MUST verify both seed and chunk signatures.
	akid := "AKIAIOSFODNN7EXAMPLE"
	secret := "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
	secrets := auth.NewStaticSecretProvider(&auth.HMACKeyRecord{
		KeyID:  akid,
		Secret: []byte(secret),
		Cloud:  auth.CloudAWS,
	})
	strictVerifier, err := auth.NewSigV4Verifier(auth.SigV4Config{
		Resolver: &auth.CompositeSigV4Resolver{Secrets: secrets},
	})
	if err != nil {
		t.Fatal(err)
	}
	hStrict := NewHandler(HandlerOptions{
		Store:         store,
		SigV4Verifier: strictVerifier,
	})

	hmacCtx := auth.ContextWithPrincipal(context.Background(), &auth.CallerPrincipal{
		AuthMode:    auth.AuthModeVerifiedHMACMapping,
		AccessKeyID: akid,
	})
	// 2a. Valid rolling chunk signatures succeed.
	validReq := buildChunkedReq(hmacCtx, "/test-bucket/hmac-valid.txt", akid, secret, payload, false)
	validRR := httptest.NewRecorder()
	hStrict.ServeHTTP(validRR, validReq)
	if validRR.Code != http.StatusOK {
		t.Fatalf("VERIFIED_HMAC_MAPPING valid aws-chunked PutObject = %d body=%s", validRR.Code, validRR.Body.String())
	}
	hmacGet := doS3Req(hStrict, http.MethodGet, "/test-bucket/hmac-valid.txt", nil, nil)
	if hmacGet.Code != http.StatusOK || !bytes.Equal(hmacGet.Body.Bytes(), payload) {
		t.Fatalf("GetObject after hmac aws-chunked = %d body=%q", hmacGet.Code, hmacGet.Body.String())
	}

	// 2b. Invalid chunk signature is rejected with 403 SignatureDoesNotMatch + bridge-auth.
	badChunkReq := buildChunkedReq(hmacCtx, "/test-bucket/hmac-bad-chunk.txt", akid, secret, payload, true)
	badChunkRR := httptest.NewRecorder()
	hStrict.ServeHTTP(badChunkRR, badChunkReq)
	if badChunkRR.Code != http.StatusForbidden || !strings.Contains(badChunkRR.Body.String(), "SignatureDoesNotMatch") {
		t.Fatalf("VERIFIED_HMAC_MAPPING tampered chunk = %d body=%s, want 403 SignatureDoesNotMatch", badChunkRR.Code, badChunkRR.Body.String())
	}
	if orig := badChunkRR.Header().Get("X-Bridge-Error-Origin"); orig != "bridge-auth" {
		t.Fatalf("X-Bridge-Error-Origin = %q, want bridge-auth", orig)
	}

	// 2c. Unknown AKID / invalid seed signature in FEDERATED_PRINCIPAL is rejected with 403 SignatureDoesNotMatch.
	fedCtx := auth.ContextWithPrincipal(context.Background(), &auth.CallerPrincipal{
		AuthMode:    auth.AuthModeFederatedPrincipal,
		AccessKeyID: "federated-caller",
	})
	badKeyReq := buildChunkedReq(fedCtx, "/test-bucket/fed-bad-key.txt", "test", "test", payload, false)
	badKeyRR := httptest.NewRecorder()
	hStrict.ServeHTTP(badKeyRR, badKeyReq)
	if badKeyRR.Code != http.StatusForbidden || !strings.Contains(badKeyRR.Body.String(), "SignatureDoesNotMatch") {
		t.Fatalf("FEDERATED_PRINCIPAL unknown key = %d body=%s, want 403 SignatureDoesNotMatch", badKeyRR.Code, badKeyRR.Body.String())
	}
	if orig := badKeyRR.Header().Get("X-Bridge-Error-Origin"); orig != "bridge-auth" {
		t.Fatalf("X-Bridge-Error-Origin = %q, want bridge-auth", orig)
	}
}

func TestS3ListObjectsV2StartAfterEncodingTypeAndMaxKeysZero(t *testing.T) {
	h := newTestS3Handler(t)

	keys := []string{
		"a/first.txt",
		"a/second+plus.txt",
		"b/with space.txt",
		"c/📦/résumé.parquet",
		"d/tail.txt",
	}
	for _, k := range keys {
		segs := strings.Split(k, "/")
		for i, s := range segs {
			segs[i] = url.PathEscape(s)
		}
		res := doS3Req(h, http.MethodPut, "/test-bucket/"+strings.Join(segs, "/"), nil, []byte(k))
		if res.Code != http.StatusOK {
			t.Fatalf("PutObject %q = %d body=%s", k, res.Code, res.Body.String())
		}
	}

	// 1. max-keys=0 must return 0 keys and IsTruncated=false (never fallback to 1000).
	zeroRes := doS3Req(h, http.MethodGet, "/test-bucket?list-type=2&max-keys=0", nil, nil)
	if zeroRes.Code != http.StatusOK {
		t.Fatalf("max-keys=0 status = %d body=%s", zeroRes.Code, zeroRes.Body.String())
	}
	var zeroParsed listObjectsV2Result
	if err := xml.Unmarshal(zeroRes.Body.Bytes(), &zeroParsed); err != nil {
		t.Fatalf("unmarshal max-keys=0: %v", err)
	}
	if zeroParsed.MaxKeys != 0 || zeroParsed.KeyCount != 0 || zeroParsed.IsTruncated || len(zeroParsed.Contents) != 0 {
		t.Fatalf("max-keys=0 parsed = %+v, want MaxKeys=0 KeyCount=0 IsTruncated=false", zeroParsed)
	}

	// 2. StartAfter + EncodingType=url + Delimiter="/" + MaxKeys=2 pagination.
	q1 := url.Values{
		"list-type":     {"2"},
		"delimiter":     {"/"},
		"start-after":   {"a"},
		"encoding-type": {"url"},
		"max-keys":      {"2"},
	}
	p1Res := doS3Req(h, http.MethodGet, "/test-bucket?"+q1.Encode(), nil, nil)
	if p1Res.Code != http.StatusOK {
		t.Fatalf("ListObjectsV2 p1 = %d body=%s", p1Res.Code, p1Res.Body.String())
	}
	var p1 listObjectsV2Result
	if err := xml.Unmarshal(p1Res.Body.Bytes(), &p1); err != nil {
		t.Fatalf("unmarshal p1: %v", err)
	}
	if p1.EncodingType != "url" {
		t.Fatalf("EncodingType = %q, want url", p1.EncodingType)
	}
	if p1.StartAfter != "a" {
		t.Fatalf("StartAfter = %q, want a", p1.StartAfter)
	}
	if !p1.IsTruncated || p1.KeyCount != 2 || len(p1.CommonPrefixes) != 2 {
		t.Fatalf("p1 = %+v, want IsTruncated=true KeyCount=2 CommonPrefixes=2", p1)
	}
	if p1.CommonPrefixes[0].Prefix != "a%2F" || p1.CommonPrefixes[1].Prefix != "b%2F" {
		t.Fatalf("p1 CommonPrefixes = %+v, want [a%%2F b%%2F]", p1.CommonPrefixes)
	}

	// 2b. StartAfter matching a CommonPrefix ("a/") with Delimiter="/" must NOT leak "a/" in CommonPrefixes.
	qDelimSA := url.Values{
		"list-type":   {"2"},
		"delimiter":   {"/"},
		"start-after": {"a/"},
	}
	delimSARes := doS3Req(h, http.MethodGet, "/test-bucket?"+qDelimSA.Encode(), nil, nil)
	if delimSARes.Code != http.StatusOK {
		t.Fatalf("ListObjectsV2 delimiter+start-after=a/ = %d body=%s", delimSARes.Code, delimSARes.Body.String())
	}
	var delimSA listObjectsV2Result
	if err := xml.Unmarshal(delimSARes.Body.Bytes(), &delimSA); err != nil {
		t.Fatalf("unmarshal delimSA: %v", err)
	}
	if len(delimSA.CommonPrefixes) != 3 || delimSA.CommonPrefixes[0].Prefix != "b/" {
		t.Fatalf("delimiter=/&start-after=a/ CommonPrefixes = %+v, want [b/ c/ d/] without a/", delimSA.CommonPrefixes)
	}

	// Page 2 with ContinuationToken.
	q2 := url.Values{
		"list-type":          {"2"},
		"delimiter":          {"/"},
		"encoding-type":      {"url"},
		"max-keys":           {"10"},
		"continuation-token": {p1.NextContinuationToken},
	}
	p2Res := doS3Req(h, http.MethodGet, "/test-bucket?"+q2.Encode(), nil, nil)
	if p2Res.Code != http.StatusOK {
		t.Fatalf("ListObjectsV2 p2 = %d body=%s", p2Res.Code, p2Res.Body.String())
	}
	var p2 listObjectsV2Result
	if err := xml.Unmarshal(p2Res.Body.Bytes(), &p2); err != nil {
		t.Fatalf("unmarshal p2: %v", err)
	}
	if p2.IsTruncated || len(p2.CommonPrefixes) != 2 {
		t.Fatalf("p2 = %+v, want IsTruncated=false CommonPrefixes=2", p2)
	}

	// 3. EncodingType=url encodes spaces, '+', and non-BMP UTF-8 in Contents[].Key losslessly.
	qFlat := url.Values{
		"list-type":     {"2"},
		"encoding-type": {"url"},
		"start-after":   {"a/first.txt"},
	}
	flatRes := doS3Req(h, http.MethodGet, "/test-bucket?"+qFlat.Encode(), nil, nil)
	if flatRes.Code != http.StatusOK {
		t.Fatalf("ListObjectsV2 flat = %d body=%s", flatRes.Code, flatRes.Body.String())
	}
	var flat listObjectsV2Result
	if err := xml.Unmarshal(flatRes.Body.Bytes(), &flat); err != nil {
		t.Fatalf("unmarshal flat: %v", err)
	}
	if len(flat.Contents) != 4 {
		t.Fatalf("flat Contents len = %d, want 4", len(flat.Contents))
	}
	var decoded []string
	for _, c := range flat.Contents {
		u, uerr := url.PathUnescape(c.Key)
		if uerr != nil {
			t.Fatalf("PathUnescape(%q): %v", c.Key, uerr)
		}
		decoded = append(decoded, u)
	}
	want := []string{"a/second+plus.txt", "b/with space.txt", "c/📦/résumé.parquet", "d/tail.txt"}
	for i := range want {
		if decoded[i] != want[i] {
			t.Fatalf("decoded[%d] = %q, want %q (raw=%q)", i, decoded[i], want[i], flat.Contents[i].Key)
		}
	}
}

func TestS3RFC9110ConditionalsGetHeadPutCopyAndRange416(t *testing.T) {
	store := gcsstore.NewMemoryBackend()
	if _, err := store.CreateBucket(context.Background(), "test-bucket", false); err != nil {
		t.Fatal(err)
	}
	h := NewHandler(HandlerOptions{Store: store})

	payload := []byte("0123456789abcdef")
	put := doS3Req(h, http.MethodPut, "/test-bucket/item.txt", nil, payload)
	if put.Code != http.StatusOK {
		t.Fatalf("PutObject = %d", put.Code)
	}
	etag := put.Header().Get("ETag")
	getHdr := doS3Req(h, http.MethodHead, "/test-bucket/item.txt", nil, nil)
	if getHdr.Code != http.StatusOK {
		t.Fatalf("HeadObject = %d", getHdr.Code)
	}
	lastModStr := getHdr.Header().Get("Last-Modified")
	lastModTime, err := http.ParseTime(lastModStr)
	if err != nil {
		t.Fatalf("ParseTime(%q): %v", lastModStr, err)
	}
	pastStr := lastModTime.Add(-10 * time.Second).UTC().Format(http.TimeFormat)
	futureStr := lastModTime.Add(10 * time.Second).UTC().Format(http.TimeFormat)

	// RFC 9110 precedence across GET and HEAD (without Range!):
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		// 1. Failing If-Match beats matching If-None-Match -> 412
		if r := doS3Req(h, method, "/test-bucket/item.txt", map[string]string{
			"If-Match":      `"wrong1", "wrong2"`,
			"If-None-Match": etag,
		}, nil); r.Code != http.StatusPreconditionFailed {
			t.Fatalf("%s failing If-Match + If-None-Match = %d, want 412", method, r.Code)
		}
		// 2. Matching multi-ETag If-Match overrides failing If-Unmodified-Since -> 200
		if r := doS3Req(h, method, "/test-bucket/item.txt", map[string]string{
			"If-Match":            `"wrong1", ` + etag,
			"If-Unmodified-Since": pastStr,
		}, nil); r.Code != http.StatusOK {
			t.Fatalf("%s matching multi If-Match + past If-Unmodified-Since = %d, want 200", method, r.Code)
		}
		// 3. Failing If-Unmodified-Since beats matching If-None-Match -> 412
		if r := doS3Req(h, method, "/test-bucket/item.txt", map[string]string{
			"If-Unmodified-Since": pastStr,
			"If-None-Match":       etag,
		}, nil); r.Code != http.StatusPreconditionFailed {
			t.Fatalf("%s failing If-Unmodified-Since + If-None-Match = %d, want 412", method, r.Code)
		}
		// 4. Non-matching If-None-Match overrides If-Modified-Since -> 200
		if r := doS3Req(h, method, "/test-bucket/item.txt", map[string]string{
			"If-None-Match":     `"wrong1", "wrong2"`,
			"If-Modified-Since": futureStr,
		}, nil); r.Code != http.StatusOK {
			t.Fatalf("%s non-matching If-None-Match + future If-Modified-Since = %d, want 200", method, r.Code)
		}
		// 5. Matching multi-ETag If-None-Match -> 304
		if r := doS3Req(h, method, "/test-bucket/item.txt", map[string]string{
			"If-None-Match": `"wrong1", ` + etag,
		}, nil); r.Code != http.StatusNotModified {
			t.Fatalf("%s matching multi If-None-Match = %d, want 304", method, r.Code)
		}
		// 6. If-Modified-Since equal to Last-Modified -> 304
		if r := doS3Req(h, method, "/test-bucket/item.txt", map[string]string{
			"If-Modified-Since": lastModStr,
		}, nil); r.Code != http.StatusNotModified {
			t.Fatalf("%s If-Modified-Since == Last-Modified = %d, want 304", method, r.Code)
		}
	}

	// PutObject conditionals: If-Unmodified-Since past -> 412; If-Match multi -> 200.
	if r := doS3Req(h, http.MethodPut, "/test-bucket/item.txt", map[string]string{
		"If-Unmodified-Since": pastStr,
	}, []byte("nope")); r.Code != http.StatusPreconditionFailed {
		t.Fatalf("PutObject past If-Unmodified-Since = %d, want 412", r.Code)
	}
	if r := doS3Req(h, http.MethodPut, "/test-bucket/item.txt", map[string]string{
		"If-Match": `"other", ` + etag,
	}, payload); r.Code != http.StatusOK {
		t.Fatalf("PutObject matching multi If-Match = %d, want 200", r.Code)
	}

	// CopyObject source conditionals.
	if r := doS3Req(h, http.MethodPut, "/test-bucket/copy-fail.txt", map[string]string{
		"x-amz-copy-source":          "/test-bucket/item.txt",
		"x-amz-copy-source-if-match": `"wrong"`,
	}, nil); r.Code != http.StatusPreconditionFailed {
		t.Fatalf("CopyObject bad source If-Match = %d, want 412", r.Code)
	}
	if r := doS3Req(h, http.MethodPut, "/test-bucket/copy-fail2.txt", map[string]string{
		"x-amz-copy-source":               "/test-bucket/item.txt",
		"x-amz-copy-source-if-none-match": etag,
	}, nil); r.Code != http.StatusPreconditionFailed {
		t.Fatalf("CopyObject matching source If-None-Match = %d, want 412", r.Code)
	}
	if r := doS3Req(h, http.MethodPut, "/test-bucket/copy-fail3.txt", map[string]string{
		"x-amz-copy-source":                   "/test-bucket/item.txt",
		"x-amz-copy-source-if-modified-since": futureStr,
	}, nil); r.Code != http.StatusPreconditionFailed {
		t.Fatalf("CopyObject future source If-Modified-Since = %d, want 412", r.Code)
	}
	if r := doS3Req(h, http.MethodPut, "/test-bucket/copy-ok.txt", map[string]string{
		"x-amz-copy-source":                     "/test-bucket/item.txt",
		"x-amz-copy-source-if-match":            `"wrong", ` + etag,
		"x-amz-copy-source-if-unmodified-since": pastStr,
	}, nil); r.Code != http.StatusOK {
		t.Fatalf("CopyObject matching If-Match overriding If-Unmodified-Since = %d, want 200 body=%s", r.Code, r.Body.String())
	}

	// 416 InvalidRange must include Content-Range: bytes */<total> for both out-of-bounds and invalid syntax.
	for _, rng := range []string{"bytes=999999-1000000", "bytes=0-1, 4-5"} {
		r := doS3Req(h, http.MethodGet, "/test-bucket/item.txt", map[string]string{"Range": rng}, nil)
		if r.Code != http.StatusRequestedRangeNotSatisfiable {
			t.Fatalf("Range %q = %d, want 416", rng, r.Code)
		}
		if gotCR := r.Header().Get("Content-Range"); gotCR != "bytes */16" {
			t.Fatalf("Range %q Content-Range = %q, want bytes */16", rng, gotCR)
		}
	}
}

func TestS3PutObjectTaggingPreservesNativeGCSMetadata(t *testing.T) {
	store := gcsstore.NewMemoryBackend()
	if _, err := store.CreateBucket(context.Background(), "test-bucket", false); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PutObject(context.Background(), gcsstore.PutObjectInput{
		Bucket: "test-bucket",
		Name:   "native.bin",
		Body:   bytes.NewReader([]byte("native-data")),
		Metadata: map[string]string{
			"native_owner":        "ml-pipeline",
			"native_vector_score": "0.97",
		},
	}); err != nil {
		t.Fatal(err)
	}
	h := NewHandler(HandlerOptions{Store: store})

	putTag := doS3Req(h, http.MethodPut, "/test-bucket/native.bin?tagging", nil,
		[]byte(`<Tagging><TagSet><Tag><Key>env</Key><Value>prod</Value></Tag></TagSet></Tagging>`))
	if putTag.Code != http.StatusOK {
		t.Fatalf("PutObjectTagging = %d body=%s", putTag.Code, putTag.Body.String())
	}

	meta, err := store.HeadObject(context.Background(), "test-bucket", "native.bin", "")
	if err != nil {
		t.Fatal(err)
	}
	if meta.Metadata["native_owner"] != "ml-pipeline" || meta.Metadata["native_vector_score"] != "0.97" {
		t.Fatalf("PutObjectTagging clobbered custom metadata: %+v", meta.Metadata)
	}
	if meta.Tags["env"] != "prod" {
		t.Fatalf("PutObjectTagging tags = %+v, want env=prod", meta.Tags)
	}

	delTag := doS3Req(h, http.MethodDelete, "/test-bucket/native.bin?tagging", nil, nil)
	if delTag.Code != http.StatusNoContent {
		t.Fatalf("DeleteObjectTagging = %d", delTag.Code)
	}
	meta2, err := store.HeadObject(context.Background(), "test-bucket", "native.bin", "")
	if err != nil {
		t.Fatal(err)
	}
	if meta2.Metadata["native_owner"] != "ml-pipeline" || meta2.Metadata["native_vector_score"] != "0.97" {
		t.Fatalf("DeleteObjectTagging clobbered custom metadata: %+v", meta2.Metadata)
	}
}

func TestS3CopyObjectPercentEncodedKey(t *testing.T) {
	h := newTestS3Handler(t)
	payload := []byte("percent-encoded-key-payload")

	// Put object whose literal key is "special/pct%20val.txt" (sent URL-escaped as %2520).
	put := doS3Req(h, http.MethodPut, "/test-bucket/special/pct%2520val.txt", nil, payload)
	if put.Code != http.StatusOK {
		t.Fatalf("PutObject special/pct%%20val.txt = %d body=%s", put.Code, put.Body.String())
	}
	verID := put.Header().Get("x-amz-version-id")

	// CopyObject with x-amz-copy-source="/test-bucket/special/pct%2520val.txt" must NOT double-unescape!
	cp := doS3Req(h, http.MethodPut, "/test-bucket/dst-pct.txt", map[string]string{
		"x-amz-copy-source": "/test-bucket/special/pct%2520val.txt",
	}, nil)
	if cp.Code != http.StatusOK {
		t.Fatalf("CopyObject pct%%2520val.txt = %d body=%s", cp.Code, cp.Body.String())
	}
	got := doS3Req(h, http.MethodGet, "/test-bucket/dst-pct.txt", nil, nil)
	if got.Code != http.StatusOK || !bytes.Equal(got.Body.Bytes(), payload) {
		t.Fatalf("GetObject dst-pct.txt = (%d, %q), want %q", got.Code, got.Body.String(), string(payload))
	}

	// Also verify versionId query parameter + full URL copy source preserve single unescaping.
	cpVer := doS3Req(h, http.MethodPut, "/test-bucket/dst-pct-ver.txt", map[string]string{
		"x-amz-copy-source": fmt.Sprintf("http://127.0.0.1:8090/test-bucket/special/pct%%2520val.txt?versionId=%s", url.QueryEscape(verID)),
	}, nil)
	if cpVer.Code != http.StatusOK {
		t.Fatalf("CopyObject with versionId = %d body=%s", cpVer.Code, cpVer.Body.String())
	}
	gotVer := doS3Req(h, http.MethodGet, "/test-bucket/dst-pct-ver.txt", nil, nil)
	if gotVer.Code != http.StatusOK || !bytes.Equal(gotVer.Body.Bytes(), payload) {
		t.Fatalf("GetObject dst-pct-ver.txt = (%d, %q), want %q", gotVer.Code, gotVer.Body.String(), string(payload))
	}
}

func TestS3RangeGet206OmitsFullObjectChecksums(t *testing.T) {
	h := newTestS3Handler(t)
	payload := []byte("0123456789abcdef-range-checksum-test")
	wantCRC32 := protocol.ChecksumCRC32Base64(payload)

	put := doS3Req(h, http.MethodPut, "/test-bucket/ranged.bin", map[string]string{
		"x-amz-sdk-checksum-algorithm": "CRC32",
		"x-amz-checksum-crc32":         wantCRC32,
	}, payload)
	if put.Code != http.StatusOK {
		t.Fatalf("PutObject = %d body=%s", put.Code, put.Body.String())
	}
	if got := put.Header().Get("X-Amz-Checksum-Crc32"); got != wantCRC32 {
		t.Fatalf("PutObject X-Amz-Checksum-Crc32 = %q, want %q", got, wantCRC32)
	}

	// Full 200 OK GET (with ChecksumMode=ENABLED) and 200 OK HEAD preserve full-object checksums.
	getFull := doS3Req(h, http.MethodGet, "/test-bucket/ranged.bin", map[string]string{
		"x-amz-checksum-mode": "ENABLED",
	}, nil)
	if getFull.Code != http.StatusOK {
		t.Fatalf("full GET = %d body=%s", getFull.Code, getFull.Body.String())
	}
	if got := getFull.Header().Get("X-Amz-Checksum-Crc32"); got != wantCRC32 {
		t.Fatalf("full GET X-Amz-Checksum-Crc32 = %q, want %q", got, wantCRC32)
	}
	if gotType := getFull.Header().Get("X-Amz-Checksum-Type"); gotType != "FULL_OBJECT" {
		t.Fatalf("full GET X-Amz-Checksum-Type = %q, want FULL_OBJECT", gotType)
	}

	headFull := doS3Req(h, http.MethodHead, "/test-bucket/ranged.bin", map[string]string{
		"x-amz-checksum-mode": "ENABLED",
	}, nil)
	if headFull.Code != http.StatusOK {
		t.Fatalf("full HEAD = %d", headFull.Code)
	}
	if got := headFull.Header().Get("X-Amz-Checksum-Crc32"); got != wantCRC32 {
		t.Fatalf("full HEAD X-Amz-Checksum-Crc32 = %q, want %q", got, wantCRC32)
	}

	// Ranged 206 Partial Content GET and HEAD MUST omit all x-amz-checksum-* and x-amz-checksum-type headers.
	checksumHdrs := []string{
		"X-Amz-Checksum-Crc32",
		"X-Amz-Checksum-Crc32c",
		"X-Amz-Checksum-Crc64nvme",
		"X-Amz-Checksum-Sha1",
		"X-Amz-Checksum-Sha256",
		"X-Amz-Checksum-Type",
	}
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		for _, mode := range []string{"", "ENABLED"} {
			hdrs := map[string]string{"Range": "bytes=0-0"}
			if mode != "" {
				hdrs["x-amz-checksum-mode"] = mode
			}
			res := doS3Req(h, method, "/test-bucket/ranged.bin", hdrs, nil)
			if res.Code != http.StatusPartialContent {
				t.Fatalf("%s Range=bytes=0-0 mode=%q = %d, want 206 body=%s", method, mode, res.Code, res.Body.String())
			}
			wantCR := fmt.Sprintf("bytes 0-0/%d", len(payload))
			if gotCR := res.Header().Get("Content-Range"); gotCR != wantCR {
				t.Fatalf("%s Range=bytes=0-0 Content-Range = %q, want %q", method, gotCR, wantCR)
			}
			if method == http.MethodGet && !bytes.Equal(res.Body.Bytes(), payload[:1]) {
				t.Fatalf("GET Range=bytes=0-0 body = %q, want %q", res.Body.Bytes(), payload[:1])
			}
			for _, ch := range checksumHdrs {
				if v := res.Header().Get(ch); v != "" {
					t.Fatalf("%s 206 Partial Content (mode=%q) unexpectedly emitted %s=%q", method, mode, ch, v)
				}
			}
		}
	}
}

type failingS3Store struct {
	gcsstore.Backend
	putErr error
}

func (f *failingS3Store) PutObject(_ context.Context, _ gcsstore.PutObjectInput) (gcsstore.ObjectMetadata, error) {
	return gcsstore.ObjectMetadata{}, f.putErr
}

func TestS3WriteStoreErrLogsAccessDeniedAndInternal(t *testing.T) {
	var logBuf bytes.Buffer
	prevLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, nil)))
	t.Cleanup(func() { slog.SetDefault(prevLogger) })

	mem := gcsstore.NewMemoryBackend()
	if _, err := mem.CreateBucket(context.Background(), "test-bucket", true); err != nil {
		t.Fatal(err)
	}
	stub := &failingS3Store{
		Backend: mem,
		putErr:  fmt.Errorf("%w: {\"error\":{\"code\":403,\"message\":\"storage.objects.update denied\"}}", gcsstore.ErrAccessDenied),
	}
	h := NewHandler(HandlerOptions{Store: stub})

	rrDenied := doS3Req(h, http.MethodPut, "/test-bucket/denied.txt", nil, []byte("hello"))
	if rrDenied.Code != http.StatusForbidden {
		t.Fatalf("ErrAccessDenied status = %d, want 403 (body=%s)", rrDenied.Code, rrDenied.Body.String())
	}
	if got := rrDenied.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginGCPIAM) {
		t.Fatalf("X-Bridge-Error-Origin = %q, want %q", got, errmap.OriginGCPIAM)
	}
	if !strings.Contains(logBuf.String(), "storage.objects.update denied") {
		t.Fatalf("expected slog.Warn to log ErrAccessDenied detail, got %q", logBuf.String())
	}

	logBuf.Reset()
	stub.putErr = errors.New("unexpected gcs 502 upstream gateway error")
	rrInt := doS3Req(h, http.MethodPut, "/test-bucket/internal.txt", nil, []byte("hello"))
	if rrInt.Code != http.StatusInternalServerError {
		t.Fatalf("default error status = %d, want 500 (body=%s)", rrInt.Code, rrInt.Body.String())
	}
	if !strings.Contains(logBuf.String(), "unexpected gcs 502 upstream gateway error") {
		t.Fatalf("expected slog.Warn to log internal error detail, got %q", logBuf.String())
	}
}

func TestS3StorageClassMappingWithLiveGCSMock(t *testing.T) {
	type storedObj struct {
		body         []byte
		contentType  string
		storageClass string
		generation   int64
		metagen      int64
		metadata     map[string]string
	}
	var (
		mu      sync.Mutex
		objects = map[string]*storedObj{}
		genSeq  int64
	)
	validGCSClasses := map[string]bool{
		"STANDARD":                     true,
		"MULTI_REGIONAL":               true,
		"REGIONAL":                     true,
		"NEARLINE":                     true,
		"COLDLINE":                     true,
		"ARCHIVE":                      true,
		"DURABLE_REDUCED_AVAILABILITY": true,
	}

	gcsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		switch {
		case p == "/storage/v1/b/test-bucket" && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "test-bucket", "timeCreated": "2026-01-01T00:00:00Z"})

		case p == "/upload/storage/v1/b/test-bucket/o" && r.Method == http.MethodPost:
			if r.URL.Query().Get("uploadType") != "multipart" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			mr := multipart.NewReader(r.Body, params["boundary"])
			metaPart, err := mr.NextPart()
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			var metaDoc struct {
				Name         string            `json:"name"`
				ContentType  string            `json:"contentType"`
				StorageClass string            `json:"storageClass"`
				Metadata     map[string]string `json:"metadata"`
			}
			if err := json.NewDecoder(metaPart).Decode(&metaDoc); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_ = metaPart.Close()
			sc := metaDoc.StorageClass
			if sc == "" {
				sc = "STANDARD"
			}
			if !validGCSClasses[sc] {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = fmt.Fprintf(w, `{"error":{"code":400,"message":"Invalid storageClass %q"}}`, sc)
				return
			}
			dataPart, err := mr.NextPart()
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			body, _ := io.ReadAll(dataPart)
			_ = dataPart.Close()

			mu.Lock()
			genSeq++
			gen := 1000 + genSeq
			objects[metaDoc.Name] = &storedObj{
				body:         body,
				contentType:  metaDoc.ContentType,
				storageClass: sc,
				generation:   gen,
				metagen:      1,
				metadata:     metaDoc.Metadata,
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "test-bucket",
				"name":           metaDoc.Name,
				"generation":     fmt.Sprintf("%d", gen),
				"metageneration": "1",
				"size":           fmt.Sprintf("%d", len(body)),
				"contentType":    metaDoc.ContentType,
				"storageClass":   sc,
				"metadata":       metaDoc.Metadata,
			})

		case strings.HasPrefix(p, "/storage/v1/b/test-bucket/o/") && strings.HasSuffix(p, "/compose") && r.Method == http.MethodPost:
			destNameEsc := strings.TrimSuffix(strings.TrimPrefix(p, "/storage/v1/b/test-bucket/o/"), "/compose")
			destName, _ := url.PathUnescape(destNameEsc)
			var req struct {
				SourceObjects []struct {
					Name string `json:"name"`
				} `json:"sourceObjects"`
				Destination struct {
					ContentType  string `json:"contentType"`
					StorageClass string `json:"storageClass"`
				} `json:"destination"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			sc := req.Destination.StorageClass
			if sc == "" {
				sc = "STANDARD"
			}
			if !validGCSClasses[sc] {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = fmt.Fprintf(w, `{"error":{"code":400,"message":"Invalid compose storageClass %q"}}`, sc)
				return
			}
			var combined bytes.Buffer
			mu.Lock()
			for _, src := range req.SourceObjects {
				if obj, ok := objects[src.Name]; ok {
					combined.Write(obj.body)
				}
			}
			genSeq++
			gen := 1000 + genSeq
			objects[destName] = &storedObj{
				body:         combined.Bytes(),
				contentType:  req.Destination.ContentType,
				storageClass: sc,
				generation:   gen,
				metagen:      1,
				metadata:     map[string]string{},
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "test-bucket",
				"name":           destName,
				"generation":     fmt.Sprintf("%d", gen),
				"metageneration": "1",
				"size":           fmt.Sprintf("%d", combined.Len()),
				"contentType":    req.Destination.ContentType,
				"storageClass":   sc,
			})

		case strings.HasPrefix(p, "/storage/v1/b/test-bucket/o/") && r.Method == http.MethodPatch:
			nameEsc := strings.TrimPrefix(p, "/storage/v1/b/test-bucket/o/")
			name, _ := url.PathUnescape(nameEsc)
			var patch struct {
				Metadata map[string]*string `json:"metadata"`
			}
			_ = json.NewDecoder(r.Body).Decode(&patch)
			mu.Lock()
			obj, ok := objects[name]
			if ok {
				if obj.metadata == nil {
					obj.metadata = map[string]string{}
				}
				for k, v := range patch.Metadata {
					if v == nil {
						delete(obj.metadata, k)
					} else {
						obj.metadata[k] = *v
					}
				}
				obj.metagen++
			}
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "test-bucket",
				"name":           name,
				"generation":     fmt.Sprintf("%d", obj.generation),
				"metageneration": fmt.Sprintf("%d", obj.metagen),
				"size":           fmt.Sprintf("%d", len(obj.body)),
				"contentType":    obj.contentType,
				"storageClass":   obj.storageClass,
				"metadata":       obj.metadata,
			})

		case p == "/storage/v1/b/test-bucket/o" && r.Method == http.MethodGet:
			mu.Lock()
			var items []map[string]any
			for name, obj := range objects {
				items = append(items, map[string]any{
					"bucket":         "test-bucket",
					"name":           name,
					"generation":     fmt.Sprintf("%d", obj.generation),
					"metageneration": fmt.Sprintf("%d", obj.metagen),
					"size":           fmt.Sprintf("%d", len(obj.body)),
					"contentType":    obj.contentType,
					"storageClass":   obj.storageClass,
					"metadata":       obj.metadata,
				})
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"kind": "storage#objects", "items": items})

		case strings.HasPrefix(p, "/storage/v1/b/test-bucket/o/") && r.Method == http.MethodGet:
			nameEsc := strings.TrimPrefix(p, "/storage/v1/b/test-bucket/o/")
			name, _ := url.PathUnescape(nameEsc)
			mu.Lock()
			obj, ok := objects[name]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if r.URL.Query().Get("alt") == "media" {
				w.Header().Set("Content-Type", obj.contentType)
				_, _ = w.Write(obj.body)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "test-bucket",
				"name":           name,
				"generation":     fmt.Sprintf("%d", obj.generation),
				"metageneration": fmt.Sprintf("%d", obj.metagen),
				"size":           fmt.Sprintf("%d", len(obj.body)),
				"contentType":    obj.contentType,
				"storageClass":   obj.storageClass,
				"metadata":       obj.metadata,
			})

		case strings.HasPrefix(p, "/storage/v1/b/test-bucket/o/") && r.Method == http.MethodDelete:
			nameEsc := strings.TrimPrefix(p, "/storage/v1/b/test-bucket/o/")
			name, _ := url.PathUnescape(nameEsc)
			mu.Lock()
			delete(objects, name)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer gcsSrv.Close()

	store := gcsstore.NewHTTPEmulatorBackend(gcsSrv.URL, "test-proj", nil)
	h := NewHandler(HandlerOptions{Store: store})

	cases := []struct {
		key      string
		s3Header string
		wantGCS  string
		wantS3   string
	}{
		{key: "k-empty.bin", s3Header: "", wantGCS: "STANDARD", wantS3: "STANDARD"},
		{key: "k-std.bin", s3Header: "STANDARD", wantGCS: "STANDARD", wantS3: "STANDARD"},
		{key: "k-rr.bin", s3Header: "REDUCED_REDUNDANCY", wantGCS: "STANDARD", wantS3: "REDUCED_REDUNDANCY"},
		{key: "k-it.bin", s3Header: "INTELLIGENT_TIERING", wantGCS: "STANDARD", wantS3: "INTELLIGENT_TIERING"},
		{key: "k-eoz.bin", s3Header: "EXPRESS_ONEZONE", wantGCS: "STANDARD", wantS3: "EXPRESS_ONEZONE"},
		{key: "k-sia.bin", s3Header: "STANDARD_IA", wantGCS: "NEARLINE", wantS3: "STANDARD_IA"},
		{key: "k-ozia.bin", s3Header: "ONEZONE_IA", wantGCS: "NEARLINE", wantS3: "ONEZONE_IA"},
		{key: "k-gir.bin", s3Header: "GLACIER_IR", wantGCS: "COLDLINE", wantS3: "GLACIER_IR"},
		{key: "k-glacier.bin", s3Header: "GLACIER", wantGCS: "ARCHIVE", wantS3: "GLACIER"},
		{key: "k-deep.bin", s3Header: "DEEP_ARCHIVE", wantGCS: "ARCHIVE", wantS3: "DEEP_ARCHIVE"},
		{key: "k-gcs-near.bin", s3Header: "NEARLINE", wantGCS: "NEARLINE", wantS3: "STANDARD_IA"},
		{key: "k-unknown.bin", s3Header: "FUTURE_TIER", wantGCS: "STANDARD", wantS3: "STANDARD"},
	}

	for _, tc := range cases {
		hdrs := map[string]string{"x-amz-meta-owner": "alice"}
		if tc.s3Header != "" {
			hdrs["x-amz-storage-class"] = tc.s3Header
		}
		put := doS3Req(h, http.MethodPut, "/test-bucket/"+tc.key, hdrs, []byte("payload-"+tc.key))
		if put.Code != http.StatusOK {
			t.Fatalf("PutObject %s (%q) = %d body=%s", tc.key, tc.s3Header, put.Code, put.Body.String())
		}
		mu.Lock()
		gotObj := objects[tc.key]
		mu.Unlock()
		if gotObj == nil || gotObj.storageClass != tc.wantGCS {
			t.Fatalf("PutObject %s stored GCS storageClass = %v, want %q", tc.key, gotObj, tc.wantGCS)
		}

		head := doS3Req(h, http.MethodHead, "/test-bucket/"+tc.key, nil, nil)
		if head.Code != http.StatusOK {
			t.Fatalf("HeadObject %s = %d", tc.key, head.Code)
		}
		gotHdr := head.Header().Get("X-Amz-Storage-Class")
		if tc.wantS3 == "STANDARD" {
			if gotHdr != "" {
				t.Fatalf("HeadObject %s unexpectedly emitted X-Amz-Storage-Class=%q for STANDARD", tc.key, gotHdr)
			}
		} else if gotHdr != tc.wantS3 {
			t.Fatalf("HeadObject %s X-Amz-Storage-Class = %q, want %q", tc.key, gotHdr, tc.wantS3)
		}
		if leak := head.Header().Get("X-Amz-Meta-_bridge_s3_sc"); leak != "" {
			t.Fatalf("HeadObject %s leaked internal metadata key: %q", tc.key, leak)
		}
	}

	// Verify ListObjectsV2 returns expected S3 StorageClass values.
	listRes := doS3Req(h, http.MethodGet, "/test-bucket?list-type=2", nil, nil)
	if listRes.Code != http.StatusOK {
		t.Fatalf("ListObjectsV2 = %d body=%s", listRes.Code, listRes.Body.String())
	}
	var listed listObjectsV2Result
	if err := xml.Unmarshal(listRes.Body.Bytes(), &listed); err != nil {
		t.Fatalf("unmarshal ListObjectsV2: %v", err)
	}
	listedSC := map[string]string{}
	for _, c := range listed.Contents {
		listedSC[c.Key] = c.StorageClass
	}
	for _, tc := range cases {
		if listedSC[tc.key] != tc.wantS3 {
			t.Fatalf("ListObjectsV2 %s StorageClass = %q, want %q", tc.key, listedSC[tc.key], tc.wantS3)
		}
	}

	// CopyObject preserving GLACIER when x-amz-storage-class is omitted, and changing to STANDARD_IA when specified.
	cpKeep := doS3Req(h, http.MethodPut, "/test-bucket/copied-keep.bin", map[string]string{
		"x-amz-copy-source": "/test-bucket/k-glacier.bin",
	}, nil)
	if cpKeep.Code != http.StatusOK {
		t.Fatalf("CopyObject keep = %d body=%s", cpKeep.Code, cpKeep.Body.String())
	}
	mu.Lock()
	cpKeepGCS := objects["copied-keep.bin"].storageClass
	mu.Unlock()
	if cpKeepGCS != "ARCHIVE" {
		t.Fatalf("CopyObject keep GCS storageClass = %q, want ARCHIVE", cpKeepGCS)
	}
	headKeep := doS3Req(h, http.MethodHead, "/test-bucket/copied-keep.bin", nil, nil)
	if headKeep.Header().Get("X-Amz-Storage-Class") != "GLACIER" {
		t.Fatalf("CopyObject keep HeadObject X-Amz-Storage-Class = %q, want GLACIER", headKeep.Header().Get("X-Amz-Storage-Class"))
	}

	cpChange := doS3Req(h, http.MethodPut, "/test-bucket/copied-change.bin", map[string]string{
		"x-amz-copy-source":   "/test-bucket/k-glacier.bin",
		"x-amz-storage-class": "STANDARD_IA",
	}, nil)
	if cpChange.Code != http.StatusOK {
		t.Fatalf("CopyObject change = %d body=%s", cpChange.Code, cpChange.Body.String())
	}
	mu.Lock()
	cpChangeGCS := objects["copied-change.bin"].storageClass
	mu.Unlock()
	if cpChangeGCS != "NEARLINE" {
		t.Fatalf("CopyObject change GCS storageClass = %q, want NEARLINE", cpChangeGCS)
	}
	headChange := doS3Req(h, http.MethodHead, "/test-bucket/copied-change.bin", nil, nil)
	if headChange.Header().Get("X-Amz-Storage-Class") != "STANDARD_IA" {
		t.Fatalf("CopyObject change HeadObject X-Amz-Storage-Class = %q, want STANDARD_IA", headChange.Header().Get("X-Amz-Storage-Class"))
	}

	// Multipart upload with x-amz-storage-class: DEEP_ARCHIVE sends ARCHIVE to GCS compose and returns DEEP_ARCHIVE on HeadObject.
	initRes := doS3Req(h, http.MethodPost, "/test-bucket/mpu-archive.bin?uploads", map[string]string{
		"x-amz-storage-class": "DEEP_ARCHIVE",
	}, nil)
	if initRes.Code != http.StatusOK {
		t.Fatalf("CreateMultipartUpload = %d body=%s", initRes.Code, initRes.Body.String())
	}
	_, after, _ := strings.Cut(initRes.Body.String(), "<UploadId>")
	uid, _, _ := strings.Cut(after, "</UploadId>")
	p1 := doS3Req(h, http.MethodPut, fmt.Sprintf("/test-bucket/mpu-archive.bin?partNumber=1&uploadId=%s", uid), nil, []byte("part-1"))
	if p1.Code != http.StatusOK {
		t.Fatalf("UploadPart 1 = %d", p1.Code)
	}
	compXML := fmt.Sprintf(`<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>%s</ETag></Part></CompleteMultipartUpload>`, p1.Header().Get("ETag"))
	compRes := doS3Req(h, http.MethodPost, "/test-bucket/mpu-archive.bin?uploadId="+uid, nil, []byte(compXML))
	if compRes.Code != http.StatusOK {
		t.Fatalf("CompleteMultipartUpload = %d body=%s", compRes.Code, compRes.Body.String())
	}
	mu.Lock()
	mpuGCS := objects["mpu-archive.bin"].storageClass
	mu.Unlock()
	if mpuGCS != "ARCHIVE" {
		t.Fatalf("CompleteMultipartUpload GCS storageClass = %q, want ARCHIVE", mpuGCS)
	}
	headMPU := doS3Req(h, http.MethodHead, "/test-bucket/mpu-archive.bin", nil, nil)
	if headMPU.Header().Get("X-Amz-Storage-Class") != "DEEP_ARCHIVE" {
		t.Fatalf("CompleteMultipartUpload HeadObject X-Amz-Storage-Class = %q, want DEEP_ARCHIVE", headMPU.Header().Get("X-Amz-Storage-Class"))
	}
}
