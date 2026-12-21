package auth

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestSigV4FixesNonS3PresignPercent2FMultiline(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	secrets := NewStaticSecretProvider(&HMACKeyRecord{
		KeyID:  "AKIDFIXTEST",
		Secret: []byte("secret-fix-test-key-material"),
		Cloud:  CloudAWS,
	})
	defer secrets.Close()

	verifier, err := NewSigV4Verifier(SigV4Config{
		Resolver: &CompositeSigV4Resolver{
			Secrets: secrets,
			Clock:   func() time.Time { return now },
		},
		Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewSigV4Verifier: %v", err)
	}

	// 1. Non-S3 presigned request hashes payload instead of UNSIGNED-PAYLOAD.
	reqBody := []byte(`{"Action":"SendMessage"}`)
	ns3Pre := httptest.NewRequest(http.MethodPost, "https://sqs.us-east-1.amazonaws.com/123/myqueue", bytes.NewReader(reqBody))
	PresignAWSV4Request(ns3Pre, "AKIDFIXTEST", "secret-fix-test-key-material", "", "us-east-1", "sqs", 300, now)
	res, err := verifier.VerifyRequest(context.Background(), ns3Pre)
	if err != nil {
		t.Fatalf("non-S3 presigned VerifyRequest failed: %v", err)
	}
	if res.ContentSHA256 == "UNSIGNED-PAYLOAD" {
		t.Fatalf("non-S3 presigned ContentSHA256 must not be UNSIGNED-PAYLOAD")
	}

	// S3 presigned still uses UNSIGNED-PAYLOAD.
	s3Pre := httptest.NewRequest(http.MethodGet, "https://s3.us-east-1.amazonaws.com/bucket/key", nil)
	PresignAWSV4Request(s3Pre, "AKIDFIXTEST", "secret-fix-test-key-material", "", "us-east-1", "s3", 300, now)
	s3Res, err := verifier.VerifyRequest(context.Background(), s3Pre)
	if err != nil {
		t.Fatalf("S3 presigned VerifyRequest failed: %v", err)
	}
	if s3Res.ContentSHA256 != "UNSIGNED-PAYLOAD" {
		t.Fatalf("S3 presigned ContentSHA256 = %q, want UNSIGNED-PAYLOAD", s3Res.ContentSHA256)
	}

	// 2. Non-S3 canonicalizeURI preserves %2F inside segments during dot/slash cleaning and double-encodes.
	u, err := url.Parse("https://dynamodb.us-east-1.amazonaws.com/a%2Fb/c/../d")
	if err != nil {
		t.Fatalf("url.Parse: %v", err)
	}
	if got := canonicalizeURI(u, false); got != "/a%252Fb/d" {
		t.Fatalf("canonicalizeURI(%q, false) = %q, want /a%%252Fb/d", u.RawPath, got)
	}
	if got := canonicalizeURI(u, true); got != "/a%2Fb/c/../d" {
		t.Fatalf("canonicalizeURI(%q, true) = %q, want /a%%2Fb/c/../d", u.RawPath, got)
	}

	// 3. collapseHeaderWhitespace collapses \r and \n alongside space and tab.
	if got := collapseHeaderWhitespace("  v1\r\n\t  v2\n   v3  "); got != "v1 v2 v3" {
		t.Fatalf("collapseHeaderWhitespace = %q, want %q", got, "v1 v2 v3")
	}
}

func TestAzureSASFixesIPProtoQueueTableAndCutoff(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	acctKey := bytes.Repeat([]byte{0x5A}, 32)
	secrets := NewStaticSecretProvider(&HMACKeyRecord{
		KeyID:  "acct1",
		Secret: acctKey,
		Cloud:  CloudAzure,
	})
	defer secrets.Close()

	deriver, err := NewHMACUDKDeriver(bytes.Repeat([]byte{0x6B}, 32))
	if err != nil {
		t.Fatalf("NewHMACUDKDeriver: %v", err)
	}
	defer deriver.Close()

	sign := func(sts string) string {
		m := hmac.New(sha256.New, acctKey)
		m.Write([]byte(sts))
		return base64.StdEncoding.EncodeToString(m.Sum(nil))
	}

	// 1. sip & spr in VerifyAccountOrServiceSAS
	st := "2026-06-01T11:55:00Z"
	se := "2026-06-01T13:00:00Z"
	svcSTS := strings.Join([]string{"r", st, se, "/blob/acct1/c1/b1", "", "10.0.0.1-10.0.0.10", "https", "2024-11-04", "b", "", "", "", "", "", "", ""}, "\n")
	q := url.Values{
		"sv": {"2024-11-04"}, "sr": {"b"}, "sp": {"r"}, "st": {st}, "se": {se},
		"sip": {"10.0.0.1-10.0.0.10"}, "spr": {"https"}, "sig": {sign(svcSTS)},
	}
	okReq := httptest.NewRequest(http.MethodGet, "https://acct1.blob.core.windows.net/c1/b1?"+q.Encode(), nil)
	okReq.RemoteAddr = "10.0.0.5:9000"
	if _, _, err := VerifyAccountOrServiceSAS(context.Background(), okReq, "acct1", secrets, clock); err != nil {
		t.Fatalf("valid sip+spr failed: %v", err)
	}
	// X-Forwarded-Proto & X-Forwarded-For ignored from untrusted peers (fail closed).
	fwdReq := httptest.NewRequest(http.MethodGet, "http://acct1.blob.core.windows.net/c1/b1?"+q.Encode(), nil)
	fwdReq.RemoteAddr = "198.51.100.42:9000"
	fwdReq.Header.Set("X-Forwarded-Proto", "https")
	fwdReq.Header.Set("X-Forwarded-For", "10.0.0.9, 198.51.100.42")
	if _, _, err := VerifyAccountOrServiceSAS(context.Background(), fwdReq, "acct1", secrets, clock); !errors.Is(err, ErrInvalidSAS) {
		t.Fatalf("spoofed forwarded sip+spr err = %v, want ErrInvalidSAS", err)
	}
	// X-Forwarded-Proto & X-Forwarded-For honored right-to-left ONLY from configured trusted proxy CIDRs.
	trusted, err := ParseTrustedProxyCIDRs("127.0.0.1/32, 192.0.2.0/24")
	if err != nil {
		t.Fatalf("ParseTrustedProxyCIDRs: %v", err)
	}
	fwdTrusted := httptest.NewRequest(http.MethodGet, "http://acct1.blob.core.windows.net/c1/b1?"+q.Encode(), nil)
	fwdTrusted.RemoteAddr = "127.0.0.1:9000"
	fwdTrusted.Header.Set("X-Forwarded-Proto", "https")
	fwdTrusted.Header.Set("X-Forwarded-For", "10.0.0.9, 192.0.2.10")
	if _, _, err := VerifyAccountOrServiceSASWithTrustedProxies(context.Background(), fwdTrusted, "acct1", secrets, clock, trusted); err != nil {
		t.Fatalf("trusted proxy sip+spr failed: %v", err)
	}
	// Spoofed leftmost XFF hop must NOT bypass right-to-left walk through trusted proxy.
	fwdSpoofLeft := httptest.NewRequest(http.MethodGet, "http://acct1.blob.core.windows.net/c1/b1?"+q.Encode(), nil)
	fwdSpoofLeft.RemoteAddr = "127.0.0.1:9000"
	fwdSpoofLeft.Header.Set("X-Forwarded-Proto", "https")
	fwdSpoofLeft.Header.Set("X-Forwarded-For", "10.0.0.9, 203.0.113.7, 192.0.2.10")
	if _, _, err := VerifyAccountOrServiceSASWithTrustedProxies(context.Background(), fwdSpoofLeft, "acct1", secrets, clock, trusted); !errors.Is(err, ErrInvalidSAS) {
		t.Fatalf("spoofed leftmost XFF through trusted proxy err = %v, want ErrInvalidSAS", err)
	}
	// Out-of-range IP rejected
	badIPReq := httptest.NewRequest(http.MethodGet, "https://acct1.blob.core.windows.net/c1/b1?"+q.Encode(), nil)
	badIPReq.RemoteAddr = "10.0.0.11:9000"
	if _, _, err := VerifyAccountOrServiceSAS(context.Background(), badIPReq, "acct1", secrets, clock); !errors.Is(err, ErrInvalidSAS) {
		t.Fatalf("out-of-range sip err = %v, want ErrInvalidSAS", err)
	}
	// Plain HTTP rejected for spr=https
	badProtoReq := httptest.NewRequest(http.MethodGet, "http://acct1.blob.core.windows.net/c1/b1?"+q.Encode(), nil)
	badProtoReq.RemoteAddr = "10.0.0.5:9000"
	if _, _, err := VerifyAccountOrServiceSAS(context.Background(), badProtoReq, "acct1", secrets, clock); !errors.Is(err, ErrInvalidSAS) {
		t.Fatalf("http for spr=https err = %v, want ErrInvalidSAS", err)
	}

	// 2. sip & spr in VerifyUserDelegationSAS + 2026-04-06 srh/srq cutoff
	udk := UserDelegationKey{
		SignedOid: "oid1", SignedTid: "tid1", SignedStart: st, SignedExpiry: se, SignedService: "b", SignedVersion: "2024-11-04",
	}
	udkBytes, err := deriver.DeriveUDK(context.Background(), udk)
	if err != nil {
		t.Fatalf("DeriveUDK: %v", err)
	}
	udk.Value = base64.StdEncoding.EncodeToString(udkBytes)

	sigPre, err := SignUserDelegationSAS(udk, "acct1", "c1", "b1", map[string]string{
		"sv": "2026-02-06", "sr": "b", "sp": "r", "st": st, "se": se, "srh": "ignored", "srq": "ignored",
	})
	if err != nil {
		t.Fatalf("SignUserDelegationSAS 2026-02-06: %v", err)
	}
	sigPost, err := SignUserDelegationSAS(udk, "acct1", "c1", "b1", map[string]string{
		"sv": "2026-04-06", "sr": "b", "sp": "r", "st": st, "se": se, "srh": "x-ms-meta-k", "srq": "comp",
	})
	if err != nil {
		t.Fatalf("SignUserDelegationSAS 2026-04-06: %v", err)
	}
	if sigPre == sigPost {
		t.Fatalf("2026-02-06 and 2026-04-06 signatures should differ")
	}

	// UDK with sip/spr
	udkSipSig, err := SignUserDelegationSAS(udk, "acct1", "c1", "b1", map[string]string{
		"sv": "2026-04-06", "sr": "b", "sp": "r", "st": st, "se": se, "sip": "192.0.2.50", "spr": "https",
	})
	if err != nil {
		t.Fatalf("SignUserDelegationSAS sip+spr: %v", err)
	}
	udkQ := url.Values{
		"sv": {"2026-04-06"}, "sr": {"b"}, "sp": {"r"}, "st": {st}, "se": {se},
		"sip": {"192.0.2.50"}, "spr": {"https"},
		"skoid": {udk.SignedOid}, "sktid": {udk.SignedTid}, "skt": {udk.SignedStart},
		"ske": {udk.SignedExpiry}, "sks": {udk.SignedService}, "skv": {udk.SignedVersion},
		"sig": {udkSipSig},
	}
	udkHTTP := httptest.NewRequest(http.MethodGet, "http://acct1.blob.core.windows.net/c1/b1?"+udkQ.Encode(), nil)
	udkHTTP.RemoteAddr = "192.0.2.50:1234"
	if _, err := VerifyUserDelegationSAS(context.Background(), udkHTTP, "acct1", deriver, clock); !errors.Is(err, ErrInvalidSAS) {
		t.Fatalf("UDK http for spr=https err = %v, want ErrInvalidSAS", err)
	}
	udkHTTP.TLS = &tls.ConnectionState{}
	if _, err := VerifyUserDelegationSAS(context.Background(), udkHTTP, "acct1", deriver, clock); err != nil {
		t.Fatalf("UDK https+sip failed: %v", err)
	}

	// 3. Queue SAS & Table SAS (including tn mismatch rejection)
	qSTS := strings.Join([]string{"raup", st, se, "/queue/acct1/q1", "", "", "https", "2024-11-04"}, "\n")
	qParams := url.Values{"sv": {"2024-11-04"}, "sr": {"q"}, "sp": {"raup"}, "st": {st}, "se": {se}, "spr": {"https"}, "sig": {sign(qSTS)}}
	qReq := httptest.NewRequest(http.MethodGet, "https://127.0.0.1/queue/acct1/q1?"+qParams.Encode(), nil)
	if sasP, _, err := VerifyAccountOrServiceSAS(context.Background(), qReq, "acct1", secrets, clock); err != nil || sasP.ResourceType != "q" {
		t.Fatalf("Queue SAS failed: sasP=%+v err=%v", sasP, err)
	}

	tSTS := strings.Join([]string{"r", st, se, "/table/acct1/orders", "", "", "https", "2024-11-04", "pkA", "rk1", "pkZ", "rk9"}, "\n")
	tParams := url.Values{
		"sv": {"2024-11-04"}, "tn": {"Orders"}, "sp": {"r"}, "st": {st}, "se": {se},
		"spr": {"https"}, "spk": {"pkA"}, "srk": {"rk1"}, "epk": {"pkZ"}, "erk": {"rk9"}, "sig": {sign(tSTS)},
	}
	tReq := httptest.NewRequest(http.MethodGet, "https://127.0.0.1/table/acct1/Orders?"+tParams.Encode(), nil)
	if sasP, _, err := VerifyAccountOrServiceSAS(context.Background(), tReq, "acct1", secrets, clock); err != nil || sasP.ResourceType != "t" {
		t.Fatalf("Table SAS failed: sasP=%+v err=%v", sasP, err)
	}
	tWrongReq := httptest.NewRequest(http.MethodGet, "https://127.0.0.1/table/acct1/OtherTable?"+tParams.Encode(), nil)
	if _, _, err := VerifyAccountOrServiceSAS(context.Background(), tWrongReq, "acct1", secrets, clock); !errors.Is(err, ErrInvalidSAS) {
		t.Fatalf("Table SAS tn mismatch err = %v, want ErrInvalidSAS", err)
	}
}
