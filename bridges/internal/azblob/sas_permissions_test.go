package azblob

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/gcsstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func TestAzBlobAccountAndServiceSASPermissionEnforcement(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	acctKey := bytes.Repeat([]byte{0x33}, 32)
	secrets := auth.NewStaticSecretProvider(&auth.HMACKeyRecord{
		KeyID:  "e2e",
		Secret: acctKey,
		Cloud:  auth.CloudAzure,
	})
	defer secrets.Close()

	store := gcsstore.NewMemoryBackend()
	if _, err := store.CreateBucket(context.Background(), "testcontainer", false); err != nil {
		t.Fatal(err)
	}

	deriver, err := auth.NewHMACUDKDeriver(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer deriver.Close()

	h := NewHandler(HandlerOptions{
		Store:       store,
		AccountName: "e2e",
		UDKDeriver:  deriver,
		Clock:       clock,
	})
	seed := doAzReq(h, http.MethodPut, "/e2e/testcontainer/readme.txt", map[string]string{
		"x-ms-blob-type": "BlockBlob",
	}, []byte("hello"))
	if seed.Code != http.StatusCreated {
		t.Fatalf("seed PutBlob = %d body=%s", seed.Code, seed.Body.String())
	}

	authenticator, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
		Mode:             auth.AuthModeVerifiedHMACMapping,
		AzureAccountName: "e2e",
		SecretProvider:   secrets,
		UDKDeriver:       deriver,
		Clock:            clock,
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}
	mw := authenticator.Middleware(h)

	sign := func(sts string) string {
		m := hmac.New(sha256.New, acctKey)
		m.Write([]byte(sts))
		return base64.StdEncoding.EncodeToString(m.Sum(nil))
	}

	st := "2026-06-01T11:55:00Z"
	se := "2026-06-01T13:00:00Z"

	// 1. Service SAS with sp=r allows GET, rejects PUT & DELETE with 403 AuthorizationPermissionMismatch + bridge-auth.
	svcSTS := strings.Join([]string{"r", st, se, "/blob/e2e/testcontainer", "", "", "", "2024-11-04", "c", "", "", "", "", "", "", ""}, "\n")
	svcQ := url.Values{
		"sv": {"2024-11-04"}, "sr": {"c"}, "sp": {"r"}, "st": {st}, "se": {se}, "sig": {sign(svcSTS)},
	}.Encode()

	getReq := httptest.NewRequest(http.MethodGet, "https://e2e.blob.core.windows.net/testcontainer/readme.txt?"+svcQ, nil)
	getRec := httptest.NewRecorder()
	mw.ServeHTTP(getRec, getReq)
	if getRec.Code != http.StatusOK {
		t.Fatalf("Service SAS sp=r GET = %d body=%s", getRec.Code, getRec.Body.String())
	}

	putReq := httptest.NewRequest(http.MethodPut, "https://e2e.blob.core.windows.net/testcontainer/write.txt?"+svcQ, strings.NewReader("blocked"))
	putReq.Header.Set("x-ms-blob-type", "BlockBlob")
	putRec := httptest.NewRecorder()
	mw.ServeHTTP(putRec, putReq)
	if putRec.Code != http.StatusForbidden || !strings.Contains(putRec.Body.String(), "AuthorizationPermissionMismatch") {
		t.Fatalf("Service SAS sp=r PUT = %d body=%s, want 403 AuthorizationPermissionMismatch", putRec.Code, putRec.Body.String())
	}
	if got := putRec.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeAuth) {
		t.Fatalf("Service SAS sp=r PUT origin = %q, want %q", got, errmap.OriginBridgeAuth)
	}

	delReq := httptest.NewRequest(http.MethodDelete, "https://e2e.blob.core.windows.net/testcontainer/readme.txt?"+svcQ, nil)
	delRec := httptest.NewRecorder()
	mw.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusForbidden || !strings.Contains(delRec.Body.String(), "AuthorizationPermissionMismatch") {
		t.Fatalf("Service SAS sp=r DELETE = %d body=%s, want 403 AuthorizationPermissionMismatch", delRec.Code, delRec.Body.String())
	}

	// 2. Account SAS with sp=r rejects PUT, while sp=rw allows PUT.
	acctReadSTS := strings.Join([]string{"e2e", "r", "b", "o", st, se, "", "", "2024-11-04", "", ""}, "\n")
	acctReadQ := url.Values{
		"sv": {"2024-11-04"}, "ss": {"b"}, "srt": {"o"}, "sp": {"r"}, "st": {st}, "se": {se}, "sig": {sign(acctReadSTS)},
	}.Encode()
	acctPutDeny := httptest.NewRequest(http.MethodPut, "https://e2e.blob.core.windows.net/testcontainer/new.txt?"+acctReadQ, strings.NewReader("nope"))
	acctPutDeny.Header.Set("x-ms-blob-type", "BlockBlob")
	acctPutDenyRec := httptest.NewRecorder()
	mw.ServeHTTP(acctPutDenyRec, acctPutDeny)
	if acctPutDenyRec.Code != http.StatusForbidden || !strings.Contains(acctPutDenyRec.Body.String(), "AuthorizationPermissionMismatch") {
		t.Fatalf("Account SAS sp=r PUT = %d body=%s, want 403 AuthorizationPermissionMismatch", acctPutDenyRec.Code, acctPutDenyRec.Body.String())
	}
	if got := acctPutDenyRec.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeAuth) {
		t.Fatalf("Account SAS sp=r PUT origin = %q, want %q", got, errmap.OriginBridgeAuth)
	}

	acctRWSTS := strings.Join([]string{"e2e", "rw", "b", "o", st, se, "", "", "2024-11-04", "", ""}, "\n")
	acctRWQ := url.Values{
		"sv": {"2024-11-04"}, "ss": {"b"}, "srt": {"o"}, "sp": {"rw"}, "st": {st}, "se": {se}, "sig": {sign(acctRWSTS)},
	}.Encode()
	acctPutOK := httptest.NewRequest(http.MethodPut, "https://e2e.blob.core.windows.net/testcontainer/new.txt?"+acctRWQ, strings.NewReader("allowed"))
	acctPutOK.Header.Set("x-ms-blob-type", "BlockBlob")
	acctPutOKRec := httptest.NewRecorder()
	mw.ServeHTTP(acctPutOKRec, acctPutOK)
	if acctPutOKRec.Code != http.StatusCreated {
		t.Fatalf("Account SAS sp=rw PUT = %d body=%s, want 201", acctPutOKRec.Code, acctPutOKRec.Body.String())
	}
}

func makeTestUDKQuery(t *testing.T, deriver auth.UDKKeyDeriver, now time.Time, acct, container, blob, sr, sp string) string {
	t.Helper()
	udk := auth.UserDelegationKey{
		SignedOid:     "oid-vh",
		SignedTid:     "tid-vh",
		SignedStart:   now.Add(-5 * time.Minute).Format("2006-01-02T15:04:05Z"),
		SignedExpiry:  now.Add(2 * time.Hour).Format("2006-01-02T15:04:05Z"),
		SignedService: "b",
		SignedVersion: "2024-11-04",
	}
	keyBytes, err := deriver.DeriveUDK(context.Background(), udk)
	if err != nil {
		t.Fatalf("DeriveUDK: %v", err)
	}
	udk.Value = base64.StdEncoding.EncodeToString(keyBytes)

	params := map[string]string{
		"sv": "2024-11-04",
		"sr": sr,
		"sp": sp,
		"st": now.Add(-1 * time.Minute).Format("2006-01-02T15:04:05Z"),
		"se": now.Add(1 * time.Hour).Format("2006-01-02T15:04:05Z"),
	}
	sig, err := auth.SignUserDelegationSAS(udk, acct, container, blob, params)
	if err != nil {
		t.Fatalf("SignUserDelegationSAS: %v", err)
	}
	return url.Values{
		"sv":    {"2024-11-04"},
		"sr":    {sr},
		"sp":    {sp},
		"st":    {params["st"]},
		"se":    {params["se"]},
		"skoid": {udk.SignedOid},
		"sktid": {udk.SignedTid},
		"skt":   {udk.SignedStart},
		"ske":   {udk.SignedExpiry},
		"sks":   {udk.SignedService},
		"skv":   {udk.SignedVersion},
		"sig":   {sig},
	}.Encode()
}

func newTestAzFederatedPipeline(t *testing.T, clock func() time.Time) (*bridgecore.Pipeline, *Handler, gcsstore.Backend, auth.UDKKeyDeriver, *captureAzAuditSink) {
	t.Helper()
	store := gcsstore.NewMemoryBackend()
	if _, err := store.CreateBucket(context.Background(), "vhbucket", false); err != nil {
		t.Fatal(err)
	}
	deriver, err := auth.NewHMACUDKDeriver(bytes.Repeat([]byte{0x42}, 32))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = deriver.Close() })

	jwks, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		TestHMACSecret:   []byte("e2e-vh-hmac-secret-0123456789abcdef01"),
		TestHMACKeyID:    "e2e-vh-key",
		AllowedAudiences: []string{"cloud-migration-bridges"},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = jwks.Close() })

	sink := &captureAzAuditSink{}
	emitter, err := audit.NewEmitter(audit.Config{
		Profile: audit.ProfileMutationsAndDenials,
		Sink:    sink,
	})
	if err != nil {
		t.Fatal(err)
	}

	authenticator, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
		Mode:                auth.AuthModeFederatedPrincipal,
		AzureAccountName:    "e2e",
		AllowActorTokenOnly: true,
		JWKSVerifier:        jwks,
		UDKDeriver:          deriver,
		Clock:               clock,
	})
	if err != nil {
		t.Fatal(err)
	}

	h := NewHandler(HandlerOptions{
		Store:        store,
		AccountName:  "e2e",
		UDKDeriver:   deriver,
		JWKSVerifier: jwks,
		Clock:        clock,
	})

	p, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config: bridgecore.Config{
			BridgeName: "azure-blob-storage",
			ListenAddr: "127.0.0.1:8089",
			AuthMode:   auth.AuthModeFederatedPrincipal,
			CPGuard: cpguard.Config{
				AutoProvisionDev:    true,
				AllowDestructiveDev: true,
				BridgeName:          "azure-blob-storage",
				TerraformModule:     "//terraform/modules/azure-blob-storage",
			},
		},
		Authenticator:        authenticator,
		AuditEmitter:         emitter,
		GCPBackendName:       "gcs",
		DefaultProtocol:      protocol.ProtocolAzureREST,
		DefaultAzureSurface:  "blob",
		OperationClassifier:  h.OperationClassifier,
		AuditTargetExtractor: ExtractAuditTarget,
		Handler:              h,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Telemetry.Shutdown(context.Background()) })
	return p, h, store, deriver, sink
}

func TestAzBlobVirtualHostedAndPathStyleNestedBlobs(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	p, h, store, deriver, sink := newTestAzFederatedPipeline(t, clock)

	jwt := makeAzTestHS256JWT(t, "e2e-vh-key", "e2e-vh-hmac-secret-0123456789abcdef01", "vh-actor@corp.com")
	udkContQ := makeTestUDKQuery(t, deriver, now, "e2e", "vhbucket", "", "c", "racwdl")
	udkBlobQ := makeTestUDKQuery(t, deriver, now, "e2e", "vhbucket", "cohort/r20/azcopy-probe/c13-vh-blob-sas.txt", "b", "rcw")

	doPipelineReq := func(method, rawURL string, hdrs map[string]string, body []byte) *httptest.ResponseRecorder {
		var r io.Reader
		if body != nil {
			r = bytes.NewReader(body)
		}
		req := httptest.NewRequest(method, rawURL, r)
		req.Header.Set("x-ms-version", "2024-11-04")
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
		rr := httptest.NewRecorder()
		p.ServeHTTP(rr, req)
		return rr
	}

	// 1. Virtual-hosted nested (5-segment) PutBlob/HeadBlob/GetBlob with UDK SAS (both literal '/' and '%2F' encoded).
	vhCases := []struct {
		name    string
		putURL  string
		headURL string
		getURL  string
		blobKey string
		payload []byte
	}{
		{
			name:    "udk_sas_container_literal_slash",
			putURL:  "https://e2e.blob.core.windows.net/vhbucket/cohort/r20/azcopy-probe/c13-vh-nested.txt?" + udkContQ,
			headURL: "https://e2e.blob.core.windows.net/vhbucket/cohort/r20/azcopy-probe/c13-vh-nested.txt?" + udkContQ,
			getURL:  "https://e2e.blob.core.windows.net/vhbucket/cohort/r20/azcopy-probe/c13-vh-nested.txt?" + udkContQ,
			blobKey: "cohort/r20/azcopy-probe/c13-vh-nested.txt",
			payload: []byte("vh-nested-udk-literal"),
		},
		{
			name:    "udk_sas_container_pct2f_slash",
			putURL:  "https://e2e.blob.core.windows.net/vhbucket/cohort%2Fr20%2Fazcopy-probe%2Fc13-vh-pct2f.txt?" + udkContQ,
			headURL: "https://e2e.blob.core.windows.net/vhbucket/cohort%2Fr20%2Fazcopy-probe%2Fc13-vh-pct2f.txt?" + udkContQ,
			getURL:  "https://e2e.blob.core.windows.net/vhbucket/cohort%2Fr20%2Fazcopy-probe%2Fc13-vh-pct2f.txt?" + udkContQ,
			blobKey: "cohort/r20/azcopy-probe/c13-vh-pct2f.txt",
			payload: []byte("vh-nested-udk-pct2f"),
		},
		{
			name:    "udk_sas_blob_scoped",
			putURL:  "https://e2e.blob.core.windows.net/vhbucket/cohort%2Fr20%2Fazcopy-probe%2Fc13-vh-blob-sas.txt?" + udkBlobQ,
			headURL: "https://e2e.blob.core.windows.net/vhbucket/cohort/r20/azcopy-probe/c13-vh-blob-sas.txt?" + udkBlobQ,
			getURL:  "https://e2e.blob.core.windows.net/vhbucket/cohort%2Fr20%2Fazcopy-probe%2Fc13-vh-blob-sas.txt?" + udkBlobQ,
			blobKey: "cohort/r20/azcopy-probe/c13-vh-blob-sas.txt",
			payload: []byte("vh-nested-blob-sas"),
		},
	}

	for _, tc := range vhCases {
		t.Run(tc.name, func(t *testing.T) {
			putRR := doPipelineReq(http.MethodPut, tc.putURL, map[string]string{"x-ms-blob-type": "BlockBlob"}, tc.payload)
			if putRR.Code != http.StatusCreated {
				t.Fatalf("PutBlob = %d body=%s", putRR.Code, putRR.Body.String())
			}
			headRR := doPipelineReq(http.MethodHead, tc.headURL, nil, nil)
			if headRR.Code != http.StatusOK {
				t.Fatalf("HeadBlob = %d body=%s", headRR.Code, headRR.Body.String())
			}
			getRR := doPipelineReq(http.MethodGet, tc.getURL, nil, nil)
			if getRR.Code != http.StatusOK || !bytes.Equal(getRR.Body.Bytes(), tc.payload) {
				t.Fatalf("GetBlob = (%d, %q), want (200, %q)", getRR.Code, getRR.Body.String(), string(tc.payload))
			}
			if _, err := store.HeadObject(context.Background(), "vhbucket", tc.blobKey, ""); err != nil {
				t.Fatalf("expected object %q in bucket vhbucket: %v", tc.blobKey, err)
			}
		})
	}

	// 2. Virtual-hosted nested PutBlob/HeadBlob/GetBlob with Bearer JWT (including %2F).
	jwtHdr := map[string]string{
		"Authorization":  "Bearer " + jwt,
		"x-ms-blob-type": "BlockBlob",
	}
	jwtPut := doPipelineReq(http.MethodPut, "https://e2e.blob.core.windows.net/vhbucket/cohort/r20/azcopy-probe/jwt-nested.txt", jwtHdr, []byte("vh-jwt-body"))
	if jwtPut.Code != http.StatusCreated {
		t.Fatalf("Bearer JWT virtual-hosted PutBlob = %d body=%s", jwtPut.Code, jwtPut.Body.String())
	}
	jwtHead := doPipelineReq(http.MethodHead, "https://e2e.blob.core.windows.net/vhbucket/cohort%2Fr20%2Fazcopy-probe%2Fjwt-nested.txt", map[string]string{"Authorization": "Bearer " + jwt}, nil)
	if jwtHead.Code != http.StatusOK {
		t.Fatalf("Bearer JWT virtual-hosted HeadBlob = %d body=%s", jwtHead.Code, jwtHead.Body.String())
	}
	jwtGet := doPipelineReq(http.MethodGet, "https://e2e.blob.core.windows.net/vhbucket/cohort/r20/azcopy-probe/jwt-nested.txt", map[string]string{"Authorization": "Bearer " + jwt}, nil)
	if jwtGet.Code != http.StatusOK || jwtGet.Body.String() != "vh-jwt-body" {
		t.Fatalf("Bearer JWT virtual-hosted GetBlob = (%d, %q)", jwtGet.Code, jwtGet.Body.String())
	}

	// Verify ExtractAuditTarget & OperationClassifier attributed bucket=vhbucket (not cohort) for virtual-hosted nested paths.
	clsReq := httptest.NewRequest(http.MethodPut, "https://e2e.blob.core.windows.net/vhbucket/cohort/r20/azcopy-probe/c13-vh-nested.txt", nil)
	evalReq, ok := h.OperationClassifier(clsReq, protocol.Classification{})
	if !ok || evalReq.Resource != "vhbucket/cohort/r20/azcopy-probe/c13-vh-nested.txt" {
		t.Fatalf("OperationClassifier Resource = %q (ok=%v), want vhbucket/cohort/r20/azcopy-probe/c13-vh-nested.txt", evalReq.Resource, ok)
	}
	var sawVHAudit bool
	for _, rec := range sink.Records() {
		if rec.GCPTarget.Resource == "//storage.googleapis.com/projects/_/buckets/vhbucket/objects/cohort/r20/azcopy-probe/c13-vh-nested.txt" {
			sawVHAudit = true
			break
		}
	}
	if !sawVHAudit {
		t.Fatalf("expected Layer 4 audit target for vhbucket/cohort/r20/azcopy-probe/c13-vh-nested.txt, got %+v", sink.Records())
	}

	// 3. Path-style (/e2e/<container>/cohort/r20/nested.txt) on Cloud Run Host and 127.0.0.1 Host with UDK SAS & Bearer JWT.
	for _, tc := range []struct {
		name string
		url  string
		hdrs map[string]string
		key  string
		body string
	}{
		{
			name: "cloud_run_udk_sas",
			url:  "https://azure-blob-storage-xyz-uc.a.run.app/e2e/vhbucket/cohort/r20/nested-cr-sas.txt?" + udkContQ,
			hdrs: map[string]string{"x-ms-blob-type": "BlockBlob"},
			key:  "cohort/r20/nested-cr-sas.txt",
			body: "cr-sas-ok",
		},
		{
			name: "cloud_run_bearer_jwt_pct2f",
			url:  "https://azure-blob-storage-xyz-uc.a.run.app/e2e/vhbucket/cohort%2Fr20%2Fnested-cr-jwt.txt",
			hdrs: map[string]string{"Authorization": "Bearer " + jwt, "x-ms-blob-type": "BlockBlob"},
			key:  "cohort/r20/nested-cr-jwt.txt",
			body: "cr-jwt-ok",
		},
		{
			name: "loopback_udk_sas",
			url:  "http://127.0.0.1:8089/e2e/vhbucket/cohort/r20/nested-lb-sas.txt?" + udkContQ,
			hdrs: map[string]string{"x-ms-blob-type": "BlockBlob"},
			key:  "cohort/r20/nested-lb-sas.txt",
			body: "lb-sas-ok",
		},
		{
			name: "loopback_bearer_jwt",
			url:  "http://127.0.0.1:8089/e2e/vhbucket/cohort/r20/nested-lb-jwt.txt",
			hdrs: map[string]string{"Authorization": "Bearer " + jwt, "x-ms-blob-type": "BlockBlob"},
			key:  "cohort/r20/nested-lb-jwt.txt",
			body: "lb-jwt-ok",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			putRR := doPipelineReq(http.MethodPut, tc.url, tc.hdrs, []byte(tc.body))
			if putRR.Code != http.StatusCreated {
				t.Fatalf("PutBlob = %d body=%s", putRR.Code, putRR.Body.String())
			}
			getHdrs := map[string]string{}
			if authH := tc.hdrs["Authorization"]; authH != "" {
				getHdrs["Authorization"] = authH
			}
			getRR := doPipelineReq(http.MethodGet, tc.url, getHdrs, nil)
			if getRR.Code != http.StatusOK || getRR.Body.String() != tc.body {
				t.Fatalf("GetBlob = (%d, %q), want (200, %q)", getRR.Code, getRR.Body.String(), tc.body)
			}
			if _, err := store.HeadObject(context.Background(), "vhbucket", tc.key, ""); err != nil {
				t.Fatalf("expected object %q in vhbucket: %v", tc.key, err)
			}
		})
	}

	// 4. Container-only & account-info regression checks on virtual-hosted, Cloud Run, and 127.0.0.1 hosts.
	createCont := doPipelineReq(http.MethodPut, "https://e2e.blob.core.windows.net/vhnewcont?restype=container", map[string]string{"Authorization": "Bearer " + jwt}, nil)
	if createCont.Code != http.StatusCreated {
		t.Fatalf("virtual-hosted CreateContainer = %d body=%s", createCont.Code, createCont.Body.String())
	}
	listCont := doPipelineReq(http.MethodGet, "https://e2e.blob.core.windows.net/vhbucket?restype=container&comp=list&"+udkContQ, nil, nil)
	if listCont.Code != http.StatusOK || !strings.Contains(listCont.Body.String(), "cohort/r20/azcopy-probe/c13-vh-nested.txt") {
		t.Fatalf("virtual-hosted ListBlobs = %d body=%s", listCont.Code, listCont.Body.String())
	}
	for _, acctURL := range []string{
		"http://127.0.0.1:8089/e2e?restype=account&comp=properties",
		"https://azure-blob-storage-xyz-uc.a.run.app/e2e?restype=account&comp=properties",
		"https://e2e.blob.core.windows.net/?restype=account&comp=properties",
		"https://e2e.blob.core.windows.net/vhbucket?restype=account&comp=properties&" + udkContQ,
	} {
		hdrs := map[string]string{}
		if !strings.Contains(acctURL, "sig=") {
			hdrs["Authorization"] = "Bearer " + jwt
		}
		rr := doPipelineReq(http.MethodGet, acctURL, hdrs, nil)
		if rr.Code != http.StatusOK || rr.Header().Get("x-ms-account-kind") != "StorageV2" {
			t.Fatalf("GetAccountInfo %s = %d body=%s", acctURL, rr.Code, rr.Body.String())
		}
	}
}

func TestAzBlobCopyBlobAcrossVirtualHostedAndPathStyleSources(t *testing.T) {
	store := gcsstore.NewMemoryBackend()
	for _, b := range []string{"srccont", "dstcont"} {
		if _, err := store.CreateBucket(context.Background(), b, false); err != nil {
			t.Fatal(err)
		}
	}
	deriver, err := auth.NewHMACUDKDeriver(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer deriver.Close()

	h := NewHandler(HandlerOptions{
		Store:            store,
		AccountName:      "e2e",
		UDKDeriver:       deriver,
		AllowedCopyHosts: []string{"azure-blob-storage-xyz-uc.a.run.app"},
	})

	if _, err := store.PutObject(context.Background(), gcsstore.PutObjectInput{
		Bucket: "srccont",
		Name:   "cohort/r20/src.txt",
		Body:   strings.NewReader("copy-source-payload"),
	}); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name      string
		dstURL    string
		copySrc   string
		wantDst   string
		wantBytes string
	}{
		{
			name:      "virtual_hosted_url_source_to_virtual_hosted_nested_dst",
			dstURL:    "https://e2e.blob.core.windows.net/dstcont/cohort/r20/from-vh.txt",
			copySrc:   "https://e2e.blob.core.windows.net/srccont/cohort/r20/src.txt",
			wantDst:   "cohort/r20/from-vh.txt",
			wantBytes: "copy-source-payload",
		},
		{
			name:      "virtual_hosted_pct2f_url_source_to_path_style_dst",
			dstURL:    "http://127.0.0.1:8089/e2e/dstcont/cohort/r20/from-vh-pct2f.txt",
			copySrc:   "https://e2e.blob.core.windows.net/srccont/cohort%2Fr20%2Fsrc.txt",
			wantDst:   "cohort/r20/from-vh-pct2f.txt",
			wantBytes: "copy-source-payload",
		},
		{
			name:      "path_style_loopback_source_to_virtual_hosted_dst",
			dstURL:    "https://e2e.blob.core.windows.net/dstcont/cohort/r20/from-lb.txt",
			copySrc:   "http://127.0.0.1:8089/e2e/srccont/cohort/r20/src.txt",
			wantDst:   "cohort/r20/from-lb.txt",
			wantBytes: "copy-source-payload",
		},
		{
			name:      "path_style_cloud_run_source_to_cloud_run_dst",
			dstURL:    "https://azure-blob-storage-xyz-uc.a.run.app/e2e/dstcont/cohort/r20/from-cr.txt",
			copySrc:   "https://azure-blob-storage-xyz-uc.a.run.app/e2e/srccont/cohort/r20/src.txt",
			wantDst:   "cohort/r20/from-cr.txt",
			wantBytes: "copy-source-payload",
		},
		{
			name:      "relative_path_style_source",
			dstURL:    "https://e2e.blob.core.windows.net/dstcont/cohort/r20/from-rel-ps.txt",
			copySrc:   "/e2e/srccont/cohort/r20/src.txt",
			wantDst:   "cohort/r20/from-rel-ps.txt",
			wantBytes: "copy-source-payload",
		},
		{
			name:      "relative_virtual_hosted_source",
			dstURL:    "https://e2e.blob.core.windows.net/dstcont/cohort/r20/from-rel-vh.txt",
			copySrc:   "/srccont/cohort%2Fr20%2Fsrc.txt",
			wantDst:   "cohort/r20/from-rel-vh.txt",
			wantBytes: "copy-source-payload",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPut, tc.dstURL, nil)
			req.Header.Set("x-ms-version", "2024-11-04")
			req.Header.Set("x-ms-copy-source", tc.copySrc)
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			if rr.Code != http.StatusAccepted {
				t.Fatalf("CopyBlob = %d body=%s", rr.Code, rr.Body.String())
			}
			got, err := store.GetObject(context.Background(), gcsstore.GetObjectInput{
				Bucket: "dstcont",
				Name:   tc.wantDst,
			})
			if err != nil {
				t.Fatalf("GetObject(%q): %v", tc.wantDst, err)
			}
			defer got.Body.Close()
			raw, _ := io.ReadAll(got.Body)
			if string(raw) != tc.wantBytes {
				t.Fatalf("copied payload = %q, want %q", string(raw), tc.wantBytes)
			}
		})
	}
}
