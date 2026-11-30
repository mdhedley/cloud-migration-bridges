package azblob

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/mdhedley/gcp-migration-bridges/bridges/internal/gcsstore"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/errmap"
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
