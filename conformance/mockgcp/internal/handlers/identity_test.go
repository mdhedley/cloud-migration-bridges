package handlers

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/conformance/mockgcp/internal/state"
)

func invokeIdentity(t *testing.T, h *IdentityHandler, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	h.Handle(rr, req)
	return rr
}

func decodeMap(t *testing.T, rr *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &m); err != nil {
		t.Fatalf("unmarshal (%d %s): %v", rr.Code, rr.Body.String(), err)
	}
	return m
}

func TestIdentityHandlerFullLifecycleAndHardening(t *testing.T) {
	h := NewIdentityHandler(&state.Stats{})

	// 1. batchCreate with rawPassword, customAttributes, emailVerified, phoneNumber, tenantId.
	rr := invokeIdentity(t, h, "/v1/projects/p1/tenants/t-acme/accounts:batchCreate", map[string]any{
		"users": []map[string]any{
			{
				"localId":          "sub-alice",
				"email":            "alice@corp.com",
				"displayName":      "Alice",
				"rawPassword":      "Secret-123!",
				"emailVerified":    true,
				"customAttributes": `{"cognito:groups":["admins"]}`,
				"phoneNumber":      "+15550100",
			},
			{
				"localId":     "sub-nopw",
				"email":       "nopw@corp.com",
				"displayName": "NoPW",
			},
		},
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("batchCreate status = %d, body=%s", rr.Code, rr.Body.String())
	}
	bcResp := decodeMap(t, rr)
	if errs, _ := bcResp["error"].([]any); len(errs) != 0 {
		t.Fatalf("unexpected batchCreate errors: %v", errs)
	}

	// 2. signInWithPassword rejects empty password even when stored password is empty.
	rrEmpty := invokeIdentity(t, h, "/v1/accounts:signInWithPassword", map[string]any{
		"email":    "nopw@corp.com",
		"password": "",
	})
	if rrEmpty.Code != http.StatusBadRequest {
		t.Fatalf("empty password signIn status = %d, want 400 (body=%s)", rrEmpty.Code, rrEmpty.Body.String())
	}

	// 3. Valid signInWithPassword succeeds.
	rrSI := invokeIdentity(t, h, "/v1/accounts:signInWithPassword", map[string]any{
		"email":    "alice@corp.com",
		"password": "Secret-123!",
	})
	if rrSI.Code != http.StatusOK {
		t.Fatalf("signInWithPassword status = %d, body=%s", rrSI.Code, rrSI.Body.String())
	}
	siDoc := decodeMap(t, rrSI)
	idTok, _ := siDoc["idToken"].(string)
	if idTok == "" || siDoc["localId"] != "sub-alice" {
		t.Fatalf("unexpected signInWithPassword body: %v", siDoc)
	}

	// 4. update supports customAttributes, disableUser, emailVerified.
	newAttrs := `{"cognito:groups":["admins","devs"]}`
	disableTrue := true
	verifiedFalse := false
	rrUpd := invokeIdentity(t, h, "/v1/accounts:update", map[string]any{
		"localId":          "sub-alice",
		"customAttributes": newAttrs,
		"disableUser":      disableTrue,
		"emailVerified":    verifiedFalse,
	})
	if rrUpd.Code != http.StatusOK {
		t.Fatalf("update status = %d, body=%s", rrUpd.Code, rrUpd.Body.String())
	}
	updDoc := decodeMap(t, rrUpd)
	if updDoc["customAttributes"] != newAttrs || updDoc["disabled"] != true || updDoc["emailVerified"] != false {
		t.Fatalf("update did not persist fields: %v", updDoc)
	}

	// Disabled user rejected on signInWithPassword.
	rrDis := invokeIdentity(t, h, "/v1/accounts:signInWithPassword", map[string]any{
		"email":    "alice@corp.com",
		"password": "Secret-123!",
	})
	if rrDis.Code != http.StatusBadRequest {
		t.Fatalf("disabled signIn status = %d, want 400", rrDis.Code)
	}

	// Re-enable user.
	rrEn := invokeIdentity(t, h, "/v1/accounts:update", map[string]any{
		"localId":     "sub-alice",
		"disableUser": false,
	})
	if rrEn.Code != http.StatusOK {
		t.Fatalf("re-enable status = %d", rrEn.Code)
	}

	// 5. revokeRefreshTokens sets Unix epoch validSince and invalidates previous idToken.
	rrRev := invokeIdentity(t, h, "/v1/projects/p1/accounts:revokeRefreshTokens", map[string]any{
		"localId": "sub-alice",
	})
	if rrRev.Code != http.StatusOK {
		t.Fatalf("revokeRefreshTokens status = %d", rrRev.Code)
	}
	rrLU1 := invokeIdentity(t, h, "/v1/accounts:lookup", map[string]any{"idToken": idTok})
	lu1 := decodeMap(t, rrLU1)
	if users, _ := lu1["users"].([]any); len(users) != 0 {
		t.Fatalf("expected revoked idToken lookup to return 0 users, got %v", users)
	}
	rrLU2 := invokeIdentity(t, h, "/v1/accounts:lookup", map[string]any{"localId": []string{"sub-alice"}})
	lu2 := decodeMap(t, rrLU2)
	users2 := lu2["users"].([]any)
	vsStr, _ := users2[0].(map[string]any)["validSince"].(string)
	vsNum, err := strconv.ParseInt(vsStr, 10, 64)
	if err != nil || vsNum < 1700000000 {
		t.Fatalf("expected Unix epoch validSince, got %q (err=%v)", vsStr, err)
	}

	// 6. Stateful oobCode tracking in sendOobCode / resetPassword.
	rrOOB := invokeIdentity(t, h, "/v1/accounts:sendOobCode", map[string]any{
		"requestType": "PASSWORD_RESET",
		"email":       "alice@corp.com",
	})
	if rrOOB.Code != http.StatusOK {
		t.Fatalf("sendOobCode status = %d, body=%s", rrOOB.Code, rrOOB.Body.String())
	}
	oobCode, _ := decodeMap(t, rrOOB)["oobCode"].(string)
	if oobCode == "" {
		t.Fatalf("missing oobCode")
	}

	// Bad oobCode fails.
	rrBadOOB := invokeIdentity(t, h, "/v1/accounts:resetPassword", map[string]any{
		"oobCode":     "bogus-oob",
		"newPassword": "New-Pass-456!",
	})
	if rrBadOOB.Code != http.StatusBadRequest {
		t.Fatalf("bad oobCode status = %d, want 400", rrBadOOB.Code)
	}

	// Valid oobCode resets password; replay fails.
	rrReset := invokeIdentity(t, h, "/v1/accounts:resetPassword", map[string]any{
		"oobCode":     oobCode,
		"newPassword": "New-Pass-456!",
	})
	if rrReset.Code != http.StatusOK {
		t.Fatalf("resetPassword status = %d, body=%s", rrReset.Code, rrReset.Body.String())
	}
	rrReplay := invokeIdentity(t, h, "/v1/accounts:resetPassword", map[string]any{
		"oobCode":     oobCode,
		"newPassword": "Another-Password!",
	})
	if rrReplay.Code != http.StatusBadRequest {
		t.Fatalf("replayed oobCode status = %d, want 400", rrReplay.Code)
	}
	rrNewSI := invokeIdentity(t, h, "/v1/accounts:signInWithPassword", map[string]any{
		"email":    "alice@corp.com",
		"password": "New-Pass-456!",
	})
	if rrNewSI.Code != http.StatusOK {
		t.Fatalf("signIn after resetPassword failed: %d %s", rrNewSI.Code, rrNewSI.Body.String())
	}

	// 7. signInWithCustomToken + mfaSignIn:{start,finalize}.
	customJWT := "hdr." + base64.RawURLEncoding.EncodeToString([]byte(`{"uid":"sub-alice"}`)) + ".sig"
	rrCT := invokeIdentity(t, h, "/v1/accounts:signInWithCustomToken", map[string]any{
		"token":             customJWT,
		"returnSecureToken": true,
	})
	if rrCT.Code != http.StatusOK || decodeMap(t, rrCT)["localId"] != "sub-alice" {
		t.Fatalf("signInWithCustomToken failed: %d %s", rrCT.Code, rrCT.Body.String())
	}

	rrMFAStart := invokeIdentity(t, h, "/v1/accounts/mfaSignIn:start", map[string]any{
		"mfaPendingCredential": "pend-1",
		"mfaEnrollmentId":      "enroll-1",
		"localId":              "sub-alice",
		"phoneSignInInfo":      map[string]any{"phoneNumber": "+15550100"},
	})
	if rrMFAStart.Code != http.StatusOK {
		t.Fatalf("mfaSignIn:start status = %d, body=%s", rrMFAStart.Code, rrMFAStart.Body.String())
	}
	sessInfo, _ := decodeMap(t, rrMFAStart)["sessionInfo"].(string)

	rrMFABad := invokeIdentity(t, h, "/v1/accounts/mfaSignIn:finalize", map[string]any{
		"mfaPendingCredential":  "pend-1",
		"phoneVerificationInfo": map[string]any{"sessionInfo": sessInfo, "code": "000000"},
	})
	if rrMFABad.Code != http.StatusBadRequest {
		t.Fatalf("mfaSignIn:finalize bad code status = %d, want 400", rrMFABad.Code)
	}

	rrMFAOk := invokeIdentity(t, h, "/v1/accounts/mfaSignIn:finalize", map[string]any{
		"mfaPendingCredential":  "pend-1",
		"phoneVerificationInfo": map[string]any{"sessionInfo": sessInfo, "code": "654321"},
	})
	if rrMFAOk.Code != http.StatusOK || decodeMap(t, rrMFAOk)["idToken"] == "" {
		t.Fatalf("mfaSignIn:finalize valid failed: %d %s", rrMFAOk.Code, rrMFAOk.Body.String())
	}
}

func TestIdentityHandlerCaseInsensitiveEmailUniqueness(t *testing.T) {
	h := NewIdentityHandler(&state.Stats{})

	// 1. signUp Alice@example.com succeeds, alice@example.com MUST fail with EMAIL_EXISTS.
	rrAlice := invokeIdentity(t, h, "/v1/accounts:signUp", map[string]any{
		"email":    "Alice@example.com",
		"password": "Password-123!",
	})
	if rrAlice.Code != http.StatusOK {
		t.Fatalf("signUp Alice = %d %s", rrAlice.Code, rrAlice.Body.String())
	}
	aliceID := decodeMap(t, rrAlice)["localId"].(string)

	rrDup := invokeIdentity(t, h, "/v1/accounts:signUp", map[string]any{
		"email":    "alice@example.com",
		"password": "Password-123!",
	})
	if rrDup.Code != http.StatusBadRequest || !strings.Contains(rrDup.Body.String(), "EMAIL_EXISTS") {
		t.Fatalf("case-variant duplicate signUp = %d %s, want 400 EMAIL_EXISTS", rrDup.Code, rrDup.Body.String())
	}

	// 2. signUp bob@example.com, then update email to ALICE@example.com MUST fail with EMAIL_EXISTS and NOT hijack Alice.
	rrBob := invokeIdentity(t, h, "/v1/accounts:signUp", map[string]any{
		"email":    "bob@example.com",
		"password": "Password-123!",
	})
	if rrBob.Code != http.StatusOK {
		t.Fatalf("signUp Bob = %d %s", rrBob.Code, rrBob.Body.String())
	}
	bobID := decodeMap(t, rrBob)["localId"].(string)

	rrHijack := invokeIdentity(t, h, "/v1/accounts:update", map[string]any{
		"localId": bobID,
		"email":   "ALICE@example.com",
	})
	if rrHijack.Code != http.StatusBadRequest || !strings.Contains(rrHijack.Body.String(), "EMAIL_EXISTS") {
		t.Fatalf("case-variant email hijack update = %d %s, want 400 EMAIL_EXISTS", rrHijack.Code, rrHijack.Body.String())
	}

	rrLU := invokeIdentity(t, h, "/v1/accounts:lookup", map[string]any{
		"email": []string{"alice@example.com"},
	})
	users := decodeMap(t, rrLU)["users"].([]any)
	if len(users) != 1 || users[0].(map[string]any)["localId"] != aliceID {
		t.Fatalf("Alice email lookup after Bob hijack attempt = %v, want %s", users, aliceID)
	}
}
