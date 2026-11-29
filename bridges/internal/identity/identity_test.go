package identity

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/protocol"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

type warningSpy struct {
	mu     sync.Mutex
	counts map[string]int
}

func (w *warningSpy) RecordUnmappedFeature(bridge, feature string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.counts == nil {
		w.counts = make(map[string]int)
	}
	w.counts[bridge+":"+feature]++
}

func (w *warningSpy) count(bridge, feature string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.counts[bridge+":"+feature]
}

func newTestPipeline(t *testing.T, authMode auth.AuthMode, autoProv bool, extraEnv map[string]string) (*bridgecore.Pipeline, *Handler, *MemoryBackend, *warningSpy) {
	t.Helper()
	lookup := func(k string) (string, bool) {
		if v, ok := extraEnv[k]; ok {
			return v, true
		}
		switch k {
		case "BRIDGE_NAME":
			return "identity-cognito-entra", true
		case "BRIDGE_LISTEN_ADDR":
			return "127.0.0.1:8094", true
		case "AUTH_MODE":
			return string(authMode), true
		case "AUTO_PROVISION_DEV":
			if autoProv {
				return "true", true
			}
			return "false", true
		case EnvSeedE2ETopology:
			return "true", true
		default:
			return "", false
		}
	}
	baseCfg, err := bridgecore.ConfigFromLookup(lookup)
	if err != nil {
		t.Fatalf("ConfigFromLookup: %v", err)
	}
	idCfg, err := LoadConfigFromLookup(baseCfg, lookup)
	if err != nil {
		t.Fatalf("LoadConfigFromLookup: %v", err)
	}

	signer, err := NewTokenSigner("", nil)
	if err != nil {
		t.Fatalf("NewTokenSigner: %v", err)
	}
	t.Cleanup(func() { _ = signer.Close() })

	backend := NewMemoryBackend()
	if err := backend.SeedUsers(context.Background(), idCfg.BootstrapUsers); err != nil {
		t.Fatalf("SeedUsers: %v", err)
	}
	spy := &warningSpy{}
	h := NewHandler(idCfg, backend, backend, signer, spy)

	p, err := bridgecore.NewPipeline(t.Context(), bridgecore.PipelineOptions{
		Config:               baseCfg,
		SkipAuthFunc:         h.SkipAuth,
		OperationClassifier:  h.OperationClassifier,
		AuditTargetExtractor: ExtractAuditTarget,
		DefaultProtocol:      protocol.ProtocolAWSJSON11,
		DefaultService:       "cognito-idp",
		ErrorHandler:         h.HandleError,
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	t.Cleanup(func() { _ = p.Telemetry.Shutdown(context.Background()) })
	return p, h, backend, spy
}

func doCognito(t *testing.T, h http.Handler, op string, body any) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal %s: %v", op, err)
	}
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8094/", bytes.NewReader(raw))
	req.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
	req.Header.Set("X-Amz-Target", "AWSCognitoIdentityProviderService."+op)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func decodeJSONRecorder(t *testing.T, rr *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &m); err != nil {
		t.Fatalf("unmarshal (%d %s): %v", rr.Code, rr.Body.String(), err)
	}
	return m
}

func TestConfigBootstrapSeedingAndValidation(t *testing.T) {
	baseCfg, err := bridgecore.ConfigFromLookup(func(k string) (string, bool) {
		if k == "AUTO_PROVISION_DEV" {
			return "true", true
		}
		return "", false
	})
	if err != nil {
		t.Fatalf("ConfigFromLookup: %v", err)
	}
	cfg, err := LoadConfigFromLookup(baseCfg, nil)
	if err != nil {
		t.Fatalf("LoadConfigFromLookup: %v", err)
	}
	if len(cfg.BootstrapUsers) != 1 || cfg.BootstrapUsers[0].Email != DefaultE2EUser || cfg.BootstrapUsers[0].Password != DefaultE2EPassword {
		t.Fatalf("expected default E2E bootstrap user, got %+v", cfg.BootstrapUsers)
	}
	if cfg.ClaimsOverflowMaxBytes != DefaultClaimsOverflowMaxBytes {
		t.Fatalf("ClaimsOverflowMaxBytes = %d, want %d", cfg.ClaimsOverflowMaxBytes, DefaultClaimsOverflowMaxBytes)
	}

	if _, err := LoadConfigFromLookup(baseCfg, func(k string) (string, bool) {
		if k == EnvClaimsOverflowMaxBytes {
			return "1001", true
		}
		return "", false
	}); err == nil {
		t.Fatal("expected error for CLAIMS_OVERFLOW_MAX_BYTES > 1000")
	}
}

func TestCognitoAuthJWKSRevocationAndNegativePaths(t *testing.T) {
	p, _, _, _ := newTestPipeline(t, auth.AuthModeFederatedPrincipal, false, nil)

	// 1. InitiateAuth succeeds for seeded alice@corp.com even under FEDERATED_PRINCIPAL via SkipAuthFunc.
	rrAuth := doCognito(t, p, "InitiateAuth", map[string]any{
		"AuthFlow": "USER_PASSWORD_AUTH",
		"ClientId": DefaultE2EClientID,
		"AuthParameters": map[string]string{
			"USERNAME": DefaultE2EUser,
			"PASSWORD": DefaultE2EPassword,
		},
	})
	if rrAuth.Code != http.StatusOK {
		t.Fatalf("InitiateAuth status = %d, body=%s", rrAuth.Code, rrAuth.Body.String())
	}
	authDoc := decodeJSONRecorder(t, rrAuth)
	ar, _ := authDoc["AuthenticationResult"].(map[string]any)
	idTok, _ := ar["IdToken"].(string)
	accTok, _ := ar["AccessToken"].(string)
	refTok, _ := ar["RefreshToken"].(string)
	if idTok == "" || accTok == "" || refTok == "" {
		t.Fatalf("missing tokens in AuthenticationResult: %v", ar)
	}

	// 2. Verify /jwks.json exposes >=2048-bit RSA key and verifies IdToken via bridgecore/auth.JWKSVerifier.
	rrJWKS := httptest.NewRecorder()
	p.ServeHTTP(rrJWKS, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8094/jwks.json", nil))
	if rrJWKS.Code != http.StatusOK {
		t.Fatalf("/jwks.json status = %d", rrJWKS.Code)
	}
	var jwks struct {
		Keys []struct {
			Kty string `json:"kty"`
			Kid string `json:"kid"`
			N   string `json:"n"`
			E   string `json:"e"`
		} `json:"keys"`
	}
	if err := json.Unmarshal(rrJWKS.Body.Bytes(), &jwks); err != nil || len(jwks.Keys) == 0 {
		t.Fatalf("invalid JWKS: %v %s", err, rrJWKS.Body.String())
	}
	nBytes, _ := base64.RawURLEncoding.DecodeString(jwks.Keys[0].N)
	nBig := new(big.Int).SetBytes(nBytes)
	if nBig.BitLen() < 2048 {
		t.Fatalf("RSA key bits = %d, want >= 2048", nBig.BitLen())
	}
	_ = rsa.PublicKey{N: nBig, E: 65537}

	jv, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		StaticJWKS:        rrJWKS.Body.Bytes(),
		DisableBackground: true,
	})
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}
	defer func() { _ = jv.Close() }()
	claims, err := jv.Verify(t.Context(), idTok)
	if err != nil {
		t.Fatalf("IdToken failed JWKSVerifier.Verify: %v", err)
	}
	if claims.Email != DefaultE2EUser || claims.Subject == "" {
		t.Fatalf("unexpected IdToken claims: %+v", claims)
	}

	// 3. Wrong password -> 400 NotAuthorizedException.
	rrBadPW := doCognito(t, p, "InitiateAuth", map[string]any{
		"AuthFlow": "USER_PASSWORD_AUTH",
		"ClientId": DefaultE2EClientID,
		"AuthParameters": map[string]string{
			"USERNAME": DefaultE2EUser,
			"PASSWORD": "Wrong-Password-999!",
		},
	})
	if rrBadPW.Code != http.StatusBadRequest || decodeJSONRecorder(t, rrBadPW)["__type"] != "NotAuthorizedException" {
		t.Fatalf("wrong password = %d %s", rrBadPW.Code, rrBadPW.Body.String())
	}

	// 4. USER_SRP_AUTH -> 400 InvalidParameterException by default.
	rrSRP := doCognito(t, p, "InitiateAuth", map[string]any{
		"AuthFlow":       "USER_SRP_AUTH",
		"ClientId":       DefaultE2EClientID,
		"AuthParameters": map[string]string{"USERNAME": DefaultE2EUser},
	})
	if rrSRP.Code != http.StatusBadRequest || decodeJSONRecorder(t, rrSRP)["__type"] != "InvalidParameterException" {
		t.Fatalf("USER_SRP_AUTH = %d %s", rrSRP.Code, rrSRP.Body.String())
	}

	// 5. GetUser succeeds with valid AccessToken, rejects forged AccessToken with 400 NotAuthorizedException.
	rrGU := doCognito(t, p, "GetUser", map[string]any{"AccessToken": accTok})
	if rrGU.Code != http.StatusOK || decodeJSONRecorder(t, rrGU)["Username"] != DefaultE2EUser {
		t.Fatalf("GetUser valid = %d %s", rrGU.Code, rrGU.Body.String())
	}
	rrBadGU := doCognito(t, p, "GetUser", map[string]any{"AccessToken": "bad.jwt.sig"})
	if rrBadGU.Code != http.StatusBadRequest || decodeJSONRecorder(t, rrBadGU)["__type"] != "NotAuthorizedException" {
		t.Fatalf("GetUser forged = %d %s", rrBadGU.Code, rrBadGU.Body.String())
	}

	// 6. /oauth2/userInfo accepts valid Bearer, rejects forged Bearer with 401 + WWW-Authenticate.
	reqUI := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8094/oauth2/userInfo", nil)
	reqUI.Header.Set("Authorization", "Bearer "+accTok)
	rrUI := httptest.NewRecorder()
	p.ServeHTTP(rrUI, reqUI)
	if rrUI.Code != http.StatusOK || decodeJSONRecorder(t, rrUI)["email"] != DefaultE2EUser {
		t.Fatalf("/oauth2/userInfo valid = %d %s", rrUI.Code, rrUI.Body.String())
	}

	reqBadUI := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8094/oauth2/userInfo", nil)
	reqBadUI.Header.Set("Authorization", "Bearer bad.jwt.sig")
	rrBadUI := httptest.NewRecorder()
	p.ServeHTTP(rrBadUI, reqBadUI)
	if rrBadUI.Code != http.StatusUnauthorized || !strings.Contains(rrBadUI.Header().Get("WWW-Authenticate"), `Bearer error="invalid_token"`) {
		t.Fatalf("/oauth2/userInfo forged = %d hdr=%q body=%s", rrBadUI.Code, rrBadUI.Header().Get("WWW-Authenticate"), rrBadUI.Body.String())
	}

	// 7. GlobalSignOut revokes tokens immediately (both GetUser and /oauth2/userInfo + REFRESH_TOKEN_AUTH).
	rrGSO := doCognito(t, p, "GlobalSignOut", map[string]any{"AccessToken": accTok})
	if rrGSO.Code != http.StatusOK {
		t.Fatalf("GlobalSignOut = %d %s", rrGSO.Code, rrGSO.Body.String())
	}
	if rrGU2 := doCognito(t, p, "GetUser", map[string]any{"AccessToken": accTok}); rrGU2.Code != http.StatusBadRequest {
		t.Fatalf("GetUser after GlobalSignOut = %d, want 400", rrGU2.Code)
	}
	rrUI2 := httptest.NewRecorder()
	p.ServeHTTP(rrUI2, reqUI)
	if rrUI2.Code != http.StatusUnauthorized {
		t.Fatalf("/oauth2/userInfo after GlobalSignOut = %d, want 401", rrUI2.Code)
	}
	rrRef := doCognito(t, p, "InitiateAuth", map[string]any{
		"AuthFlow":       "REFRESH_TOKEN_AUTH",
		"ClientId":       DefaultE2EClientID,
		"AuthParameters": map[string]string{"REFRESH_TOKEN": refTok},
	})
	if rrRef.Code != http.StatusBadRequest {
		t.Fatalf("REFRESH_TOKEN_AUTH after GlobalSignOut = %d, want 400", rrRef.Code)
	}

	// 8. Re-authenticating after GlobalSignOut produces a fresh valid token immediately.
	rrAuth2 := doCognito(t, p, "InitiateAuth", map[string]any{
		"AuthFlow": "USER_PASSWORD_AUTH",
		"ClientId": DefaultE2EClientID,
		"AuthParameters": map[string]string{
			"USERNAME": DefaultE2EUser,
			"PASSWORD": DefaultE2EPassword,
		},
	})
	if rrAuth2.Code != http.StatusOK {
		t.Fatalf("re-auth after GlobalSignOut = %d %s", rrAuth2.Code, rrAuth2.Body.String())
	}
	accTok2 := decodeJSONRecorder(t, rrAuth2)["AuthenticationResult"].(map[string]any)["AccessToken"].(string)
	if rrGU3 := doCognito(t, p, "GetUser", map[string]any{"AccessToken": accTok2}); rrGU3.Code != http.StatusOK {
		t.Fatalf("GetUser on fresh token after GlobalSignOut = %d %s", rrGU3.Code, rrGU3.Body.String())
	}

	// 9. AdminGetUser without credentials under FEDERATED_PRINCIPAL MUST fail closed (400 NotAuthorizedException).
	rrAdminDenied := doCognito(t, p, "AdminGetUser", map[string]any{
		"UserPoolId": DefaultE2EPoolID,
		"Username":   DefaultE2EUser,
	})
	if rrAdminDenied.Code != http.StatusBadRequest || decodeJSONRecorder(t, rrAdminDenied)["__type"] != "NotAuthorizedException" {
		t.Fatalf("unsigned AdminGetUser under FEDERATED_PRINCIPAL = %d %s", rrAdminDenied.Code, rrAdminDenied.Body.String())
	}
}

func TestCognitoAdminCPGuardAndLifecycleInPassthrough(t *testing.T) {
	p, _, backend, _ := newTestPipeline(t, auth.AuthModeWorkloadPassthrough, false, nil)

	// 1. AdminGetUser works for seeded user.
	rrAdminGet := doCognito(t, p, "AdminGetUser", map[string]any{
		"UserPoolId": DefaultE2EPoolID,
		"Username":   DefaultE2EUser,
	})
	if rrAdminGet.Code != http.StatusOK || decodeJSONRecorder(t, rrAdminGet)["Username"] != DefaultE2EUser {
		t.Fatalf("AdminGetUser = %d %s", rrAdminGet.Code, rrAdminGet.Body.String())
	}

	// 2. CreateUserPool is blocked by cpguard when AUTO_PROVISION_DEV=false -> 400 AccessDeniedException + bridge-cpguard.
	rrPool := doCognito(t, p, "CreateUserPool", map[string]any{"PoolName": "new-pool"})
	if rrPool.Code != http.StatusBadRequest ||
		rrPool.Header().Get("X-Bridge-Error-Origin") != "bridge-cpguard" ||
		decodeJSONRecorder(t, rrPool)["__type"] != "AccessDeniedException" {
		t.Fatalf("cpguard CreateUserPool = %d hdr=%q body=%s", rrPool.Code, rrPool.Header().Get("X-Bridge-Error-Origin"), rrPool.Body.String())
	}

	// 3. SignUp + duplicate UsernameExistsException + ForgotPassword/ConfirmForgotPassword + AdminGroup ops.
	rrSU := doCognito(t, p, "SignUp", map[string]any{
		"ClientId": DefaultE2EClientID,
		"Username": "bob@corp.com",
		"Password": "Bob-Pass-123!",
		"UserAttributes": []map[string]string{
			{"Name": "email", "Value": "bob@corp.com"},
			{"Name": "name", "Value": "Bob"},
		},
	})
	if rrSU.Code != http.StatusOK || decodeJSONRecorder(t, rrSU)["UserSub"] == "" {
		t.Fatalf("SignUp = %d %s", rrSU.Code, rrSU.Body.String())
	}
	rrDup := doCognito(t, p, "SignUp", map[string]any{
		"ClientId": DefaultE2EClientID,
		"Username": "bob@corp.com",
		"Password": "Bob-Pass-123!",
	})
	if rrDup.Code != http.StatusBadRequest || decodeJSONRecorder(t, rrDup)["__type"] != "UsernameExistsException" {
		t.Fatalf("duplicate SignUp = %d %s", rrDup.Code, rrDup.Body.String())
	}

	rrAddGrp := doCognito(t, p, "AdminAddUserToGroup", map[string]any{
		"UserPoolId": DefaultE2EPoolID,
		"Username":   "bob@corp.com",
		"GroupName":  "engineering",
	})
	if rrAddGrp.Code != http.StatusOK {
		t.Fatalf("AdminAddUserToGroup = %d %s", rrAddGrp.Code, rrAddGrp.Body.String())
	}
	rrListGrp := doCognito(t, p, "ListUsersInGroup", map[string]any{
		"UserPoolId": DefaultE2EPoolID,
		"GroupName":  "engineering",
	})
	if rrListGrp.Code != http.StatusOK {
		t.Fatalf("ListUsersInGroup = %d %s", rrListGrp.Code, rrListGrp.Body.String())
	}
	grpUsers := decodeJSONRecorder(t, rrListGrp)["Users"].([]any)
	if len(grpUsers) != 1 {
		t.Fatalf("ListUsersInGroup count = %d, want 1", len(grpUsers))
	}

	oob, err := backend.SendOobCode(t.Context(), "bob@corp.com", "PASSWORD_RESET")
	if err != nil || oob == "" {
		t.Fatalf("SendOobCode: %v", err)
	}
	rrCFP := doCognito(t, p, "ConfirmForgotPassword", map[string]any{
		"ClientId":         DefaultE2EClientID,
		"Username":         "bob@corp.com",
		"ConfirmationCode": oob,
		"Password":         "Bob-NewPass-456!",
	})
	if rrCFP.Code != http.StatusOK {
		t.Fatalf("ConfirmForgotPassword = %d %s", rrCFP.Code, rrCFP.Body.String())
	}
	rrLoginNew := doCognito(t, p, "InitiateAuth", map[string]any{
		"AuthFlow": "USER_PASSWORD_AUTH",
		"ClientId": DefaultE2EClientID,
		"AuthParameters": map[string]string{
			"USERNAME": "bob@corp.com",
			"PASSWORD": "Bob-NewPass-456!",
		},
	})
	if rrLoginNew.Code != http.StatusOK {
		t.Fatalf("InitiateAuth after ConfirmForgotPassword = %d %s", rrLoginNew.Code, rrLoginNew.Body.String())
	}
}

func TestOIDCDiscoveryAndOAuth2Flows(t *testing.T) {
	p, _, _, _ := newTestPipeline(t, auth.AuthModeFederatedPrincipal, false, nil)

	// Root, Cognito pool, and Entra B2C discovery endpoints.
	discPaths := []string{
		"/.well-known/openid-configuration",
		"/" + DefaultE2EPoolID + "/.well-known/openid-configuration",
		"/contoso.onmicrosoft.com/B2C_1_susi/v2.0/.well-known/openid-configuration",
		"/contoso.onmicrosoft.com/B2C_1_susi/v2.0/.well-known/openid-configuration?api-version=1.0",
	}
	for _, dp := range discPaths {
		rr := httptest.NewRecorder()
		p.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8094"+dp, nil))
		if rr.Code != http.StatusOK {
			t.Fatalf("GET %s = %d %s", dp, rr.Code, rr.Body.String())
		}
		if rr.Header().Get("X-Ms-Version") != "" {
			t.Fatalf("unexpected X-Ms-Version on %s", dp)
		}
		doc := decodeJSONRecorder(t, rr)
		for _, reqKey := range []string{"issuer", "jwks_uri", "token_endpoint", "userinfo_endpoint"} {
			if doc[reqKey] == "" {
				t.Fatalf("discovery %s missing %s", dp, reqKey)
			}
		}
	}

	// /oauth2/token password grant -> /oauth2/token refresh_token -> /oauth2/token client_credentials -> authorization_code
	form := url.Values{}
	form.Set("grant_type", "password")
	form.Set("username", DefaultE2EUser)
	form.Set("password", DefaultE2EPassword)
	reqTok := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8094/oauth2/token", strings.NewReader(form.Encode()))
	reqTok.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rrTok := httptest.NewRecorder()
	p.ServeHTTP(rrTok, reqTok)
	if rrTok.Code != http.StatusOK {
		t.Fatalf("password grant = %d %s", rrTok.Code, rrTok.Body.String())
	}
	tokDoc := decodeJSONRecorder(t, rrTok)
	if tokDoc["access_token"] == "" || tokDoc["id_token"] == "" || tokDoc["refresh_token"] == "" {
		t.Fatalf("missing OAuth2 tokens: %v", tokDoc)
	}

	// Authorize -> authorization_code grant
	rrAuthz := httptest.NewRecorder()
	p.ServeHTTP(rrAuthz, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8094/oauth2/authorize?response_type=code&client_id=c1", nil))
	if rrAuthz.Code != http.StatusOK {
		t.Fatalf("authorize = %d %s", rrAuthz.Code, rrAuthz.Body.String())
	}
	code := decodeJSONRecorder(t, rrAuthz)["code"].(string)

	acForm := url.Values{}
	acForm.Set("grant_type", "authorization_code")
	acForm.Set("code", code)
	acForm.Set("client_id", "c1")
	reqAC := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8094/contoso.onmicrosoft.com/B2C_1_susi/oauth2/v2.0/token", strings.NewReader(acForm.Encode()))
	reqAC.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rrAC := httptest.NewRecorder()
	p.ServeHTTP(rrAC, reqAC)
	if rrAC.Code != http.StatusOK || decodeJSONRecorder(t, rrAC)["access_token"] == "" {
		t.Fatalf("authorization_code grant = %d %s", rrAC.Code, rrAC.Body.String())
	}
}

func TestBlockingClaimsOverflow1000BAndUTF8Safety(t *testing.T) {
	p, _, backend, spy := newTestPipeline(t, auth.AuthModeFederatedPrincipal, false, nil)

	// 1. Small claims <= 950B: no overflow.
	smallBody, _ := json.Marshal(map[string]any{
		"uid":          "small-user",
		"tid":          "tenant-a",
		"customClaims": map[string]any{"cognito:groups": []string{"readers"}},
	})
	reqSmall := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8094/_blocking/beforeCreate", bytes.NewReader(smallBody))
	reqSmall.Header.Set("Content-Type", "application/json")
	rrSmall := httptest.NewRecorder()
	p.ServeHTTP(rrSmall, reqSmall)
	if rrSmall.Code != http.StatusOK {
		t.Fatalf("beforeCreate small = %d %s", rrSmall.Code, rrSmall.Body.String())
	}
	smallDoc := decodeJSONRecorder(t, rrSmall)
	smallClaims := smallDoc["customClaims"].(map[string]any)
	if smallClaims["claims_overflow"] != nil {
		t.Fatalf("unexpected claims_overflow on small claims: %v", smallClaims)
	}

	// 2. Oversized 45 groups + multi-byte UTF-8 CJK/emoji roles > 1,000B -> 200 OK, claims_overflow=true, <= 950B UTF-8, persisted + metric incremented.
	bigGroups := make([]string, 45)
	for i := range bigGroups {
		bigGroups[i] = fmt.Sprintf("enterprise-role-permission-group-日本語-%03d", i)
	}
	bigBody, _ := json.Marshal(map[string]any{
		"uid": "overflow-u1",
		"tid": "tenant-contoso",
		"customClaims": map[string]any{
			"cognito:groups": bigGroups,
			"roles":          []string{"admin-🔐", "editor-🔐", "auditor-🔐"},
			"custom_blob":    strings.Repeat("あ", 120), // 360 UTF-8 bytes
		},
	})
	reqBig := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8094/_blocking/beforeSignIn", bytes.NewReader(bigBody))
	reqBig.Header.Set("Content-Type", "application/json")
	rrBig := httptest.NewRecorder()
	p.ServeHTTP(rrBig, reqBig)
	if rrBig.Code != http.StatusOK {
		t.Fatalf("beforeSignIn overflow = %d %s", rrBig.Code, rrBig.Body.String())
	}
	bigDoc := decodeJSONRecorder(t, rrBig)
	trimmed := bigDoc["customClaims"].(map[string]any)
	if trimmed["claims_overflow"] != true || trimmed["claims_ref"] != "overflow-u1" {
		t.Fatalf("missing claims_overflow/claims_ref: %v", trimmed)
	}
	compact := compactJSONBytes(trimmed)
	if len(compact) > DefaultClaimsOverflowMaxBytes || len(compact) > 1000 {
		t.Fatalf("trimmed UTF-8 JSON len = %dB, exceeded budget (%dB): %s", len(compact), DefaultClaimsOverflowMaxBytes, string(compact))
	}
	// When tid is set (tenant test mode), signed RS256 idToken is returned and its payload is also <= 1000B.
	idTokStr, ok := bigDoc["idToken"].(string)
	if !ok || idTokStr == "" {
		t.Fatalf("expected idToken in tenant blocking response: %v", bigDoc)
	}
	parts := strings.Split(idTokStr, ".")
	if len(parts) != 3 {
		t.Fatalf("malformed idToken: %q", idTokStr)
	}
	payloadRaw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil || len(payloadRaw) > 1000 {
		t.Fatalf("idToken payload len=%d err=%v", len(payloadRaw), err)
	}

	stored, err := backend.GetOverflowClaims(t.Context(), "overflow-u1")
	if err != nil {
		t.Fatalf("GetOverflowClaims: %v", err)
	}
	if storedGroups, ok := stored["cognito:groups"].([]any); !ok || len(storedGroups) != 45 {
		t.Fatalf("overflow store did not preserve full 45 groups: %v", stored["cognito:groups"])
	}
	if spy.count(BridgeSlug, ClaimsOverflowWarningFeature) != 1 {
		t.Fatalf("unmapped warning count = %d, want 1", spy.count(BridgeSlug, ClaimsOverflowWarningFeature))
	}

	// Verify real Prometheus telemetry counter increment.
	m := telemetry.NewMetrics()
	m.InitBridgeMetrics(BridgeSlug, "identitytoolkit")
	bh := NewBlockingClaimsHandler(Config{ClaimsOverflowMaxBytes: 950}, backend, nil, m)
	rrProm := httptest.NewRecorder()
	_ = bh.Handle(rrProm, httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8094/_blocking/beforeSignIn", bytes.NewReader(bigBody)))
	if rrProm.Code != http.StatusOK {
		t.Fatalf("bh.Handle status = %d", rrProm.Code)
	}
	rrMetrics := httptest.NewRecorder()
	m.Handler().ServeHTTP(rrMetrics, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(rrMetrics.Body.String(), `gcp_bridge_unmapped_feature_warnings_total{bridge="identity-cognito-entra",feature="custom_claims_overflow_1000b"} 1`) {
		t.Fatalf("missing expected prometheus counter in /metrics:\n%s", rrMetrics.Body.String())
	}
}

func TestMigrationHookProgressiveImport(t *testing.T) {
	hookSecret := "mig-secret-1"
	var sawSig bool
	legacySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		mac := hmac.New(sha256.New, []byte(hookSecret))
		_, _ = mac.Write(raw)
		wantSig := "sha256=" + hex.EncodeToString(mac.Sum(nil))
		sawSig = (r.Header.Get("X-Bridge-Migration-Signature") == wantSig)
		_ = json.NewEncoder(w).Encode(MigrationResult{
			Verified:    true,
			Sub:         "legacy-sub-999",
			Email:       "legacy@corp.com",
			DisplayName: "Legacy User",
			Groups:      []string{"migrated"},
		})
	}))
	defer legacySrv.Close()

	p, _, backend, _ := newTestPipeline(t, auth.AuthModeFederatedPrincipal, false, map[string]string{
		EnvMigrationHookURL:    legacySrv.URL,
		EnvMigrationHookSecret: hookSecret,
	})

	rr := doCognito(t, p, "InitiateAuth", map[string]any{
		"AuthFlow": "USER_PASSWORD_AUTH",
		"ClientId": DefaultE2EClientID,
		"AuthParameters": map[string]string{
			"USERNAME": "legacy@corp.com",
			"PASSWORD": "Legacy-Password-1!",
		},
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("progressive migration InitiateAuth = %d %s", rr.Code, rr.Body.String())
	}
	if !sawSig {
		t.Fatal("legacy migration hook did not receive valid HMAC signature")
	}
	u, err := backend.LookupByID(t.Context(), "legacy-sub-999")
	if err != nil || u.Email != "legacy@corp.com" {
		t.Fatalf("migrated user sub not preserved 1:1: %+v err=%v", u, err)
	}
}

func TestRespondToAuthChallengeAndIdentityToolkitBackendHTTP(t *testing.T) {
	p, _, _, _ := newTestPipeline(t, auth.AuthModeFederatedPrincipal, false, nil)

	// RespondToAuthChallenge NEW_PASSWORD_REQUIRED & SOFTWARE_TOKEN_MFA & SMS_MFA.
	for _, tc := range []struct {
		challenge string
		respKey   string
		respVal   string
	}{
		{"NEW_PASSWORD_REQUIRED", "NEW_PASSWORD", "Updated-Pass-789!"},
		{"SOFTWARE_TOKEN_MFA", "SOFTWARE_TOKEN_MFA_CODE", "123456"},
		{"SMS_MFA", "SMS_MFA_CODE", "654321"},
	} {
		rr := doCognito(t, p, "RespondToAuthChallenge", map[string]any{
			"ChallengeName": tc.challenge,
			"ClientId":      DefaultE2EClientID,
			"Session":       "sess-1",
			"ChallengeResponses": map[string]string{
				"USERNAME": DefaultE2EUser,
				tc.respKey: tc.respVal,
			},
		})
		if rr.Code != http.StatusOK {
			t.Fatalf("RespondToAuthChallenge(%s) = %d %s", tc.challenge, rr.Code, rr.Body.String())
		}
		ar, _ := decodeJSONRecorder(t, rr)["AuthenticationResult"].(map[string]any)
		if ar["IdToken"] == "" || ar["AccessToken"] == "" {
			t.Fatalf("RespondToAuthChallenge(%s) missing tokens: %v", tc.challenge, ar)
		}
	}

	// IdentityToolkitBackend HTTP round-trip verification (batchCreate + lookup + signInWithPassword + revokeRefreshTokens).
	var calls []string
	var mu sync.Mutex
	fakeIDP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls = append(calls, r.URL.Path)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "accounts:batchCreate"):
			_, _ = w.Write([]byte(`{"error":[]}`))
		case strings.HasSuffix(r.URL.Path, "accounts:lookup"):
			_, _ = w.Write([]byte(`{"users":[{"localId":"uid-1","email":"alice@corp.com","emailVerified":true,"customAttributes":"{\"cognito:groups\":[\"admins\"]}"}]}`))
		case strings.HasSuffix(r.URL.Path, "accounts:signInWithPassword"):
			_, _ = w.Write([]byte(`{"localId":"uid-1","email":"alice@corp.com","idToken":"t","refreshToken":"r"}`))
		case strings.HasSuffix(r.URL.Path, "accounts:revokeRefreshTokens"):
			_, _ = w.Write([]byte(`{}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer fakeIDP.Close()

	bk := NewIdentityToolkitBackend(t.Context(), Config{
		ProjectID:               "demo-project",
		IdentityToolkitEndpoint: fakeIDP.URL,
		TargetingMockGCP:        true,
	}, nil)
	defer func() { _ = bk.Close() }()

	if err := bk.SeedUsers(t.Context(), []BootstrapUser{{
		Username: "alice@corp.com",
		Email:    "alice@corp.com",
		Password: "pw",
	}}); err != nil {
		t.Fatalf("IdentityToolkitBackend.SeedUsers: %v", err)
	}
	u, err := bk.SignInWithPassword(t.Context(), "alice@corp.com", "pw")
	if err != nil || u.LocalID != "uid-1" || len(u.Groups) != 1 || u.Groups[0] != "admins" {
		t.Fatalf("IdentityToolkitBackend.SignInWithPassword = (%+v, %v)", u, err)
	}
	if err := bk.RevokeRefreshTokens(t.Context(), "uid-1"); err != nil {
		t.Fatalf("RevokeRefreshTokens: %v", err)
	}
	if err := bk.ReadinessCheck(t.Context()); err == nil {
		t.Fatalf("expected ReadinessCheck error when /healthz/ready returns 404")
	}
}
