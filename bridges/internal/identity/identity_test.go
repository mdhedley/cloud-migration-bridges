package identity

import (
	"bytes"
	"context"
	"crypto"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/firestore"
	"cloud.google.com/go/firestore/apiv1/firestorepb"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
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
	p, _, _, _ := newTestPipeline(t, auth.AuthModeWorkloadPassthrough, false, nil)

	// 1. AdminCreateUser -> InitiateAuth returns NEW_PASSWORD_REQUIRED + real Session -> RespondToAuthChallenge succeeds.
	rrCreate := doCognito(t, p, "AdminCreateUser", map[string]any{
		"UserPoolId":        DefaultE2EPoolID,
		"Username":          "tempuser@corp.com",
		"TemporaryPassword": "Temp-Pass-123!",
	})
	if rrCreate.Code != http.StatusOK {
		t.Fatalf("AdminCreateUser = %d %s", rrCreate.Code, rrCreate.Body.String())
	}
	rrInit := doCognito(t, p, "InitiateAuth", map[string]any{
		"AuthFlow": "USER_PASSWORD_AUTH",
		"ClientId": DefaultE2EClientID,
		"AuthParameters": map[string]string{
			"USERNAME": "tempuser@corp.com",
			"PASSWORD": "Temp-Pass-123!",
		},
	})
	if rrInit.Code != http.StatusOK {
		t.Fatalf("InitiateAuth temp user = %d %s", rrInit.Code, rrInit.Body.String())
	}
	initDoc := decodeJSONRecorder(t, rrInit)
	if initDoc["ChallengeName"] != "NEW_PASSWORD_REQUIRED" {
		t.Fatalf("expected NEW_PASSWORD_REQUIRED challenge, got %v", initDoc)
	}
	challengeSess, _ := initDoc["Session"].(string)
	if challengeSess == "" {
		t.Fatalf("expected non-empty challenge Session, got %v", initDoc)
	}

	rrNewPW := doCognito(t, p, "RespondToAuthChallenge", map[string]any{
		"ChallengeName": "NEW_PASSWORD_REQUIRED",
		"ClientId":      DefaultE2EClientID,
		"Session":       challengeSess,
		"ChallengeResponses": map[string]string{
			"USERNAME":     "tempuser@corp.com",
			"NEW_PASSWORD": "Updated-Pass-789!",
		},
	})
	if rrNewPW.Code != http.StatusOK {
		t.Fatalf("RespondToAuthChallenge(NEW_PASSWORD_REQUIRED) = %d %s", rrNewPW.Code, rrNewPW.Body.String())
	}
	arNewPW, _ := decodeJSONRecorder(t, rrNewPW)["AuthenticationResult"].(map[string]any)
	if arNewPW["IdToken"] == "" || arNewPW["AccessToken"] == "" {
		t.Fatalf("RespondToAuthChallenge(NEW_PASSWORD_REQUIRED) missing tokens: %v", arNewPW)
	}

	// 2. SOFTWARE_TOKEN_MFA & SMS_MFA.
	for _, tc := range []struct {
		challenge string
		respKey   string
		respVal   string
	}{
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

type mockOverflowFirestoreServer struct {
	firestorepb.UnimplementedFirestoreServer
}

func (m *mockOverflowFirestoreServer) Commit(context.Context, *firestorepb.CommitRequest) (*firestorepb.CommitResponse, error) {
	return nil, status.Error(codes.PermissionDenied, "permission denied")
}

func (m *mockOverflowFirestoreServer) BatchGetDocuments(_ *firestorepb.BatchGetDocumentsRequest, stream firestorepb.Firestore_BatchGetDocumentsServer) error {
	return status.Error(codes.NotFound, "not found")
}

func (m *mockOverflowFirestoreServer) GetDocument(context.Context, *firestorepb.GetDocumentRequest) (*firestorepb.Document, error) {
	return nil, status.Error(codes.NotFound, "not found")
}

func TestIdentityAdversarialSecurityRegressions(t *testing.T) {
	p, signer, _, _ := newTestPipeline(t, auth.AuthModeFederatedPrincipal, false, nil)

	// Gap 1: Multi-header Authorization on /oauth2/userInfo & SkipAuth bypass check.
	rrAuth := doCognito(t, p, "InitiateAuth", map[string]any{
		"AuthFlow": "USER_PASSWORD_AUTH",
		"ClientId": DefaultE2EClientID,
		"AuthParameters": map[string]string{
			"USERNAME": DefaultE2EUser,
			"PASSWORD": DefaultE2EPassword,
		},
	})
	if rrAuth.Code != http.StatusOK {
		t.Fatalf("InitiateAuth = %d %s", rrAuth.Code, rrAuth.Body.String())
	}
	ar := decodeJSONRecorder(t, rrAuth)["AuthenticationResult"].(map[string]any)
	accTok := ar["AccessToken"].(string)
	idTok := ar["IdToken"].(string)

	reqDualUI := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8094/oauth2/userInfo", nil)
	reqDualUI.Header.Add("Authorization", "Custom dummy")
	reqDualUI.Header.Add("Authorization", "Bearer "+accTok)
	rrDualUI := httptest.NewRecorder()
	p.ServeHTTP(rrDualUI, reqDualUI)
	if rrDualUI.Code != http.StatusUnauthorized {
		t.Fatalf("dual Auth on /oauth2/userInfo = %d, want 401", rrDualUI.Code)
	}

	reqSmuggleCognito := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8094/", strings.NewReader(`{"AccessToken":"`+accTok+`"}`))
	reqSmuggleCognito.Header.Set("Content-Type", "application/x-amz-json-1.1")
	reqSmuggleCognito.Header.Set("X-Amz-Target", "AWSCognitoIdentityProviderService.GetUser")
	reqSmuggleCognito.Header.Add("Authorization", "")
	reqSmuggleCognito.Header.Add("Authorization", "Bearer forged.bad.jwt")
	rrSmuggleCognito := httptest.NewRecorder()
	p.ServeHTTP(rrSmuggleCognito, reqSmuggleCognito)
	if rrSmuggleCognito.Code != http.StatusBadRequest {
		t.Fatalf("leading empty + forged Bearer on Cognito GetUser = %d, want 400", rrSmuggleCognito.Code)
	}

	// Gap 2b: IdToken (token_use: "id") MUST be rejected on GetUser, UpdateUserAttributes, ChangePassword, GlobalSignOut.
	for _, tc := range []struct {
		op   string
		body map[string]any
	}{
		{"GetUser", map[string]any{"AccessToken": idTok}},
		{"UpdateUserAttributes", map[string]any{"AccessToken": idTok, "UserAttributes": []map[string]string{{"Name": "name", "Value": "Evil"}}}},
		{"ChangePassword", map[string]any{"AccessToken": idTok, "PreviousPassword": DefaultE2EPassword, "ProposedPassword": "New-Password-1!"}},
		{"GlobalSignOut", map[string]any{"AccessToken": idTok}},
	} {
		rr := doCognito(t, p, tc.op, tc.body)
		if rr.Code != http.StatusBadRequest || decodeJSONRecorder(t, rr)["__type"] != "NotAuthorizedException" {
			t.Fatalf("%s accepted IdToken (%d %s), want 400 NotAuthorizedException", tc.op, rr.Code, rr.Body.String())
		}
	}

	// Gap 2a: RespondToAuthChallenge(NEW_PASSWORD_REQUIRED) requires active single-use matching Session.
	pPass, _, _, _ := newTestPipeline(t, auth.AuthModeWorkloadPassthrough, false, nil)
	if rr := doCognito(t, pPass, "AdminCreateUser", map[string]any{
		"UserPoolId":        DefaultE2EPoolID,
		"Username":          "chal-user@corp.com",
		"TemporaryPassword": "Temp-Password-1!",
	}); rr.Code != http.StatusOK {
		t.Fatalf("AdminCreateUser = %d %s", rr.Code, rr.Body.String())
	}
	rrInit := doCognito(t, pPass, "InitiateAuth", map[string]any{
		"AuthFlow": "USER_PASSWORD_AUTH",
		"ClientId": DefaultE2EClientID,
		"AuthParameters": map[string]string{
			"USERNAME": "chal-user@corp.com",
			"PASSWORD": "Temp-Password-1!",
		},
	})
	realSess, _ := decodeJSONRecorder(t, rrInit)["Session"].(string)
	if realSess == "" {
		t.Fatalf("missing Session from InitiateAuth: %s", rrInit.Body.String())
	}

	// Empty session, forged session, wrong-user session, wrong-client session all fail closed.
	for _, badCase := range []struct {
		name     string
		session  string
		username string
		clientID string
	}{
		{"empty_session", "", "chal-user@corp.com", DefaultE2EClientID},
		{"forged_session", "sess-1", "chal-user@corp.com", DefaultE2EClientID},
		{"wrong_user", realSess, DefaultE2EUser, DefaultE2EClientID},
		{"wrong_client", realSess, "chal-user@corp.com", "other-client"},
	} {
		rrBad := doCognito(t, pPass, "RespondToAuthChallenge", map[string]any{
			"ChallengeName": "NEW_PASSWORD_REQUIRED",
			"ClientId":      badCase.clientID,
			"Session":       badCase.session,
			"ChallengeResponses": map[string]string{
				"USERNAME":     badCase.username,
				"NEW_PASSWORD": "Hijacked-Password-1!",
			},
		})
		if rrBad.Code != http.StatusBadRequest || decodeJSONRecorder(t, rrBad)["__type"] != "NotAuthorizedException" {
			t.Fatalf("%s = %d %s, want 400 NotAuthorizedException", badCase.name, rrBad.Code, rrBad.Body.String())
		}
	}
	// Real session succeeds once, then replay fails.
	rrGood := doCognito(t, pPass, "RespondToAuthChallenge", map[string]any{
		"ChallengeName": "NEW_PASSWORD_REQUIRED",
		"ClientId":      DefaultE2EClientID,
		"Session":       realSess,
		"ChallengeResponses": map[string]string{
			"USERNAME":     "chal-user@corp.com",
			"NEW_PASSWORD": "Real-New-Password-1!",
		},
	})
	if rrGood.Code != http.StatusOK {
		t.Fatalf("valid RespondToAuthChallenge = %d %s", rrGood.Code, rrGood.Body.String())
	}
	rrReplay := doCognito(t, pPass, "RespondToAuthChallenge", map[string]any{
		"ChallengeName": "NEW_PASSWORD_REQUIRED",
		"ClientId":      DefaultE2EClientID,
		"Session":       realSess,
		"ChallengeResponses": map[string]string{
			"USERNAME":     "chal-user@corp.com",
			"NEW_PASSWORD": "Replay-Password-2!",
		},
	})
	if rrReplay.Code != http.StatusBadRequest {
		t.Fatalf("replayed RespondToAuthChallenge = %d, want 400", rrReplay.Code)
	}

	// Gap 2c: External JWT lacking iat MUST fail VerifyToken after RevokeUser and CheckValidSince when validSince > 0.
	extPriv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	extNB64 := base64.RawURLEncoding.EncodeToString(extPriv.N.Bytes())
	extEB64 := base64.RawURLEncoding.EncodeToString(big.NewInt(int64(extPriv.E)).Bytes())
	extJWKS, _ := json.Marshal(map[string]any{
		"keys": []map[string]any{{"kty": "RSA", "kid": "ext-1", "use": "sig", "alg": "RS256", "n": extNB64, "e": extEB64}},
	})
	extVerifier, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{StaticJWKS: extJWKS, DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = extVerifier.Close() }()
	extSigner, err := NewTokenSigner("", extVerifier)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = extSigner.Close() }()

	hdrB, _ := json.Marshal(map[string]string{"alg": "RS256", "typ": "JWT", "kid": "ext-1"})
	payB, _ := json.Marshal(map[string]any{
		"sub": "ext-user-1",
		"iss": "https://external.example",
		"aud": "client-1",
		"exp": time.Now().UTC().Add(time.Hour).Unix(),
		// Intentionally NO "iat" claim
	})
	si := base64.RawURLEncoding.EncodeToString(hdrB) + "." + base64.RawURLEncoding.EncodeToString(payB)
	sum := sha256.Sum256([]byte(si))
	sig, err := rsa.SignPKCS1v15(rand.Reader, extPriv, crypto.SHA256, sum[:])
	if err != nil {
		t.Fatal(err)
	}
	noIatJWT := si + "." + base64.RawURLEncoding.EncodeToString(sig)

	claimsBefore, err := extSigner.VerifyToken(context.Background(), noIatJWT)
	if err != nil {
		t.Fatalf("VerifyToken before revoke err = %v", err)
	}
	if err := extSigner.CheckValidSince(claimsBefore, time.Now().UTC().Unix()+60); err == nil {
		t.Fatal("CheckValidSince accepted iat-less JWT with future validSince, want ErrExpiredToken")
	}
	extSigner.RevokeUser("ext-user-1")
	if _, err := extSigner.VerifyToken(context.Background(), noIatJWT); err == nil {
		t.Fatal("VerifyToken accepted iat-less JWT after RevokeUser, want ErrExpiredToken")
	}
	_ = signer

	// Gap 2d: >900B sub + tid + issueToken=true MUST stay <= 1000B in idToken claims.
	longUID := strings.Repeat("u", 950)
	reqBig := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8094/_blocking/beforeSignIn", strings.NewReader(fmt.Sprintf(`{"uid":%q,"tenantId":"tenant-1","issueToken":true}`, longUID)))
	reqBig.Header.Set("Content-Type", "application/json")
	rrBig := httptest.NewRecorder()
	p.ServeHTTP(rrBig, reqBig)
	if rrBig.Code != http.StatusOK {
		t.Fatalf("blocking long sub = %d %s", rrBig.Code, rrBig.Body.String())
	}
	bigDoc := decodeJSONRecorder(t, rrBig)
	tokStr, _ := bigDoc["idToken"].(string)
	parts := strings.Split(tokStr, ".")
	if len(parts) != 3 {
		t.Fatalf("expected JWT idToken, got %q", tokStr)
	}
	payloadRaw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	if len(payloadRaw) > HardClaimsOverflowCeilingBytes {
		t.Fatalf("idToken claims payload = %d bytes (> %d ceiling): %s", len(payloadRaw), HardClaimsOverflowCeilingBytes, string(payloadRaw))
	}

	// Gap 2e: GetOverflowClaims falls back to b.overflow[uid] when Firestore returns NotFound.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	firestorepb.RegisterFirestoreServer(gs, &mockOverflowFirestoreServer{})
	go func() { _ = gs.Serve(ln) }()
	defer gs.Stop()

	fsClient, err := firestore.NewClient(context.Background(), "demo-project",
		option.WithEndpoint(ln.Addr().String()),
		option.WithoutAuthentication(),
		option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fsClient.Close() }()

	bkFS := &IdentityToolkitBackend{
		cfg:        Config{ProjectID: "demo-project"},
		httpClient: &http.Client{Timeout: time.Second},
		fsClient:   fsClient,
		overflow:   make(map[string]map[string]any),
	}
	if err := bkFS.PutOverflowClaims(context.Background(), "uid-fallback", map[string]any{"roles": []string{"admin"}}); err != nil {
		t.Fatalf("PutOverflowClaims: %v", err)
	}
	gotOverflow, err := bkFS.GetOverflowClaims(context.Background(), "uid-fallback")
	if err != nil {
		t.Fatalf("GetOverflowClaims after Firestore PermissionDenied+NotFound err = %v", err)
	}
	if roles, _ := gotOverflow["roles"].([]string); len(roles) != 1 || roles[0] != "admin" {
		t.Fatalf("unexpected fallback overflow claims: %#v", gotOverflow)
	}

	// Gap B: /oauth2/token grant_type=password MUST reject ForceChangePassword users with 400 invalid_grant.
	if rr := doCognito(t, pPass, "AdminCreateUser", map[string]any{
		"UserPoolId":        DefaultE2EPoolID,
		"Username":          "oauth-forced@corp.com",
		"TemporaryPassword": "Temp-Password-99!",
	}); rr.Code != http.StatusOK {
		t.Fatalf("AdminCreateUser(oauth-forced) = %d %s", rr.Code, rr.Body.String())
	}
	form := url.Values{
		"grant_type": {"password"},
		"username":   {"oauth-forced@corp.com"},
		"password":   {"Temp-Password-99!"},
		"client_id":  {DefaultE2EClientID},
	}.Encode()
	reqPWGrant := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8094/oauth2/token", strings.NewReader(form))
	reqPWGrant.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rrPWGrant := httptest.NewRecorder()
	pPass.ServeHTTP(rrPWGrant, reqPWGrant)
	if rrPWGrant.Code != http.StatusBadRequest {
		t.Fatalf("oauth2 password grant for ForceChangePassword user = %d %s, want 400", rrPWGrant.Code, rrPWGrant.Body.String())
	}
	pwGrantDoc := decodeJSONRecorder(t, rrPWGrant)
	if pwGrantDoc["error"] != "invalid_grant" || pwGrantDoc["access_token"] != nil {
		t.Fatalf("expected invalid_grant with no tokens, got %v", pwGrantDoc)
	}

	// Also verify grant_type=password succeeds once ForceChangePassword is cleared via RespondToAuthChallenge.
	formCleared := url.Values{
		"grant_type": {"password"},
		"username":   {"chal-user@corp.com"},
		"password":   {"Real-New-Password-1!"},
		"client_id":  {DefaultE2EClientID},
	}.Encode()
	reqPWOK := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8094/oauth2/token", strings.NewReader(formCleared))
	reqPWOK.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rrPWOK := httptest.NewRecorder()
	pPass.ServeHTTP(rrPWOK, reqPWOK)
	if rrPWOK.Code != http.StatusOK || decodeJSONRecorder(t, rrPWOK)["access_token"] == nil {
		t.Fatalf("oauth2 password grant after NEW_PASSWORD_REQUIRED = %d %s, want 200 with tokens", rrPWOK.Code, rrPWOK.Body.String())
	}

	// Reviewer Minor 1: ConsumeChallengeSession rejects empty clientID when entry.ClientID is non-empty.
	pinnedSess := extSigner.CreateChallengeSession("NEW_PASSWORD_REQUIRED", "oauth-forced@corp.com", "uid-pinned", "expected-client", 5*time.Minute)
	if err := extSigner.ConsumeChallengeSession(pinnedSess, "NEW_PASSWORD_REQUIRED", "oauth-forced@corp.com", "uid-pinned", ""); err == nil {
		t.Fatal("ConsumeChallengeSession accepted empty clientID for non-empty entry.ClientID")
	}
	if err := extSigner.ConsumeChallengeSession(pinnedSess, "NEW_PASSWORD_REQUIRED", "oauth-forced@corp.com", "uid-pinned", "expected-client"); err != nil {
		t.Fatalf("ConsumeChallengeSession with matching clientID failed: %v", err)
	}
}

func TestIdentityForceChangePasswordAndUserInfoTokenUseRegressions(t *testing.T) {
	p, _, _, _ := newTestPipeline(t, auth.AuthModeWorkloadPassthrough, false, nil)

	// 1. ForceChangePassword user MUST be rejected on /oauth2/authorize.
	if rr := doCognito(t, p, "AdminCreateUser", map[string]any{
		"UserPoolId":        DefaultE2EPoolID,
		"Username":          "forced-authz@corp.com",
		"TemporaryPassword": "Temp-Password-99!",
	}); rr.Code != http.StatusOK {
		t.Fatalf("AdminCreateUser = %d %s", rr.Code, rr.Body.String())
	}
	reqForcedAuthz := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8094/oauth2/authorize?response_type=code&client_id="+DefaultE2EClientID+"&login_hint=forced-authz@corp.com", nil)
	rrForcedAuthz := httptest.NewRecorder()
	p.ServeHTTP(rrForcedAuthz, reqForcedAuthz)
	if rrForcedAuthz.Code == http.StatusOK {
		t.Fatalf("/oauth2/authorize for ForceChangePassword user succeeded: %s", rrForcedAuthz.Body.String())
	}

	// 2. Disabled user MUST be rejected on /oauth2/authorize.
	if rr := doCognito(t, p, "AdminCreateUser", map[string]any{
		"UserPoolId":        DefaultE2EPoolID,
		"Username":          "disabled-authz@corp.com",
		"TemporaryPassword": "Temp-Password-99!",
	}); rr.Code != http.StatusOK {
		t.Fatalf("AdminCreateUser(disabled) = %d %s", rr.Code, rr.Body.String())
	}
	if rr := doCognito(t, p, "AdminSetUserPassword", map[string]any{
		"UserPoolId": DefaultE2EPoolID,
		"Username":   "disabled-authz@corp.com",
		"Password":   "Perm-Password-1!",
		"Permanent":  true,
	}); rr.Code != http.StatusOK {
		t.Fatalf("AdminSetUserPassword(permanent) = %d %s", rr.Code, rr.Body.String())
	}
	if rr := doCognito(t, p, "AdminDisableUser", map[string]any{
		"UserPoolId": DefaultE2EPoolID,
		"Username":   "disabled-authz@corp.com",
	}); rr.Code != http.StatusOK {
		t.Fatalf("AdminDisableUser = %d %s", rr.Code, rr.Body.String())
	}
	reqDisAuthz := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8094/oauth2/authorize?response_type=code&client_id="+DefaultE2EClientID+"&login_hint=disabled-authz@corp.com", nil)
	rrDisAuthz := httptest.NewRecorder()
	p.ServeHTTP(rrDisAuthz, reqDisAuthz)
	if rrDisAuthz.Code == http.StatusOK {
		t.Fatalf("/oauth2/authorize for Disabled user succeeded: %s", rrDisAuthz.Body.String())
	}

	// 3. Pre-issued auth code AND pre-issued RefreshToken/AccessToken MUST fail after AdminSetUserPassword(Permanent: false).
	if rr := doCognito(t, p, "AdminCreateUser", map[string]any{
		"UserPoolId":        DefaultE2EPoolID,
		"Username":          "refuser@corp.com",
		"TemporaryPassword": "Temp-Password-99!",
	}); rr.Code != http.StatusOK {
		t.Fatalf("AdminCreateUser(refuser) = %d %s", rr.Code, rr.Body.String())
	}
	if rr := doCognito(t, p, "AdminSetUserPassword", map[string]any{
		"UserPoolId": DefaultE2EPoolID,
		"Username":   "refuser@corp.com",
		"Password":   "Perm-Password-1!",
		"Permanent":  true,
	}); rr.Code != http.StatusOK {
		t.Fatalf("AdminSetUserPassword(permanent refuser) = %d %s", rr.Code, rr.Body.String())
	}
	rrLogin := doCognito(t, p, "InitiateAuth", map[string]any{
		"AuthFlow": "USER_PASSWORD_AUTH",
		"ClientId": DefaultE2EClientID,
		"AuthParameters": map[string]string{
			"USERNAME": "refuser@corp.com",
			"PASSWORD": "Perm-Password-1!",
		},
	})
	if rrLogin.Code != http.StatusOK {
		t.Fatalf("InitiateAuth(refuser) = %d %s", rrLogin.Code, rrLogin.Body.String())
	}
	authRes := decodeJSONRecorder(t, rrLogin)["AuthenticationResult"].(map[string]any)
	accTok := authRes["AccessToken"].(string)
	idTok := authRes["IdToken"].(string)
	refTok := authRes["RefreshToken"].(string)

	// Mint an authorization code while active, before forcing password change.
	rrCode := httptest.NewRecorder()
	p.ServeHTTP(rrCode, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8094/oauth2/authorize?response_type=code&client_id="+DefaultE2EClientID+"&login_hint=refuser@corp.com", nil))
	if rrCode.Code != http.StatusOK {
		t.Fatalf("authorize(active refuser) = %d %s", rrCode.Code, rrCode.Body.String())
	}
	preCode := decodeJSONRecorder(t, rrCode)["code"].(string)

	// /oauth2/userInfo accepts AccessToken (space or tab) and MUST reject IdToken (token_use=="id"), bare Bearer, and Bearer\tforged.
	for _, hdr := range []string{"Bearer " + accTok, "Bearer\t" + accTok} {
		reqUI := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8094/oauth2/userInfo", nil)
		reqUI.Header.Set("Authorization", hdr)
		rrUI := httptest.NewRecorder()
		p.ServeHTTP(rrUI, reqUI)
		if rrUI.Code != http.StatusOK {
			t.Fatalf("/oauth2/userInfo with valid AccessToken (%q) = %d %s", hdr[:8], rrUI.Code, rrUI.Body.String())
		}
	}
	for _, badHdr := range []string{"Bearer " + idTok, "Bearer", "Bearer\t", "Bearer\tforged.bad.jwt"} {
		reqUI := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8094/oauth2/userInfo", nil)
		reqUI.Header.Set("Authorization", badHdr)
		rrUI := httptest.NewRecorder()
		p.ServeHTTP(rrUI, reqUI)
		if rrUI.Code != http.StatusUnauthorized {
			t.Fatalf("/oauth2/userInfo with invalid/IdToken (%q) = %d, want 401 (body=%s)", badHdr[:min(len(badHdr), 16)], rrUI.Code, rrUI.Body.String())
		}
	}

	// AdminSetUserPassword(Permanent: false) sets ForceChangePassword=true AND revokes existing tokens.
	if rr := doCognito(t, p, "AdminSetUserPassword", map[string]any{
		"UserPoolId": DefaultE2EPoolID,
		"Username":   "refuser@corp.com",
		"Password":   "Reset-Temp-2!",
		"Permanent":  false,
	}); rr.Code != http.StatusOK {
		t.Fatalf("AdminSetUserPassword(Permanent: false) = %d %s", rr.Code, rr.Body.String())
	}

	// Pre-issued auth code MUST fail grant_type=authorization_code.
	acForm := url.Values{
		"grant_type": {"authorization_code"},
		"code":       {preCode},
		"client_id":  {DefaultE2EClientID},
	}.Encode()
	reqAC := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8094/oauth2/token", strings.NewReader(acForm))
	reqAC.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rrAC := httptest.NewRecorder()
	p.ServeHTTP(rrAC, reqAC)
	if rrAC.Code != http.StatusBadRequest || decodeJSONRecorder(t, rrAC)["error"] != "invalid_grant" {
		t.Fatalf("authorization_code after ForceChangePassword = %d %s, want 400 invalid_grant", rrAC.Code, rrAC.Body.String())
	}

	// Cognito REFRESH_TOKEN_AUTH MUST fail.
	rrRef := doCognito(t, p, "InitiateAuth", map[string]any{
		"AuthFlow":       "REFRESH_TOKEN_AUTH",
		"ClientId":       DefaultE2EClientID,
		"AuthParameters": map[string]string{"REFRESH_TOKEN": refTok},
	})
	if rrRef.Code != http.StatusBadRequest {
		t.Fatalf("REFRESH_TOKEN_AUTH after AdminSetUserPassword(Permanent:false) = %d %s, want 400", rrRef.Code, rrRef.Body.String())
	}

	// OAuth2 grant_type=refresh_token MUST fail.
	rtForm := url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {refTok},
		"client_id":     {DefaultE2EClientID},
	}.Encode()
	reqRT := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8094/oauth2/token", strings.NewReader(rtForm))
	reqRT.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rrRT := httptest.NewRecorder()
	p.ServeHTTP(rrRT, reqRT)
	if rrRT.Code != http.StatusBadRequest || decodeJSONRecorder(t, rrRT)["error"] != "invalid_grant" {
		t.Fatalf("oauth2 refresh_token after AdminSetUserPassword(Permanent:false) = %d %s, want 400 invalid_grant", rrRT.Code, rrRT.Body.String())
	}

	// Existing AccessToken MUST be revoked on both GetUser and /oauth2/userInfo.
	if rrGetU := doCognito(t, p, "GetUser", map[string]any{"AccessToken": accTok}); rrGetU.Code != http.StatusBadRequest {
		t.Fatalf("GetUser with pre-reset AccessToken = %d %s, want 400", rrGetU.Code, rrGetU.Body.String())
	}
	reqUIAfter := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8094/oauth2/userInfo", nil)
	reqUIAfter.Header.Set("Authorization", "Bearer "+accTok)
	rrUIAfter := httptest.NewRecorder()
	p.ServeHTTP(rrUIAfter, reqUIAfter)
	if rrUIAfter.Code != http.StatusUnauthorized {
		t.Fatalf("/oauth2/userInfo with pre-reset AccessToken = %d, want 401", rrUIAfter.Code)
	}
}

func TestRespondToAuthChallengeMFASiblingAndAdminDisableRevocationRegressions(t *testing.T) {
	p, _, _, _ := newTestPipeline(t, auth.AuthModeWorkloadPassthrough, false, nil)

	// 1. ForceChangePassword user MUST be rejected on SOFTWARE_TOKEN_MFA & SMS_MFA (no tokens minted).
	if rr := doCognito(t, p, "AdminCreateUser", map[string]any{
		"UserPoolId":        DefaultE2EPoolID,
		"Username":          "mfa-forced@corp.com",
		"TemporaryPassword": "Temp-Password-1!",
	}); rr.Code != http.StatusOK {
		t.Fatalf("AdminCreateUser(mfa-forced) = %d %s", rr.Code, rr.Body.String())
	}
	for _, tc := range []struct {
		challenge string
		codeKey   string
	}{
		{"SOFTWARE_TOKEN_MFA", "SOFTWARE_TOKEN_MFA_CODE"},
		{"SMS_MFA", "SMS_MFA_CODE"},
	} {
		rr := doCognito(t, p, "RespondToAuthChallenge", map[string]any{
			"ChallengeName": tc.challenge,
			"ClientId":      DefaultE2EClientID,
			"Session":       "sess-any",
			"ChallengeResponses": map[string]string{
				"USERNAME": "mfa-forced@corp.com",
				tc.codeKey: "123456",
			},
		})
		if rr.Code != http.StatusBadRequest || decodeJSONRecorder(t, rr)["__type"] != "NotAuthorizedException" {
			t.Fatalf("%s for ForceChangePassword user = %d %s, want 400 NotAuthorizedException", tc.challenge, rr.Code, rr.Body.String())
		}
		if decodeJSONRecorder(t, rr)["AuthenticationResult"] != nil {
			t.Fatalf("%s for ForceChangePassword user minted tokens: %s", tc.challenge, rr.Body.String())
		}
	}

	// 2. Empty/whitespace Session MUST be rejected on SOFTWARE_TOKEN_MFA & SMS_MFA even for active non-forced user.
	for _, sess := range []string{"", "   "} {
		for _, tc := range []struct {
			challenge string
			codeKey   string
		}{
			{"SOFTWARE_TOKEN_MFA", "SOFTWARE_TOKEN_MFA_CODE"},
			{"SMS_MFA", "SMS_MFA_CODE"},
		} {
			rr := doCognito(t, p, "RespondToAuthChallenge", map[string]any{
				"ChallengeName": tc.challenge,
				"ClientId":      DefaultE2EClientID,
				"Session":       sess,
				"ChallengeResponses": map[string]string{
					"USERNAME": DefaultE2EUser,
					tc.codeKey: "123456",
				},
			})
			if rr.Code != http.StatusBadRequest || decodeJSONRecorder(t, rr)["__type"] != "NotAuthorizedException" {
				t.Fatalf("%s with empty session %q = %d %s, want 400 NotAuthorizedException", tc.challenge, sess, rr.Code, rr.Body.String())
			}
		}
	}

	// 3. Disabled user MUST be rejected on SOFTWARE_TOKEN_MFA & SMS_MFA.
	if rr := doCognito(t, p, "AdminCreateUser", map[string]any{
		"UserPoolId":        DefaultE2EPoolID,
		"Username":          "mfa-disabled@corp.com",
		"TemporaryPassword": "Temp-Password-1!",
	}); rr.Code != http.StatusOK {
		t.Fatalf("AdminCreateUser(mfa-disabled) = %d %s", rr.Code, rr.Body.String())
	}
	if rr := doCognito(t, p, "AdminSetUserPassword", map[string]any{
		"UserPoolId": DefaultE2EPoolID,
		"Username":   "mfa-disabled@corp.com",
		"Password":   "Perm-Password-1!",
		"Permanent":  true,
	}); rr.Code != http.StatusOK {
		t.Fatalf("AdminSetUserPassword(mfa-disabled) = %d %s", rr.Code, rr.Body.String())
	}
	if rr := doCognito(t, p, "AdminDisableUser", map[string]any{
		"UserPoolId": DefaultE2EPoolID,
		"Username":   "mfa-disabled@corp.com",
	}); rr.Code != http.StatusOK {
		t.Fatalf("AdminDisableUser(mfa-disabled) = %d %s", rr.Code, rr.Body.String())
	}
	for _, tc := range []struct {
		challenge string
		codeKey   string
	}{
		{"SOFTWARE_TOKEN_MFA", "SOFTWARE_TOKEN_MFA_CODE"},
		{"SMS_MFA", "SMS_MFA_CODE"},
	} {
		rr := doCognito(t, p, "RespondToAuthChallenge", map[string]any{
			"ChallengeName": tc.challenge,
			"ClientId":      DefaultE2EClientID,
			"Session":       "sess-1",
			"ChallengeResponses": map[string]string{
				"USERNAME": "mfa-disabled@corp.com",
				tc.codeKey: "123456",
			},
		})
		if rr.Code != http.StatusBadRequest || decodeJSONRecorder(t, rr)["__type"] != "NotAuthorizedException" {
			t.Fatalf("%s for Disabled user = %d %s, want 400 NotAuthorizedException", tc.challenge, rr.Code, rr.Body.String())
		}
	}

	// 4. NEW_PASSWORD_REQUIRED MUST reject Disabled user BEFORE consuming session or updating password.
	if rr := doCognito(t, p, "AdminCreateUser", map[string]any{
		"UserPoolId":        DefaultE2EPoolID,
		"Username":          "npw-disabled@corp.com",
		"TemporaryPassword": "Temp-Password-1!",
	}); rr.Code != http.StatusOK {
		t.Fatalf("AdminCreateUser(npw-disabled) = %d %s", rr.Code, rr.Body.String())
	}
	rrInit := doCognito(t, p, "InitiateAuth", map[string]any{
		"AuthFlow": "USER_PASSWORD_AUTH",
		"ClientId": DefaultE2EClientID,
		"AuthParameters": map[string]string{
			"USERNAME": "npw-disabled@corp.com",
			"PASSWORD": "Temp-Password-1!",
		},
	})
	if rrInit.Code != http.StatusOK {
		t.Fatalf("InitiateAuth(npw-disabled) = %d %s", rrInit.Code, rrInit.Body.String())
	}
	npwSess, _ := decodeJSONRecorder(t, rrInit)["Session"].(string)
	if npwSess == "" {
		t.Fatalf("missing Session for npw-disabled: %s", rrInit.Body.String())
	}
	if rr := doCognito(t, p, "AdminDisableUser", map[string]any{
		"UserPoolId": DefaultE2EPoolID,
		"Username":   "npw-disabled@corp.com",
	}); rr.Code != http.StatusOK {
		t.Fatalf("AdminDisableUser(npw-disabled) = %d %s", rr.Code, rr.Body.String())
	}
	rrNPWDis := doCognito(t, p, "RespondToAuthChallenge", map[string]any{
		"ChallengeName": "NEW_PASSWORD_REQUIRED",
		"ClientId":      DefaultE2EClientID,
		"Session":       npwSess,
		"ChallengeResponses": map[string]string{
			"USERNAME":     "npw-disabled@corp.com",
			"NEW_PASSWORD": "Hijacked-Disabled-1!",
		},
	})
	if rrNPWDis.Code != http.StatusBadRequest || decodeJSONRecorder(t, rrNPWDis)["__type"] != "NotAuthorizedException" {
		t.Fatalf("NEW_PASSWORD_REQUIRED for Disabled user = %d %s, want 400 NotAuthorizedException", rrNPWDis.Code, rrNPWDis.Body.String())
	}
	if decodeJSONRecorder(t, rrNPWDis)["AuthenticationResult"] != nil {
		t.Fatalf("NEW_PASSWORD_REQUIRED for Disabled user minted tokens: %s", rrNPWDis.Body.String())
	}
	// Re-enable user: attempted hijacked password MUST NOT work, while original unconsumed session still works.
	if rr := doCognito(t, p, "AdminEnableUser", map[string]any{
		"UserPoolId": DefaultE2EPoolID,
		"Username":   "npw-disabled@corp.com",
	}); rr.Code != http.StatusOK {
		t.Fatalf("AdminEnableUser(npw-disabled) = %d %s", rr.Code, rr.Body.String())
	}
	rrBadLogin := doCognito(t, p, "InitiateAuth", map[string]any{
		"AuthFlow": "USER_PASSWORD_AUTH",
		"ClientId": DefaultE2EClientID,
		"AuthParameters": map[string]string{
			"USERNAME": "npw-disabled@corp.com",
			"PASSWORD": "Hijacked-Disabled-1!",
		},
	})
	if rrBadLogin.Code != http.StatusBadRequest {
		t.Fatalf("hijacked password was persisted for disabled user: %d %s", rrBadLogin.Code, rrBadLogin.Body.String())
	}
	rrNPWOk := doCognito(t, p, "RespondToAuthChallenge", map[string]any{
		"ChallengeName": "NEW_PASSWORD_REQUIRED",
		"ClientId":      DefaultE2EClientID,
		"Session":       npwSess,
		"ChallengeResponses": map[string]string{
			"USERNAME":     "npw-disabled@corp.com",
			"NEW_PASSWORD": "Legit-Enabled-1!",
		},
	})
	if rrNPWOk.Code != http.StatusOK || decodeJSONRecorder(t, rrNPWOk)["AuthenticationResult"] == nil {
		t.Fatalf("NEW_PASSWORD_REQUIRED after re-enable with unconsumed session = %d %s, want 200", rrNPWOk.Code, rrNPWOk.Body.String())
	}

	// 5. AdminDisableUser revokes existing AccessToken & RefreshToken even if user is later re-enabled.
	if rr := doCognito(t, p, "AdminCreateUser", map[string]any{
		"UserPoolId":        DefaultE2EPoolID,
		"Username":          "dis-revoke@corp.com",
		"TemporaryPassword": "Temp-Password-1!",
	}); rr.Code != http.StatusOK {
		t.Fatalf("AdminCreateUser(dis-revoke) = %d %s", rr.Code, rr.Body.String())
	}
	if rr := doCognito(t, p, "AdminSetUserPassword", map[string]any{
		"UserPoolId": DefaultE2EPoolID,
		"Username":   "dis-revoke@corp.com",
		"Password":   "Perm-Password-1!",
		"Permanent":  true,
	}); rr.Code != http.StatusOK {
		t.Fatalf("AdminSetUserPassword(dis-revoke) = %d %s", rr.Code, rr.Body.String())
	}
	rrSign := doCognito(t, p, "InitiateAuth", map[string]any{
		"AuthFlow": "USER_PASSWORD_AUTH",
		"ClientId": DefaultE2EClientID,
		"AuthParameters": map[string]string{
			"USERNAME": "dis-revoke@corp.com",
			"PASSWORD": "Perm-Password-1!",
		},
	})
	if rrSign.Code != http.StatusOK {
		t.Fatalf("InitiateAuth(dis-revoke) = %d %s", rrSign.Code, rrSign.Body.String())
	}
	disAR := decodeJSONRecorder(t, rrSign)["AuthenticationResult"].(map[string]any)
	disAcc := disAR["AccessToken"].(string)
	disRef := disAR["RefreshToken"].(string)

	if rr := doCognito(t, p, "AdminDisableUser", map[string]any{
		"UserPoolId": DefaultE2EPoolID,
		"Username":   "dis-revoke@corp.com",
	}); rr.Code != http.StatusOK {
		t.Fatalf("AdminDisableUser(dis-revoke) = %d %s", rr.Code, rr.Body.String())
	}
	if rr := doCognito(t, p, "AdminEnableUser", map[string]any{
		"UserPoolId": DefaultE2EPoolID,
		"Username":   "dis-revoke@corp.com",
	}); rr.Code != http.StatusOK {
		t.Fatalf("AdminEnableUser(dis-revoke) = %d %s", rr.Code, rr.Body.String())
	}
	if rrGU := doCognito(t, p, "GetUser", map[string]any{"AccessToken": disAcc}); rrGU.Code != http.StatusBadRequest {
		t.Fatalf("GetUser with pre-disable AccessToken after re-enable = %d %s, want 400", rrGU.Code, rrGU.Body.String())
	}
	reqUI := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8094/oauth2/userInfo", nil)
	reqUI.Header.Set("Authorization", "Bearer "+disAcc)
	rrUI := httptest.NewRecorder()
	p.ServeHTTP(rrUI, reqUI)
	if rrUI.Code != http.StatusUnauthorized {
		t.Fatalf("/oauth2/userInfo with pre-disable AccessToken after re-enable = %d, want 401", rrUI.Code)
	}
	rrRef := doCognito(t, p, "InitiateAuth", map[string]any{
		"AuthFlow":       "REFRESH_TOKEN_AUTH",
		"ClientId":       DefaultE2EClientID,
		"AuthParameters": map[string]string{"REFRESH_TOKEN": disRef},
	})
	if rrRef.Code != http.StatusBadRequest {
		t.Fatalf("REFRESH_TOKEN_AUTH with pre-disable RefreshToken after re-enable = %d %s, want 400", rrRef.Code, rrRef.Body.String())
	}

	// 6. IdentityToolkitBackend.FinalizeMFASignIn rejects empty Session, Disabled, and ForceChangePassword users.
	var lookupUserJSON string
	fakeMFA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "mfaSignIn:finalize"):
			_, _ = w.Write([]byte(`{"localId":"uid-mfa-1","email":"mfa@corp.com"}`))
		case strings.HasSuffix(r.URL.Path, "accounts:lookup"):
			_, _ = w.Write([]byte(lookupUserJSON))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer fakeMFA.Close()

	bkMFA := NewIdentityToolkitBackend(t.Context(), Config{
		ProjectID:               "demo-project",
		IdentityToolkitEndpoint: fakeMFA.URL,
		TargetingMockGCP:        true,
	}, nil)
	defer func() { _ = bkMFA.Close() }()

	if _, err := bkMFA.FinalizeMFASignIn(t.Context(), MFAFinalizeInput{
		Username:      "mfa@corp.com",
		ChallengeName: "SOFTWARE_TOKEN_MFA",
		Code:          "123456",
	}); err == nil {
		t.Fatal("IdentityToolkitBackend.FinalizeMFASignIn accepted empty Session & MfaPendingCredential")
	}

	lookupUserJSON = `{"users":[{"localId":"uid-mfa-1","email":"mfa@corp.com","customAttributes":"{\"bridge:force_change_password\":true}"}]}`
	if _, err := bkMFA.FinalizeMFASignIn(t.Context(), MFAFinalizeInput{
		Username:      "mfa@corp.com",
		ChallengeName: "SOFTWARE_TOKEN_MFA",
		Session:       "sess-1",
		Code:          "123456",
	}); err == nil {
		t.Fatal("IdentityToolkitBackend.FinalizeMFASignIn accepted ForceChangePassword user")
	}

	lookupUserJSON = `{"users":[{"localId":"uid-mfa-1","email":"mfa@corp.com","disabled":true}]}`
	if _, err := bkMFA.FinalizeMFASignIn(t.Context(), MFAFinalizeInput{
		Username:      "mfa@corp.com",
		ChallengeName: "SMS_MFA",
		Session:       "sess-1",
		Code:          "123456",
	}); err == nil {
		t.Fatal("IdentityToolkitBackend.FinalizeMFASignIn accepted Disabled user")
	}

	lookupUserJSON = `{"users":[{"localId":"uid-mfa-1","email":"mfa@corp.com","emailVerified":true}]}`
	if uOK, err := bkMFA.FinalizeMFASignIn(t.Context(), MFAFinalizeInput{
		Username:      "mfa@corp.com",
		ChallengeName: "SOFTWARE_TOKEN_MFA",
		Session:       "sess-1",
		Code:          "123456",
	}); err != nil || uOK.LocalID != "uid-mfa-1" {
		t.Fatalf("IdentityToolkitBackend.FinalizeMFASignIn valid user = (%+v, %v)", uOK, err)
	}
}

func TestIdentityCanonicalErrorOrigins(t *testing.T) {
	p, _, _, _ := newTestPipeline(t, auth.AuthModeWorkloadPassthrough, true, nil)

	// 1. Cognito UserNotFoundException -> 400 gcp-backend
	rrNF := doCognito(t, p, "AdminGetUser", map[string]any{
		"UserPoolId": "us-east-1_demo",
		"Username":   "nobody@corp.com",
	})
	if rrNF.Code != http.StatusBadRequest || rrNF.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginGCPBackend) {
		t.Fatalf("AdminGetUser missing = %d origin=%q body=%s", rrNF.Code, rrNF.Header().Get(errmap.HeaderBridgeErrorOrigin), rrNF.Body.String())
	}

	// 2. Cognito NotAuthorizedException -> 400 bridge-auth
	rrAuth := doCognito(t, p, "InitiateAuth", map[string]any{
		"AuthFlow": "USER_PASSWORD_AUTH",
		"ClientId": "client-1",
		"AuthParameters": map[string]string{
			"USERNAME": "alice@corp.com",
			"PASSWORD": "wrong-password",
		},
	})
	if rrAuth.Code != http.StatusBadRequest || rrAuth.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeAuth) {
		t.Fatalf("InitiateAuth bad pw = %d origin=%q body=%s", rrAuth.Code, rrAuth.Header().Get(errmap.HeaderBridgeErrorOrigin), rrAuth.Body.String())
	}

	// 3. Cognito unsupported op -> 400 bridge-unsupported
	rrUnsup := doCognito(t, p, "UnsupportedOp", map[string]any{})
	if rrUnsup.Code != http.StatusBadRequest || rrUnsup.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeUnsupported) {
		t.Fatalf("UnsupportedOp = %d origin=%q body=%s", rrUnsup.Code, rrUnsup.Header().Get(errmap.HeaderBridgeErrorOrigin), rrUnsup.Body.String())
	}

	// 4. OAuth2 /userinfo without token -> 401 bridge-auth
	reqUI := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8094/oauth2/userinfo", nil)
	rrUI := httptest.NewRecorder()
	p.ServeHTTP(rrUI, reqUI)
	if rrUI.Code != http.StatusUnauthorized || rrUI.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeAuth) {
		t.Fatalf("/oauth2/userinfo unauth = %d origin=%q", rrUI.Code, rrUI.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	// 5. OAuth2 /token missing grant_type -> 400 bridge-validation
	reqTok := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8094/oauth2/token", strings.NewReader(`{}`))
	reqTok.Header.Set("Content-Type", "application/json")
	rrTok := httptest.NewRecorder()
	p.ServeHTTP(rrTok, reqTok)
	if rrTok.Code != http.StatusBadRequest || rrTok.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeValidation) {
		t.Fatalf("/oauth2/token missing grant_type = %d origin=%q", rrTok.Code, rrTok.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	// 6. Direct writeUserInfoUnauthorized / writeOAuth2Error / writeCognitoJSON
	rrDirectUI := httptest.NewRecorder()
	writeUserInfoUnauthorized(rrDirectUI, "bad token")
	if rrDirectUI.Code != http.StatusUnauthorized || rrDirectUI.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeAuth) {
		t.Fatalf("writeUserInfoUnauthorized = %d origin=%q", rrDirectUI.Code, rrDirectUI.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	rrDirect403 := httptest.NewRecorder()
	writeOAuth2Error(rrDirect403, http.StatusForbidden, "access_denied", "disabled")
	if rrDirect403.Code != http.StatusForbidden || rrDirect403.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeAuth) {
		t.Fatalf("writeOAuth2Error(403) = %d origin=%q", rrDirect403.Code, rrDirect403.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	rrDirectCog := httptest.NewRecorder()
	writeCognitoJSON(rrDirectCog, http.StatusBadRequest, map[string]string{"__type": "InvalidParameterException"})
	if rrDirectCog.Code != http.StatusBadRequest || rrDirectCog.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeValidation) {
		t.Fatalf("writeCognitoJSON(400) = %d origin=%q", rrDirectCog.Code, rrDirectCog.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}
}

func TestIdentityToolkitLiveFirestoreInitWithoutGAC(t *testing.T) {
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")
	t.Setenv("FIRESTORE_EMULATOR_HOST", "")
	t.Setenv("BRIDGE_STORE_DRIVER", "")

	// Live config (HasExplicitProjectID=true, TargetingMockGCP=false, StoreDriver!="memory")
	// enables live Firestore initialization even when GOOGLE_APPLICATION_CREDENTIALS is empty.
	liveCfg, err := LoadConfigFromLookup(bridgecore.Config{
		GCPProjectID: "live-ci-proj",
		GCPRegion:    "us-central1",
	}, func(k string) (string, bool) {
		if k == EnvFirestoreDatabaseID {
			return "cohort-db", true
		}
		return "", false
	})
	if err != nil {
		t.Fatalf("LoadConfigFromLookup: %v", err)
	}
	if !liveCfg.HasExplicitProjectID || liveCfg.TargetingMockGCP || liveCfg.FirestoreDatabaseID != "cohort-db" {
		t.Fatalf("unexpected liveCfg: %+v", liveCfg)
	}
	if !shouldInitLiveFirestore(liveCfg) {
		t.Fatalf("expected shouldInitLiveFirestore(liveCfg) == true without GOOGLE_APPLICATION_CREDENTIALS")
	}

	// BRIDGE_STORE_DRIVER=memory disables live Firestore initialization.
	memCfg, err := LoadConfigFromLookup(bridgecore.Config{
		GCPProjectID: "live-ci-proj",
		GCPRegion:    "us-central1",
	}, func(k string) (string, bool) {
		if k == "BRIDGE_STORE_DRIVER" {
			return "memory", true
		}
		return "", false
	})
	if err != nil {
		t.Fatalf("LoadConfigFromLookup(memory): %v", err)
	}
	if shouldInitLiveFirestore(memCfg) {
		t.Fatalf("expected shouldInitLiveFirestore(memCfg) == false when BRIDGE_STORE_DRIVER=memory")
	}
	bkMem := NewIdentityToolkitBackend(t.Context(), memCfg, nil)
	defer func() { _ = bkMem.Close() }()
	if bkMem.fsClient != nil {
		t.Fatalf("expected fsClient nil when BRIDGE_STORE_DRIVER=memory")
	}
}
