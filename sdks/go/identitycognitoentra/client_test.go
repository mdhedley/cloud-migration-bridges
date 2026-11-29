package identitycognitoentra

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/mdhedley/gcp-migration-bridges/sdks/go/core"
)

type customIdentityTransport struct {
	*InMemoryIdentityTransport
	customDiscovery OpenIDConfiguration
	customPool      map[string]any
}

func (c *customIdentityTransport) GetOpenIDConfiguration(_ context.Context, issuerBase, tenant, policy string, _ map[string]string) (OpenIDConfiguration, error) {
	return c.customDiscovery, nil
}

func (c *customIdentityTransport) DescribeUserPool(_ context.Context, poolID string, _ map[string]string) (map[string]any, error) {
	cp := deepCopyClaims(c.customPool)
	cp["RequestedPool"] = poolID
	return cp, nil
}

func TestOfflineNativeEscapeHatchAuditAndCognitoEntraFlows(t *testing.T) {
	ctx := context.Background()
	tr := NewInMemoryIdentityTransport("http://127.0.0.1:8094")
	tr.SeedUser("uid-alice-1", "alice@corp.com", "E2e-Pass-1234!", true, "engineering", "admins")

	if _, err := NewClient(ctx, ClientOptions{SchemaMode: core.SchemaMode("BOGUS"), Transport: tr}); err == nil {
		t.Fatalf("expected error on invalid SchemaMode")
	}

	client, err := NewClient(ctx, ClientOptions{
		ProjectID:  "demo-ciam-proj",
		SchemaMode: core.BilingualNative,
		Transport:  tr,
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer func() { _ = client.Close() }()

	if client.Native() == nil {
		t.Fatalf("expected non-nil *auth.Client from Native()")
	}
	if client.Firestore() == nil {
		t.Fatalf("expected non-nil *firestore.Client from Firestore()")
	}

	actor := core.AuditActor{
		Actor:     "admin@corp.com",
		OIDCToken: "eyJ.secret-oidc-token-go",
		Reason:    "ciam-audit",
	}
	if strings.Contains(actor.String(), "secret-oidc-token-go") {
		t.Fatalf("expected OIDC token redaction in AuditActor.String()")
	}
	scoped := client.WithAuditActor(actor)

	// USER_SRP_AUTH rejected unless allowSrpChallenge=true
	if _, err := scoped.InitiateAuth(ctx, InitiateAuthInput{
		AuthFlow:       "USER_SRP_AUTH",
		ClientID:       "e2e-client",
		AuthParameters: map[string]string{"USERNAME": "alice@corp.com"},
	}); !errors.Is(err, ErrInvalidParameter) {
		t.Fatalf("expected ErrInvalidParameter for USER_SRP_AUTH, got %v", err)
	}

	// Wrong password -> NotAuthorizedException
	if _, err := scoped.InitiateAuth(ctx, InitiateAuthInput{
		AuthFlow:       "USER_PASSWORD_AUTH",
		ClientID:       "e2e-client",
		AuthParameters: map[string]string{"USERNAME": "alice@corp.com", "PASSWORD": "Wrong-Password!"},
	}); !errors.Is(err, ErrNotAuthorized) {
		t.Fatalf("expected ErrNotAuthorized on wrong password, got %v", err)
	}

	// Valid InitiateAuth -> RS256 tokens + JWKS + GetUser + GetUserInfo
	authResp, err := scoped.InitiateAuth(ctx, InitiateAuthInput{
		AuthFlow:       "USER_PASSWORD_AUTH",
		ClientID:       "e2e-client",
		AuthParameters: map[string]string{"USERNAME": "alice@corp.com", "PASSWORD": "E2e-Pass-1234!"},
	})
	if err != nil {
		t.Fatalf("InitiateAuth failed: %v", err)
	}
	resMap := authResp["AuthenticationResult"].(map[string]any)
	accessTok := resMap["AccessToken"].(string)
	refreshTok := resMap["RefreshToken"].(string)
	if len(strings.Split(accessTok, ".")) != 3 {
		t.Fatalf("expected 3-part RS256 AccessToken, got %q", accessTok)
	}

	jwks, err := scoped.GetJwks(ctx, "us-east-1_E2EPool01")
	if err != nil || len(jwks.Keys) != 1 || jwks.Keys[0].Alg != "RS256" {
		t.Fatalf("unexpected JWKS: %+v err=%v", jwks, err)
	}

	userResp, err := scoped.GetUser(ctx, accessTok)
	if err != nil || userResp["Username"] != "alice@corp.com" {
		t.Fatalf("GetUser failed: %+v err=%v", userResp, err)
	}

	// Forged tokens must fail GetUser & GetUserInfo
	if _, err := scoped.GetUser(ctx, "bad.jwt.sig"); !errors.Is(err, ErrNotAuthorized) {
		t.Fatalf("expected ErrNotAuthorized on forged AccessToken, got %v", err)
	}
	if _, err := scoped.GetUserInfo(ctx, "bad.jwt.sig"); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized on forged Bearer token, got %v", err)
	}

	userInfo, err := scoped.GetUserInfo(ctx, accessTok)
	if err != nil || userInfo["email"] != "alice@corp.com" {
		t.Fatalf("GetUserInfo failed: %+v err=%v", userInfo, err)
	}

	// Refresh token flow
	refreshed, err := scoped.InitiateAuth(ctx, InitiateAuthInput{
		AuthFlow:       "REFRESH_TOKEN_AUTH",
		ClientID:       "e2e-client",
		AuthParameters: map[string]string{"REFRESH_TOKEN": refreshTok},
	})
	if err != nil || refreshed["AuthenticationResult"].(map[string]any)["AccessToken"] == "" {
		t.Fatalf("REFRESH_TOKEN_AUTH failed: %+v err=%v", refreshed, err)
	}

	// SignUp / ConfirmSignUp / ForgotPassword / ConfirmForgotPassword / Admin CRUD / Groups
	su, err := scoped.SignUp(ctx, "bob@corp.com", "InitPass-1!", []UserAttribute{{Name: "email", Value: "bob@corp.com"}})
	if err != nil || su["UserConfirmed"] != false {
		t.Fatalf("SignUp failed: %+v err=%v", su, err)
	}
	if _, err := scoped.ConfirmSignUp(ctx, "bob@corp.com", "123456"); err != nil {
		t.Fatalf("ConfirmSignUp failed: %v", err)
	}
	if _, err := scoped.ForgotPassword(ctx, "bob@corp.com"); err != nil {
		t.Fatalf("ForgotPassword failed: %v", err)
	}
	if _, err := scoped.ConfirmForgotPassword(ctx, "bob@corp.com", "654321", "NewPass-2!"); err != nil {
		t.Fatalf("ConfirmForgotPassword failed: %v", err)
	}
	if _, err := scoped.AdminGetUser(ctx, "pool", "missing@corp.com"); !errors.Is(err, ErrUserNotFound) {
		t.Fatalf("expected ErrUserNotFound, got %v", err)
	}
	if _, err := scoped.AdminCreateUser(ctx, "pool", "carol@corp.com", "Temp-1!", nil); err != nil {
		t.Fatalf("AdminCreateUser failed: %v", err)
	}
	if _, err := scoped.AdminAddUserToGroup(ctx, "pool", "carol@corp.com", "finance"); err != nil {
		t.Fatalf("AdminAddUserToGroup failed: %v", err)
	}
	grpUsers, err := scoped.ListUsersInGroup(ctx, "pool", "finance")
	if err != nil || len(grpUsers["Users"].([]map[string]any)) != 1 {
		t.Fatalf("ListUsersInGroup failed: %+v err=%v", grpUsers, err)
	}

	// Challenge response (NEW_PASSWORD_REQUIRED)
	chResp, err := scoped.InitiateAuth(ctx, InitiateAuthInput{
		AuthFlow:       "USER_PASSWORD_AUTH",
		ClientID:       "e2e-client",
		AuthParameters: map[string]string{"USERNAME": "carol@corp.com", "PASSWORD": "Temp-1!"},
	})
	if err != nil || chResp["ChallengeName"] != "NEW_PASSWORD_REQUIRED" {
		t.Fatalf("expected NEW_PASSWORD_REQUIRED challenge, got %+v err=%v", chResp, err)
	}
	if fin, err := scoped.RespondToAuthChallenge(ctx, "NEW_PASSWORD_REQUIRED", chResp["Session"].(string), map[string]string{"NEW_PASSWORD": "Carol-New-Pass-9!"}); err != nil || fin["AuthenticationResult"] == nil {
		t.Fatalf("RespondToAuthChallenge failed: %+v err=%v", fin, err)
	}

	// GlobalSignOut revokes previously minted AccessToken immediately
	if _, err := scoped.GlobalSignOut(ctx, accessTok); err != nil {
		t.Fatalf("GlobalSignOut failed: %v", err)
	}
	if _, err := scoped.GetUser(ctx, accessTok); !errors.Is(err, ErrNotAuthorized) {
		t.Fatalf("expected ErrNotAuthorized after GlobalSignOut, got %v", err)
	}

	// cpguard blocks CreateUserPool when AutoProvisionDev=false
	_, cerr := scoped.CreateUserPool(ctx, "blocked-pool")
	var berr *BridgeError
	if !errors.As(cerr, &berr) || !errors.Is(cerr, ErrAccessDenied) || berr.ErrorOrigin != "bridge-cpguard" {
		t.Fatalf("expected bridge-cpguard AccessDeniedException, got %v", cerr)
	}

	// Verify audit headers captured on transport
	foundAuditHeader := false
	for _, call := range tr.Calls {
		if call.Op == "signInWithPassword" {
			if strings.Contains(call.Headers["X-Goog-Request-Reason"], "admin@corp.com") &&
				call.Headers["Authorization"] == "Bearer eyJ.secret-oidc-token-go" {
				foundAuditHeader = true
				break
			}
		}
	}
	if !foundAuditHeader {
		t.Fatalf("expected audit headers propagated to IdentityTransport")
	}
}

func TestClaimsOverflowSpillAndRehydrationAndCustomTransport(t *testing.T) {
	ctx := context.Background()
	baseTr := NewInMemoryIdentityTransport("http://127.0.0.1:8094")
	customTr := &customIdentityTransport{
		InMemoryIdentityTransport: baseTr,
		customDiscovery: OpenIDConfiguration{
			Issuer:                           "https://custom-idp.example.com/v2.0",
			JwksURI:                          "https://custom-idp.example.com/jwks.json",
			AuthorizationEndpoint:            "https://custom-idp.example.com/authorize",
			TokenEndpoint:                    "https://custom-idp.example.com/token",
			UserInfoEndpoint:                 "https://custom-idp.example.com/userinfo",
			IDTokenSigningAlgValuesSupported: []string{"RS256"},
		},
		customPool: map[string]any{"Id": "custom-pool-99", "CustomTag": "parsed-from-transport"},
	}

	bilingual, err := NewClient(ctx, ClientOptions{
		AutoProvisionDev: true,
		SchemaMode:       core.BilingualNative,
		Transport:        customTr,
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer func() { _ = bilingual.Close() }()

	// Custom transport outputs must be parsed and surfaced directly
	disc, err := bilingual.GetOpenIdConfiguration(ctx, "contoso.onmicrosoft.com", "B2C_1_susi")
	if err != nil || disc.Issuer != "https://custom-idp.example.com/v2.0" {
		t.Fatalf("expected custom discovery issuer, got %+v err=%v", disc, err)
	}
	poolResp, err := bilingual.DescribeUserPool(ctx, "pool-abc")
	if err != nil || poolResp["UserPool"].(map[string]any)["CustomTag"] != "parsed-from-transport" {
		t.Fatalf("expected custom pool field parsed, got %+v err=%v", poolResp, err)
	}
	createdPool, err := bilingual.CreateUserPool(ctx, "dev-pool")
	if err != nil || createdPool["UserPool"].(map[string]any)["Name"] != "dev-pool" {
		t.Fatalf("expected CreateUserPool allowed under AutoProvisionDev=true, got %+v err=%v", createdPool, err)
	}

	// Fast path <= 950B must NOT set claims_overflow
	smallResp, err := bilingual.BeforeSignIn(ctx, "uid-small", map[string]any{
		"cognito:groups": []string{"readers"},
		"roles":          []string{"viewer"},
	}, "tid-1")
	if err != nil || smallResp["overflow"] != false {
		t.Fatalf("expected fast path without overflow, got %+v err=%v", smallResp, err)
	}
	smallClaims := smallResp["customClaims"].(map[string]any)
	if _, hasOv := smallClaims["claims_overflow"]; hasOv || smallClaims["oid"] != "uid-small" {
		t.Fatalf("unexpected small claims: %+v", smallClaims)
	}

	// >1,000B multi-byte UTF-8 + 45 groups spill -> <=950B trimmed + lossless rehydration
	groups := make([]string, 45)
	for i := range groups {
		groups[i] = fmt.Sprintf("enterprise-role-permission-group-日本語-%03d", i)
	}
	bigInput := map[string]any{
		"cognito:username": "alice@corp.com",
		"cognito:groups":   groups,
		"roles":            []string{"Org.Admin", "Billing.Reader", "Security.Auditor"},
		"dept":             "平台工程-Platform",
	}
	bigResp, err := bilingual.BeforeSignIn(ctx, "uid-big-45", bigInput, "tid-contoso")
	if err != nil {
		t.Fatalf("BeforeSignIn failed on >1000B claims: %v", err)
	}
	if bigResp["overflow"] != true {
		t.Fatalf("expected overflow=true, got %+v", bigResp)
	}
	trimmed := bigResp["customClaims"].(map[string]any)
	byteLen, err := CompactJSONByteLen(trimmed)
	if err != nil || byteLen > 950 {
		t.Fatalf("expected trimmed UTF-8 JSON <= 950B, got %d (err=%v)", byteLen, err)
	}
	if trimmed["claims_overflow"] != true || trimmed["claims_ref"] != "uid-big-45" || trimmed["oid"] != "uid-big-45" {
		t.Fatalf("missing overflow/bilingual markers: %+v", trimmed)
	}

	// Rehydrate in BILINGUAL_NATIVE (no _bridgeMeta)
	rehydratedBilingual, err := bilingual.RehydrateClaims(ctx, trimmed, "")
	if err != nil {
		t.Fatalf("RehydrateClaims failed: %v", err)
	}
	if _, hasMeta := rehydratedBilingual["_bridgeMeta"]; hasMeta {
		t.Fatalf("did not expect _bridgeMeta in BILINGUAL_NATIVE")
	}
	if gotGroups, ok := rehydratedBilingual["cognito:groups"].([]any); !ok || len(gotGroups) != 45 {
		t.Fatalf("expected all 45 groups rehydrated, got %+v", rehydratedBilingual["cognito:groups"])
	}

	// Rehydrate in STRICT_ENVELOPE (includes _bridgeMeta)
	strictClient, err := NewClient(ctx, ClientOptions{
		SchemaMode: core.StrictEnvelope,
		Transport:  customTr,
	})
	if err != nil {
		t.Fatalf("NewClient STRICT_ENVELOPE failed: %v", err)
	}
	defer func() { _ = strictClient.Close() }()

	rehydratedStrict, err := strictClient.RehydrateClaims(ctx, trimmed, "")
	if err != nil {
		t.Fatalf("strict RehydrateClaims failed: %v", err)
	}
	meta, ok := rehydratedStrict["_bridgeMeta"].(map[string]any)
	if !ok || meta["schemaMode"] != "STRICT_ENVELOPE" || meta["overflowStore"] != "_bridge_idp_claims/uid-big-45" || meta["rehydrated"] != true {
		t.Fatalf("unexpected STRICT_ENVELOPE _bridgeMeta: %+v", rehydratedStrict["_bridgeMeta"])
	}

	// Mint token with trimmed claims and verify via VerifyBearerToken -> auto-rehydrates
	tok, err := baseTr.MintTestToken(trimmed)
	if err != nil {
		t.Fatalf("MintTestToken failed: %v", err)
	}
	verified, err := strictClient.VerifyBearerToken(ctx, tok)
	if err != nil {
		t.Fatalf("VerifyBearerToken failed: %v", err)
	}
	if gotGroups := verified["cognito:groups"].([]any); len(gotGroups) != 45 {
		t.Fatalf("expected 45 groups from VerifyBearerToken rehydration, got %d", len(gotGroups))
	}
}

type failingOverflowTransport struct {
	*InMemoryIdentityTransport
	getOverflowErr error
	lookupErr      error
	putOverflowErr error
}

func (f *failingOverflowTransport) GetOverflowClaims(ctx context.Context, uid string, headers map[string]string) (map[string]any, bool, error) {
	if f.getOverflowErr != nil {
		return nil, false, f.getOverflowErr
	}
	return f.InMemoryIdentityTransport.GetOverflowClaims(ctx, uid, headers)
}

func (f *failingOverflowTransport) LookupUser(ctx context.Context, identifier string, headers map[string]string) (UserRecord, error) {
	if f.lookupErr != nil {
		return UserRecord{}, f.lookupErr
	}
	return f.InMemoryIdentityTransport.LookupUser(ctx, identifier, headers)
}

func (f *failingOverflowTransport) PutOverflowClaims(ctx context.Context, uid string, fullClaims map[string]any, headers map[string]string) error {
	if f.putOverflowErr != nil {
		return f.putOverflowErr
	}
	return f.InMemoryIdentityTransport.PutOverflowClaims(ctx, uid, fullClaims, headers)
}

func TestGoErrorPropagationAndUnknownClaimsRef(t *testing.T) {
	ctx := context.Background()
	errGetOverflow := errors.New("simulated firestore get overflow failure")
	errLookup := errors.New("simulated lookup user failure")
	errPutOverflow := errors.New("simulated firestore put overflow failure")

	baseTr := NewInMemoryIdentityTransport("http://127.0.0.1:8094")
	manyGroups := make([]string, 45)
	for i := range manyGroups {
		manyGroups[i] = fmt.Sprintf("enterprise-role-permission-group-%03d", i)
	}
	baseTr.SeedUser("uid-overflow-err", "overflow@corp.com", "E2e-Pass-1234!", true, manyGroups...)

	stub := &failingOverflowTransport{InMemoryIdentityTransport: baseTr}
	client, err := NewClient(ctx, ClientOptions{
		ProjectID:  "demo-ciam-err",
		SchemaMode: core.BilingualNative,
		Transport:  stub,
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer func() { _ = client.Close() }()

	authResp, err := client.InitiateAuth(ctx, InitiateAuthInput{
		AuthFlow:       "USER_PASSWORD_AUTH",
		ClientID:       "e2e-client",
		AuthParameters: map[string]string{"USERNAME": "overflow@corp.com", "PASSWORD": "E2e-Pass-1234!"},
	})
	if err != nil {
		t.Fatalf("InitiateAuth failed: %v", err)
	}
	accessTok := authResp["AuthenticationResult"].(map[string]any)["AccessToken"].(string)

	// 1. GetUser must propagate RehydrateClaims / GetOverflowClaims error
	stub.getOverflowErr = errGetOverflow
	if _, err := client.GetUser(ctx, accessTok); !errors.Is(err, errGetOverflow) {
		t.Fatalf("expected GetUser to propagate GetOverflowClaims error, got %v", err)
	}
	stub.getOverflowErr = nil

	// 2. AdminAddUserToGroup must propagate LookupUser error
	baseTr.SeedUser("uid-grp-err", "grperr@corp.com", "E2e-Pass-1234!", true)
	stub.lookupErr = errLookup
	if _, err := client.AdminAddUserToGroup(ctx, "pool", "grperr@corp.com", "g-0"); !errors.Is(err, errLookup) {
		t.Fatalf("expected AdminAddUserToGroup to propagate LookupUser error, got %v", err)
	}
	stub.lookupErr = nil

	// 3. AdminAddUserToGroup must propagate PutOverflowClaims error when > 950B
	for i := 0; i < 40; i++ {
		if _, err := client.AdminAddUserToGroup(ctx, "pool", "grperr@corp.com", fmt.Sprintf("enterprise-role-permission-group-%03d", i)); err != nil {
			t.Fatalf("AdminAddUserToGroup setup %d failed: %v", i, err)
		}
	}
	stub.putOverflowErr = errPutOverflow
	if _, err := client.AdminAddUserToGroup(ctx, "pool", "grperr@corp.com", "enterprise-role-permission-group-040"); !errors.Is(err, errPutOverflow) {
		t.Fatalf("expected AdminAddUserToGroup to propagate PutOverflowClaims error, got %v", err)
	}
	stub.putOverflowErr = nil

	// 4. AdminAddUserToGroup must propagate EnforceClaimsBudget ErrValidation when reserved UID > 1000B
	baseTr.SeedUser(strings.Repeat("u", 1001), "huge-uid@corp.com", "E2e-Pass-1234!", true)
	if _, err := client.AdminAddUserToGroup(ctx, "pool", "huge-uid@corp.com", "grp-1"); !errors.Is(err, ErrValidation) {
		t.Fatalf("expected ErrValidation when LocalID exceeds 1000B, got %v", err)
	}

	// 5. EnforceClaimsBudget empty uid/sub/oid falls back to claims_ref = "unknown"
	trimmed, _, overflow, err := EnforceClaimsBudget("", map[string]any{"pad": strings.Repeat("A", 1000)}, 950)
	if err != nil {
		t.Fatalf("EnforceClaimsBudget empty uid failed: %v", err)
	}
	if !overflow || trimmed["claims_ref"] != "unknown" {
		t.Fatalf("expected overflow=true and claims_ref=unknown, got overflow=%v ref=%v", overflow, trimmed["claims_ref"])
	}
}

func TestUTF8EmojiAndHTMLEscapingOverflowParity(t *testing.T) {
	emojiLen, err := CompactJSONByteLen(map[string]any{"bio": "日本語テスト🚀"})
	if err != nil || emojiLen != 32 {
		t.Fatalf("expected 32 UTF-8 bytes for {\"bio\":\"日本語テスト🚀\"}, got %d (err=%v)", emojiLen, err)
	}

	trimmedHTML, _, ovHTML, err := EnforceClaimsBudget("u1", map[string]any{
		"sub":              "u1",
		"cognito:username": "u1",
		"expr":             strings.Repeat("<tag>&", 145),
	}, 950)
	if err != nil {
		t.Fatalf("EnforceClaimsBudget HTML chars failed: %v", err)
	}
	htmlBytes, err := CompactJSONByteLen(trimmedHTML)
	if err != nil || ovHTML || htmlBytes != 927 {
		t.Fatalf("expected overflow=false and 927 bytes for <tag>&*145, got ov=%v bytes=%d err=%v", ovHTML, htmlBytes, err)
	}

	bioVal := strings.Repeat("日本語テスト🚀", 38)
	trimmedBio, _, ovBio, err := EnforceClaimsBudget("u1", map[string]any{
		"sub":              "u1",
		"cognito:username": "u1",
		"bio":              bioVal,
	}, 950)
	if err != nil {
		t.Fatalf("EnforceClaimsBudget emoji bio failed: %v", err)
	}
	if ovBio || trimmedBio["bio"] != bioVal {
		t.Fatalf("expected overflow=false and preserved bio, got ov=%v bio=%v", ovBio, trimmedBio["bio"])
	}

	arrGroups := make([]string, 40)
	for i := range arrGroups {
		arrGroups[i] = fmt.Sprintf("権限🚀グループ-%02d", i)
	}
	trimmedArr, _, ovArr, err := EnforceClaimsBudget("u1", map[string]any{
		"sub":              "u1",
		"cognito:username": "u1",
		"cognito:groups":   arrGroups,
	}, 950)
	if err != nil {
		t.Fatalf("EnforceClaimsBudget emoji array failed: %v", err)
	}
	arrBytes, err := CompactJSONByteLen(trimmedArr)
	if err != nil || !ovArr || arrBytes != 947 {
		t.Fatalf("expected overflow=true and 947 bytes, got ov=%v bytes=%d err=%v", ovArr, arrBytes, err)
	}
	if retained := trimmedArr["cognito:groups"].([]any); len(retained) != 30 {
		t.Fatalf("expected 30 retained items, got %d", len(retained))
	}
}

func TestGlobalSignOutImmediateSameSecondReLogin(t *testing.T) {
	ctx := context.Background()
	tr := NewInMemoryIdentityTransport("http://127.0.0.1:8094")
	tr.SeedUser("uid-relogin-go", "relogin@corp.com", "E2e-Pass-1234!", true, "readers")

	client, err := NewClient(ctx, ClientOptions{
		ProjectID:  "demo-ciam-go",
		SchemaMode: core.BilingualNative,
		Transport:  tr,
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer func() { _ = client.Close() }()

	auth1, err := client.InitiateAuth(ctx, InitiateAuthInput{
		AuthFlow:       "USER_PASSWORD_AUTH",
		ClientID:       "e2e-client",
		AuthParameters: map[string]string{"USERNAME": "relogin@corp.com", "PASSWORD": "E2e-Pass-1234!"},
	})
	if err != nil {
		t.Fatalf("initial InitiateAuth failed: %v", err)
	}
	res1 := auth1["AuthenticationResult"].(map[string]any)
	tok1 := res1["AccessToken"].(string)
	rt1 := res1["RefreshToken"].(string)

	if _, err := client.GlobalSignOut(ctx, tok1); err != nil {
		t.Fatalf("GlobalSignOut failed: %v", err)
	}
	if _, err := client.GetUser(ctx, tok1); !errors.Is(err, ErrNotAuthorized) {
		t.Fatalf("expected ErrNotAuthorized for pre-logout GetUser, got %v", err)
	}
	if _, err := client.GetUserInfo(ctx, tok1); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized for pre-logout GetUserInfo, got %v", err)
	}
	if _, err := client.InitiateAuth(ctx, InitiateAuthInput{
		AuthFlow:       "REFRESH_TOKEN_AUTH",
		ClientID:       "e2e-client",
		AuthParameters: map[string]string{"REFRESH_TOKEN": rt1},
	}); !errors.Is(err, ErrNotAuthorized) {
		t.Fatalf("expected ErrNotAuthorized for pre-logout refresh token, got %v", err)
	}

	// Immediate same-second re-login (no sleep!)
	auth2, err := client.InitiateAuth(ctx, InitiateAuthInput{
		AuthFlow:       "USER_PASSWORD_AUTH",
		ClientID:       "e2e-client",
		AuthParameters: map[string]string{"USERNAME": "relogin@corp.com", "PASSWORD": "E2e-Pass-1234!"},
	})
	if err != nil {
		t.Fatalf("immediate re-login InitiateAuth failed: %v", err)
	}
	res2 := auth2["AuthenticationResult"].(map[string]any)
	tok2 := res2["AccessToken"].(string)
	id2 := res2["IdToken"].(string)
	rt2 := res2["RefreshToken"].(string)

	if userResp, err := client.GetUser(ctx, tok2); err != nil || userResp["Username"] != "relogin@corp.com" {
		t.Fatalf("expected post-logout GetUser to succeed immediately, got %+v err=%v", userResp, err)
	}
	if infoResp, err := client.GetUserInfo(ctx, tok2); err != nil || infoResp["email"] != "relogin@corp.com" {
		t.Fatalf("expected post-logout GetUserInfo to succeed immediately, got %+v err=%v", infoResp, err)
	}
	if verified, err := client.VerifyBearerToken(ctx, id2); err != nil || verified["email"] != "relogin@corp.com" {
		t.Fatalf("expected post-logout VerifyBearerToken to succeed immediately, got %+v err=%v", verified, err)
	}
	if ref2, err := client.InitiateAuth(ctx, InitiateAuthInput{
		AuthFlow:       "REFRESH_TOKEN_AUTH",
		ClientID:       "e2e-client",
		AuthParameters: map[string]string{"REFRESH_TOKEN": rt2},
	}); err != nil || ref2["AuthenticationResult"].(map[string]any)["AccessToken"] == "" {
		t.Fatalf("expected post-logout REFRESH_TOKEN_AUTH to succeed immediately, got %+v err=%v", ref2, err)
	}
	// Pre-logout token must remain revoked
	if _, err := client.GetUser(ctx, tok1); !errors.Is(err, ErrNotAuthorized) {
		t.Fatalf("expected pre-logout tok1 to remain revoked, got %v", err)
	}
}

func TestAdversarialRaceDeleteCustomAttributesAndWhitespaceTrim(t *testing.T) {
	ctx := context.Background()
	tr := NewInMemoryIdentityTransport("http://127.0.0.1:8094")
	tr.SeedUser("uid-race-go", "race@corp.com", "E2e-Pass-1234!", true, "initial")
	tr.SetCustomAttributes("uid-race-go", map[string]any{"tenant": "acme-corp"})

	client, err := NewClient(ctx, ClientOptions{
		ProjectID:  "demo-ciam-go",
		SchemaMode: core.BilingualNative,
		Transport:  tr,
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer func() { _ = client.Close() }()

	// 1. Concurrent LookupUser (mutating returned record) + AdminAddUserToGroup under -race
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				rec, lerr := tr.LookupUser(ctx, "uid-race-go", nil)
				if lerr != nil {
					t.Errorf("LookupUser failed: %v", lerr)
					return
				}
				rec.CustomAttributes["mutated"] = idx
				if len(rec.Groups) > 0 {
					rec.Groups[0] = "tampered"
				}
			}
		}(g)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 10; i++ {
			if err := tr.AdminAddUserToGroup(ctx, "uid-race-go", fmt.Sprintf("grp-race-%02d", i), nil); err != nil {
				t.Errorf("AdminAddUserToGroup failed: %v", err)
				return
			}
		}
	}()
	wg.Wait()

	// 2. AdminAddUserToGroup preserves pre-existing CustomAttributes on overflow
	tr.SeedUser("uid-tenant-go", "tenant@corp.com", "E2e-Pass-1234!", true)
	tr.SetCustomAttributes("uid-tenant-go", map[string]any{"tenant": "acme-corp", "scp": []string{"read"}})
	for i := 0; i < 45; i++ {
		if _, err := client.AdminAddUserToGroup(ctx, "pool", "tenant@corp.com", fmt.Sprintf("enterprise-role-permission-group-%03d", i)); err != nil {
			t.Fatalf("AdminAddUserToGroup %d failed: %v", i, err)
		}
	}
	ovClaims, found, err := tr.GetOverflowClaims(ctx, "uid-tenant-go", nil)
	if err != nil || !found || ovClaims["tenant"] != "acme-corp" {
		t.Fatalf("expected preserved tenant=acme-corp in overflow claims, found=%v claims=%+v err=%v", found, ovClaims, err)
	}

	// 3. AdminDeleteUser rejects prior AccessToken, IdToken, RefreshToken and purges JTI/code state
	tr.SeedUser("uid-del-go", "del@corp.com", "E2e-Pass-1234!", true, "readers")
	authResp, err := client.InitiateAuth(ctx, InitiateAuthInput{
		AuthFlow:       "USER_PASSWORD_AUTH",
		ClientID:       "e2e-client",
		AuthParameters: map[string]string{"USERNAME": "del@corp.com", "PASSWORD": "E2e-Pass-1234!"},
	})
	if err != nil {
		t.Fatalf("InitiateAuth failed: %v", err)
	}
	resMap := authResp["AuthenticationResult"].(map[string]any)
	delAcc := resMap["AccessToken"].(string)
	delID := resMap["IdToken"].(string)
	delRT := resMap["RefreshToken"].(string)

	if _, err := client.AdminDeleteUser(ctx, "pool", "del@corp.com"); err != nil {
		t.Fatalf("AdminDeleteUser failed: %v", err)
	}
	if _, err := client.GetUser(ctx, delAcc); !errors.Is(err, ErrNotAuthorized) {
		t.Fatalf("expected ErrNotAuthorized on GetUser for deleted user, got %v", err)
	}
	if _, err := client.GetUserInfo(ctx, delAcc); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized on GetUserInfo for deleted user, got %v", err)
	}
	if _, err := client.VerifyBearerToken(ctx, delID); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized on VerifyBearerToken for deleted user, got %v", err)
	}
	if _, err := client.InitiateAuth(ctx, InitiateAuthInput{
		AuthFlow:       "REFRESH_TOKEN_AUTH",
		ClientID:       "e2e-client",
		AuthParameters: map[string]string{"REFRESH_TOKEN": delRT},
	}); !errors.Is(err, ErrNotAuthorized) {
		t.Fatalf("expected ErrNotAuthorized on REFRESH_TOKEN_AUTH for deleted user, got %v", err)
	}
	for _, owner := range tr.refreshTokens {
		if owner == "uid-del-go" {
			t.Fatalf("expected refreshTokens purged for deleted user")
		}
	}
	for _, owner := range tr.ownerByJTI {
		if owner == "uid-del-go" {
			t.Fatalf("expected issuedSeqByJTI/ownerByJTI purged for deleted user")
		}
	}

	// 4. EnforceClaimsBudget trims whitespace sub/oid before assigning claims_ref
	wsOid, _, ovOid, err := EnforceClaimsBudget("", map[string]any{
		"sub": "   ",
		"oid": "  oid-1  ",
		"pad": strings.Repeat("A", 1000),
	}, 950)
	if err != nil || !ovOid || wsOid["claims_ref"] != "oid-1" {
		t.Fatalf("expected claims_ref=oid-1, got ov=%v ref=%v err=%v", ovOid, wsOid["claims_ref"], err)
	}
	wsSub, _, ovSub, err := EnforceClaimsBudget("   ", map[string]any{
		"sub": "  sub-1  ",
		"oid": "oid-2",
		"pad": strings.Repeat("A", 1000),
	}, 950)
	if err != nil || !ovSub || wsSub["claims_ref"] != "sub-1" {
		t.Fatalf("expected claims_ref=sub-1, got ov=%v ref=%v err=%v", ovSub, wsSub["claims_ref"], err)
	}

	// 5. Null / non-object JSON JWT header & payload must return ErrNotAuthorized / ErrUnauthorized
	for _, badJWT := range []string{
		"bnVsbA.bnVsbA.c2ln",
		"bnVsbA.e30.c2ln",
		"e30.bnVsbA.c2ln",
		"W10.W10.c2ln",
	} {
		if _, err := tr.VerifyToken(ctx, badJWT, "", nil); !errors.Is(err, ErrNotAuthorized) {
			t.Fatalf("expected ErrNotAuthorized for VerifyToken(%q), got %v", badJWT, err)
		}
		if _, err := client.GetUser(ctx, badJWT); !errors.Is(err, ErrNotAuthorized) {
			t.Fatalf("expected ErrNotAuthorized for GetUser(%q), got %v", badJWT, err)
		}
		if _, err := client.GetUserInfo(ctx, badJWT); !errors.Is(err, ErrUnauthorized) {
			t.Fatalf("expected ErrUnauthorized for GetUserInfo(%q), got %v", badJWT, err)
		}
		if _, err := client.VerifyBearerToken(ctx, badJWT); !errors.Is(err, ErrUnauthorized) {
			t.Fatalf("expected ErrUnauthorized for VerifyBearerToken(%q), got %v", badJWT, err)
		}
	}
}
