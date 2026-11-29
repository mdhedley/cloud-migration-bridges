package identitycognitoentra

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

type UserAttribute struct {
	Name  string `json:"Name"`
	Value string `json:"Value"`
}

type UserRecord struct {
	LocalID          string          `json:"localId"`
	Email            string          `json:"email"`
	Username         string          `json:"username"`
	UserStatus       string          `json:"userStatus"`
	Enabled          bool            `json:"enabled"`
	EmailVerified    bool            `json:"emailVerified"`
	ValidSince       int64           `json:"validSince"`
	Attributes       []UserAttribute `json:"attributes,omitempty"`
	CustomAttributes map[string]any  `json:"customAttributes,omitempty"`
	Groups           []string        `json:"groups,omitempty"`
	MfaEnabled       bool            `json:"mfaEnabled,omitempty"`
}

type AuthTokens struct {
	IDToken      string `json:"IdToken"`
	AccessToken  string `json:"AccessToken"`
	RefreshToken string `json:"RefreshToken"`
	ExpiresIn    int    `json:"ExpiresIn"`
	TokenType    string `json:"TokenType"`
	Challenge    string `json:"ChallengeName,omitempty"`
	Session      string `json:"Session,omitempty"`
}

type OpenIDConfiguration struct {
	Issuer                           string   `json:"issuer"`
	JwksURI                          string   `json:"jwks_uri"`
	AuthorizationEndpoint            string   `json:"authorization_endpoint"`
	TokenEndpoint                    string   `json:"token_endpoint"`
	UserInfoEndpoint                 string   `json:"userinfo_endpoint"`
	IDTokenSigningAlgValuesSupported []string `json:"id_token_signing_alg_values_supported"`
}

type JWKKey struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	N   string `json:"n"`
	E   string `json:"e"`
}

type JWKSet struct {
	Keys []JWKKey `json:"keys"`
}

type RecordedCall struct {
	Op      string
	Target  string
	Headers map[string]string
}

type IdentityTransport interface {
	SignUp(ctx context.Context, username, password string, attrs []UserAttribute, headers map[string]string) (localID string, confirmed bool, err error)
	ConfirmSignUp(ctx context.Context, username, code string, headers map[string]string) error
	SignInWithPassword(ctx context.Context, username, password, clientID string, headers map[string]string) (AuthTokens, error)
	RefreshToken(ctx context.Context, refreshToken, clientID string, headers map[string]string) (AuthTokens, error)
	RespondToAuthChallenge(ctx context.Context, challengeName, session string, responses map[string]string, headers map[string]string) (AuthTokens, error)
	ForgotPassword(ctx context.Context, username string, headers map[string]string) (deliveryDestination string, err error)
	ConfirmForgotPassword(ctx context.Context, username, code, newPassword string, headers map[string]string) error
	LookupUser(ctx context.Context, identifier string, headers map[string]string) (UserRecord, error)
	UpdateUserAttributes(ctx context.Context, uid string, attrs []UserAttribute, headers map[string]string) error
	RevokeRefreshTokens(ctx context.Context, uid string, headers map[string]string) error
	AdminCreateUser(ctx context.Context, username, tempPassword string, attrs []UserAttribute, headers map[string]string) (UserRecord, error)
	AdminSetUserPassword(ctx context.Context, username, password string, permanent bool, headers map[string]string) error
	AdminSetUserEnabled(ctx context.Context, username string, enabled bool, headers map[string]string) error
	AdminDeleteUser(ctx context.Context, username string, headers map[string]string) error
	ListUsers(ctx context.Context, filter string, limit int, headers map[string]string) ([]UserRecord, error)
	AdminAddUserToGroup(ctx context.Context, username, groupName string, headers map[string]string) error
	AdminRemoveUserFromGroup(ctx context.Context, username, groupName string, headers map[string]string) error
	ListUsersInGroup(ctx context.Context, groupName string, headers map[string]string) ([]UserRecord, error)
	DescribeUserPool(ctx context.Context, poolID string, headers map[string]string) (map[string]any, error)
	CreateUserPool(ctx context.Context, poolName string, headers map[string]string) (map[string]any, error)
	GetOpenIDConfiguration(ctx context.Context, issuerBase, tenant, policy string, headers map[string]string) (OpenIDConfiguration, error)
	GetJWKS(ctx context.Context, poolID string, headers map[string]string) (JWKSet, error)
	VerifyToken(ctx context.Context, token, expectedUse string, headers map[string]string) (map[string]any, error)
	PutOverflowClaims(ctx context.Context, uid string, fullClaims map[string]any, headers map[string]string) error
	GetOverflowClaims(ctx context.Context, uid string, headers map[string]string) (map[string]any, bool, error)
}

type storedUser struct {
	rec      UserRecord
	password string
}

type InMemoryIdentityTransport struct {
	mu               sync.Mutex
	key              *rsa.PrivateKey
	kid              string
	issuerBase       string
	Calls            []RecordedCall
	usersByID        map[string]*storedUser
	idByEmail        map[string]string
	deletedUsers     map[string]bool
	confirmCodes     map[string]string
	resetCodes       map[string]string
	refreshTokens    map[string]string
	mfaSessions      map[string]string
	groups           map[string]map[string]bool
	pools            map[string]map[string]any
	overflow         map[string]map[string]any
	tokenSeq         uint64
	issuedSeqByJTI   map[string]uint64
	ownerByJTI       map[string]string
	revokedSeqByUser map[string]uint64
	NextError        error
}

func cloneUserRecord(rec UserRecord) UserRecord {
	cp := rec
	if rec.Attributes != nil {
		cp.Attributes = append([]UserAttribute(nil), rec.Attributes...)
	}
	if rec.Groups != nil {
		cp.Groups = append([]string(nil), rec.Groups...)
	}
	cp.CustomAttributes = deepCopyClaims(rec.CustomAttributes)
	return cp
}

func NewInMemoryIdentityTransport(issuerBase ...string) *InMemoryIdentityTransport {
	base := "http://127.0.0.1:8094"
	if len(issuerBase) > 0 && strings.TrimSpace(issuerBase[0]) != "" {
		base = strings.TrimRight(strings.TrimSpace(issuerBase[0]), "/")
	}
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		panic("failed to generate RSA-2048 key: " + err.Error())
	}
	t := &InMemoryIdentityTransport{
		key:              priv,
		kid:              "bridge-key-1",
		issuerBase:       base,
		usersByID:        make(map[string]*storedUser),
		idByEmail:        make(map[string]string),
		deletedUsers:     make(map[string]bool),
		confirmCodes:     make(map[string]string),
		resetCodes:       make(map[string]string),
		refreshTokens:    make(map[string]string),
		mfaSessions:      make(map[string]string),
		groups:           make(map[string]map[string]bool),
		pools:            make(map[string]map[string]any),
		overflow:         make(map[string]map[string]any),
		issuedSeqByJTI:   make(map[string]uint64),
		ownerByJTI:       make(map[string]string),
		revokedSeqByUser: make(map[string]uint64),
	}
	return t
}

func (t *InMemoryIdentityTransport) nextSeqLocked() uint64 {
	t.tokenSeq++
	return t.tokenSeq
}

func (t *InMemoryIdentityTransport) SeedUser(uid, email, password string, confirmed bool, groups ...string) UserRecord {
	t.mu.Lock()
	defer t.mu.Unlock()
	if uid == "" {
		uid = uuid.NewString()
	}
	status := "CONFIRMED"
	if !confirmed {
		status = "UNCONFIRMED"
	}
	rec := UserRecord{
		LocalID:          uid,
		Email:            email,
		Username:         email,
		UserStatus:       status,
		Enabled:          true,
		EmailVerified:    confirmed,
		ValidSince:       time.Now().UTC().Unix() - 1,
		CustomAttributes: map[string]any{},
		Groups:           append([]string(nil), groups...),
	}
	if len(groups) > 0 {
		rec.CustomAttributes["cognito:groups"] = append([]string(nil), groups...)
	}
	delete(t.deletedUsers, uid)
	t.usersByID[uid] = &storedUser{rec: rec, password: password}
	t.idByEmail[strings.ToLower(email)] = uid
	for _, g := range groups {
		if t.groups[g] == nil {
			t.groups[g] = make(map[string]bool)
		}
		t.groups[g][uid] = true
	}
	return cloneUserRecord(rec)
}

func (t *InMemoryIdentityTransport) SetCustomAttributes(uid string, attrs map[string]any) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if u, ok := t.usersByID[uid]; ok {
		u.rec.CustomAttributes = deepCopyClaims(attrs)
		if len(u.rec.Groups) > 0 {
			u.rec.CustomAttributes["cognito:groups"] = append([]string(nil), u.rec.Groups...)
		}
	}
}

func (t *InMemoryIdentityTransport) recordLocked(op, target string, headers map[string]string) error {
	cp := make(map[string]string, len(headers))
	for k, v := range headers {
		cp[k] = v
	}
	t.Calls = append(t.Calls, RecordedCall{Op: op, Target: target, Headers: cp})
	if t.NextError != nil {
		err := t.NextError
		t.NextError = nil
		return err
	}
	return nil
}

func (t *InMemoryIdentityTransport) findUserLocked(identifier string) (*storedUser, bool) {
	if u, ok := t.usersByID[identifier]; ok {
		return u, true
	}
	if uid, ok := t.idByEmail[strings.ToLower(strings.TrimSpace(identifier))]; ok {
		if u, exists := t.usersByID[uid]; exists {
			return u, true
		}
	}
	return nil, false
}

func (t *InMemoryIdentityTransport) signJWT(claims map[string]any) (string, error) {
	hdrBytes, _ := json.Marshal(map[string]any{"alg": "RS256", "typ": "JWT", "kid": t.kid})
	payBytes, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	encHdr := base64.RawURLEncoding.EncodeToString(hdrBytes)
	encPay := base64.RawURLEncoding.EncodeToString(payBytes)
	signingInput := encHdr + "." + encPay
	digest := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, t.key, crypto.SHA256, digest[:])
	if err != nil {
		return "", err
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

func (t *InMemoryIdentityTransport) mintTokensLocked(u *storedUser, clientID string) (AuthTokens, error) {
	now := time.Now().UTC().Unix()
	baseClaims := map[string]any{
		"sub":              u.rec.LocalID,
		"oid":              u.rec.LocalID,
		"email":            u.rec.Email,
		"cognito:username": u.rec.Username,
		"iss":              t.issuerBase,
		"aud":              clientID,
		"iat":              now,
		"exp":              now + 3600,
	}
	if len(u.rec.Groups) > 0 {
		baseClaims["cognito:groups"] = u.rec.Groups
	}
	for k, v := range u.rec.CustomAttributes {
		baseClaims[k] = v
	}
	trimmed, _, overflow, err := EnforceClaimsBudget(u.rec.LocalID, baseClaims, DefaultClaimsOverflowMaxBytes)
	if err != nil {
		return AuthTokens{}, err
	}
	if overflow {
		t.overflow[u.rec.LocalID] = deepCopyClaims(baseClaims)
	}

	seq := t.nextSeqLocked()
	idJTI := uuid.NewString()
	idClaims := deepCopyClaims(trimmed)
	idClaims["token_use"] = "id"
	idClaims["jti"] = idJTI
	idToken, err := t.signJWT(idClaims)
	if err != nil {
		return AuthTokens{}, err
	}
	t.issuedSeqByJTI[idJTI] = seq
	t.ownerByJTI[idJTI] = u.rec.LocalID

	accJTI := uuid.NewString()
	accClaims := deepCopyClaims(trimmed)
	accClaims["token_use"] = "access"
	accClaims["jti"] = accJTI
	accessToken, err := t.signJWT(accClaims)
	if err != nil {
		return AuthTokens{}, err
	}
	t.issuedSeqByJTI[accJTI] = seq
	t.ownerByJTI[accJTI] = u.rec.LocalID

	refresh := "rt-" + uuid.NewString()
	t.refreshTokens[refresh] = u.rec.LocalID

	return AuthTokens{
		IDToken:      idToken,
		AccessToken:  accessToken,
		RefreshToken: refresh,
		ExpiresIn:    3600,
		TokenType:    "Bearer",
	}, nil
}

// MintTestToken signs an arbitrary claim set with the transport's RSA-2048 key (useful for overflow/interop tests).
func (t *InMemoryIdentityTransport) MintTestToken(claims map[string]any) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	cp := deepCopyClaims(claims)
	now := time.Now().UTC().Unix()
	_, hasExplicitIat := cp["iat"]
	if !hasExplicitIat {
		cp["iat"] = now
	}
	if _, ok := cp["exp"]; !ok {
		cp["exp"] = now + 3600
	}
	if _, ok := cp["iss"]; !ok {
		cp["iss"] = t.issuerBase
	}
	if !hasExplicitIat {
		jti, _ := cp["jti"].(string)
		if jti == "" {
			jti = uuid.NewString()
			cp["jti"] = jti
		}
		t.issuedSeqByJTI[jti] = t.nextSeqLocked()
		if sub, ok := cp["sub"].(string); ok && sub != "" {
			t.ownerByJTI[jti] = sub
		}
	}
	return t.signJWT(cp)
}

func (t *InMemoryIdentityTransport) SignUp(_ context.Context, username, password string, attrs []UserAttribute, headers map[string]string) (string, bool, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.recordLocked("signUp", username, headers); err != nil {
		return "", false, err
	}
	if _, exists := t.findUserLocked(username); exists {
		return "", false, &BridgeError{
			Code:        "UsernameExistsException",
			Message:     "An account with the given email already exists.",
			StatusCode:  400,
			ErrorOrigin: "gcp-identityplatform",
			Sentinel:    ErrUsernameExists,
		}
	}
	uid := uuid.NewString()
	email := username
	for _, a := range attrs {
		if a.Name == "email" && a.Value != "" {
			email = a.Value
		}
	}
	rec := UserRecord{
		LocalID:          uid,
		Email:            email,
		Username:         username,
		UserStatus:       "UNCONFIRMED",
		Enabled:          true,
		EmailVerified:    false,
		ValidSince:       time.Now().UTC().Unix() - 1,
		Attributes:       append([]UserAttribute(nil), attrs...),
		CustomAttributes: map[string]any{},
	}
	t.usersByID[uid] = &storedUser{rec: rec, password: password}
	t.idByEmail[strings.ToLower(username)] = uid
	t.idByEmail[strings.ToLower(email)] = uid
	t.confirmCodes[strings.ToLower(username)] = "123456"
	return uid, false, nil
}

func (t *InMemoryIdentityTransport) ConfirmSignUp(_ context.Context, username, code string, headers map[string]string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.recordLocked("confirmSignUp", username, headers); err != nil {
		return err
	}
	u, ok := t.findUserLocked(username)
	if !ok {
		return &BridgeError{Code: "UserNotFoundException", Message: "User does not exist.", StatusCode: 400, ErrorOrigin: "gcp-identityplatform", Sentinel: ErrUserNotFound}
	}
	expected := t.confirmCodes[strings.ToLower(username)]
	if expected != "" && code != expected {
		return &BridgeError{Code: "CodeMismatchException", Message: "Invalid verification code provided.", StatusCode: 400, ErrorOrigin: "gcp-identityplatform", Sentinel: ErrCodeMismatch}
	}
	u.rec.UserStatus = "CONFIRMED"
	u.rec.EmailVerified = true
	delete(t.confirmCodes, strings.ToLower(username))
	return nil
}

func (t *InMemoryIdentityTransport) SignInWithPassword(_ context.Context, username, password, clientID string, headers map[string]string) (AuthTokens, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.recordLocked("signInWithPassword", username, headers); err != nil {
		return AuthTokens{}, err
	}
	u, ok := t.findUserLocked(username)
	if !ok || u.password != password {
		return AuthTokens{}, &BridgeError{Code: "NotAuthorizedException", Message: "Incorrect username or password.", StatusCode: 400, ErrorOrigin: "gcp-identityplatform", Sentinel: ErrNotAuthorized}
	}
	if !u.rec.Enabled {
		return AuthTokens{}, &BridgeError{Code: "NotAuthorizedException", Message: "User is disabled.", StatusCode: 400, ErrorOrigin: "gcp-identityplatform", Sentinel: ErrNotAuthorized}
	}
	if u.rec.UserStatus == "FORCE_CHANGE_PASSWORD" {
		sess := "mfa-sess-" + uuid.NewString()
		t.mfaSessions[sess] = u.rec.LocalID
		return AuthTokens{Challenge: "NEW_PASSWORD_REQUIRED", Session: sess}, nil
	}
	if u.rec.MfaEnabled {
		sess := "mfa-sess-" + uuid.NewString()
		t.mfaSessions[sess] = u.rec.LocalID
		return AuthTokens{Challenge: "SOFTWARE_TOKEN_MFA", Session: sess}, nil
	}
	return t.mintTokensLocked(u, clientID)
}

func (t *InMemoryIdentityTransport) RefreshToken(_ context.Context, refreshToken, clientID string, headers map[string]string) (AuthTokens, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.recordLocked("refreshToken", refreshToken, headers); err != nil {
		return AuthTokens{}, err
	}
	uid, ok := t.refreshTokens[refreshToken]
	if !ok {
		return AuthTokens{}, &BridgeError{Code: "NotAuthorizedException", Message: "Invalid Refresh Token", StatusCode: 400, ErrorOrigin: "gcp-identityplatform", Sentinel: ErrNotAuthorized}
	}
	u, exists := t.usersByID[uid]
	if !exists || !u.rec.Enabled {
		return AuthTokens{}, &BridgeError{Code: "NotAuthorizedException", Message: "User revoked or disabled", StatusCode: 400, ErrorOrigin: "gcp-identityplatform", Sentinel: ErrNotAuthorized}
	}
	return t.mintTokensLocked(u, clientID)
}

func (t *InMemoryIdentityTransport) RespondToAuthChallenge(_ context.Context, challengeName, session string, responses map[string]string, headers map[string]string) (AuthTokens, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.recordLocked("respondToAuthChallenge", challengeName, headers); err != nil {
		return AuthTokens{}, err
	}
	uid, ok := t.mfaSessions[session]
	if !ok {
		return AuthTokens{}, &BridgeError{Code: "NotAuthorizedException", Message: "Invalid session for challenge", StatusCode: 400, ErrorOrigin: "gcp-identityplatform", Sentinel: ErrNotAuthorized}
	}
	u := t.usersByID[uid]
	switch challengeName {
	case "NEW_PASSWORD_REQUIRED":
		np := responses["NEW_PASSWORD"]
		if np == "" {
			return AuthTokens{}, &BridgeError{Code: "InvalidParameterException", Message: "NEW_PASSWORD is required", StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrInvalidParameter}
		}
		u.password = np
		u.rec.UserStatus = "CONFIRMED"
	case "SOFTWARE_TOKEN_MFA", "SMS_MFA":
		code := responses["SOFTWARE_TOKEN_MFA_CODE"]
		if code == "" {
			code = responses["SMS_MFA_CODE"]
		}
		if code == "" || code == "000000" {
			return AuthTokens{}, &BridgeError{Code: "CodeMismatchException", Message: "Invalid MFA code", StatusCode: 400, ErrorOrigin: "gcp-identityplatform", Sentinel: ErrCodeMismatch}
		}
	default:
		return AuthTokens{}, &BridgeError{Code: "InvalidParameterException", Message: "Unsupported challenge: " + challengeName, StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrInvalidParameter}
	}
	delete(t.mfaSessions, session)
	return t.mintTokensLocked(u, "challenge-client")
}

func (t *InMemoryIdentityTransport) ForgotPassword(_ context.Context, username string, headers map[string]string) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.recordLocked("forgotPassword", username, headers); err != nil {
		return "", err
	}
	u, ok := t.findUserLocked(username)
	if !ok {
		return "", &BridgeError{Code: "UserNotFoundException", Message: "Username/client id combination not found.", StatusCode: 400, ErrorOrigin: "gcp-identityplatform", Sentinel: ErrUserNotFound}
	}
	t.resetCodes[strings.ToLower(u.rec.Email)] = "654321"
	return u.rec.Email, nil
}

func (t *InMemoryIdentityTransport) ConfirmForgotPassword(_ context.Context, username, code, newPassword string, headers map[string]string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.recordLocked("confirmForgotPassword", username, headers); err != nil {
		return err
	}
	u, ok := t.findUserLocked(username)
	if !ok {
		return &BridgeError{Code: "UserNotFoundException", Message: "User does not exist.", StatusCode: 400, ErrorOrigin: "gcp-identityplatform", Sentinel: ErrUserNotFound}
	}
	expected := t.resetCodes[strings.ToLower(u.rec.Email)]
	if expected == "" || code != expected {
		return &BridgeError{Code: "CodeMismatchException", Message: "Invalid verification code provided.", StatusCode: 400, ErrorOrigin: "gcp-identityplatform", Sentinel: ErrCodeMismatch}
	}
	u.password = newPassword
	delete(t.resetCodes, strings.ToLower(u.rec.Email))
	return nil
}

func (t *InMemoryIdentityTransport) LookupUser(_ context.Context, identifier string, headers map[string]string) (UserRecord, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.recordLocked("lookupUser", identifier, headers); err != nil {
		return UserRecord{}, err
	}
	u, ok := t.findUserLocked(identifier)
	if !ok {
		return UserRecord{}, &BridgeError{Code: "UserNotFoundException", Message: "User does not exist.", StatusCode: 400, ErrorOrigin: "gcp-identityplatform", Sentinel: ErrUserNotFound}
	}
	return cloneUserRecord(u.rec), nil
}

func (t *InMemoryIdentityTransport) UpdateUserAttributes(_ context.Context, uid string, attrs []UserAttribute, headers map[string]string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.recordLocked("updateUserAttributes", uid, headers); err != nil {
		return err
	}
	u, ok := t.findUserLocked(uid)
	if !ok {
		return &BridgeError{Code: "UserNotFoundException", Message: "User does not exist.", StatusCode: 400, ErrorOrigin: "gcp-identityplatform", Sentinel: ErrUserNotFound}
	}
	attrMap := make(map[string]string)
	for _, a := range u.rec.Attributes {
		attrMap[a.Name] = a.Value
	}
	for _, a := range attrs {
		attrMap[a.Name] = a.Value
		if a.Name == "email" && a.Value != "" {
			u.rec.Email = a.Value
			t.idByEmail[strings.ToLower(a.Value)] = u.rec.LocalID
		}
	}
	merged := make([]UserAttribute, 0, len(attrMap))
	keys := make([]string, 0, len(attrMap))
	for k := range attrMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		merged = append(merged, UserAttribute{Name: k, Value: attrMap[k]})
	}
	u.rec.Attributes = merged
	return nil
}

func (t *InMemoryIdentityTransport) RevokeRefreshTokens(_ context.Context, uid string, headers map[string]string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.recordLocked("revokeRefreshTokens", uid, headers); err != nil {
		return err
	}
	u, ok := t.findUserLocked(uid)
	if !ok {
		return &BridgeError{Code: "UserNotFoundException", Message: "User does not exist.", StatusCode: 400, ErrorOrigin: "gcp-identityplatform", Sentinel: ErrUserNotFound}
	}
	// Advance validSince ahead of previously minted iat (in seconds) and record monotonic revocation seq.
	u.rec.ValidSince = time.Now().UTC().Unix() + 1
	t.revokedSeqByUser[u.rec.LocalID] = t.nextSeqLocked()
	for rt, owner := range t.refreshTokens {
		if owner == u.rec.LocalID {
			delete(t.refreshTokens, rt)
		}
	}
	return nil
}

func (t *InMemoryIdentityTransport) AdminCreateUser(_ context.Context, username, tempPassword string, attrs []UserAttribute, headers map[string]string) (UserRecord, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.recordLocked("adminCreateUser", username, headers); err != nil {
		return UserRecord{}, err
	}
	if _, exists := t.findUserLocked(username); exists {
		return UserRecord{}, &BridgeError{Code: "UsernameExistsException", Message: "User account already exists.", StatusCode: 400, ErrorOrigin: "gcp-identityplatform", Sentinel: ErrUsernameExists}
	}
	uid := uuid.NewString()
	email := username
	for _, a := range attrs {
		if a.Name == "email" && a.Value != "" {
			email = a.Value
		}
	}
	status := "CONFIRMED"
	if tempPassword != "" {
		status = "FORCE_CHANGE_PASSWORD"
	}
	rec := UserRecord{
		LocalID:          uid,
		Email:            email,
		Username:         username,
		UserStatus:       status,
		Enabled:          true,
		EmailVerified:    true,
		ValidSince:       time.Now().UTC().Unix() - 1,
		Attributes:       append([]UserAttribute(nil), attrs...),
		CustomAttributes: map[string]any{},
	}
	t.usersByID[uid] = &storedUser{rec: rec, password: tempPassword}
	t.idByEmail[strings.ToLower(username)] = uid
	t.idByEmail[strings.ToLower(email)] = uid
	return cloneUserRecord(rec), nil
}

func (t *InMemoryIdentityTransport) AdminSetUserPassword(_ context.Context, username, password string, permanent bool, headers map[string]string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.recordLocked("adminSetUserPassword", username, headers); err != nil {
		return err
	}
	u, ok := t.findUserLocked(username)
	if !ok {
		return &BridgeError{Code: "UserNotFoundException", Message: "User does not exist.", StatusCode: 400, ErrorOrigin: "gcp-identityplatform", Sentinel: ErrUserNotFound}
	}
	u.password = password
	if permanent {
		u.rec.UserStatus = "CONFIRMED"
	} else {
		u.rec.UserStatus = "FORCE_CHANGE_PASSWORD"
	}
	return nil
}

func (t *InMemoryIdentityTransport) AdminSetUserEnabled(_ context.Context, username string, enabled bool, headers map[string]string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.recordLocked("adminSetUserEnabled", username, headers); err != nil {
		return err
	}
	u, ok := t.findUserLocked(username)
	if !ok {
		return &BridgeError{Code: "UserNotFoundException", Message: "User does not exist.", StatusCode: 400, ErrorOrigin: "gcp-identityplatform", Sentinel: ErrUserNotFound}
	}
	u.rec.Enabled = enabled
	return nil
}

func (t *InMemoryIdentityTransport) AdminDeleteUser(_ context.Context, username string, headers map[string]string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.recordLocked("adminDeleteUser", username, headers); err != nil {
		return err
	}
	u, ok := t.findUserLocked(username)
	if !ok {
		return &BridgeError{Code: "UserNotFoundException", Message: "User does not exist.", StatusCode: 400, ErrorOrigin: "gcp-identityplatform", Sentinel: ErrUserNotFound}
	}
	t.deletedUsers[u.rec.LocalID] = true
	delete(t.idByEmail, strings.ToLower(u.rec.Email))
	delete(t.idByEmail, strings.ToLower(u.rec.Username))
	delete(t.usersByID, u.rec.LocalID)
	delete(t.overflow, u.rec.LocalID)
	delete(t.revokedSeqByUser, u.rec.LocalID)
	delete(t.confirmCodes, strings.ToLower(u.rec.Username))
	delete(t.confirmCodes, strings.ToLower(u.rec.Email))
	delete(t.resetCodes, strings.ToLower(u.rec.Username))
	delete(t.resetCodes, strings.ToLower(u.rec.Email))
	for rt, owner := range t.refreshTokens {
		if owner == u.rec.LocalID {
			delete(t.refreshTokens, rt)
		}
	}
	for sess, owner := range t.mfaSessions {
		if owner == u.rec.LocalID {
			delete(t.mfaSessions, sess)
		}
	}
	for jti, owner := range t.ownerByJTI {
		if owner == u.rec.LocalID {
			delete(t.issuedSeqByJTI, jti)
			delete(t.ownerByJTI, jti)
		}
	}
	for _, members := range t.groups {
		delete(members, u.rec.LocalID)
	}
	return nil
}

func (t *InMemoryIdentityTransport) ListUsers(_ context.Context, filter string, limit int, headers map[string]string) ([]UserRecord, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.recordLocked("listUsers", filter, headers); err != nil {
		return nil, err
	}
	var out []UserRecord
	for _, u := range t.usersByID {
		if filter != "" && !strings.Contains(strings.ToLower(u.rec.Email), strings.ToLower(filter)) && !strings.Contains(strings.ToLower(u.rec.Username), strings.ToLower(filter)) {
			continue
		}
		out = append(out, cloneUserRecord(u.rec))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Email < out[j].Email })
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (t *InMemoryIdentityTransport) AdminAddUserToGroup(_ context.Context, username, groupName string, headers map[string]string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.recordLocked("adminAddUserToGroup", username+"/"+groupName, headers); err != nil {
		return err
	}
	u, ok := t.findUserLocked(username)
	if !ok {
		return &BridgeError{Code: "UserNotFoundException", Message: "User does not exist.", StatusCode: 400, ErrorOrigin: "gcp-identityplatform", Sentinel: ErrUserNotFound}
	}
	seen := false
	for _, g := range u.rec.Groups {
		if g == groupName {
			seen = true
			break
		}
	}
	if !seen {
		u.rec.Groups = append(u.rec.Groups, groupName)
	}
	if u.rec.CustomAttributes == nil {
		u.rec.CustomAttributes = map[string]any{}
	}
	u.rec.CustomAttributes["cognito:groups"] = append([]string(nil), u.rec.Groups...)
	if t.groups[groupName] == nil {
		t.groups[groupName] = make(map[string]bool)
	}
	t.groups[groupName][u.rec.LocalID] = true
	return nil
}

func (t *InMemoryIdentityTransport) AdminRemoveUserFromGroup(_ context.Context, username, groupName string, headers map[string]string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.recordLocked("adminRemoveUserFromGroup", username+"/"+groupName, headers); err != nil {
		return err
	}
	u, ok := t.findUserLocked(username)
	if !ok {
		return &BridgeError{Code: "UserNotFoundException", Message: "User does not exist.", StatusCode: 400, ErrorOrigin: "gcp-identityplatform", Sentinel: ErrUserNotFound}
	}
	filtered := make([]string, 0, len(u.rec.Groups))
	for _, g := range u.rec.Groups {
		if g != groupName {
			filtered = append(filtered, g)
		}
	}
	u.rec.Groups = filtered
	if u.rec.CustomAttributes != nil {
		u.rec.CustomAttributes["cognito:groups"] = filtered
	}
	if t.groups[groupName] != nil {
		delete(t.groups[groupName], u.rec.LocalID)
	}
	return nil
}

func (t *InMemoryIdentityTransport) ListUsersInGroup(_ context.Context, groupName string, headers map[string]string) ([]UserRecord, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.recordLocked("listUsersInGroup", groupName, headers); err != nil {
		return nil, err
	}
	members := t.groups[groupName]
	out := make([]UserRecord, 0, len(members))
	for uid := range members {
		if u, ok := t.usersByID[uid]; ok {
			out = append(out, cloneUserRecord(u.rec))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Email < out[j].Email })
	return out, nil
}

func (t *InMemoryIdentityTransport) DescribeUserPool(_ context.Context, poolID string, headers map[string]string) (map[string]any, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.recordLocked("describeUserPool", poolID, headers); err != nil {
		return nil, err
	}
	if p, ok := t.pools[poolID]; ok {
		return deepCopyClaims(p), nil
	}
	return map[string]any{
		"Id":               poolID,
		"Name":             poolID,
		"Status":           "Enabled",
		"CreationDate":     time.Now().UTC().Format(time.RFC3339),
		"LambdaConfig":     map[string]any{},
		"EstimatedUsers":   len(t.usersByID),
		"MfaConfiguration": "OPTIONAL",
	}, nil
}

func (t *InMemoryIdentityTransport) CreateUserPool(_ context.Context, poolName string, headers map[string]string) (map[string]any, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.recordLocked("createUserPool", poolName, headers); err != nil {
		return nil, err
	}
	id := "us-east-1_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:9]
	pool := map[string]any{
		"Id":     id,
		"Name":   poolName,
		"Status": "Enabled",
	}
	t.pools[id] = pool
	return deepCopyClaims(pool), nil
}

func (t *InMemoryIdentityTransport) GetOpenIDConfiguration(_ context.Context, issuerBase, tenant, policy string, headers map[string]string) (OpenIDConfiguration, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	target := tenant
	if policy != "" {
		target += "/" + policy
	}
	if err := t.recordLocked("getOpenIDConfiguration", target, headers); err != nil {
		return OpenIDConfiguration{}, err
	}
	base := strings.TrimRight(issuerBase, "/")
	if base == "" {
		base = t.issuerBase
	}
	if tenant != "" && policy != "" {
		return OpenIDConfiguration{
			Issuer:                           fmt.Sprintf("%s/%s/%s/v2.0", base, tenant, policy),
			JwksURI:                          fmt.Sprintf("%s/jwks.json", base),
			AuthorizationEndpoint:            fmt.Sprintf("%s/%s/%s/oauth2/v2.0/authorize", base, tenant, policy),
			TokenEndpoint:                    fmt.Sprintf("%s/%s/%s/oauth2/v2.0/token", base, tenant, policy),
			UserInfoEndpoint:                 fmt.Sprintf("%s/oauth2/userInfo", base),
			IDTokenSigningAlgValuesSupported: []string{"RS256"},
		}, nil
	}
	if tenant != "" {
		return OpenIDConfiguration{
			Issuer:                           fmt.Sprintf("%s/%s", base, tenant),
			JwksURI:                          fmt.Sprintf("%s/%s/.well-known/jwks.json", base, tenant),
			AuthorizationEndpoint:            fmt.Sprintf("%s/oauth2/authorize", base),
			TokenEndpoint:                    fmt.Sprintf("%s/oauth2/token", base),
			UserInfoEndpoint:                 fmt.Sprintf("%s/oauth2/userInfo", base),
			IDTokenSigningAlgValuesSupported: []string{"RS256"},
		}, nil
	}
	return OpenIDConfiguration{
		Issuer:                           base,
		JwksURI:                          base + "/jwks.json",
		AuthorizationEndpoint:            base + "/oauth2/authorize",
		TokenEndpoint:                    base + "/oauth2/token",
		UserInfoEndpoint:                 base + "/oauth2/userInfo",
		IDTokenSigningAlgValuesSupported: []string{"RS256"},
	}, nil
}

func (t *InMemoryIdentityTransport) GetJWKS(_ context.Context, poolID string, headers map[string]string) (JWKSet, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.recordLocked("getJWKS", poolID, headers); err != nil {
		return JWKSet{}, err
	}
	pub := &t.key.PublicKey
	nBytes := pub.N.Bytes()
	eBytes := big.NewInt(int64(pub.E)).Bytes()
	return JWKSet{
		Keys: []JWKKey{
			{
				Kty: "RSA",
				Kid: t.kid,
				Use: "sig",
				Alg: "RS256",
				N:   base64.RawURLEncoding.EncodeToString(nBytes),
				E:   base64.RawURLEncoding.EncodeToString(eBytes),
			},
		},
	}, nil
}

func (t *InMemoryIdentityTransport) VerifyToken(_ context.Context, token, expectedUse string, headers map[string]string) (map[string]any, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.recordLocked("verifyToken", expectedUse, headers); err != nil {
		return nil, err
	}
	parts := strings.Split(strings.TrimSpace(token), ".")
	if len(parts) != 3 {
		return nil, &BridgeError{Code: "NotAuthorizedException", Message: "Invalid Access Token", StatusCode: 400, ErrorOrigin: "bridge-jwt", Sentinel: ErrNotAuthorized}
	}
	hdrRaw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, &BridgeError{Code: "NotAuthorizedException", Message: "Invalid JWT header", StatusCode: 400, ErrorOrigin: "bridge-jwt", Sentinel: ErrNotAuthorized}
	}
	var hdr map[string]any
	if err := json.Unmarshal(hdrRaw, &hdr); err != nil || hdr == nil {
		return nil, &BridgeError{Code: "NotAuthorizedException", Message: "Malformed JWT", StatusCode: 400, ErrorOrigin: "bridge-jwt", Sentinel: ErrNotAuthorized}
	}
	if hdr["alg"] != "RS256" {
		return nil, &BridgeError{Code: "NotAuthorizedException", Message: "Unsupported JWT algorithm", StatusCode: 400, ErrorOrigin: "bridge-jwt", Sentinel: ErrNotAuthorized}
	}
	payRaw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, &BridgeError{Code: "NotAuthorizedException", Message: "Invalid JWT payload", StatusCode: 400, ErrorOrigin: "bridge-jwt", Sentinel: ErrNotAuthorized}
	}
	var claims map[string]any
	if err := json.Unmarshal(payRaw, &claims); err != nil || claims == nil {
		return nil, &BridgeError{Code: "NotAuthorizedException", Message: "Malformed JWT", StatusCode: 400, ErrorOrigin: "bridge-jwt", Sentinel: ErrNotAuthorized}
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return nil, &BridgeError{Code: "NotAuthorizedException", Message: "Invalid JWT signature encoding", StatusCode: 400, ErrorOrigin: "bridge-jwt", Sentinel: ErrNotAuthorized}
	}
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if err := rsa.VerifyPKCS1v15(&t.key.PublicKey, crypto.SHA256, digest[:], sig); err != nil {
		return nil, &BridgeError{Code: "NotAuthorizedException", Message: "Invalid JWT signature", StatusCode: 400, ErrorOrigin: "bridge-jwt", Sentinel: ErrNotAuthorized}
	}
	now := time.Now().UTC().Unix()
	if expVal, ok := claims["exp"].(float64); !ok || int64(expVal) <= now {
		return nil, &BridgeError{Code: "NotAuthorizedException", Message: "Token expired", StatusCode: 400, ErrorOrigin: "bridge-jwt", Sentinel: ErrNotAuthorized}
	}
	if expectedUse != "" {
		if tu, ok := claims["token_use"].(string); ok && tu != "" && tu != expectedUse {
			return nil, &BridgeError{Code: "NotAuthorizedException", Message: "Unexpected token_use", StatusCode: 400, ErrorOrigin: "bridge-jwt", Sentinel: ErrNotAuthorized}
		}
	}
	if sub, ok := claims["sub"].(string); ok && sub != "" {
		if t.deletedUsers[sub] {
			return nil, &BridgeError{Code: "NotAuthorizedException", Message: "User has been deleted", StatusCode: 400, ErrorOrigin: "gcp-identityplatform", Sentinel: ErrNotAuthorized}
		}
		if u, exists := t.usersByID[sub]; exists {
			if !u.rec.Enabled {
				return nil, &BridgeError{Code: "NotAuthorizedException", Message: "User disabled", StatusCode: 400, ErrorOrigin: "gcp-identityplatform", Sentinel: ErrNotAuthorized}
			}
			revSeq := t.revokedSeqByUser[sub]
			jti, _ := claims["jti"].(string)
			issuedSeq, hasSeq := t.issuedSeqByJTI[jti]
			if revSeq > 0 && hasSeq {
				if issuedSeq <= revSeq {
					return nil, &BridgeError{Code: "NotAuthorizedException", Message: "Access Token has been revoked", StatusCode: 400, ErrorOrigin: "gcp-identityplatform", Sentinel: ErrNotAuthorized}
				}
			} else if iat, hasIat := claims["iat"].(float64); hasIat && int64(iat) < u.rec.ValidSince {
				return nil, &BridgeError{Code: "NotAuthorizedException", Message: "Access Token has been revoked", StatusCode: 400, ErrorOrigin: "gcp-identityplatform", Sentinel: ErrNotAuthorized}
			}
		}
	}
	return claims, nil
}

func (t *InMemoryIdentityTransport) PutOverflowClaims(_ context.Context, uid string, fullClaims map[string]any, headers map[string]string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.recordLocked("putOverflowClaims", DefaultClaimsOverflowCollection+"/"+uid, headers); err != nil {
		return err
	}
	t.overflow[uid] = deepCopyClaims(fullClaims)
	return nil
}

func (t *InMemoryIdentityTransport) GetOverflowClaims(_ context.Context, uid string, headers map[string]string) (map[string]any, bool, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.recordLocked("getOverflowClaims", DefaultClaimsOverflowCollection+"/"+uid, headers); err != nil {
		return nil, false, err
	}
	doc, ok := t.overflow[uid]
	if !ok {
		return nil, false, nil
	}
	return deepCopyClaims(doc), true, nil
}
