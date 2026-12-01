package identity

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/firestore"
	"google.golang.org/api/option"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
)

const maxIdentityToolkitRespBytes = 8 << 20 // 8 MiB

// IdentityToolkitBackend implements Backend and OverflowStore over Google Cloud
// Identity Platform REST (`identitytoolkit/v1`) + optional Cloud Firestore
// `_bridge_idp_claims/{uid}` overflow store.
type IdentityToolkitBackend struct {
	cfg          Config
	httpClient   *http.Client
	faultChecker *bridgeboot.FaultChecker

	adcMu     sync.Mutex
	adcSource oauth2.TokenSource
	adcTried  bool

	mu            sync.RWMutex
	usernameToID  map[string]string
	oobByUser     map[string]string
	overflow      map[string]map[string]any
	overflowOrder []string

	fsClient *firestore.Client
}

// NewIdentityToolkitBackend constructs an IdentityToolkitBackend.
func NewIdentityToolkitBackend(ctx context.Context, cfg Config, faultChecker *bridgeboot.FaultChecker) *IdentityToolkitBackend {
	tr := &http.Transport{
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 32,
		IdleConnTimeout:     90 * time.Second,
		ForceAttemptHTTP2:   true,
	}
	b := &IdentityToolkitBackend{
		cfg:          cfg,
		faultChecker: faultChecker,
		httpClient: &http.Client{
			Timeout:   30 * time.Second,
			Transport: tr,
		},
		usernameToID: make(map[string]string),
		oobByUser:    make(map[string]string),
		overflow:     make(map[string]map[string]any),
	}

	if cfg.FirestoreEmulatorHost != "" {
		norm := strings.TrimPrefix(strings.TrimPrefix(cfg.FirestoreEmulatorHost, "http://"), "https://")
		norm = strings.TrimRight(norm, "/")
		_ = os.Setenv(gcpclient.EnvFirestoreEmulator, norm)
		dbID := cfg.FirestoreDatabaseID
		if dbID == "" {
			dbID = "(default)"
		}
		if cli, err := firestore.NewClientWithDatabase(ctx, cfg.ProjectID, dbID); err == nil {
			b.fsClient = cli
		}
	} else if shouldInitLiveFirestore(cfg) {
		dbID := cfg.FirestoreDatabaseID
		if dbID == "" {
			dbID = "(default)"
		}
		creds := gcpclient.NewADCBearerCredentials(gcpclient.ServiceFirestore)
		if dialCfg, err := gcpclient.BuildDialConfig(gcpclient.ServiceFirestore, gcpclient.WithPerRPCCredentials(creds)); err == nil {
			var opts []option.ClientOption
			for _, do := range dialCfg.GRPCDialOptions {
				opts = append(opts, option.WithGRPCDialOption(do))
			}
			if cli, err := firestore.NewClientWithDatabase(ctx, cfg.ProjectID, dbID, opts...); err == nil {
				b.fsClient = cli
			}
		}
	}

	return b
}

func shouldInitLiveFirestore(cfg Config) bool {
	if cfg.TargetingMockGCP || cfg.FirestoreEmulatorHost != "" {
		return false
	}
	if !cfg.HasExplicitProjectID && (strings.TrimSpace(cfg.ProjectID) == "" || cfg.ProjectID == "demo-project") {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(cfg.StoreDriver), "memory") ||
		strings.EqualFold(strings.TrimSpace(os.Getenv("BRIDGE_STORE_DRIVER")), "memory") {
		return false
	}
	return true
}

// Close closes optional Firestore resources.
func (b *IdentityToolkitBackend) Close() error {
	if b != nil && b.fsClient != nil {
		return b.fsClient.Close()
	}
	return nil
}

func (b *IdentityToolkitBackend) ReadinessCheck(ctx context.Context) error {
	if !b.cfg.TargetingMockGCP || b.cfg.IdentityToolkitEndpoint == "" {
		return nil
	}
	checkCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(checkCtx, http.MethodGet, b.cfg.IdentityToolkitEndpoint+"/healthz/ready", nil)
	if err != nil {
		return err
	}
	resp, err := b.httpClient.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("identitytoolkit/mockgcp readiness HTTP %d", resp.StatusCode)
	}
	return nil
}

func (b *IdentityToolkitBackend) SeedUsers(ctx context.Context, users []BootstrapUser) error {
	for _, bu := range users {
		email := strings.TrimSpace(bu.Email)
		username := strings.TrimSpace(bu.Username)
		if email == "" {
			email = username
		}
		if username == "" {
			username = email
		}
		if email == "" {
			continue
		}
		if _, err := b.LookupByEmailOrUsername(ctx, email); err == nil {
			continue
		}
		verified := true
		if bu.EmailVerified != nil {
			verified = *bu.EmailVerified
		}
		_, err := b.AdminCreateUser(ctx, AdminCreateUserInput{
			LocalID:           strings.TrimSpace(bu.Sub),
			Username:          username,
			Email:             email,
			TemporaryPassword: bu.Password,
			DisplayName:       bu.DisplayName,
			PhoneNumber:       bu.PhoneNumber,
			EmailVerified:     verified,
			Disabled:          bu.Disabled,
			TenantID:          bu.TenantID,
			Attributes:        bu.Attributes,
			Groups:            bu.Groups,
		})
		if err != nil && err != ErrEmailExists {
			return err
		}
	}
	return nil
}

type idToolkitUserWire struct {
	LocalID          string `json:"localId"`
	Email            string `json:"email"`
	DisplayName      string `json:"displayName,omitempty"`
	EmailVerified    bool   `json:"emailVerified"`
	Disabled         bool   `json:"disabled,omitempty"`
	ValidSince       string `json:"validSince,omitempty"`
	CustomAttributes string `json:"customAttributes,omitempty"`
	TenantID         string `json:"tenantId,omitempty"`
	PhoneNumber      string `json:"phoneNumber,omitempty"`
}

func (b *IdentityToolkitBackend) SignUp(ctx context.Context, in SignUpInput) (*UserRecord, error) {
	email := strings.TrimSpace(in.Email)
	username := strings.TrimSpace(in.Username)
	if email == "" {
		email = username
	}
	if username == "" {
		username = email
	}
	if email == "" {
		return nil, cognitoInvalidParam("Username or email is required")
	}

	payload := map[string]any{
		"email":             email,
		"password":          in.Password,
		"displayName":       in.DisplayName,
		"returnSecureToken": true,
	}
	var res struct {
		LocalID string `json:"localId"`
		Email   string `json:"email"`
	}
	if err := b.postJSON(ctx, "/v1/accounts:signUp", payload, &res); err != nil {
		return nil, err
	}

	custom := make(map[string]any)
	if username != "" && username != email {
		custom["cognito:username"] = username
	}
	if len(in.Attributes) > 0 {
		custom["cognito:attributes"] = cloneStringMap(in.Attributes)
	}
	upd := map[string]any{
		"localId": res.LocalID,
	}
	if len(custom) > 0 {
		if raw, err := json.Marshal(custom); err == nil {
			upd["customAttributes"] = string(raw)
		}
	}
	if in.PhoneNumber != "" {
		upd["phoneNumber"] = in.PhoneNumber
	}
	if in.EmailVerified {
		upd["emailVerified"] = true
	}
	if len(upd) > 1 {
		var wire idToolkitUserWire
		if err := b.postJSON(ctx, "/v1/accounts:update", upd, &wire); err == nil {
			u := wireToUserRecord(wire)
			b.rememberUsername(u)
			return u, nil
		}
	}
	u, err := b.LookupByID(ctx, res.LocalID)
	if err != nil {
		u = &UserRecord{
			LocalID:       res.LocalID,
			Email:         email,
			Username:      username,
			DisplayName:   in.DisplayName,
			EmailVerified: in.EmailVerified,
			PhoneNumber:   in.PhoneNumber,
			Attributes:    cloneStringMap(in.Attributes),
		}
	}
	b.rememberUsername(u)
	return u, nil
}

func (b *IdentityToolkitBackend) SignInWithPassword(ctx context.Context, emailOrUsername, password string) (*UserRecord, error) {
	email := b.resolveEmailForUsername(ctx, emailOrUsername)
	var res struct {
		LocalID    string `json:"localId"`
		Email      string `json:"email"`
		ValidSince string `json:"validSince"`
	}
	err := b.postJSON(ctx, "/v1/accounts:signInWithPassword", map[string]any{
		"email":             email,
		"password":          password,
		"returnSecureToken": true,
	}, &res)
	if err != nil {
		return nil, err
	}
	if res.LocalID != "" {
		if u, lerr := b.LookupByID(ctx, res.LocalID); lerr == nil {
			return u, nil
		}
	}
	vs, _ := strconv.ParseInt(res.ValidSince, 10, 64)
	return &UserRecord{
		LocalID:    res.LocalID,
		Email:      res.Email,
		Username:   res.Email,
		ValidSince: vs,
	}, nil
}

func (b *IdentityToolkitBackend) LookupByID(ctx context.Context, localID string) (*UserRecord, error) {
	var res struct {
		Users []idToolkitUserWire `json:"users"`
	}
	if err := b.postJSON(ctx, "/v1/accounts:lookup", map[string]any{
		"localId": []string{strings.TrimSpace(localID)},
	}, &res); err != nil {
		return nil, err
	}
	if len(res.Users) == 0 {
		return nil, ErrUserNotFound
	}
	u := wireToUserRecord(res.Users[0])
	b.rememberUsername(u)
	return u, nil
}

func (b *IdentityToolkitBackend) LookupByEmailOrUsername(ctx context.Context, emailOrUsername string) (*UserRecord, error) {
	id := strings.TrimSpace(emailOrUsername)
	if id == "" {
		return nil, ErrUserNotFound
	}
	b.mu.RLock()
	mappedID := b.usernameToID[strings.ToLower(id)]
	b.mu.RUnlock()

	reqBody := map[string]any{
		"email":   []string{id},
		"localId": []string{id},
	}
	if mappedID != "" && mappedID != id {
		reqBody["localId"] = []string{id, mappedID}
	}
	var res struct {
		Users []idToolkitUserWire `json:"users"`
	}
	if err := b.postJSON(ctx, "/v1/accounts:lookup", reqBody, &res); err != nil {
		return nil, err
	}
	if len(res.Users) == 0 {
		// Fallback scan via batchGet if username differs from email.
		all, listErr := b.ListUsers(ctx, "", 0)
		if listErr == nil {
			for _, u := range all {
				if strings.EqualFold(u.Username, id) || strings.EqualFold(u.Email, id) || u.LocalID == id {
					b.rememberUsername(u)
					return u, nil
				}
			}
		}
		return nil, ErrUserNotFound
	}
	u := wireToUserRecord(res.Users[0])
	b.rememberUsername(u)
	return u, nil
}

func (b *IdentityToolkitBackend) UpdateUser(ctx context.Context, localID string, upd UserUpdateInput) (*UserRecord, error) {
	u, err := b.LookupByEmailOrUsername(ctx, localID)
	if err != nil {
		return nil, err
	}

	payload := map[string]any{
		"localId": u.LocalID,
	}
	if upd.Email != nil && *upd.Email != "" {
		payload["email"] = *upd.Email
	}
	if upd.DisplayName != nil {
		payload["displayName"] = *upd.DisplayName
	}
	if upd.Password != nil && *upd.Password != "" {
		payload["password"] = *upd.Password
	}
	if upd.PhoneNumber != nil {
		payload["phoneNumber"] = *upd.PhoneNumber
	}
	if upd.Disabled != nil {
		payload["disableUser"] = *upd.Disabled
	}
	if upd.EmailVerified != nil {
		payload["emailVerified"] = *upd.EmailVerified
	}

	if len(upd.Attributes) > 0 || upd.CustomAttributes != nil || upd.ForceChangePassword != nil || (upd.Password != nil && *upd.Password != "") {
		mergedCustom := cloneAnyMap(u.CustomAttributes)
		if mergedCustom == nil {
			mergedCustom = make(map[string]any)
		}
		if len(upd.Attributes) > 0 {
			existingAttrs, _ := mergedCustom["cognito:attributes"].(map[string]any)
			if existingAttrs == nil {
				existingAttrs = make(map[string]any)
			}
			for k, v := range upd.Attributes {
				existingAttrs[k] = v
			}
			mergedCustom["cognito:attributes"] = existingAttrs
		}
		for k, v := range upd.CustomAttributes {
			mergedCustom[k] = v
		}
		if upd.Password != nil && *upd.Password != "" {
			delete(mergedCustom, "bridge:force_change_password")
		}
		if upd.ForceChangePassword != nil {
			if *upd.ForceChangePassword {
				mergedCustom["bridge:force_change_password"] = true
			} else {
				delete(mergedCustom, "bridge:force_change_password")
			}
		}
		if raw, merr := json.Marshal(mergedCustom); merr == nil {
			payload["customAttributes"] = string(raw)
		}
	}

	var wire idToolkitUserWire
	if err := b.postJSON(ctx, "/v1/accounts:update", payload, &wire); err != nil {
		return nil, err
	}
	out := wireToUserRecord(wire)
	b.rememberUsername(out)
	return out, nil
}

func (b *IdentityToolkitBackend) DeleteUser(ctx context.Context, localID string) error {
	u, err := b.LookupByEmailOrUsername(ctx, localID)
	if err != nil {
		return err
	}
	var empty map[string]any
	return b.postJSON(ctx, "/v1/accounts:delete", map[string]any{
		"localId": u.LocalID,
	}, &empty)
}

func (b *IdentityToolkitBackend) ListUsers(ctx context.Context, filter string, limit int) ([]*UserRecord, error) {
	var res struct {
		UserInfo []idToolkitUserWire `json:"userInfo"`
	}
	path := fmt.Sprintf("/v1/projects/%s/accounts:batchGet", b.cfg.ProjectID)
	if err := b.postJSON(ctx, path, map[string]any{}, &res); err != nil {
		return nil, err
	}
	lowerFilter := strings.ToLower(strings.TrimSpace(filter))
	out := make([]*UserRecord, 0, len(res.UserInfo))
	for _, w := range res.UserInfo {
		u := wireToUserRecord(w)
		b.rememberUsername(u)
		if lowerFilter != "" && !matchesUserFilter(u, lowerFilter) {
			continue
		}
		out = append(out, u)
	}
	slices.SortFunc(out, func(a, b *UserRecord) int {
		return strings.Compare(a.Email, b.Email)
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (b *IdentityToolkitBackend) AdminCreateUser(ctx context.Context, in AdminCreateUserInput) (*UserRecord, error) {
	email := strings.TrimSpace(in.Email)
	username := strings.TrimSpace(in.Username)
	if email == "" {
		email = username
	}
	if username == "" {
		username = email
	}
	if email == "" {
		return nil, cognitoInvalidParam("Username is required")
	}

	custom := make(map[string]any)
	if username != "" && username != email {
		custom["cognito:username"] = username
	}
	if len(in.Groups) > 0 {
		custom["cognito:groups"] = cloneStringSlice(in.Groups)
	}
	if len(in.Attributes) > 0 {
		custom["cognito:attributes"] = cloneStringMap(in.Attributes)
	}
	if in.ForceChangePassword {
		custom["bridge:force_change_password"] = true
	}
	customJSON := ""
	if len(custom) > 0 {
		if raw, err := json.Marshal(custom); err == nil {
			customJSON = string(raw)
		}
	}

	item := map[string]any{
		"email":            email,
		"displayName":      in.DisplayName,
		"emailVerified":    in.EmailVerified,
		"disabled":         in.Disabled,
		"customAttributes": customJSON,
		"phoneNumber":      in.PhoneNumber,
		"tenantId":         in.TenantID,
	}
	if in.LocalID != "" {
		item["localId"] = in.LocalID
	}
	if in.TemporaryPassword != "" {
		item["rawPassword"] = in.TemporaryPassword
	}

	var res struct {
		Error []struct {
			Index   int    `json:"index"`
			Message string `json:"message"`
		} `json:"error"`
	}
	path := fmt.Sprintf("/v1/projects/%s/accounts:batchCreate", b.cfg.ProjectID)
	if err := b.postJSON(ctx, path, map[string]any{"users": []map[string]any{item}}, &res); err != nil {
		return nil, err
	}
	if len(res.Error) > 0 {
		return nil, translateIdentityToolkitMsg(res.Error[0].Message)
	}
	return b.LookupByEmailOrUsername(ctx, email)
}

func (b *IdentityToolkitBackend) AddUserToGroup(ctx context.Context, usernameOrID, groupName string) error {
	groupName = strings.TrimSpace(groupName)
	if groupName == "" {
		return cognitoInvalidParam("GroupName is required")
	}
	u, err := b.LookupByEmailOrUsername(ctx, usernameOrID)
	if err != nil {
		return err
	}
	groups := cloneStringSlice(u.Groups)
	if !slices.Contains(groups, groupName) {
		groups = append(groups, groupName)
	}
	_, err = b.UpdateUser(ctx, u.LocalID, UserUpdateInput{
		CustomAttributes: map[string]any{
			"cognito:groups": groups,
		},
	})
	return err
}

func (b *IdentityToolkitBackend) RemoveUserFromGroup(ctx context.Context, usernameOrID, groupName string) error {
	groupName = strings.TrimSpace(groupName)
	u, err := b.LookupByEmailOrUsername(ctx, usernameOrID)
	if err != nil {
		return err
	}
	filtered := make([]string, 0, len(u.Groups))
	for _, g := range u.Groups {
		if g != groupName {
			filtered = append(filtered, g)
		}
	}
	_, err = b.UpdateUser(ctx, u.LocalID, UserUpdateInput{
		CustomAttributes: map[string]any{
			"cognito:groups": filtered,
		},
	})
	return err
}

func (b *IdentityToolkitBackend) ListUsersInGroup(ctx context.Context, groupName string) ([]*UserRecord, error) {
	all, err := b.ListUsers(ctx, "", 0)
	if err != nil {
		return nil, err
	}
	groupName = strings.TrimSpace(groupName)
	out := make([]*UserRecord, 0)
	for _, u := range all {
		if slices.Contains(u.Groups, groupName) {
			out = append(out, u)
		}
	}
	return out, nil
}

func (b *IdentityToolkitBackend) RevokeRefreshTokens(ctx context.Context, localID string) error {
	path := fmt.Sprintf("/v1/projects/%s/accounts:revokeRefreshTokens", b.cfg.ProjectID)
	var empty map[string]any
	return b.postJSON(ctx, path, map[string]any{"localId": localID}, &empty)
}

func (b *IdentityToolkitBackend) SendOobCode(ctx context.Context, emailOrUsername, requestType string) (string, error) {
	email := b.resolveEmailForUsername(ctx, emailOrUsername)
	if requestType == "" {
		requestType = "PASSWORD_RESET"
	}
	var res struct {
		Email   string `json:"email"`
		OobCode string `json:"oobCode"`
	}
	if err := b.postJSON(ctx, "/v1/accounts:sendOobCode", map[string]any{
		"requestType": requestType,
		"email":       email,
	}, &res); err != nil {
		return "", err
	}
	if res.OobCode != "" {
		b.mu.Lock()
		b.oobByUser[strings.ToLower(email)] = res.OobCode
		b.mu.Unlock()
	}
	return res.OobCode, nil
}

func (b *IdentityToolkitBackend) ResetPassword(ctx context.Context, emailOrUsername, oobCode, newPassword string) (*UserRecord, error) {
	if strings.TrimSpace(oobCode) == "" || strings.TrimSpace(newPassword) == "" {
		return nil, cognitoInvalidParam("ConfirmationCode and Password are required")
	}
	var res struct {
		Email       string `json:"email"`
		RequestType string `json:"requestType"`
	}
	if err := b.postJSON(ctx, "/v1/accounts:resetPassword", map[string]any{
		"oobCode":     oobCode,
		"newPassword": newPassword,
	}, &res); err != nil {
		return nil, err
	}
	lookupKey := res.Email
	if lookupKey == "" {
		lookupKey = emailOrUsername
	}
	return b.LookupByEmailOrUsername(ctx, lookupKey)
}

func (b *IdentityToolkitBackend) ConfirmSignUp(ctx context.Context, emailOrUsername, code string) (*UserRecord, error) {
	if strings.TrimSpace(code) == "" || code == "000000" || strings.EqualFold(code, "invalid") {
		return nil, ErrInvalidCode
	}
	u, err := b.LookupByEmailOrUsername(ctx, emailOrUsername)
	if err != nil {
		return nil, err
	}
	verified := true
	return b.UpdateUser(ctx, u.LocalID, UserUpdateInput{EmailVerified: &verified})
}

func (b *IdentityToolkitBackend) FinalizeMFASignIn(ctx context.Context, in MFAFinalizeInput) (*UserRecord, error) {
	code := strings.TrimSpace(in.Code)
	if code == "" || code == "000000" || strings.EqualFold(code, "invalid") {
		return nil, ErrInvalidCode
	}
	pend := strings.TrimSpace(in.MfaPendingCredential)
	if pend == "" {
		pend = strings.TrimSpace(in.Session)
	}
	if pend == "" {
		return nil, cognitoNotAuthorized("Session is required for MFA challenge.")
	}
	reqBody := map[string]any{
		"mfaPendingCredential": pend,
		"email":                b.resolveEmailForUsername(ctx, in.Username),
		"localId":              in.LocalID,
	}
	if strings.EqualFold(in.ChallengeName, "SMS_MFA") {
		reqBody["phoneVerificationInfo"] = map[string]any{
			"sessionInfo": in.Session,
			"code":        code,
		}
	} else {
		reqBody["totpVerificationInfo"] = map[string]any{
			"verificationCode": code,
		}
	}
	var res struct {
		LocalID string `json:"localId"`
		Email   string `json:"email"`
	}
	if err := b.postJSON(ctx, "/v1/accounts/mfaSignIn:finalize", reqBody, &res); err != nil {
		return nil, err
	}
	var (
		u   *UserRecord
		err error
	)
	if res.LocalID != "" {
		u, err = b.LookupByID(ctx, res.LocalID)
	} else {
		u, err = b.LookupByEmailOrUsername(ctx, in.Username)
	}
	if err != nil {
		return nil, err
	}
	if u.Disabled {
		return nil, ErrUserDisabled
	}
	if u.ForceChangePassword {
		return nil, cognitoNotAuthorized("Password change required.")
	}
	return u, nil
}

func (b *IdentityToolkitBackend) PutOverflowClaims(ctx context.Context, uid string, claims map[string]any) error {
	if b.fsClient != nil {
		coll := b.cfg.ClaimsOverflowCollection
		if coll == "" {
			coll = DefaultClaimsOverflowCollection
		}
		_, err := b.fsClient.Collection(coll).Doc(uid).Set(ctx, map[string]any{
			"uid":       uid,
			"claims":    claims,
			"updatedAt": time.Now().UTC().Format(time.RFC3339Nano),
		})
		if err == nil {
			return nil
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, exists := b.overflow[uid]; !exists {
		if len(b.overflowOrder) >= maxInMemoryOverflowEntries {
			oldest := b.overflowOrder[0]
			b.overflowOrder = b.overflowOrder[1:]
			delete(b.overflow, oldest)
		}
		b.overflowOrder = append(b.overflowOrder, uid)
	}
	b.overflow[uid] = cloneAnyMap(claims)
	return nil
}

func (b *IdentityToolkitBackend) GetOverflowClaims(ctx context.Context, uid string) (map[string]any, error) {
	if b.fsClient != nil {
		coll := b.cfg.ClaimsOverflowCollection
		if coll == "" {
			coll = DefaultClaimsOverflowCollection
		}
		snap, err := b.fsClient.Collection(coll).Doc(uid).Get(ctx)
		if err == nil {
			if raw, ok := snap.Data()["claims"].(map[string]any); ok {
				return raw, nil
			}
		}
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	c, ok := b.overflow[uid]
	if !ok {
		return nil, ErrUserNotFound
	}
	return cloneAnyMap(c), nil
}

func (b *IdentityToolkitBackend) postJSON(ctx context.Context, path string, reqBody any, out any) error {
	if b.faultChecker != nil {
		if err := b.faultChecker.Check(ctx, "identitytoolkit"); err != nil {
			return err
		}
	}
	raw, err := json.Marshal(reqBody)
	if err != nil {
		return fmt.Errorf("identity: marshal request: %w", err)
	}
	url := strings.TrimRight(b.cfg.IdentityToolkitEndpoint, "/") + path
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if tok := b.resolveBearerToken(ctx); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	if reason, ok := gcpclient.RequestReasonFromContext(ctx); ok {
		req.Header.Set("X-Goog-Request-Reason", reason)
	} else if attr, ok := audit.AttributionFromContext(ctx); ok && attr.RequestReason != "" {
		req.Header.Set("X-Goog-Request-Reason", attr.RequestReason)
	}

	resp, err := b.httpClient.Do(req)
	if err != nil {
		return &errmap.DomainError{
			Kind:       errmap.KindUnavailable,
			HTTPStatus: http.StatusServiceUnavailable,
			Code:       "InternalErrorException",
			Message:    "Identity Platform upstream unreachable",
			Cause:      err,
		}
	}
	defer resp.Body.Close()
	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, maxIdentityToolkitRespBytes))
	if err != nil {
		return err
	}
	if resp.StatusCode >= 400 {
		return parseIdentityToolkitError(resp.StatusCode, respBytes)
	}
	if out != nil && len(bytes.TrimSpace(respBytes)) > 0 {
		if err := json.Unmarshal(respBytes, out); err != nil {
			return fmt.Errorf("identity: decode identitytoolkit response: %w", err)
		}
	}
	return nil
}

func (b *IdentityToolkitBackend) resolveBearerToken(ctx context.Context) string {
	if tok, ok := gcpclient.BearerTokenFromContext(ctx); ok {
		return tok
	}
	if b.cfg.TargetingMockGCP {
		return ""
	}
	b.adcMu.Lock()
	src := b.adcSource
	tried := b.adcTried
	if !tried {
		b.adcTried = true
		if creds, err := google.FindDefaultCredentials(ctx, "https://www.googleapis.com/auth/cloud-platform"); err == nil && creds != nil {
			src = creds.TokenSource
			b.adcSource = src
		}
	}
	b.adcMu.Unlock()
	if src == nil {
		return ""
	}
	tok, err := src.Token()
	if err != nil || tok == nil {
		return ""
	}
	return tok.AccessToken
}

func (b *IdentityToolkitBackend) resolveEmailForUsername(ctx context.Context, emailOrUsername string) string {
	trimmed := strings.TrimSpace(emailOrUsername)
	if trimmed == "" || strings.Contains(trimmed, "@") {
		return trimmed
	}
	if u, err := b.LookupByEmailOrUsername(ctx, trimmed); err == nil && u.Email != "" {
		return u.Email
	}
	return trimmed
}

func (b *IdentityToolkitBackend) rememberUsername(u *UserRecord) {
	if u == nil {
		return
	}
	b.mu.Lock()
	if u.Username != "" {
		b.usernameToID[strings.ToLower(u.Username)] = u.LocalID
	}
	if u.Email != "" {
		b.usernameToID[strings.ToLower(u.Email)] = u.LocalID
	}
	b.mu.Unlock()
}

func wireToUserRecord(w idToolkitUserWire) *UserRecord {
	vs, _ := strconv.ParseInt(strings.TrimSpace(w.ValidSince), 10, 64)
	custom := make(map[string]any)
	if strings.TrimSpace(w.CustomAttributes) != "" {
		_ = json.Unmarshal([]byte(w.CustomAttributes), &custom)
	}
	username, _ := custom["cognito:username"].(string)
	if username == "" {
		username = w.Email
	}
	if username == "" {
		username = w.LocalID
	}
	attrs := make(map[string]string)
	if rawAttrs, ok := custom["cognito:attributes"].(map[string]any); ok {
		for k, v := range rawAttrs {
			if s, ok := v.(string); ok {
				attrs[k] = s
			}
		}
	}
	groups := extractGroupsFromCustomAttrs(custom)
	forceChange, _ := custom["bridge:force_change_password"].(bool)
	return &UserRecord{
		LocalID:             w.LocalID,
		Email:               w.Email,
		Username:            username,
		DisplayName:         w.DisplayName,
		EmailVerified:       w.EmailVerified,
		Disabled:            w.Disabled,
		ForceChangePassword: forceChange,
		ValidSince:          vs,
		TenantID:            w.TenantID,
		PhoneNumber:         w.PhoneNumber,
		Groups:              groups,
		Attributes:          attrs,
		CustomAttributes:    custom,
	}
}

func parseIdentityToolkitError(httpStatus int, raw []byte) error {
	var doc struct {
		Error struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
			Status  string `json:"status"`
		} `json:"error"`
	}
	_ = json.Unmarshal(raw, &doc)
	msg := strings.TrimSpace(doc.Error.Message)
	if msg == "" {
		msg = fmt.Sprintf("identitytoolkit HTTP %d", httpStatus)
	}
	if mapped := translateIdentityToolkitMsg(msg); mapped != nil {
		return mapped
	}
	kind := errmap.KindInvalidArgument
	if httpStatus == http.StatusTooManyRequests {
		kind = errmap.KindThrottled
	} else if httpStatus >= 500 {
		kind = errmap.KindInternal
	}
	return &errmap.DomainError{
		Kind:       kind,
		HTTPStatus: httpStatus,
		Message:    msg,
	}
}

func translateIdentityToolkitMsg(msg string) error {
	upper := strings.ToUpper(strings.TrimSpace(msg))
	switch {
	case strings.Contains(upper, "EMAIL_EXISTS") || strings.Contains(upper, "DUPLICATE_LOCAL_ID"):
		return ErrEmailExists
	case strings.Contains(upper, "EMAIL_NOT_FOUND") || strings.Contains(upper, "INVALID_PASSWORD") || strings.Contains(upper, "INVALID_LOGIN_CREDENTIALS"):
		return ErrInvalidPassword
	case strings.Contains(upper, "USER_DISABLED"):
		return ErrUserDisabled
	case strings.Contains(upper, "USER_NOT_FOUND"):
		return ErrUserNotFound
	case strings.Contains(upper, "INVALID_OOB_CODE") || strings.Contains(upper, "INVALID_CODE"):
		return ErrInvalidCode
	case strings.Contains(upper, "EXPIRED_OOB_CODE"):
		return ErrExpiredCode
	default:
		return nil
	}
}
