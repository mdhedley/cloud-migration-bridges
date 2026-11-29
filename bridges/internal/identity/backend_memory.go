package identity

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const maxInMemoryOverflowEntries = 10000

type memUser struct {
	rec      UserRecord
	password string
}

type memOOB struct {
	code        string
	email       string
	localID     string
	requestType string
	used        bool
}

// MemoryBackend is a deterministic thread-safe in-memory Backend + OverflowStore
// for Layer 1 unit tests and local Dockerless runs without external dependencies.
type MemoryBackend struct {
	mu            sync.RWMutex
	usersByID     map[string]*memUser
	usersByEmail  map[string]*memUser
	usersByName   map[string]*memUser
	oobCodes      map[string]*memOOB
	overflow      map[string]map[string]any
	overflowOrder []string
	seq           atomic.Int64
}

// NewMemoryBackend initializes an empty MemoryBackend.
func NewMemoryBackend() *MemoryBackend {
	return &MemoryBackend{
		usersByID:    make(map[string]*memUser),
		usersByEmail: make(map[string]*memUser),
		usersByName:  make(map[string]*memUser),
		oobCodes:     make(map[string]*memOOB),
		overflow:     make(map[string]map[string]any),
	}
}

func (m *MemoryBackend) ReadinessCheck(context.Context) error {
	return nil
}

func (m *MemoryBackend) SeedUsers(ctx context.Context, users []BootstrapUser) error {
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
		if _, err := m.LookupByEmailOrUsername(ctx, email); err == nil {
			continue
		}
		verified := true
		if bu.EmailVerified != nil {
			verified = *bu.EmailVerified
		}
		_, err := m.AdminCreateUser(ctx, AdminCreateUserInput{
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
		if err != nil {
			return err
		}
	}
	return nil
}

func (m *MemoryBackend) SignUp(_ context.Context, in SignUpInput) (*UserRecord, error) {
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

	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.usersByEmail[strings.ToLower(email)]; ok {
		return nil, ErrEmailExists
	}
	if _, ok := m.usersByName[strings.ToLower(username)]; ok {
		return nil, ErrEmailExists
	}

	id := fmt.Sprintf("sub-%d", m.seq.Add(1))
	attrs := cloneStringMap(in.Attributes)
	if attrs == nil {
		attrs = make(map[string]string)
	}
	display := in.DisplayName
	if display == "" {
		display = attrs["name"]
	}
	phone := in.PhoneNumber
	if phone == "" {
		phone = attrs["phone_number"]
	}
	mu := &memUser{
		rec: UserRecord{
			LocalID:          id,
			Email:            email,
			Username:         username,
			DisplayName:      display,
			EmailVerified:    in.EmailVerified,
			PhoneNumber:      phone,
			Attributes:       attrs,
			CustomAttributes: make(map[string]any),
		},
		password: in.Password,
	}
	m.indexUserLocked(mu)
	return cloneUserRecord(&mu.rec), nil
}

func (m *MemoryBackend) SignInWithPassword(_ context.Context, emailOrUsername, password string) (*UserRecord, error) {
	key := strings.ToLower(strings.TrimSpace(emailOrUsername))
	if key == "" {
		return nil, ErrInvalidPassword
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	mu := m.findLocked(key)
	if mu == nil {
		return nil, ErrInvalidPassword
	}
	if mu.rec.Disabled {
		return nil, ErrUserDisabled
	}
	if password == "" || mu.password == "" || password != mu.password {
		return nil, ErrInvalidPassword
	}
	return cloneUserRecord(&mu.rec), nil
}

func (m *MemoryBackend) LookupByID(_ context.Context, localID string) (*UserRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	mu, ok := m.usersByID[strings.TrimSpace(localID)]
	if !ok {
		return nil, ErrUserNotFound
	}
	return cloneUserRecord(&mu.rec), nil
}

func (m *MemoryBackend) LookupByEmailOrUsername(_ context.Context, emailOrUsername string) (*UserRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	mu := m.findLocked(strings.TrimSpace(emailOrUsername))
	if mu == nil {
		return nil, ErrUserNotFound
	}
	return cloneUserRecord(&mu.rec), nil
}

func (m *MemoryBackend) UpdateUser(_ context.Context, localID string, upd UserUpdateInput) (*UserRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	mu := m.findLocked(localID)
	if mu == nil {
		return nil, ErrUserNotFound
	}
	if upd.Email != nil && strings.TrimSpace(*upd.Email) != "" && !strings.EqualFold(*upd.Email, mu.rec.Email) {
		newEmail := strings.TrimSpace(*upd.Email)
		if existing := m.usersByEmail[strings.ToLower(newEmail)]; existing != nil && existing.rec.LocalID != mu.rec.LocalID {
			return nil, ErrEmailExists
		}
		delete(m.usersByEmail, strings.ToLower(mu.rec.Email))
		mu.rec.Email = newEmail
		m.usersByEmail[strings.ToLower(newEmail)] = mu
	}
	if upd.DisplayName != nil {
		mu.rec.DisplayName = *upd.DisplayName
	}
	if upd.Password != nil && *upd.Password != "" {
		mu.password = *upd.Password
		mu.rec.ForceChangePassword = false
	}
	if upd.ForceChangePassword != nil {
		mu.rec.ForceChangePassword = *upd.ForceChangePassword
	}
	if upd.PhoneNumber != nil {
		mu.rec.PhoneNumber = *upd.PhoneNumber
	}
	if upd.Disabled != nil {
		mu.rec.Disabled = *upd.Disabled
	}
	if upd.EmailVerified != nil {
		mu.rec.EmailVerified = *upd.EmailVerified
	}
	if len(upd.Attributes) > 0 {
		if mu.rec.Attributes == nil {
			mu.rec.Attributes = make(map[string]string)
		}
		for k, v := range upd.Attributes {
			mu.rec.Attributes[k] = v
		}
	}
	if upd.CustomAttributes != nil {
		if mu.rec.CustomAttributes == nil {
			mu.rec.CustomAttributes = make(map[string]any)
		}
		for k, v := range upd.CustomAttributes {
			mu.rec.CustomAttributes[k] = v
		}
		if gs := extractGroupsFromCustomAttrs(mu.rec.CustomAttributes); gs != nil {
			mu.rec.Groups = gs
		}
	}
	return cloneUserRecord(&mu.rec), nil
}

func (m *MemoryBackend) DeleteUser(_ context.Context, localID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	mu := m.findLocked(localID)
	if mu == nil {
		return ErrUserNotFound
	}
	delete(m.usersByID, mu.rec.LocalID)
	delete(m.usersByEmail, strings.ToLower(mu.rec.Email))
	delete(m.usersByName, strings.ToLower(mu.rec.Username))
	return nil
}

func (m *MemoryBackend) ListUsers(_ context.Context, filter string, limit int) ([]*UserRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	filter = strings.ToLower(strings.TrimSpace(filter))
	out := make([]*UserRecord, 0, len(m.usersByID))
	for _, mu := range m.usersByID {
		if filter != "" && !matchesUserFilter(&mu.rec, filter) {
			continue
		}
		out = append(out, cloneUserRecord(&mu.rec))
	}
	slices.SortFunc(out, func(a, b *UserRecord) int {
		return strings.Compare(a.Email, b.Email)
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *MemoryBackend) AdminCreateUser(_ context.Context, in AdminCreateUserInput) (*UserRecord, error) {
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

	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.usersByEmail[strings.ToLower(email)]; ok {
		return nil, ErrEmailExists
	}
	if _, ok := m.usersByName[strings.ToLower(username)]; ok {
		return nil, ErrEmailExists
	}
	id := strings.TrimSpace(in.LocalID)
	if id == "" {
		id = fmt.Sprintf("sub-%d", m.seq.Add(1))
	} else if _, ok := m.usersByID[id]; ok {
		return nil, ErrEmailExists
	}

	custom := make(map[string]any)
	if len(in.Groups) > 0 {
		custom["cognito:groups"] = cloneStringSlice(in.Groups)
	}
	mu := &memUser{
		rec: UserRecord{
			LocalID:             id,
			Email:               email,
			Username:            username,
			DisplayName:         in.DisplayName,
			EmailVerified:       in.EmailVerified,
			Disabled:            in.Disabled,
			ForceChangePassword: in.ForceChangePassword,
			TenantID:            in.TenantID,
			PhoneNumber:         in.PhoneNumber,
			Groups:              cloneStringSlice(in.Groups),
			Attributes:          cloneStringMap(in.Attributes),
			CustomAttributes:    custom,
		},
		password: in.TemporaryPassword,
	}
	m.indexUserLocked(mu)
	return cloneUserRecord(&mu.rec), nil
}

func (m *MemoryBackend) AddUserToGroup(_ context.Context, usernameOrID, groupName string) error {
	groupName = strings.TrimSpace(groupName)
	if groupName == "" {
		return cognitoInvalidParam("GroupName is required")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	mu := m.findLocked(usernameOrID)
	if mu == nil {
		return ErrUserNotFound
	}
	if !slices.Contains(mu.rec.Groups, groupName) {
		mu.rec.Groups = append(mu.rec.Groups, groupName)
	}
	if mu.rec.CustomAttributes == nil {
		mu.rec.CustomAttributes = make(map[string]any)
	}
	mu.rec.CustomAttributes["cognito:groups"] = cloneStringSlice(mu.rec.Groups)
	return nil
}

func (m *MemoryBackend) RemoveUserFromGroup(_ context.Context, usernameOrID, groupName string) error {
	groupName = strings.TrimSpace(groupName)
	m.mu.Lock()
	defer m.mu.Unlock()
	mu := m.findLocked(usernameOrID)
	if mu == nil {
		return ErrUserNotFound
	}
	filtered := make([]string, 0, len(mu.rec.Groups))
	for _, g := range mu.rec.Groups {
		if g != groupName {
			filtered = append(filtered, g)
		}
	}
	mu.rec.Groups = filtered
	if mu.rec.CustomAttributes == nil {
		mu.rec.CustomAttributes = make(map[string]any)
	}
	mu.rec.CustomAttributes["cognito:groups"] = cloneStringSlice(mu.rec.Groups)
	return nil
}

func (m *MemoryBackend) ListUsersInGroup(_ context.Context, groupName string) ([]*UserRecord, error) {
	groupName = strings.TrimSpace(groupName)
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*UserRecord, 0)
	for _, mu := range m.usersByID {
		if slices.Contains(mu.rec.Groups, groupName) {
			out = append(out, cloneUserRecord(&mu.rec))
		}
	}
	slices.SortFunc(out, func(a, b *UserRecord) int {
		return strings.Compare(a.Email, b.Email)
	})
	return out, nil
}

func (m *MemoryBackend) RevokeRefreshTokens(_ context.Context, localID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	mu := m.findLocked(localID)
	if mu == nil {
		return ErrUserNotFound
	}
	now := time.Now().UTC().Unix()
	if now <= mu.rec.ValidSince {
		now = mu.rec.ValidSince + 1
	}
	mu.rec.ValidSince = now
	return nil
}

func (m *MemoryBackend) SendOobCode(_ context.Context, emailOrUsername, requestType string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	mu := m.findLocked(emailOrUsername)
	if mu == nil {
		return "", ErrUserNotFound
	}
	if requestType == "" {
		requestType = "PASSWORD_RESET"
	}
	code := fmt.Sprintf("oob-%d", m.seq.Add(1))
	m.oobCodes[code] = &memOOB{
		code:        code,
		email:       mu.rec.Email,
		localID:     mu.rec.LocalID,
		requestType: requestType,
	}
	return code, nil
}

func (m *MemoryBackend) ResetPassword(_ context.Context, emailOrUsername, oobCode, newPassword string) (*UserRecord, error) {
	if strings.TrimSpace(oobCode) == "" || strings.TrimSpace(newPassword) == "" {
		return nil, cognitoInvalidParam("ConfirmationCode and Password are required")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, ok := m.oobCodes[oobCode]
	if !ok {
		if oobCode == "000000" || strings.EqualFold(oobCode, "invalid") {
			return nil, ErrInvalidCode
		}
		mu := m.findLocked(emailOrUsername)
		if mu == nil {
			return nil, ErrUserNotFound
		}
		return nil, ErrInvalidCode
	}
	if entry.used {
		return nil, ErrExpiredCode
	}
	mu := m.usersByID[entry.localID]
	if mu == nil {
		return nil, ErrUserNotFound
	}
	entry.used = true
	mu.password = newPassword
	mu.rec.ForceChangePassword = false
	return cloneUserRecord(&mu.rec), nil
}

func (m *MemoryBackend) ConfirmSignUp(_ context.Context, emailOrUsername, code string) (*UserRecord, error) {
	if strings.TrimSpace(code) == "" || code == "000000" || strings.EqualFold(code, "invalid") {
		return nil, ErrInvalidCode
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	mu := m.findLocked(emailOrUsername)
	if mu == nil {
		return nil, ErrUserNotFound
	}
	if entry, ok := m.oobCodes[code]; ok {
		if entry.used {
			return nil, ErrExpiredCode
		}
		entry.used = true
	}
	mu.rec.EmailVerified = true
	return cloneUserRecord(&mu.rec), nil
}

func (m *MemoryBackend) FinalizeMFASignIn(_ context.Context, in MFAFinalizeInput) (*UserRecord, error) {
	if strings.TrimSpace(in.Session) == "" && strings.TrimSpace(in.MfaPendingCredential) == "" {
		return nil, cognitoNotAuthorized("Session is required for MFA challenge.")
	}
	code := strings.TrimSpace(in.Code)
	if code == "" || code == "000000" || strings.EqualFold(code, "invalid") {
		return nil, ErrInvalidCode
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	key := strings.TrimSpace(in.LocalID)
	if key == "" {
		key = strings.TrimSpace(in.Username)
	}
	mu := m.findLocked(key)
	if mu == nil {
		return nil, ErrUserNotFound
	}
	if mu.rec.Disabled {
		return nil, ErrUserDisabled
	}
	if mu.rec.ForceChangePassword {
		return nil, cognitoNotAuthorized("Password change required.")
	}
	return cloneUserRecord(&mu.rec), nil
}

func (m *MemoryBackend) PutOverflowClaims(_ context.Context, uid string, claims map[string]any) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.overflow[uid]; !exists {
		if len(m.overflowOrder) >= maxInMemoryOverflowEntries {
			oldest := m.overflowOrder[0]
			m.overflowOrder = m.overflowOrder[1:]
			delete(m.overflow, oldest)
		}
		m.overflowOrder = append(m.overflowOrder, uid)
	}
	m.overflow[uid] = cloneAnyMap(claims)
	return nil
}

func (m *MemoryBackend) GetOverflowClaims(_ context.Context, uid string) (map[string]any, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	c, ok := m.overflow[uid]
	if !ok {
		return nil, ErrUserNotFound
	}
	return cloneAnyMap(c), nil
}

func (m *MemoryBackend) indexUserLocked(mu *memUser) {
	m.usersByID[mu.rec.LocalID] = mu
	if mu.rec.Email != "" {
		m.usersByEmail[strings.ToLower(mu.rec.Email)] = mu
	}
	if mu.rec.Username != "" {
		m.usersByName[strings.ToLower(mu.rec.Username)] = mu
	}
}

func (m *MemoryBackend) findLocked(identifier string) *memUser {
	trimmed := strings.TrimSpace(identifier)
	if trimmed == "" {
		return nil
	}
	if mu, ok := m.usersByID[trimmed]; ok {
		return mu
	}
	lower := strings.ToLower(trimmed)
	if mu, ok := m.usersByEmail[lower]; ok {
		return mu
	}
	if mu, ok := m.usersByName[lower]; ok {
		return mu
	}
	return nil
}

func cloneUserRecord(r *UserRecord) *UserRecord {
	if r == nil {
		return nil
	}
	cp := *r
	cp.Groups = cloneStringSlice(r.Groups)
	cp.Attributes = cloneStringMap(r.Attributes)
	cp.CustomAttributes = cloneAnyMap(r.CustomAttributes)
	return &cp
}

func matchesUserFilter(u *UserRecord, lowerFilter string) bool {
	if strings.Contains(strings.ToLower(u.Email), lowerFilter) ||
		strings.Contains(strings.ToLower(u.LocalID), lowerFilter) ||
		strings.Contains(strings.ToLower(u.Username), lowerFilter) {
		return true
	}
	// Support simple Cognito Filter syntax like `email ^= "alice"` or `sub = "sub-1"`
	if idx := strings.Index(lowerFilter, "\""); idx >= 0 {
		rest := lowerFilter[idx+1:]
		if end := strings.Index(rest, "\""); end >= 0 {
			needle := rest[:end]
			return strings.Contains(strings.ToLower(u.Email), needle) ||
				strings.Contains(strings.ToLower(u.LocalID), needle) ||
				strings.Contains(strings.ToLower(u.Username), needle)
		}
	}
	return false
}
