package identity

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

type cognitoAttr struct {
	Name  string `json:"Name"`
	Value string `json:"Value"`
}

func (h *Handler) handleCognitoIDP(w http.ResponseWriter, r *http.Request, op string) error {
	if r.Method != http.MethodPost {
		return cognitoInvalidParam("POST method is required for Cognito IDP operations")
	}

	switch op {
	case "InitiateAuth", "AdminInitiateAuth":
		return h.cognitoInitiateAuth(w, r)
	case "RespondToAuthChallenge", "AdminRespondToAuthChallenge":
		return h.cognitoRespondToAuthChallenge(w, r)
	case "SignUp":
		return h.cognitoSignUp(w, r)
	case "ConfirmSignUp":
		return h.cognitoConfirmSignUp(w, r)
	case "ResendConfirmationCode":
		return h.cognitoResendConfirmationCode(w, r)
	case "ForgotPassword":
		return h.cognitoForgotPassword(w, r)
	case "ConfirmForgotPassword":
		return h.cognitoConfirmForgotPassword(w, r)
	case "GetUser":
		return h.cognitoGetUser(w, r)
	case "UpdateUserAttributes":
		return h.cognitoUpdateUserAttributes(w, r)
	case "ChangePassword":
		return h.cognitoChangePassword(w, r)
	case "GlobalSignOut":
		return h.cognitoGlobalSignOut(w, r)
	case "AdminGetUser":
		return h.cognitoAdminGetUser(w, r)
	case "AdminCreateUser":
		return h.cognitoAdminCreateUser(w, r)
	case "AdminSetUserPassword":
		return h.cognitoAdminSetUserPassword(w, r)
	case "AdminDisableUser":
		return h.cognitoAdminSetUserEnabled(w, r, false)
	case "AdminEnableUser":
		return h.cognitoAdminSetUserEnabled(w, r, true)
	case "AdminDeleteUser":
		return h.cognitoAdminDeleteUser(w, r)
	case "ListUsers":
		return h.cognitoListUsers(w, r)
	case "AdminAddUserToGroup":
		return h.cognitoAdminGroupMembership(w, r, true)
	case "AdminRemoveUserFromGroup":
		return h.cognitoAdminGroupMembership(w, r, false)
	case "ListUsersInGroup":
		return h.cognitoListUsersInGroup(w, r)
	case "DescribeUserPool":
		return h.cognitoDescribeUserPool(w, r)
	case "DescribeUserPoolClient":
		return h.cognitoDescribeUserPoolClient(w, r)
	case "CreateUserPool":
		return h.cognitoCreateUserPool(w, r)
	case "CreateUserPoolClient":
		return h.cognitoCreateUserPoolClient(w, r)
	case "DeleteUserPool", "DeleteUserPoolClient":
		writeCognitoJSON(w, http.StatusOK, map[string]any{})
		return nil
	default:
		return &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			Origin:     errmap.OriginBridgeUnsupported,
			Code:       "InvalidAction",
			HTTPStatus: http.StatusBadRequest,
			Message:    "Unsupported Cognito IDP operation: " + op,
			ExtraHeaders: map[string]string{
				errmap.HeaderBridgeErrorOrigin: string(errmap.OriginBridgeUnsupported),
			},
		}
	}
}

func (h *Handler) cognitoInitiateAuth(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		AuthFlow       string            `json:"AuthFlow"`
		ClientId       string            `json:"ClientId"`
		UserPoolId     string            `json:"UserPoolId"`
		AuthParameters map[string]string `json:"AuthParameters"`
	}
	if err := decodeLimitedJSON(r, &req); err != nil {
		return cognitoInvalidParam("Malformed InitiateAuth JSON request")
	}
	clientID := strings.TrimSpace(req.ClientId)
	if clientID == "" {
		clientID = h.cfg.DefaultClientID
	}
	poolID := strings.TrimSpace(req.UserPoolId)
	if poolID == "" {
		poolID = h.cfg.DefaultPoolID
	}

	switch strings.ToUpper(strings.TrimSpace(req.AuthFlow)) {
	case "USER_SRP_AUTH":
		if !h.cfg.AllowSRPChallenge {
			return cognitoInvalidParam("USER_SRP_AUTH is disabled on this bridge (LIM-T203-01); use USER_PASSWORD_AUTH over TLS or native Identity Platform SDKs.")
		}
		username := strings.TrimSpace(req.AuthParameters["USERNAME"])
		if username == "" {
			return cognitoInvalidParam("AuthParameters.USERNAME is required")
		}
		writeCognitoJSON(w, http.StatusOK, map[string]any{
			"ChallengeName": "PASSWORD_VERIFIER",
			"Session":       "srp-session-" + username,
			"ChallengeParameters": map[string]string{
				"USER_ID_FOR_SRP": username,
			},
		})
		return nil

	case "USER_PASSWORD_AUTH", "ADMIN_USER_PASSWORD_AUTH", "ADMIN_NO_SRP_AUTH":
		username := strings.TrimSpace(req.AuthParameters["USERNAME"])
		password := req.AuthParameters["PASSWORD"]
		if username == "" || password == "" {
			return cognitoNotAuthorized("Incorrect username or password.")
		}
		u, err := h.backend.SignInWithPassword(r.Context(), username, password)
		if err != nil {
			if h.migration != nil && h.migration.Enabled() && (err == ErrInvalidPassword || err == ErrUserNotFound) {
				if _, lookupErr := h.backend.LookupByEmailOrUsername(r.Context(), username); lookupErr != nil {
					if migrated, ok, merr := h.migration.VerifyAndImport(r.Context(), h.backend, username, password); merr == nil && ok {
						u = migrated
						err = nil
					}
				}
			}
			if err != nil {
				return mapBackendError(err)
			}
		}
		if u.ForceChangePassword {
			sess := h.signer.CreateChallengeSession("NEW_PASSWORD_REQUIRED", u.Email, u.LocalID, clientID, 5*time.Minute)
			writeCognitoJSON(w, http.StatusOK, map[string]any{
				"ChallengeName": "NEW_PASSWORD_REQUIRED",
				"Session":       sess,
				"ChallengeParameters": map[string]string{
					"USER_ID_FOR_SRP": u.Email,
				},
			})
			return nil
		}
		return h.writeAuthResult(w, u, poolID, clientID)

	case "REFRESH_TOKEN_AUTH", "REFRESH_TOKEN":
		rtok := strings.TrimSpace(req.AuthParameters["REFRESH_TOKEN"])
		if rtok == "" {
			return cognitoInvalidParam("AuthParameters.REFRESH_TOKEN is required")
		}
		entry, err := h.signer.ValidateRefreshToken(rtok, func(uid string) int64 {
			u, lerr := h.backend.LookupByID(r.Context(), uid)
			if lerr != nil || u.Disabled || u.ForceChangePassword {
				return time.Now().UTC().Unix() + 3600
			}
			return u.ValidSince
		})
		if err != nil {
			return cognitoNotAuthorized("Refresh Token has expired or been revoked.")
		}
		u, err := h.backend.LookupByID(r.Context(), entry.UID)
		if err != nil {
			return cognitoNotAuthorized("Invalid Refresh Token.")
		}
		if u.Disabled {
			return cognitoNotAuthorized("User is disabled.")
		}
		if u.ForceChangePassword {
			return cognitoNotAuthorized("Password change required.")
		}
		idTok, accTok, _, err := h.signer.MintCognitoTokens(u, h.poolIssuer(poolID), clientID, nil, defaultTokenTTL)
		if err != nil {
			return err
		}
		writeCognitoJSON(w, http.StatusOK, map[string]any{
			"AuthenticationResult": map[string]any{
				"IdToken":      idTok,
				"AccessToken":  accTok,
				"RefreshToken": rtok,
				"ExpiresIn":    3600,
				"TokenType":    "Bearer",
			},
			"ChallengeParameters": map[string]any{},
		})
		return nil

	default:
		return cognitoInvalidParam("Unsupported AuthFlow: " + req.AuthFlow)
	}
}

func (h *Handler) cognitoRespondToAuthChallenge(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		ChallengeName      string            `json:"ChallengeName"`
		ClientId           string            `json:"ClientId"`
		UserPoolId         string            `json:"UserPoolId"`
		Session            string            `json:"Session"`
		ChallengeResponses map[string]string `json:"ChallengeResponses"`
	}
	if err := decodeLimitedJSON(r, &req); err != nil {
		return cognitoInvalidParam("Malformed RespondToAuthChallenge JSON request")
	}
	clientID := strings.TrimSpace(req.ClientId)
	if clientID == "" {
		clientID = h.cfg.DefaultClientID
	}
	poolID := strings.TrimSpace(req.UserPoolId)
	if poolID == "" {
		poolID = h.cfg.DefaultPoolID
	}
	username := strings.TrimSpace(req.ChallengeResponses["USERNAME"])
	if username == "" {
		return cognitoInvalidParam("ChallengeResponses.USERNAME is required")
	}

	switch strings.ToUpper(strings.TrimSpace(req.ChallengeName)) {
	case "NEW_PASSWORD_REQUIRED":
		newPW := req.ChallengeResponses["NEW_PASSWORD"]
		if newPW == "" {
			return cognitoInvalidParam("ChallengeResponses.NEW_PASSWORD is required")
		}
		if strings.TrimSpace(req.Session) == "" {
			return cognitoNotAuthorized("Session is required for NEW_PASSWORD_REQUIRED challenge.")
		}
		u, err := h.backend.LookupByEmailOrUsername(r.Context(), username)
		if err != nil {
			return mapBackendError(err)
		}
		if u.Disabled {
			return cognitoNotAuthorized("User is disabled.")
		}
		if err := h.signer.ConsumeChallengeSession(req.Session, "NEW_PASSWORD_REQUIRED", username, u.LocalID, clientID); err != nil {
			return cognitoNotAuthorized("Invalid session for the user, session is expired or already used.")
		}
		forceFalse := false
		u, err = h.backend.UpdateUser(r.Context(), u.LocalID, UserUpdateInput{
			Password:            &newPW,
			ForceChangePassword: &forceFalse,
		})
		if err != nil {
			return mapBackendError(err)
		}
		return h.writeAuthResult(w, u, poolID, clientID)

	case "SOFTWARE_TOKEN_MFA":
		if strings.TrimSpace(req.Session) == "" {
			return cognitoNotAuthorized("Session is required for SOFTWARE_TOKEN_MFA challenge.")
		}
		code := req.ChallengeResponses["SOFTWARE_TOKEN_MFA_CODE"]
		u, err := h.backend.FinalizeMFASignIn(r.Context(), MFAFinalizeInput{
			Username:      username,
			ChallengeName: "SOFTWARE_TOKEN_MFA",
			Session:       req.Session,
			Code:          code,
		})
		if err != nil {
			return mapBackendError(err)
		}
		if u.Disabled {
			return cognitoNotAuthorized("User is disabled.")
		}
		if u.ForceChangePassword {
			return cognitoNotAuthorized("Password change required.")
		}
		return h.writeAuthResult(w, u, poolID, clientID)

	case "SMS_MFA":
		if strings.TrimSpace(req.Session) == "" {
			return cognitoNotAuthorized("Session is required for SMS_MFA challenge.")
		}
		code := req.ChallengeResponses["SMS_MFA_CODE"]
		u, err := h.backend.FinalizeMFASignIn(r.Context(), MFAFinalizeInput{
			Username:      username,
			ChallengeName: "SMS_MFA",
			Session:       req.Session,
			Code:          code,
		})
		if err != nil {
			return mapBackendError(err)
		}
		if u.Disabled {
			return cognitoNotAuthorized("User is disabled.")
		}
		if u.ForceChangePassword {
			return cognitoNotAuthorized("Password change required.")
		}
		return h.writeAuthResult(w, u, poolID, clientID)

	default:
		return cognitoInvalidParam("Unsupported ChallengeName: " + req.ChallengeName)
	}
}

func (h *Handler) cognitoSignUp(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		ClientId       string        `json:"ClientId"`
		Username       string        `json:"Username"`
		Password       string        `json:"Password"`
		UserAttributes []cognitoAttr `json:"UserAttributes"`
	}
	if err := decodeLimitedJSON(r, &req); err != nil {
		return cognitoInvalidParam("Malformed SignUp JSON request")
	}
	if strings.TrimSpace(req.Username) == "" || req.Password == "" {
		return cognitoInvalidParam("Username and Password are required")
	}

	attrs, email, displayName, phone := parseCognitoAttributes(req.UserAttributes)
	if email == "" {
		email = strings.TrimSpace(req.Username)
	}
	u, err := h.backend.SignUp(r.Context(), SignUpInput{
		Username:      strings.TrimSpace(req.Username),
		Email:         email,
		Password:      req.Password,
		DisplayName:   displayName,
		PhoneNumber:   phone,
		Attributes:    attrs,
		EmailVerified: false,
	})
	if err != nil {
		return mapBackendError(err)
	}
	_, _ = h.backend.SendOobCode(r.Context(), u.Email, "VERIFY_EMAIL")

	writeCognitoJSON(w, http.StatusOK, map[string]any{
		"UserConfirmed": true,
		"UserSub":       u.LocalID,
		"CodeDeliveryDetails": map[string]string{
			"AttributeName":  "email",
			"DeliveryMedium": "EMAIL",
			"Destination":    maskEmailAddress(u.Email),
		},
	})
	return nil
}

func (h *Handler) cognitoConfirmSignUp(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		ClientId         string `json:"ClientId"`
		Username         string `json:"Username"`
		ConfirmationCode string `json:"ConfirmationCode"`
	}
	if err := decodeLimitedJSON(r, &req); err != nil {
		return cognitoInvalidParam("Malformed ConfirmSignUp JSON request")
	}
	if strings.TrimSpace(req.Username) == "" || strings.TrimSpace(req.ConfirmationCode) == "" {
		return cognitoInvalidParam("Username and ConfirmationCode are required")
	}
	if _, err := h.backend.ConfirmSignUp(r.Context(), req.Username, req.ConfirmationCode); err != nil {
		return mapBackendError(err)
	}
	writeCognitoJSON(w, http.StatusOK, map[string]any{})
	return nil
}

func (h *Handler) cognitoResendConfirmationCode(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		Username string `json:"Username"`
	}
	if err := decodeLimitedJSON(r, &req); err != nil {
		return cognitoInvalidParam("Malformed ResendConfirmationCode JSON request")
	}
	u, err := h.backend.LookupByEmailOrUsername(r.Context(), req.Username)
	if err != nil {
		return mapBackendError(err)
	}
	_, err = h.backend.SendOobCode(r.Context(), u.Email, "VERIFY_EMAIL")
	if err != nil {
		return mapBackendError(err)
	}
	writeCognitoJSON(w, http.StatusOK, map[string]any{
		"CodeDeliveryDetails": map[string]string{
			"AttributeName":  "email",
			"DeliveryMedium": "EMAIL",
			"Destination":    maskEmailAddress(u.Email),
		},
	})
	return nil
}

func (h *Handler) cognitoForgotPassword(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		ClientId string `json:"ClientId"`
		Username string `json:"Username"`
	}
	if err := decodeLimitedJSON(r, &req); err != nil {
		return cognitoInvalidParam("Malformed ForgotPassword JSON request")
	}
	if strings.TrimSpace(req.Username) == "" {
		return cognitoInvalidParam("Username is required")
	}
	u, err := h.backend.LookupByEmailOrUsername(r.Context(), req.Username)
	if err != nil {
		return mapBackendError(err)
	}
	if _, err := h.backend.SendOobCode(r.Context(), u.Email, "PASSWORD_RESET"); err != nil {
		return mapBackendError(err)
	}
	writeCognitoJSON(w, http.StatusOK, map[string]any{
		"CodeDeliveryDetails": map[string]string{
			"AttributeName":  "email",
			"DeliveryMedium": "EMAIL",
			"Destination":    maskEmailAddress(u.Email),
		},
	})
	return nil
}

func (h *Handler) cognitoConfirmForgotPassword(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		ClientId         string `json:"ClientId"`
		Username         string `json:"Username"`
		ConfirmationCode string `json:"ConfirmationCode"`
		Password         string `json:"Password"`
	}
	if err := decodeLimitedJSON(r, &req); err != nil {
		return cognitoInvalidParam("Malformed ConfirmForgotPassword JSON request")
	}
	if strings.TrimSpace(req.Username) == "" || strings.TrimSpace(req.ConfirmationCode) == "" || req.Password == "" {
		return cognitoInvalidParam("Username, ConfirmationCode, and Password are required")
	}
	if _, err := h.backend.ResetPassword(r.Context(), req.Username, req.ConfirmationCode, req.Password); err != nil {
		return mapBackendError(err)
	}
	writeCognitoJSON(w, http.StatusOK, map[string]any{})
	return nil
}

func (h *Handler) cognitoGetUser(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		AccessToken string `json:"AccessToken"`
	}
	if err := decodeLimitedJSON(r, &req); err != nil {
		return cognitoInvalidParam("Malformed GetUser JSON request")
	}
	u, err := h.verifyCognitoAccessToken(r.Context(), req.AccessToken)
	if err != nil {
		return err
	}
	writeCognitoJSON(w, http.StatusOK, map[string]any{
		"Username":       u.Email,
		"UserAttributes": buildCognitoUserAttributes(u),
	})
	return nil
}

func (h *Handler) cognitoUpdateUserAttributes(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		AccessToken    string        `json:"AccessToken"`
		UserAttributes []cognitoAttr `json:"UserAttributes"`
	}
	if err := decodeLimitedJSON(r, &req); err != nil {
		return cognitoInvalidParam("Malformed UpdateUserAttributes JSON request")
	}
	u, err := h.verifyCognitoAccessToken(r.Context(), req.AccessToken)
	if err != nil {
		return err
	}
	attrs, email, displayName, phone := parseCognitoAttributes(req.UserAttributes)
	upd := UserUpdateInput{
		Attributes: attrs,
	}
	if email != "" {
		upd.Email = &email
	}
	if displayName != "" {
		upd.DisplayName = &displayName
	}
	if phone != "" {
		upd.PhoneNumber = &phone
	}
	if _, err := h.backend.UpdateUser(r.Context(), u.LocalID, upd); err != nil {
		return mapBackendError(err)
	}
	writeCognitoJSON(w, http.StatusOK, map[string]any{
		"CodeDeliveryDetailsList": []any{},
	})
	return nil
}

func (h *Handler) cognitoChangePassword(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		AccessToken      string `json:"AccessToken"`
		PreviousPassword string `json:"PreviousPassword"`
		ProposedPassword string `json:"ProposedPassword"`
	}
	if err := decodeLimitedJSON(r, &req); err != nil {
		return cognitoInvalidParam("Malformed ChangePassword JSON request")
	}
	u, err := h.verifyCognitoAccessToken(r.Context(), req.AccessToken)
	if err != nil {
		return err
	}
	if req.ProposedPassword == "" {
		return cognitoInvalidParam("ProposedPassword is required")
	}
	if _, err := h.backend.SignInWithPassword(r.Context(), u.Email, req.PreviousPassword); err != nil {
		return cognitoNotAuthorized("Incorrect username or password.")
	}
	if _, err := h.backend.UpdateUser(r.Context(), u.LocalID, UserUpdateInput{Password: &req.ProposedPassword}); err != nil {
		return mapBackendError(err)
	}
	writeCognitoJSON(w, http.StatusOK, map[string]any{})
	return nil
}

func (h *Handler) cognitoGlobalSignOut(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		AccessToken string `json:"AccessToken"`
	}
	if err := decodeLimitedJSON(r, &req); err != nil {
		return cognitoInvalidParam("Malformed GlobalSignOut JSON request")
	}
	u, err := h.verifyCognitoAccessToken(r.Context(), req.AccessToken)
	if err != nil {
		return err
	}
	if err := h.backend.RevokeRefreshTokens(r.Context(), u.LocalID); err != nil {
		return mapBackendError(err)
	}
	h.signer.RevokeUser(u.LocalID)
	writeCognitoJSON(w, http.StatusOK, map[string]any{})
	return nil
}

func (h *Handler) cognitoAdminGetUser(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		UserPoolId string `json:"UserPoolId"`
		Username   string `json:"Username"`
	}
	if err := decodeLimitedJSON(r, &req); err != nil {
		return cognitoInvalidParam("Malformed AdminGetUser JSON request")
	}
	if strings.TrimSpace(req.Username) == "" {
		return cognitoInvalidParam("Username is required")
	}
	u, err := h.backend.LookupByEmailOrUsername(r.Context(), req.Username)
	if err != nil {
		return mapBackendError(err)
	}
	writeCognitoJSON(w, http.StatusOK, map[string]any{
		"Username":       u.Email,
		"UserStatus":     cognitoUserStatus(u),
		"Enabled":        !u.Disabled,
		"UserAttributes": buildCognitoUserAttributes(u),
	})
	return nil
}

func (h *Handler) cognitoAdminCreateUser(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		UserPoolId        string        `json:"UserPoolId"`
		Username          string        `json:"Username"`
		TemporaryPassword string        `json:"TemporaryPassword"`
		UserAttributes    []cognitoAttr `json:"UserAttributes"`
	}
	if err := decodeLimitedJSON(r, &req); err != nil {
		return cognitoInvalidParam("Malformed AdminCreateUser JSON request")
	}
	if strings.TrimSpace(req.Username) == "" {
		return cognitoInvalidParam("Username is required")
	}
	attrs, email, displayName, phone := parseCognitoAttributes(req.UserAttributes)
	if email == "" {
		email = strings.TrimSpace(req.Username)
	}
	u, err := h.backend.AdminCreateUser(r.Context(), AdminCreateUserInput{
		Username:            strings.TrimSpace(req.Username),
		Email:               email,
		TemporaryPassword:   req.TemporaryPassword,
		ForceChangePassword: true,
		DisplayName:         displayName,
		PhoneNumber:         phone,
		EmailVerified:       true,
		Attributes:          attrs,
	})
	if err != nil {
		return mapBackendError(err)
	}
	writeCognitoJSON(w, http.StatusOK, map[string]any{
		"User": buildCognitoUserSummary(u),
	})
	return nil
}

func (h *Handler) cognitoAdminSetUserPassword(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		UserPoolId string `json:"UserPoolId"`
		Username   string `json:"Username"`
		Password   string `json:"Password"`
		Permanent  bool   `json:"Permanent"`
	}
	if err := decodeLimitedJSON(r, &req); err != nil {
		return cognitoInvalidParam("Malformed AdminSetUserPassword JSON request")
	}
	if strings.TrimSpace(req.Username) == "" || req.Password == "" {
		return cognitoInvalidParam("Username and Password are required")
	}
	u, err := h.backend.LookupByEmailOrUsername(r.Context(), req.Username)
	if err != nil {
		return mapBackendError(err)
	}
	forceChange := !req.Permanent
	if _, err := h.backend.UpdateUser(r.Context(), u.LocalID, UserUpdateInput{
		Password:            &req.Password,
		ForceChangePassword: &forceChange,
	}); err != nil {
		return mapBackendError(err)
	}
	if !req.Permanent {
		if err := h.backend.RevokeRefreshTokens(r.Context(), u.LocalID); err != nil {
			return mapBackendError(err)
		}
		h.signer.RevokeUser(u.LocalID)
	}
	writeCognitoJSON(w, http.StatusOK, map[string]any{})
	return nil
}

func (h *Handler) cognitoAdminSetUserEnabled(w http.ResponseWriter, r *http.Request, enabled bool) error {
	var req struct {
		UserPoolId string `json:"UserPoolId"`
		Username   string `json:"Username"`
	}
	if err := decodeLimitedJSON(r, &req); err != nil {
		return cognitoInvalidParam("Malformed JSON request")
	}
	u, err := h.backend.LookupByEmailOrUsername(r.Context(), req.Username)
	if err != nil {
		return mapBackendError(err)
	}
	disabled := !enabled
	if _, err := h.backend.UpdateUser(r.Context(), u.LocalID, UserUpdateInput{Disabled: &disabled}); err != nil {
		return mapBackendError(err)
	}
	if disabled {
		if err := h.backend.RevokeRefreshTokens(r.Context(), u.LocalID); err != nil {
			return mapBackendError(err)
		}
		h.signer.RevokeUser(u.LocalID)
	}
	writeCognitoJSON(w, http.StatusOK, map[string]any{})
	return nil
}

func (h *Handler) cognitoAdminDeleteUser(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		UserPoolId string `json:"UserPoolId"`
		Username   string `json:"Username"`
	}
	if err := decodeLimitedJSON(r, &req); err != nil {
		return cognitoInvalidParam("Malformed AdminDeleteUser JSON request")
	}
	u, err := h.backend.LookupByEmailOrUsername(r.Context(), req.Username)
	if err != nil {
		return mapBackendError(err)
	}
	if err := h.backend.DeleteUser(r.Context(), u.LocalID); err != nil {
		return mapBackendError(err)
	}
	h.signer.RevokeUser(u.LocalID)
	writeCognitoJSON(w, http.StatusOK, map[string]any{})
	return nil
}

func (h *Handler) cognitoListUsers(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		UserPoolId string `json:"UserPoolId"`
		Filter     string `json:"Filter"`
		Limit      int    `json:"Limit"`
	}
	if err := decodeLimitedJSON(r, &req); err != nil {
		return cognitoInvalidParam("Malformed ListUsers JSON request")
	}
	users, err := h.backend.ListUsers(r.Context(), req.Filter, req.Limit)
	if err != nil {
		return mapBackendError(err)
	}
	out := make([]map[string]any, 0, len(users))
	for _, u := range users {
		out = append(out, buildCognitoUserSummary(u))
	}
	writeCognitoJSON(w, http.StatusOK, map[string]any{"Users": out})
	return nil
}

func (h *Handler) cognitoAdminGroupMembership(w http.ResponseWriter, r *http.Request, add bool) error {
	var req struct {
		UserPoolId string `json:"UserPoolId"`
		Username   string `json:"Username"`
		GroupName  string `json:"GroupName"`
	}
	if err := decodeLimitedJSON(r, &req); err != nil {
		return cognitoInvalidParam("Malformed group membership JSON request")
	}
	if strings.TrimSpace(req.Username) == "" || strings.TrimSpace(req.GroupName) == "" {
		return cognitoInvalidParam("Username and GroupName are required")
	}
	var err error
	if add {
		err = h.backend.AddUserToGroup(r.Context(), req.Username, req.GroupName)
	} else {
		err = h.backend.RemoveUserFromGroup(r.Context(), req.Username, req.GroupName)
	}
	if err != nil {
		return mapBackendError(err)
	}
	writeCognitoJSON(w, http.StatusOK, map[string]any{})
	return nil
}

func (h *Handler) cognitoListUsersInGroup(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		UserPoolId string `json:"UserPoolId"`
		GroupName  string `json:"GroupName"`
	}
	if err := decodeLimitedJSON(r, &req); err != nil {
		return cognitoInvalidParam("Malformed ListUsersInGroup JSON request")
	}
	if strings.TrimSpace(req.GroupName) == "" {
		return cognitoInvalidParam("GroupName is required")
	}
	users, err := h.backend.ListUsersInGroup(r.Context(), req.GroupName)
	if err != nil {
		return mapBackendError(err)
	}
	out := make([]map[string]any, 0, len(users))
	for _, u := range users {
		out = append(out, buildCognitoUserSummary(u))
	}
	writeCognitoJSON(w, http.StatusOK, map[string]any{"Users": out})
	return nil
}

func (h *Handler) cognitoDescribeUserPool(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		UserPoolId string `json:"UserPoolId"`
	}
	_ = decodeLimitedJSON(r, &req)
	poolID := strings.TrimSpace(req.UserPoolId)
	if poolID == "" {
		poolID = h.cfg.DefaultPoolID
	}
	writeCognitoJSON(w, http.StatusOK, map[string]any{
		"UserPool": map[string]any{
			"Id":               poolID,
			"Name":             poolID,
			"Status":           "Enabled",
			"MfaConfiguration": "OFF",
		},
	})
	return nil
}

func (h *Handler) cognitoDescribeUserPoolClient(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		UserPoolId string `json:"UserPoolId"`
		ClientId   string `json:"ClientId"`
	}
	_ = decodeLimitedJSON(r, &req)
	poolID := strings.TrimSpace(req.UserPoolId)
	if poolID == "" {
		poolID = h.cfg.DefaultPoolID
	}
	clientID := strings.TrimSpace(req.ClientId)
	if clientID == "" {
		clientID = h.cfg.DefaultClientID
	}
	writeCognitoJSON(w, http.StatusOK, map[string]any{
		"UserPoolClient": map[string]any{
			"UserPoolId": poolID,
			"ClientId":   clientID,
			"ClientName": "bridge-client",
			"ExplicitAuthFlows": []string{
				"ALLOW_USER_PASSWORD_AUTH",
				"ALLOW_REFRESH_TOKEN_AUTH",
				"ALLOW_ADMIN_USER_PASSWORD_AUTH",
			},
		},
	})
	return nil
}

func (h *Handler) cognitoCreateUserPool(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		PoolName string `json:"PoolName"`
	}
	_ = decodeLimitedJSON(r, &req)
	name := strings.TrimSpace(req.PoolName)
	if name == "" {
		name = h.cfg.DefaultPoolID
	}
	writeCognitoJSON(w, http.StatusOK, map[string]any{
		"UserPool": map[string]any{
			"Id":     h.cfg.DefaultPoolID,
			"Name":   name,
			"Status": "Enabled",
		},
	})
	return nil
}

func (h *Handler) cognitoCreateUserPoolClient(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		UserPoolId string `json:"UserPoolId"`
		ClientName string `json:"ClientName"`
	}
	_ = decodeLimitedJSON(r, &req)
	poolID := strings.TrimSpace(req.UserPoolId)
	if poolID == "" {
		poolID = h.cfg.DefaultPoolID
	}
	writeCognitoJSON(w, http.StatusOK, map[string]any{
		"UserPoolClient": map[string]any{
			"UserPoolId": poolID,
			"ClientId":   h.cfg.DefaultClientID,
			"ClientName": req.ClientName,
		},
	})
	return nil
}

func (h *Handler) verifyCognitoAccessToken(ctx context.Context, accessToken string) (*UserRecord, error) {
	tok := strings.TrimSpace(accessToken)
	if tok == "" {
		return nil, cognitoNotAuthorized("Invalid Access Token")
	}
	claims, err := h.signer.VerifyToken(ctx, tok)
	if err != nil {
		return nil, cognitoNotAuthorized("Invalid Access Token")
	}
	tokenUse, _ := claims.Raw["token_use"].(string)
	if !strings.EqualFold(strings.TrimSpace(tokenUse), "access") {
		return nil, cognitoNotAuthorized("Invalid Access Token")
	}
	u, err := h.backend.LookupByID(ctx, claims.Subject)
	if err != nil {
		return nil, cognitoNotAuthorized("Invalid Access Token")
	}
	if u.Disabled {
		return nil, cognitoNotAuthorized("User is disabled.")
	}
	if err := h.signer.CheckValidSince(claims, u.ValidSince); err != nil {
		return nil, cognitoNotAuthorized("Access Token has been revoked")
	}
	return u, nil
}

func (h *Handler) writeAuthResult(w http.ResponseWriter, u *UserRecord, poolID, clientID string) error {
	if u == nil {
		return cognitoNotAuthorized("User does not exist.")
	}
	if u.Disabled {
		return cognitoNotAuthorized("User is disabled.")
	}
	if u.ForceChangePassword {
		return cognitoNotAuthorized("Password change required.")
	}
	idTok, accTok, refTok, err := h.signer.MintCognitoTokens(u, h.poolIssuer(poolID), clientID, nil, defaultTokenTTL)
	if err != nil {
		return err
	}
	writeCognitoJSON(w, http.StatusOK, map[string]any{
		"AuthenticationResult": map[string]any{
			"IdToken":      idTok,
			"AccessToken":  accTok,
			"RefreshToken": refTok,
			"ExpiresIn":    3600,
			"TokenType":    "Bearer",
		},
		"ChallengeParameters": map[string]any{},
	})
	return nil
}

func (h *Handler) poolIssuer(poolID string) string {
	base := strings.TrimRight(h.cfg.OIDCPublicIssuerBase, "/")
	if poolID == "" {
		return base
	}
	return base + "/" + poolID
}

func parseCognitoAttributes(attrs []cognitoAttr) (attrMap map[string]string, email, displayName, phone string) {
	attrMap = make(map[string]string)
	for _, a := range attrs {
		name := strings.TrimSpace(a.Name)
		if name == "" {
			continue
		}
		attrMap[name] = a.Value
		switch strings.ToLower(name) {
		case "email":
			email = strings.TrimSpace(a.Value)
		case "name":
			displayName = strings.TrimSpace(a.Value)
		case "phone_number":
			phone = strings.TrimSpace(a.Value)
		}
	}
	return attrMap, email, displayName, phone
}

func buildCognitoUserAttributes(u *UserRecord) []cognitoAttr {
	attrs := []cognitoAttr{
		{Name: "sub", Value: u.LocalID},
		{Name: "email", Value: u.Email},
		{Name: "email_verified", Value: fmt.Sprintf("%t", u.EmailVerified)},
	}
	if u.DisplayName != "" {
		attrs = append(attrs, cognitoAttr{Name: "name", Value: u.DisplayName})
	}
	if u.PhoneNumber != "" {
		attrs = append(attrs, cognitoAttr{Name: "phone_number", Value: u.PhoneNumber})
	}
	for k, v := range u.Attributes {
		if k == "sub" || k == "email" || k == "email_verified" || k == "name" || k == "phone_number" {
			continue
		}
		attrs = append(attrs, cognitoAttr{Name: k, Value: v})
	}
	return attrs
}

func buildCognitoUserSummary(u *UserRecord) map[string]any {
	return map[string]any{
		"Username":   u.Email,
		"UserStatus": cognitoUserStatus(u),
		"Enabled":    !u.Disabled,
		"Attributes": buildCognitoUserAttributes(u),
	}
}

func cognitoUserStatus(u *UserRecord) string {
	if u != nil && u.ForceChangePassword {
		return "FORCE_CHANGE_PASSWORD"
	}
	if u != nil && !u.EmailVerified && u.Disabled {
		return "UNCONFIRMED"
	}
	return "CONFIRMED"
}

func maskEmailAddress(email string) string {
	at := strings.IndexByte(email, '@')
	if at <= 1 {
		return "***"
	}
	return email[:1] + "***" + email[at:]
}

func writeCognitoJSON(w http.ResponseWriter, status int, payload any) {
	body, err := json.Marshal(payload)
	if err != nil {
		errmap.SetOriginHeader(w.Header(), errmap.OriginBridgeInternal)
		http.Error(w, "internal encoding error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/x-amz-json-1.1")
	if status >= http.StatusBadRequest && w.Header().Get(errmap.HeaderBridgeErrorOrigin) == "" {
		errmap.SetOriginHeader(w.Header(), errmap.StatusFallbackOrigin(status))
	}
	w.WriteHeader(status)
	_, _ = w.Write(body)
}
