package identitycognitoentra

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"cloud.google.com/go/firestore"
	firebase "firebase.google.com/go/v4"
	"firebase.google.com/go/v4/auth"
	"github.com/mdhedley/gcp-migration-bridges/sdks/go/core"
	"google.golang.org/api/option"
)

type ClientOptions struct {
	ProjectID              string
	IssuerBase             string
	UserPoolID             string
	AutoProvisionDev       bool
	AllowSrpChallenge      bool
	ClaimsOverflowMaxBytes int
	SchemaMode             core.SchemaMode
	BoundAuditActor        *core.AuditActor
	NativeClient           *auth.Client
	FirestoreClient        *firestore.Client
	Transport              IdentityTransport
	ClientOptions          []option.ClientOption
}

type Client struct {
	*core.BridgeClient[*auth.Client]
	projectID              string
	issuerBase             string
	userPoolID             string
	autoProvisionDev       bool
	allowSrpChallenge      bool
	claimsOverflowMaxBytes int
	firestoreClient        *firestore.Client
	ownsFirestore          bool
	transport              IdentityTransport
}

func newOfflineFirebaseAuth(ctx context.Context, projectID string, copts []option.ClientOption) (*auth.Client, error) {
	opts := append([]option.ClientOption(nil), copts...)
	if len(opts) == 0 {
		opts = []option.ClientOption{option.WithoutAuthentication()}
	}
	app, err := firebase.NewApp(ctx, &firebase.Config{ProjectID: projectID}, opts...)
	if err != nil {
		return nil, err
	}
	return app.Auth(ctx)
}

func NewClient(ctx context.Context, opts ClientOptions) (*Client, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	proj := strings.TrimSpace(opts.ProjectID)
	if proj == "" {
		proj = "e2e-project"
	}
	issuerBase := strings.TrimSpace(opts.IssuerBase)
	if issuerBase == "" {
		issuerBase = "http://127.0.0.1:8094"
	}
	poolID := strings.TrimSpace(opts.UserPoolID)
	if poolID == "" {
		poolID = "us-east-1_E2EPool01"
	}
	maxBytes := opts.ClaimsOverflowMaxBytes
	if maxBytes == 0 {
		maxBytes = DefaultClaimsOverflowMaxBytes
	}
	if maxBytes < 0 || maxBytes > HardClaimsCeilingBytes {
		return nil, &BridgeError{
			Code:        "InvalidParameterException",
			Message:     "ClaimsOverflowMaxBytes must be in [1, 1000]",
			StatusCode:  400,
			ErrorOrigin: "bridge-validation",
			Sentinel:    ErrInvalidParameter,
		}
	}

	native := opts.NativeClient
	if native == nil {
		var err error
		native, err = newOfflineFirebaseAuth(ctx, proj, opts.ClientOptions)
		if err != nil {
			return nil, fmt.Errorf("identitycognitoentra: create offline firebase auth: %w", err)
		}
	}

	fs := opts.FirestoreClient
	ownsFS := false
	if fs == nil {
		fsOpts := append([]option.ClientOption(nil), opts.ClientOptions...)
		if len(fsOpts) == 0 {
			fsOpts = []option.ClientOption{option.WithoutAuthentication()}
		}
		var err error
		fs, err = firestore.NewClient(ctx, proj, fsOpts...)
		if err != nil {
			return nil, fmt.Errorf("identitycognitoentra: create offline firestore: %w", err)
		}
		ownsFS = true
	}

	var coreOpts []core.ClientOption
	if opts.SchemaMode != "" {
		coreOpts = append(coreOpts, core.WithSchemaMode(opts.SchemaMode))
	}
	if opts.BoundAuditActor != nil {
		coreOpts = append(coreOpts, core.WithBoundAuditActor(*opts.BoundAuditActor))
	}
	bc, err := core.NewBridgeClient(native, coreOpts...)
	if err != nil {
		if ownsFS {
			_ = fs.Close()
		}
		return nil, err
	}

	tr := opts.Transport
	if tr == nil {
		tr = NewInMemoryIdentityTransport(issuerBase)
	}

	return &Client{
		BridgeClient:           bc,
		projectID:              proj,
		issuerBase:             issuerBase,
		userPoolID:             poolID,
		autoProvisionDev:       opts.AutoProvisionDev,
		allowSrpChallenge:      opts.AllowSrpChallenge,
		claimsOverflowMaxBytes: maxBytes,
		firestoreClient:        fs,
		ownsFirestore:          ownsFS,
		transport:              tr,
	}, nil
}

func (c *Client) Firestore() *firestore.Client {
	return c.firestoreClient
}

func (c *Client) Close() error {
	if c.ownsFirestore && c.firestoreClient != nil {
		return c.firestoreClient.Close()
	}
	return nil
}

func (c *Client) ForAuditActor(actor core.AuditActor) *Client {
	return &Client{
		BridgeClient:           c.BridgeClient.WithBoundAuditActor(actor),
		projectID:              c.projectID,
		issuerBase:             c.issuerBase,
		userPoolID:             c.userPoolID,
		autoProvisionDev:       c.autoProvisionDev,
		allowSrpChallenge:      c.allowSrpChallenge,
		claimsOverflowMaxBytes: c.claimsOverflowMaxBytes,
		firestoreClient:        c.firestoreClient,
		ownsFirestore:          false,
		transport:              c.transport,
	}
}

func (c *Client) WithAuditActor(actor core.AuditActor) *Client {
	return c.ForAuditActor(actor)
}

func (c *Client) outgoingHeaders(ctx context.Context, srcOp string) map[string]string {
	audit := c.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: srcOp})
	headers := map[string]string{
		"X-Bridge-Schema-Mode": string(c.SchemaMode()),
	}
	if audit.RequestReason != "" {
		headers["X-Goog-Request-Reason"] = audit.RequestReason
	}
	if actor, ok := c.EffectiveAuditActor(ctx); ok && actor.OIDCToken != "" {
		headers["Authorization"] = "Bearer " + actor.OIDCToken
	}
	return headers
}

type InitiateAuthInput struct {
	AuthFlow       string
	ClientID       string
	AuthParameters map[string]string
}

func (c *Client) InitiateAuth(ctx context.Context, in InitiateAuthInput) (map[string]any, error) {
	flow := strings.TrimSpace(in.AuthFlow)
	if flow == "USER_SRP_AUTH" && !c.allowSrpChallenge {
		return nil, &BridgeError{
			Code:        "InvalidParameterException",
			Message:     "USER_SRP_AUTH cannot validate against Identity Platform SCRYPT hashes (LIM-T203-01); use USER_PASSWORD_AUTH over TLS or OIDC/PKCE.",
			StatusCode:  400,
			ErrorOrigin: "bridge-validation",
			Sentinel:    ErrInvalidParameter,
		}
	}
	headers := c.outgoingHeaders(ctx, "cognito-idp.InitiateAuth")
	var tokens AuthTokens
	var err error
	switch flow {
	case "USER_PASSWORD_AUTH", "ADMIN_USER_PASSWORD_AUTH", "USER_SRP_AUTH":
		user := in.AuthParameters["USERNAME"]
		pass := in.AuthParameters["PASSWORD"]
		tokens, err = c.transport.SignInWithPassword(ctx, user, pass, in.ClientID, headers)
	case "REFRESH_TOKEN_AUTH", "REFRESH_TOKEN":
		rt := in.AuthParameters["REFRESH_TOKEN"]
		tokens, err = c.transport.RefreshToken(ctx, rt, in.ClientID, headers)
	default:
		return nil, &BridgeError{
			Code:        "InvalidParameterException",
			Message:     "Unsupported AuthFlow: " + flow,
			StatusCode:  400,
			ErrorOrigin: "bridge-validation",
			Sentinel:    ErrInvalidParameter,
		}
	}
	if err != nil {
		return nil, err
	}
	out := map[string]any{
		"ChallengeParameters": map[string]string{},
	}
	if tokens.Challenge != "" {
		out["ChallengeName"] = tokens.Challenge
		out["Session"] = tokens.Session
	} else {
		out["AuthenticationResult"] = map[string]any{
			"IdToken":      tokens.IDToken,
			"AccessToken":  tokens.AccessToken,
			"RefreshToken": tokens.RefreshToken,
			"ExpiresIn":    tokens.ExpiresIn,
			"TokenType":    tokens.TokenType,
		}
	}
	if c.SchemaMode() == core.StrictEnvelope {
		out["_bridgeMeta"] = map[string]any{
			"gcpTarget":  "identitytoolkit.googleapis.com/v1",
			"schemaMode": string(c.SchemaMode()),
		}
	}
	return out, nil
}

func (c *Client) RespondToAuthChallenge(ctx context.Context, challengeName, session string, responses map[string]string) (map[string]any, error) {
	headers := c.outgoingHeaders(ctx, "cognito-idp.RespondToAuthChallenge")
	tokens, err := c.transport.RespondToAuthChallenge(ctx, challengeName, session, responses, headers)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"AuthenticationResult": map[string]any{
			"IdToken":      tokens.IDToken,
			"AccessToken":  tokens.AccessToken,
			"RefreshToken": tokens.RefreshToken,
			"ExpiresIn":    tokens.ExpiresIn,
			"TokenType":    tokens.TokenType,
		},
	}, nil
}

func (c *Client) SignUp(ctx context.Context, username, password string, attrs []UserAttribute) (map[string]any, error) {
	headers := c.outgoingHeaders(ctx, "cognito-idp.SignUp")
	uid, confirmed, err := c.transport.SignUp(ctx, username, password, attrs, headers)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"UserConfirmed": confirmed,
		"UserSub":       uid,
	}, nil
}

func (c *Client) ConfirmSignUp(ctx context.Context, username, code string) (map[string]any, error) {
	headers := c.outgoingHeaders(ctx, "cognito-idp.ConfirmSignUp")
	if err := c.transport.ConfirmSignUp(ctx, username, code, headers); err != nil {
		return nil, err
	}
	return map[string]any{}, nil
}

func (c *Client) ForgotPassword(ctx context.Context, username string) (map[string]any, error) {
	headers := c.outgoingHeaders(ctx, "cognito-idp.ForgotPassword")
	dest, err := c.transport.ForgotPassword(ctx, username, headers)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"CodeDeliveryDetails": map[string]any{
			"AttributeName":  "email",
			"DeliveryMedium": "EMAIL",
			"Destination":    dest,
		},
	}, nil
}

func (c *Client) ConfirmForgotPassword(ctx context.Context, username, code, newPassword string) (map[string]any, error) {
	headers := c.outgoingHeaders(ctx, "cognito-idp.ConfirmForgotPassword")
	if err := c.transport.ConfirmForgotPassword(ctx, username, code, newPassword, headers); err != nil {
		return nil, err
	}
	return map[string]any{}, nil
}

func (c *Client) GetUser(ctx context.Context, accessToken string) (map[string]any, error) {
	headers := c.outgoingHeaders(ctx, "cognito-idp.GetUser")
	claims, err := c.transport.VerifyToken(ctx, accessToken, "access", headers)
	if err != nil {
		return nil, err
	}
	sub, _ := claims["sub"].(string)
	if sub == "" {
		sub, _ = claims["email"].(string)
	}
	rec, err := c.transport.LookupUser(ctx, sub, headers)
	if err != nil {
		return nil, err
	}
	attrs := []UserAttribute{
		{Name: "sub", Value: rec.LocalID},
		{Name: "email", Value: rec.Email},
		{Name: "email_verified", Value: fmt.Sprintf("%t", rec.EmailVerified)},
	}
	attrs = append(attrs, rec.Attributes...)
	out := map[string]any{
		"Username":       rec.Username,
		"UserAttributes": attrs,
	}
	rehydrated, rerr := c.RehydrateClaims(ctx, claims, rec.LocalID)
	if rerr != nil {
		return nil, rerr
	}
	if len(rehydrated) > 0 {
		out["Claims"] = rehydrated
	}
	return out, nil
}

func (c *Client) UpdateUserAttributes(ctx context.Context, accessToken string, attrs []UserAttribute) (map[string]any, error) {
	headers := c.outgoingHeaders(ctx, "cognito-idp.UpdateUserAttributes")
	claims, err := c.transport.VerifyToken(ctx, accessToken, "access", headers)
	if err != nil {
		return nil, err
	}
	sub, _ := claims["sub"].(string)
	if err := c.transport.UpdateUserAttributes(ctx, sub, attrs, headers); err != nil {
		return nil, err
	}
	return map[string]any{}, nil
}

func (c *Client) GlobalSignOut(ctx context.Context, accessToken string) (map[string]any, error) {
	headers := c.outgoingHeaders(ctx, "cognito-idp.GlobalSignOut")
	claims, err := c.transport.VerifyToken(ctx, accessToken, "access", headers)
	if err != nil {
		return nil, err
	}
	sub, _ := claims["sub"].(string)
	if err := c.transport.RevokeRefreshTokens(ctx, sub, headers); err != nil {
		return nil, err
	}
	return map[string]any{}, nil
}

func (c *Client) AdminGetUser(ctx context.Context, _, username string) (map[string]any, error) {
	headers := c.outgoingHeaders(ctx, "cognito-idp.AdminGetUser")
	rec, err := c.transport.LookupUser(ctx, username, headers)
	if err != nil {
		return nil, err
	}
	attrs := []UserAttribute{
		{Name: "sub", Value: rec.LocalID},
		{Name: "email", Value: rec.Email},
		{Name: "email_verified", Value: fmt.Sprintf("%t", rec.EmailVerified)},
	}
	out := map[string]any{
		"Username":       rec.Username,
		"UserStatus":     rec.UserStatus,
		"Enabled":        rec.Enabled,
		"UserAttributes": attrs,
	}
	if len(rec.Groups) > 0 {
		out["Groups"] = rec.Groups
	}
	return out, nil
}

func (c *Client) AdminCreateUser(ctx context.Context, _, username, tempPassword string, attrs []UserAttribute) (map[string]any, error) {
	headers := c.outgoingHeaders(ctx, "cognito-idp.AdminCreateUser")
	rec, err := c.transport.AdminCreateUser(ctx, username, tempPassword, attrs, headers)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"User": map[string]any{
			"Username":   rec.Username,
			"UserStatus": rec.UserStatus,
			"Enabled":    rec.Enabled,
			"Attributes": []UserAttribute{
				{Name: "sub", Value: rec.LocalID},
				{Name: "email", Value: rec.Email},
			},
		},
	}, nil
}

func (c *Client) AdminSetUserPassword(ctx context.Context, _, username, password string, permanent bool) (map[string]any, error) {
	headers := c.outgoingHeaders(ctx, "cognito-idp.AdminSetUserPassword")
	if err := c.transport.AdminSetUserPassword(ctx, username, password, permanent, headers); err != nil {
		return nil, err
	}
	return map[string]any{}, nil
}

func (c *Client) AdminDisableUser(ctx context.Context, _, username string) (map[string]any, error) {
	headers := c.outgoingHeaders(ctx, "cognito-idp.AdminDisableUser")
	if err := c.transport.AdminSetUserEnabled(ctx, username, false, headers); err != nil {
		return nil, err
	}
	return map[string]any{}, nil
}

func (c *Client) AdminEnableUser(ctx context.Context, _, username string) (map[string]any, error) {
	headers := c.outgoingHeaders(ctx, "cognito-idp.AdminEnableUser")
	if err := c.transport.AdminSetUserEnabled(ctx, username, true, headers); err != nil {
		return nil, err
	}
	return map[string]any{}, nil
}

func (c *Client) AdminDeleteUser(ctx context.Context, _, username string) (map[string]any, error) {
	headers := c.outgoingHeaders(ctx, "cognito-idp.AdminDeleteUser")
	if err := c.transport.AdminDeleteUser(ctx, username, headers); err != nil {
		return nil, err
	}
	return map[string]any{}, nil
}

func (c *Client) ListUsers(ctx context.Context, _, filter string, limit int) (map[string]any, error) {
	headers := c.outgoingHeaders(ctx, "cognito-idp.ListUsers")
	recs, err := c.transport.ListUsers(ctx, filter, limit, headers)
	if err != nil {
		return nil, err
	}
	users := make([]map[string]any, 0, len(recs))
	for _, rec := range recs {
		users = append(users, map[string]any{
			"Username":   rec.Username,
			"UserStatus": rec.UserStatus,
			"Enabled":    rec.Enabled,
			"Attributes": []UserAttribute{
				{Name: "sub", Value: rec.LocalID},
				{Name: "email", Value: rec.Email},
			},
		})
	}
	return map[string]any{"Users": users}, nil
}

func (c *Client) AdminAddUserToGroup(ctx context.Context, _, username, groupName string) (map[string]any, error) {
	headers := c.outgoingHeaders(ctx, "cognito-idp.AdminAddUserToGroup")
	if err := c.transport.AdminAddUserToGroup(ctx, username, groupName, headers); err != nil {
		return nil, err
	}
	rec, err := c.transport.LookupUser(ctx, username, headers)
	if err != nil {
		return nil, err
	}
	if len(rec.Groups) > 0 {
		claims := deepCopyClaims(rec.CustomAttributes)
		claims["sub"] = rec.LocalID
		claims["oid"] = rec.LocalID
		claims["cognito:username"] = rec.Username
		claims["cognito:groups"] = rec.Groups
		_, fullCopy, overflow, berr := EnforceClaimsBudget(rec.LocalID, claims, c.claimsOverflowMaxBytes)
		if berr != nil {
			return nil, berr
		}
		if overflow {
			if err := c.transport.PutOverflowClaims(ctx, rec.LocalID, fullCopy, headers); err != nil {
				return nil, err
			}
		}
	}
	return map[string]any{}, nil
}

func (c *Client) AdminRemoveUserFromGroup(ctx context.Context, _, username, groupName string) (map[string]any, error) {
	headers := c.outgoingHeaders(ctx, "cognito-idp.AdminRemoveUserFromGroup")
	if err := c.transport.AdminRemoveUserFromGroup(ctx, username, groupName, headers); err != nil {
		return nil, err
	}
	return map[string]any{}, nil
}

func (c *Client) ListUsersInGroup(ctx context.Context, _, groupName string) (map[string]any, error) {
	headers := c.outgoingHeaders(ctx, "cognito-idp.ListUsersInGroup")
	recs, err := c.transport.ListUsersInGroup(ctx, groupName, headers)
	if err != nil {
		return nil, err
	}
	users := make([]map[string]any, 0, len(recs))
	for _, rec := range recs {
		users = append(users, map[string]any{
			"Username":   rec.Username,
			"UserStatus": rec.UserStatus,
			"Enabled":    rec.Enabled,
			"Attributes": []UserAttribute{
				{Name: "sub", Value: rec.LocalID},
				{Name: "email", Value: rec.Email},
			},
		})
	}
	return map[string]any{"Users": users}, nil
}

func (c *Client) DescribeUserPool(ctx context.Context, poolID string) (map[string]any, error) {
	headers := c.outgoingHeaders(ctx, "cognito-idp.DescribeUserPool")
	pool, err := c.transport.DescribeUserPool(ctx, poolID, headers)
	if err != nil {
		return nil, err
	}
	return map[string]any{"UserPool": pool}, nil
}

func (c *Client) CreateUserPool(ctx context.Context, poolName string) (map[string]any, error) {
	if !c.autoProvisionDev {
		return nil, &BridgeError{
			Code:        "AccessDeniedException",
			Message:     "CreateUserPool is blocked when AUTO_PROVISION_DEV=false; provision via //terraform/modules/identity-cognito-entra",
			StatusCode:  400,
			ErrorOrigin: "bridge-cpguard",
			Sentinel:    ErrAccessDenied,
		}
	}
	headers := c.outgoingHeaders(ctx, "cognito-idp.CreateUserPool")
	pool, err := c.transport.CreateUserPool(ctx, poolName, headers)
	if err != nil {
		return nil, err
	}
	return map[string]any{"UserPool": pool}, nil
}

func (c *Client) GetOpenIdConfiguration(ctx context.Context, tenant, policy string) (OpenIDConfiguration, error) {
	headers := c.outgoingHeaders(ctx, "oidc.GetOpenIdConfiguration")
	return c.transport.GetOpenIDConfiguration(ctx, c.issuerBase, tenant, policy, headers)
}

func (c *Client) GetJwks(ctx context.Context, poolID string) (JWKSet, error) {
	headers := c.outgoingHeaders(ctx, "oidc.GetJwks")
	return c.transport.GetJWKS(ctx, poolID, headers)
}

func (c *Client) VerifyBearerToken(ctx context.Context, token string) (map[string]any, error) {
	headers := c.outgoingHeaders(ctx, "entra.VerifyBearerToken")
	claims, err := c.transport.VerifyToken(ctx, token, "", headers)
	if err != nil {
		var berr *BridgeError
		if errors.As(err, &berr) {
			return nil, &BridgeError{
				Code:        "UnauthorizedException",
				Message:     berr.Message,
				StatusCode:  401,
				ErrorOrigin: "bridge-oauth2",
				Sentinel:    ErrUnauthorized,
			}
		}
		return nil, err
	}
	uid, _ := claims["sub"].(string)
	return c.RehydrateClaims(ctx, claims, uid)
}

func (c *Client) GetUserInfo(ctx context.Context, accessToken string) (map[string]any, error) {
	headers := c.outgoingHeaders(ctx, "oidc.GetUserInfo")
	claims, err := c.transport.VerifyToken(ctx, accessToken, "access", headers)
	if err != nil {
		return nil, &BridgeError{
			Code:        "UnauthorizedException",
			Message:     "Invalid Bearer token",
			StatusCode:  401,
			ErrorOrigin: "bridge-oauth2",
			Sentinel:    ErrUnauthorized,
		}
	}
	uid, _ := claims["sub"].(string)
	return c.RehydrateClaims(ctx, claims, uid)
}

func (c *Client) BeforeSignIn(ctx context.Context, uid string, customClaims map[string]any, tid string) (map[string]any, error) {
	headers := c.outgoingHeaders(ctx, "blocking.BeforeSignIn")
	candidate := deepCopyClaims(customClaims)
	if tid != "" {
		if _, ok := candidate["tid"]; !ok {
			candidate["tid"] = tid
		}
	}
	trimmed, fullCopy, overflow, err := EnforceClaimsBudget(uid, candidate, c.claimsOverflowMaxBytes)
	if err != nil {
		return nil, err
	}
	if overflow {
		ref, _ := trimmed["claims_ref"].(string)
		if ref == "" {
			ref = uid
		}
		if err := c.transport.PutOverflowClaims(ctx, ref, fullCopy, headers); err != nil {
			return nil, err
		}
	}
	return map[string]any{
		"sessionClaims": trimmed,
		"customClaims":  deepCopyClaims(trimmed),
		"overflow":      overflow,
	}, nil
}

func (c *Client) RehydrateClaims(ctx context.Context, claims map[string]any, uid string) (map[string]any, error) {
	out := deepCopyClaims(claims)
	isOverflow, _ := out["claims_overflow"].(bool)
	if !isOverflow {
		return out, nil
	}
	ref, _ := out["claims_ref"].(string)
	if ref == "" {
		ref = uid
	}
	if ref == "" {
		ref, _ = out["sub"].(string)
	}
	if ref == "" {
		ref, _ = out["oid"].(string)
	}
	if ref == "" {
		return out, nil
	}
	headers := c.outgoingHeaders(ctx, "claims.RehydrateClaims")
	stored, found, err := c.transport.GetOverflowClaims(ctx, ref, headers)
	if err != nil {
		return nil, err
	}
	if found {
		merged := deepCopyClaims(stored)
		for _, k := range []string{"sub", "email", "oid", "tid", "claims_overflow", "claims_ref", "iss", "aud", "iat", "exp", "token_use"} {
			if v, ok := out[k]; ok {
				merged[k] = v
			}
		}
		out = merged
	}
	if c.SchemaMode() == core.StrictEnvelope {
		out["_bridgeMeta"] = map[string]any{
			"schemaMode":    string(c.SchemaMode()),
			"overflowStore": DefaultClaimsOverflowCollection + "/" + ref,
			"rehydrated":    found,
		}
	}
	return out, nil
}
