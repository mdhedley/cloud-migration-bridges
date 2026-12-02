package auth

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base32"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

const (
	// STSXMLNamespace is the exact HTTPS XML namespace returned by live AWS STS.
	STSXMLNamespace       = "https://sts.amazonaws.com/doc/2011-06-15/"
	minSTSDurationSeconds = 900
	maxSTSDurationSeconds = 43200
	defaultSTSDuration    = 3600
	maxSTSSessionTags     = 50
)

var (
	stsSessionAAD      = []byte("bridgecore:aws-sts-session:v1")
	roleSessionNameRe  = regexp.MustCompile(`^[\w+=,.@-]{2,64}$`)
	stsAccountIDDigits = regexp.MustCompile(`^\d{12}$`)
)

// STSSession is the JSON payload AEAD-sealed inside X-Amz-Security-Token so any
// stateless bridge replica can verify AWS SigV4 requests without Redis/DB state.
type STSSession struct {
	Version          int               `json:"v"`
	AccessKeyID      string            `json:"akid"`
	SecretAccessKey  string            `json:"sk"`
	AccountID        string            `json:"acct"`
	RoleARN          string            `json:"role_arn"`
	AssumedRoleARN   string            `json:"arn"`
	AssumedRoleID    string            `json:"uid"`
	RoleSessionName  string            `json:"rsn"`
	FederatedSubject string            `json:"sub"`
	ObjectID         string            `json:"oid,omitempty"`
	TenantID         string            `json:"tid,omitempty"`
	Issuer           string            `json:"iss,omitempty"`
	GCPPrincipal     string            `json:"gcp_principal,omitempty"`
	GCPAccessToken   string            `json:"gcp_tok,omitempty"`
	TargetSA         string            `json:"target_sa,omitempty"`
	SessionTags      map[string]string `json:"tags,omitempty"`
	IssuedAt         int64             `json:"iat"`
	ExpiresAt        int64             `json:"exp"`
}

// RolePolicyMapper optionally enforces a role allowlist and maps an assumed AWS
// RoleArn + verified OIDC claims to a target GCP Service Account email.
type RolePolicyMapper func(ctx context.Context, roleARN string, claims *JWTClaims) (targetSA string, allowed bool, err error)

// STSBrokerConfig configures the built-in AWS STS Broker.
type STSBrokerConfig struct {
	Mode             AuthMode
	AccountID        string // Default: "000000000000"
	DefaultDuration  time.Duration
	WorkforcePoolID  string
	WorkloadPoolID   string
	Sealer           Sealer
	JWKSVerifier     *JWKSVerifier
	TokenExchanger   TokenExchanger
	RolePolicyMapper RolePolicyMapper
	Authenticator    *Authenticator // Optional fallback for standalone ServeHTTP calls
	OnSTSDecision    func(ctx context.Context, action string, principal *CallerPrincipal, err error)
	Clock            func() time.Time
}

// STSBroker implements AWS STS Query/XML actions (AssumeRoleWithWebIdentity,
// AssumeRole, GetCallerIdentity, GetSessionToken) with live golden wire parity.
type STSBroker struct {
	cfg   STSBrokerConfig
	clock func() time.Time
}

// NewSTSBroker validates cfg and returns an STSBroker.
func NewSTSBroker(cfg STSBrokerConfig) (*STSBroker, error) {
	if cfg.Sealer == nil {
		sealer, err := NewSoftwareAEADSealer("sts-ephemeral-v1", nil)
		if err != nil {
			return nil, err
		}
		cfg.Sealer = sealer
	}
	if cfg.Mode == "" {
		cfg.Mode = AuthModeFederatedPrincipal
	}
	if cfg.AccountID == "" {
		cfg.AccountID = "000000000000"
	}
	if cfg.DefaultDuration <= 0 {
		cfg.DefaultDuration = time.Duration(defaultSTSDuration) * time.Second
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	return &STSBroker{cfg: cfg, clock: clock}, nil
}

// Sealer returns the AEAD Sealer backing this STSBroker.
func (b *STSBroker) Sealer() Sealer {
	return b.cfg.Sealer
}

// ServeHTTP dispatches AWS STS Query/XML requests.
func (b *STSBroker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_, _ = b.ServeHTTPWithResult(w, r)
}

// ServeHTTPWithResult dispatches AWS STS Query/XML requests and returns the
// cryptographically verified *CallerPrincipal (when established) along with any
// error encountered during authentication, authorization, or session minting.
func (b *STSBroker) ServeHTTPWithResult(w http.ResponseWriter, r *http.Request) (*CallerPrincipal, error) {
	params, err := parseQueryOrFormParams(r)
	if err != nil {
		b.notifyDecision(r.Context(), "", nil, err)
		b.writeSTSError(w, http.StatusBadRequest, "MalformedQueryString", err.Error())
		return nil, err
	}
	action := params.Get("Action")
	switch action {
	case "AssumeRoleWithWebIdentity":
		return b.handleAssumeRoleWithWebIdentity(w, r, params)
	case "AssumeRole":
		return b.handleAssumeRole(w, r, params)
	case "GetCallerIdentity":
		return b.handleGetCallerIdentity(w, r)
	case "GetSessionToken":
		return b.handleGetSessionToken(w, r, params)
	default:
		b.notifyDecision(r.Context(), action, nil, ErrIncompleteSignature)
		b.writeSTSError(w, http.StatusBadRequest, "InvalidAction", fmt.Sprintf("Could not find operation %s for version 2011-06-15", action))
		return nil, ErrIncompleteSignature
	}
}

func (b *STSBroker) notifyDecision(ctx context.Context, action string, p *CallerPrincipal, err error) {
	if b.cfg.OnSTSDecision != nil {
		b.cfg.OnSTSDecision(ctx, action, p, err)
	}
}

func (b *STSBroker) handleAssumeRoleWithWebIdentity(w http.ResponseWriter, r *http.Request, params url.Values) (*CallerPrincipal, error) {
	ctx := r.Context()
	if r != nil {
		rawActor, err := extractActorTokenHeader(r.Header)
		if err != nil {
			b.notifyDecision(ctx, "AssumeRoleWithWebIdentity", nil, err)
			b.writeAuthError(w, r, err)
			return nil, err
		}
		if rawActor != "" {
			if err := verifyAndApplyActorToken(ctx, b.cfg.JWKSVerifier, nil, rawActor); err != nil {
				b.notifyDecision(ctx, "AssumeRoleWithWebIdentity", nil, err)
				b.writeAuthError(w, r, err)
				return nil, err
			}
		}
	}
	roleARN := strings.TrimSpace(params.Get("RoleArn"))
	sessionName := strings.TrimSpace(params.Get("RoleSessionName"))
	webToken := strings.TrimSpace(params.Get("WebIdentityToken"))
	providerID := strings.TrimSpace(params.Get("ProviderId"))

	accountID, roleName, err := parseRoleARN(roleARN, b.cfg.AccountID)
	if err != nil {
		b.notifyDecision(ctx, "AssumeRoleWithWebIdentity", nil, err)
		b.writeSTSError(w, http.StatusBadRequest, "ValidationError", err.Error())
		return nil, err
	}
	if !roleSessionNameRe.MatchString(sessionName) {
		ve := errors.New("RoleSessionName must match ^[\\w+=,.@-]{2,64}$")
		b.notifyDecision(ctx, "AssumeRoleWithWebIdentity", nil, ve)
		b.writeSTSError(w, http.StatusBadRequest, "ValidationError", ve.Error())
		return nil, ve
	}
	if webToken == "" {
		b.notifyDecision(ctx, "AssumeRoleWithWebIdentity", nil, ErrInvalidIdentityToken)
		b.writeSTSError(w, http.StatusBadRequest, "InvalidIdentityToken", "WebIdentityToken is required")
		return nil, ErrInvalidIdentityToken
	}
	durSec, err := parseDurationSeconds(params.Get("DurationSeconds"), int(b.cfg.DefaultDuration.Seconds()))
	if err != nil {
		b.notifyDecision(ctx, "AssumeRoleWithWebIdentity", nil, err)
		b.writeSTSError(w, http.StatusBadRequest, "ValidationError", err.Error())
		return nil, err
	}

	if b.cfg.JWKSVerifier == nil {
		err := errors.New("JWKS verifier is not configured")
		b.notifyDecision(ctx, "AssumeRoleWithWebIdentity", nil, err)
		b.writeSTSError(w, http.StatusBadRequest, "InvalidIdentityToken", err.Error())
		return nil, err
	}
	claims, err := b.cfg.JWKSVerifier.Verify(ctx, webToken)
	if err != nil {
		b.notifyDecision(ctx, "AssumeRoleWithWebIdentity", nil, err)
		if errors.Is(err, ErrExpiredToken) {
			b.writeSTSError(w, http.StatusBadRequest, "ExpiredTokenException", "The web identity token has expired.")
		} else {
			b.writeSTSError(w, http.StatusBadRequest, "InvalidIdentityToken", err.Error())
		}
		return nil, err
	}

	subject := claims.PrimarySubject()
	verifiedPrincipal := &CallerPrincipal{
		AuthMode:         b.cfg.Mode,
		AuthMethod:       AuthMethodAWSSigV4STS,
		ActorVerified:    true,
		Cloud:            CloudAWS,
		AccountID:        accountID,
		FederatedSubject: subject,
		ObjectID:         claims.ObjectID,
		TenantID:         claims.TenantID,
		RoleSessionName:  sessionName,
		GCPIdentityType:  GCPIdentityWorkforceFederation,
		ActorClaims:      claims,
	}

	var targetSA string
	if b.cfg.RolePolicyMapper != nil {
		var allowed bool
		targetSA, allowed, err = b.cfg.RolePolicyMapper(ctx, roleARN, claims)
		if err != nil || !allowed {
			denyErr := ErrAccessDenied
			if err != nil {
				denyErr = err
			}
			b.notifyDecision(ctx, "AssumeRoleWithWebIdentity", verifiedPrincipal, denyErr)
			b.writeSTSError(w, http.StatusForbidden, "AccessDenied", "Not authorized to perform sts:AssumeRoleWithWebIdentity for the requested role.")
			return verifiedPrincipal, denyErr
		}
	}

	now := b.clock().UTC()
	exp := now.Add(time.Duration(durSec) * time.Second)
	if !claims.ExpiresAt.IsZero() && claims.ExpiresAt.Before(exp) {
		exp = claims.ExpiresAt
	}

	var gcpAccessToken, gcpPrincipal string
	gcpIdentityType := GCPIdentityWorkforceFederation
	if b.cfg.WorkforcePoolID != "" && subject != "" {
		gcpPrincipal = formatPoolPrincipal(b.cfg.WorkforcePoolID, "workforcePools", subject)
	} else if b.cfg.WorkloadPoolID != "" && subject != "" {
		gcpPrincipal = formatPoolPrincipal(b.cfg.WorkloadPoolID, "workloadIdentityPools", subject)
		gcpIdentityType = GCPIdentityWorkloadFederation
	}

	if b.cfg.TokenExchanger != nil {
		exchanged, err := b.cfg.TokenExchanger.ExchangeToken(ctx, TokenExchangeRequest{
			SubjectToken:  webToken,
			SubjectExpiry: claims.ExpiresAt,
		})
		if err != nil {
			b.notifyDecision(ctx, "AssumeRoleWithWebIdentity", verifiedPrincipal, err)
			b.writeSTSError(w, http.StatusForbidden, "AccessDenied", "Federated GCP STS token exchange failed.")
			return verifiedPrincipal, err
		}
		gcpAccessToken = exchanged.AccessToken
		if exchanged.Principal != "" {
			gcpPrincipal = exchanged.Principal
		}
		if !exchanged.ExpiresAt.IsZero() && exchanged.ExpiresAt.Before(exp) {
			exp = exchanged.ExpiresAt
		}
	}

	sess, sealedTok, err := b.mintSealedSession(ctx, STSSession{
		Version:          1,
		AccountID:        accountID,
		RoleARN:          roleARN,
		AssumedRoleARN:   fmt.Sprintf("arn:aws:sts::%s:assumed-role/%s/%s", accountID, roleName, sessionName),
		RoleSessionName:  sessionName,
		FederatedSubject: subject,
		ObjectID:         claims.ObjectID,
		TenantID:         claims.TenantID,
		Issuer:           claims.Issuer,
		GCPPrincipal:     gcpPrincipal,
		GCPAccessToken:   gcpAccessToken,
		TargetSA:         targetSA,
		IssuedAt:         now.Unix(),
		ExpiresAt:        exp.Unix(),
	})
	if err != nil {
		b.notifyDecision(ctx, "AssumeRoleWithWebIdentity", verifiedPrincipal, err)
		b.writeSTSError(w, http.StatusInternalServerError, "InternalFailure", "Failed to seal STS session token.")
		return verifiedPrincipal, err
	}

	principal := &CallerPrincipal{
		AuthMode:         b.cfg.Mode,
		AuthMethod:       AuthMethodAWSSigV4STS,
		ActorVerified:    true,
		Cloud:            CloudAWS,
		AccountID:        sess.AccountID,
		ARN:              sess.AssumedRoleARN,
		UserID:           sess.AssumedRoleID,
		AccessKeyID:      sess.AccessKeyID,
		FederatedSubject: sess.FederatedSubject,
		ObjectID:         sess.ObjectID,
		TenantID:         sess.TenantID,
		RoleSessionName:  sess.RoleSessionName,
		GCPIdentityType:  gcpIdentityType,
		GCPPrincipal:     sess.GCPPrincipal,
		ActorClaims:      claims,
	}
	b.notifyDecision(ctx, "AssumeRoleWithWebIdentity", principal, nil)

	aud := ""
	if len(claims.Audience) > 0 {
		aud = claims.Audience[0]
	}
	provider := providerID
	if provider == "" {
		provider = claims.Issuer
	}

	reqID := uuid.NewString()
	resp := assumeRoleWithWebIdentityResponse{
		Xmlns: STSXMLNamespace,
		Result: assumeRoleWithWebIdentityResult{
			SubjectFromWebIdentityToken: subject,
			Audience:                    aud,
			AssumedRoleUser: stsAssumedRoleUser{
				Arn:           sess.AssumedRoleARN,
				AssumedRoleId: sess.AssumedRoleID,
			},
			Credentials: stsCredentialsXML{
				AccessKeyId:     sess.AccessKeyID,
				SecretAccessKey: sess.SecretAccessKey,
				SessionToken:    sealedTok,
				Expiration:      exp.UTC().Format(time.RFC3339),
			},
			Provider: provider,
		},
		ResponseMetadata: protocol.AWSResponseMetadata{RequestID: reqID},
	}
	_ = protocol.WriteAWSQueryXMLResponse(w, http.StatusOK, resp, protocol.AWSQueryXMLOptions{
		RequestID:         reqID,
		ExtendedRequestID: newSTSExtendedRequestID(),
	})
	return principal, nil
}

func (b *STSBroker) handleAssumeRole(w http.ResponseWriter, r *http.Request, params url.Values) (*CallerPrincipal, error) {
	ctx := r.Context()
	caller, err := b.resolveCaller(ctx, r)
	if err != nil {
		b.notifyDecision(ctx, "AssumeRole", nil, err)
		b.writeAuthError(w, r, err)
		return nil, err
	}

	roleARN := strings.TrimSpace(params.Get("RoleArn"))
	sessionName := strings.TrimSpace(params.Get("RoleSessionName"))
	accountID, roleName, err := parseRoleARN(roleARN, b.cfg.AccountID)
	if err != nil {
		b.notifyDecision(ctx, "AssumeRole", caller, err)
		b.writeSTSError(w, http.StatusBadRequest, "ValidationError", err.Error())
		return caller, err
	}
	if !roleSessionNameRe.MatchString(sessionName) {
		ve := errors.New("RoleSessionName must match ^[\\w+=,.@-]{2,64}$")
		b.notifyDecision(ctx, "AssumeRole", caller, ve)
		b.writeSTSError(w, http.StatusBadRequest, "ValidationError", ve.Error())
		return caller, ve
	}
	durSec, err := parseDurationSeconds(params.Get("DurationSeconds"), int(b.cfg.DefaultDuration.Seconds()))
	if err != nil {
		b.notifyDecision(ctx, "AssumeRole", caller, err)
		b.writeSTSError(w, http.StatusBadRequest, "ValidationError", err.Error())
		return caller, err
	}

	tags, err := parseSTSSessionTags(params)
	if err != nil {
		b.notifyDecision(ctx, "AssumeRole", caller, err)
		b.writeSTSError(w, http.StatusBadRequest, "ValidationError", err.Error())
		return caller, err
	}

	var targetSA string
	if b.cfg.RolePolicyMapper != nil {
		var allowed bool
		targetSA, allowed, err = b.cfg.RolePolicyMapper(ctx, roleARN, caller.ActorClaims)
		if err != nil || !allowed {
			denyErr := ErrAccessDenied
			if err != nil {
				denyErr = err
			}
			b.notifyDecision(ctx, "AssumeRole", caller, denyErr)
			b.writeSTSError(w, http.StatusForbidden, "AccessDenied", "Not authorized to perform sts:AssumeRole.")
			return caller, denyErr
		}
	}

	now := b.clock().UTC()
	exp := now.Add(time.Duration(durSec) * time.Second)

	sess, sealedTok, err := b.mintSealedSession(ctx, STSSession{
		Version:          1,
		AccountID:        accountID,
		RoleARN:          roleARN,
		AssumedRoleARN:   fmt.Sprintf("arn:aws:sts::%s:assumed-role/%s/%s", accountID, roleName, sessionName),
		RoleSessionName:  sessionName,
		FederatedSubject: caller.FederatedSubject,
		ObjectID:         caller.ObjectID,
		TenantID:         caller.TenantID,
		GCPPrincipal:     caller.GCPPrincipal,
		GCPAccessToken:   caller.GCPAccessToken(),
		TargetSA:         targetSA,
		SessionTags:      tags,
		IssuedAt:         now.Unix(),
		ExpiresAt:        exp.Unix(),
	})
	if err != nil {
		b.notifyDecision(ctx, "AssumeRole", caller, err)
		b.writeSTSError(w, http.StatusInternalServerError, "InternalFailure", "Failed to seal STS session token.")
		return caller, err
	}

	b.notifyDecision(ctx, "AssumeRole", caller, nil)

	reqID := uuid.NewString()
	resp := assumeRoleResponse{
		Xmlns: STSXMLNamespace,
		Result: assumeRoleResult{
			AssumedRoleUser: stsAssumedRoleUser{
				Arn:           sess.AssumedRoleARN,
				AssumedRoleId: sess.AssumedRoleID,
			},
			Credentials: stsCredentialsXML{
				AccessKeyId:     sess.AccessKeyID,
				SecretAccessKey: sess.SecretAccessKey,
				SessionToken:    sealedTok,
				Expiration:      exp.UTC().Format(time.RFC3339),
			},
			PackedPolicySize: 0,
		},
		ResponseMetadata: protocol.AWSResponseMetadata{RequestID: reqID},
	}
	_ = protocol.WriteAWSQueryXMLResponse(w, http.StatusOK, resp, protocol.AWSQueryXMLOptions{
		RequestID:         reqID,
		ExtendedRequestID: newSTSExtendedRequestID(),
	})
	return caller, nil
}

func (b *STSBroker) handleGetSessionToken(w http.ResponseWriter, r *http.Request, params url.Values) (*CallerPrincipal, error) {
	ctx := r.Context()
	caller, err := b.resolveCaller(ctx, r)
	if err != nil {
		b.notifyDecision(ctx, "GetSessionToken", nil, err)
		b.writeAuthError(w, r, err)
		return nil, err
	}
	durSec, err := parseDurationSeconds(params.Get("DurationSeconds"), int(b.cfg.DefaultDuration.Seconds()))
	if err != nil {
		b.notifyDecision(ctx, "GetSessionToken", caller, err)
		b.writeSTSError(w, http.StatusBadRequest, "ValidationError", err.Error())
		return caller, err
	}
	now := b.clock().UTC()
	exp := now.Add(time.Duration(durSec) * time.Second)
	acct := caller.AccountID
	if acct == "" {
		acct = b.cfg.AccountID
	}
	arn := caller.ARN
	if arn == "" {
		arn = fmt.Sprintf("arn:aws:sts::%s:assumed-role/bridge-session/%s", acct, fallbackSessionName(caller))
	}
	sess, sealedTok, err := b.mintSealedSession(ctx, STSSession{
		Version:          1,
		AccountID:        acct,
		AssumedRoleARN:   arn,
		RoleSessionName:  fallbackSessionName(caller),
		FederatedSubject: caller.FederatedSubject,
		ObjectID:         caller.ObjectID,
		TenantID:         caller.TenantID,
		GCPPrincipal:     caller.GCPPrincipal,
		GCPAccessToken:   caller.GCPAccessToken(),
		IssuedAt:         now.Unix(),
		ExpiresAt:        exp.Unix(),
	})
	if err != nil {
		b.notifyDecision(ctx, "GetSessionToken", caller, err)
		b.writeSTSError(w, http.StatusInternalServerError, "InternalFailure", "Failed to seal STS session token.")
		return caller, err
	}
	b.notifyDecision(ctx, "GetSessionToken", caller, nil)

	reqID := uuid.NewString()
	resp := getSessionTokenResponse{
		Xmlns: STSXMLNamespace,
		Result: getSessionTokenResult{
			Credentials: stsCredentialsXML{
				AccessKeyId:     sess.AccessKeyID,
				SecretAccessKey: sess.SecretAccessKey,
				SessionToken:    sealedTok,
				Expiration:      exp.UTC().Format(time.RFC3339),
			},
		},
		ResponseMetadata: protocol.AWSResponseMetadata{RequestID: reqID},
	}
	_ = protocol.WriteAWSQueryXMLResponse(w, http.StatusOK, resp, protocol.AWSQueryXMLOptions{
		RequestID:         reqID,
		ExtendedRequestID: newSTSExtendedRequestID(),
	})
	return caller, nil
}

func (b *STSBroker) handleGetCallerIdentity(w http.ResponseWriter, r *http.Request) (*CallerPrincipal, error) {
	ctx := r.Context()
	caller, err := b.resolveCaller(ctx, r)
	if err != nil {
		b.notifyDecision(ctx, "GetCallerIdentity", nil, err)
		b.writeAuthError(w, r, err)
		return nil, err
	}
	b.notifyDecision(ctx, "GetCallerIdentity", caller, nil)

	account := caller.AccountID
	if account == "" {
		account = b.cfg.AccountID
	}
	arn := caller.ARN
	if arn == "" {
		arn = fmt.Sprintf("arn:aws:sts::%s:assumed-role/gcp-bridge/%s", account, fallbackSessionName(caller))
	}
	userID := caller.UserID
	if userID == "" {
		userID = "AROA" + strings.Repeat("A", 17) + ":" + fallbackSessionName(caller)
	}

	reqID := uuid.NewString()
	resp := getCallerIdentityResponse{
		Xmlns: STSXMLNamespace,
		Result: getCallerIdentityResult{
			Arn:     arn,
			UserId:  userID,
			Account: account,
		},
		ResponseMetadata: protocol.AWSResponseMetadata{RequestID: reqID},
	}
	_ = protocol.WriteAWSQueryXMLResponse(w, http.StatusOK, resp, protocol.AWSQueryXMLOptions{
		RequestID:         reqID,
		ExtendedRequestID: newSTSExtendedRequestID(),
	})
	return caller, nil
}

func (b *STSBroker) resolveCaller(ctx context.Context, r *http.Request) (*CallerPrincipal, error) {
	if p, ok := PrincipalFromContext(ctx); ok {
		return p, nil
	}
	if b.cfg.Authenticator != nil {
		p, _, err := b.cfg.Authenticator.Authenticate(ctx, r)
		return p, err
	}
	if b.cfg.Mode == AuthModeWorkloadPassthrough {
		p := &CallerPrincipal{
			AuthMode:        AuthModeWorkloadPassthrough,
			AuthMethod:      AuthMethodWorkloadPassthrough,
			ActorVerified:   false,
			Cloud:           CloudAWS,
			AccountID:       b.cfg.AccountID,
			GCPIdentityType: GCPIdentityWorkloadADC,
		}
		if r != nil {
			rawActor, err := extractActorTokenHeader(r.Header)
			if err != nil {
				return nil, err
			}
			if rawActor != "" {
				if err := verifyAndApplyActorToken(ctx, b.cfg.JWKSVerifier, p, rawActor); err != nil {
					return nil, err
				}
			}
		}
		return p, nil
	}
	return nil, ErrInvalidClientTokenId
}

func (b *STSBroker) mintSealedSession(ctx context.Context, sess STSSession) (STSSession, string, error) {
	akid, err := generateASIAKeyID()
	if err != nil {
		return STSSession{}, "", err
	}
	sk, err := generateSecretAccessKey()
	if err != nil {
		return STSSession{}, "", err
	}
	arID, err := generateAssumedRoleID(sess.RoleSessionName)
	if err != nil {
		return STSSession{}, "", err
	}
	sess.AccessKeyID = akid
	sess.SecretAccessKey = sk
	sess.AssumedRoleID = arID

	raw, err := json.Marshal(sess)
	if err != nil {
		return STSSession{}, "", err
	}
	defer clear(raw)

	sealed, err := b.cfg.Sealer.Seal(ctx, raw, stsSessionAAD)
	if err != nil {
		return STSSession{}, "", err
	}
	return sess, sealed, nil
}

func (b *STSBroker) writeAuthError(w http.ResponseWriter, r *http.Request, err error) {
	ae := AsAuthError(err)
	code := ae.AWSCode
	status := ae.HTTPStatus
	if errors.Is(err, ErrExpiredToken) {
		code = "ExpiredToken"
		status = http.StatusForbidden
	}
	if status == 0 {
		status = http.StatusForbidden
	}
	b.writeSTSError(w, status, code, AppendLoopbackAuthHint(r, ae.Message))
}

func (b *STSBroker) writeSTSError(w http.ResponseWriter, status int, code, msg string) {
	origin := errmap.OriginBridgeAuth
	switch code {
	case "MalformedQueryString", "InvalidAction", "ValidationError":
		origin = errmap.OriginBridgeValidation
	case "InternalFailure":
		origin = errmap.OriginBridgeInternal
	default:
		if status >= 500 {
			origin = errmap.OriginBridgeInternal
		}
	}
	errmap.SetOriginHeader(w.Header(), origin)

	reqID := uuid.NewString()
	errType := "Sender"
	if status >= 500 {
		errType = "Receiver"
	}
	env := protocol.AWSQueryErrorEnvelope{
		Xmlns: STSXMLNamespace,
		Error: protocol.AWSQueryErrorEntry{
			Type:    errType,
			Code:    code,
			Message: msg,
		},
		RequestID: reqID,
	}
	_ = protocol.WriteAWSQueryXMLResponse(w, status, env, protocol.AWSQueryXMLOptions{
		RequestID:         reqID,
		ExtendedRequestID: newSTSExtendedRequestID(),
	})
}

func parseQueryOrFormParams(r *http.Request) (url.Values, error) {
	vals := url.Values{}
	var qVals url.Values
	if r.URL != nil {
		qVals = r.URL.Query()
		for k, vs := range qVals {
			vals[k] = append(vals[k], vs...)
		}
	}
	qAction, err := singleNonEmptySTSParam(qVals, "Action")
	if err != nil {
		return nil, err
	}
	qVersion, err := singleNonEmptySTSParam(qVals, "Version")
	if err != nil {
		return nil, err
	}

	var formAction, formVersion string
	if r.Method == http.MethodPost && r.Body != nil {
		if isFormURLEncodedOrEmpty(r.Header.Get("Content-Type")) {
			raw, err := io.ReadAll(io.LimitReader(r.Body, protocol.MaxQueryFormBytes+1))
			if err != nil {
				return nil, err
			}
			if int64(len(raw)) > protocol.MaxQueryFormBytes {
				return nil, protocol.ErrQueryFormTooLarge
			}
			_ = r.Body.Close()
			r.Body = io.NopCloser(bytes.NewReader(raw))
			r.GetBody = func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(raw)), nil
			}
			formVals, err := url.ParseQuery(string(raw))
			if err != nil {
				return nil, err
			}
			formAction, err = singleNonEmptySTSParam(formVals, "Action")
			if err != nil {
				return nil, err
			}
			formVersion, err = singleNonEmptySTSParam(formVals, "Version")
			if err != nil {
				return nil, err
			}
			if qAction != "" && formAction != "" && qAction != formAction {
				return nil, protocol.ErrConflictingQueryParams
			}
			if qVersion != "" && formVersion != "" && qVersion != formVersion {
				return nil, protocol.ErrConflictingQueryParams
			}
			for k, vs := range formVals {
				if k == "Action" || k == "Version" {
					continue
				}
				vals[k] = vs
			}
		}
	}

	action := qAction
	if action == "" {
		action = formAction
	}
	if action != "" {
		vals.Set("Action", action)
	}
	version := qVersion
	if version == "" {
		version = formVersion
	}
	if version != "" {
		vals.Set("Version", version)
	}
	return vals, nil
}

func singleNonEmptySTSParam(vals url.Values, key string) (string, error) {
	var found string
	for _, v := range vals[key] {
		if v == "" {
			continue
		}
		if found != "" && found != v {
			return "", protocol.ErrConflictingQueryParams
		}
		found = v
	}
	return found, nil
}

func isFormURLEncodedOrEmpty(rawCT string) bool {
	rawCT = strings.TrimSpace(rawCT)
	if rawCT == "" {
		return true
	}
	mt, _, err := mime.ParseMediaType(rawCT)
	if err == nil {
		return strings.EqualFold(strings.TrimSpace(mt), "application/x-www-form-urlencoded")
	}
	if semi := strings.IndexByte(rawCT, ';'); semi >= 0 {
		rawCT = rawCT[:semi]
	}
	return strings.EqualFold(strings.TrimSpace(rawCT), "application/x-www-form-urlencoded")
}

func parseRoleARN(roleARN, defaultAccount string) (accountID, roleName string, err error) {
	// Format: arn:aws[-cn|-us-gov]:iam::<12-digit-account>:role/[path/]roleName
	if !strings.HasPrefix(roleARN, "arn:") {
		return "", "", fmt.Errorf("invalid RoleArn %q", roleARN)
	}
	parts := strings.SplitN(roleARN, ":", 6)
	if len(parts) != 6 || parts[2] != "iam" {
		return "", "", fmt.Errorf("invalid RoleArn %q", roleARN)
	}
	accountID = parts[4]
	if accountID == "" {
		accountID = defaultAccount
	}
	if !stsAccountIDDigits.MatchString(accountID) {
		return "", "", fmt.Errorf("invalid account ID in RoleArn %q", roleARN)
	}
	res := parts[5]
	if !strings.HasPrefix(res, "role/") || len(res) <= len("role/") {
		return "", "", fmt.Errorf("RoleArn must reference role/<name>: %q", roleARN)
	}
	// AWS assumed-role ARN uses the final path component as role name.
	namePart := res[len("role/"):]
	if idx := strings.LastIndex(namePart, "/"); idx >= 0 {
		namePart = namePart[idx+1:]
	}
	if namePart == "" {
		return "", "", fmt.Errorf("empty role name in RoleArn %q", roleARN)
	}
	return accountID, namePart, nil
}

func parseDurationSeconds(raw string, def int) (int, error) {
	if strings.TrimSpace(raw) == "" {
		return def, nil
	}
	n, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || n < minSTSDurationSeconds || n > maxSTSDurationSeconds {
		return 0, fmt.Errorf("DurationSeconds must be between %d and %d", minSTSDurationSeconds, maxSTSDurationSeconds)
	}
	return n, nil
}

func parseSTSSessionTags(params url.Values) (map[string]string, error) {
	var tags map[string]string
	for i := 1; i <= maxSTSSessionTags+1; i++ {
		kKey := fmt.Sprintf("Tags.member.%d.Key", i)
		vKey := fmt.Sprintf("Tags.member.%d.Value", i)
		kVal, hasK := params[kKey]
		vVal, hasV := params[vKey]
		if !hasK && !hasV {
			break
		}
		if i > maxSTSSessionTags {
			return nil, fmt.Errorf("exceeded maximum of %d session tags", maxSTSSessionTags)
		}
		if !hasK || len(kVal) == 0 || strings.TrimSpace(kVal[0]) == "" {
			return nil, fmt.Errorf("missing tag key at index %d", i)
		}
		if tags == nil {
			tags = make(map[string]string)
		}
		val := ""
		if hasV && len(vVal) > 0 {
			val = vVal[0]
		}
		tags[kVal[0]] = val
	}
	return tags, nil
}

var awsBase32 = base32.StdEncoding.WithPadding(base32.NoPadding)

func generateASIAKeyID() (string, error) {
	var b [10]byte // 10 bytes => 16 base32 chars => "ASIA" + 16 = 20 chars
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "ASIA" + awsBase32.EncodeToString(b[:]), nil
}

func generateSecretAccessKey() (string, error) {
	var b [30]byte // 30 bytes => 40 standard base64 chars
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(b[:]), nil
}

func generateAssumedRoleID(sessionName string) (string, error) {
	var b [11]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	enc := awsBase32.EncodeToString(b[:])[:17]
	return "AROA" + enc + ":" + sessionName, nil
}

func newSTSExtendedRequestID() string {
	var b [36]byte
	_, _ = rand.Read(b[:])
	return base64.StdEncoding.EncodeToString(b[:])
}

func fallbackSessionName(p *CallerPrincipal) string {
	if p == nil {
		return "workload"
	}
	if p.RoleSessionName != "" {
		return p.RoleSessionName
	}
	if p.FederatedSubject != "" {
		return p.FederatedSubject
	}
	if p.AccessKeyID != "" {
		return p.AccessKeyID
	}
	return "workload"
}

func formatPoolPrincipal(poolID, kind, subject string) string {
	p := strings.Trim(strings.TrimSpace(poolID), "/")
	if strings.HasPrefix(p, "principal://") {
		return p + "/subject/" + subject
	}
	if strings.HasPrefix(p, "iam.googleapis.com/") {
		return "principal://" + p + "/subject/" + subject
	}
	if strings.Contains(p, kind+"/") {
		return "principal://iam.googleapis.com/" + p + "/subject/" + subject
	}
	return "principal://iam.googleapis.com/locations/global/" + kind + "/" + p + "/subject/" + subject
}

// AWS STS XML wire response types (matching live AWS STS 2011-06-15).
type stsCredentialsXML struct {
	AccessKeyId     string `xml:"AccessKeyId"`
	SecretAccessKey string `xml:"SecretAccessKey"`
	SessionToken    string `xml:"SessionToken"`
	Expiration      string `xml:"Expiration"`
}

type stsAssumedRoleUser struct {
	Arn           string `xml:"Arn"`
	AssumedRoleId string `xml:"AssumedRoleId"`
}

type assumeRoleWithWebIdentityResponse struct {
	XMLName          xml.Name                        `xml:"AssumeRoleWithWebIdentityResponse"`
	Xmlns            string                          `xml:"xmlns,attr"`
	Result           assumeRoleWithWebIdentityResult `xml:"AssumeRoleWithWebIdentityResult"`
	ResponseMetadata protocol.AWSResponseMetadata    `xml:"ResponseMetadata"`
}

type assumeRoleWithWebIdentityResult struct {
	SubjectFromWebIdentityToken string             `xml:"SubjectFromWebIdentityToken"`
	Audience                    string             `xml:"Audience,omitempty"`
	AssumedRoleUser             stsAssumedRoleUser `xml:"AssumedRoleUser"`
	Credentials                 stsCredentialsXML  `xml:"Credentials"`
	Provider                    string             `xml:"Provider,omitempty"`
}

type assumeRoleResponse struct {
	XMLName          xml.Name                     `xml:"AssumeRoleResponse"`
	Xmlns            string                       `xml:"xmlns,attr"`
	Result           assumeRoleResult             `xml:"AssumeRoleResult"`
	ResponseMetadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
}

type assumeRoleResult struct {
	AssumedRoleUser  stsAssumedRoleUser `xml:"AssumedRoleUser"`
	Credentials      stsCredentialsXML  `xml:"Credentials"`
	PackedPolicySize int                `xml:"PackedPolicySize"`
}

type getSessionTokenResponse struct {
	XMLName          xml.Name                     `xml:"GetSessionTokenResponse"`
	Xmlns            string                       `xml:"xmlns,attr"`
	Result           getSessionTokenResult        `xml:"GetSessionTokenResult"`
	ResponseMetadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
}

type getSessionTokenResult struct {
	Credentials stsCredentialsXML `xml:"Credentials"`
}

type getCallerIdentityResponse struct {
	XMLName          xml.Name                     `xml:"GetCallerIdentityResponse"`
	Xmlns            string                       `xml:"xmlns,attr"`
	Result           getCallerIdentityResult      `xml:"GetCallerIdentityResult"`
	ResponseMetadata protocol.AWSResponseMetadata `xml:"ResponseMetadata"`
}

type getCallerIdentityResult struct {
	Arn     string `xml:"Arn"`
	UserId  string `xml:"UserId"`
	Account string `xml:"Account"`
}
