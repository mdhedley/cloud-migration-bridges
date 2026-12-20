package auth

import (
	"context"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

// HeaderBridgeActorToken is the optional verified OIDC actor assertion header
// propagated by Stage 2 SDKs or sidecar callers for human/user attribution.
const HeaderBridgeActorToken = "X-Bridge-Actor-Token"

// OnAuthDecisionFunc is an observer callback invoked on BOTH ALLOW and DENY
// decisions so bridgecore/audit can record non-repudiable Layer 4 events
// without introducing an import cycle between auth and audit.
type OnAuthDecisionFunc func(ctx context.Context, r *http.Request, principal *CallerPrincipal, err error)

// AuthenticatorConfig configures the unified 3-mode Authenticator.
type AuthenticatorConfig struct {
	Mode                AuthMode
	AccountID           string
	AzureAccountName    string
	WorkloadPrincipal   string // Optional explicit workload SA email in WORKLOAD_PASSTHROUGH
	WorkforcePoolID     string
	WorkloadPoolID      string
	AllowActorTokenOnly bool
	TrustForwardedHost  bool           // Opt-in: allow X-Bridge-Forwarded-Host fallback in SigV4Verifier (default: false)
	TrustedProxyCIDRs   []netip.Prefix // Reverse proxy CIDRs trusted for X-Forwarded-For/Proto in SAS checks
	JWKSVerifier        *JWKSVerifier
	TokenExchanger      TokenExchanger
	SigV4Verifier       *SigV4Verifier
	Sealer              Sealer
	UDKDeriver          UDKKeyDeriver
	SecretProvider      SecretVerifierProvider
	Impersonator        ServiceAccountImpersonator
	OnAuthDecision      OnAuthDecisionFunc
	Clock               func() time.Time
}

// Authenticator enforces AUTH_MODE (FEDERATED_PRINCIPAL, VERIFIED_HMAC_MAPPING,
// or WORKLOAD_PASSTHROUGH), verifies optional X-Bridge-Actor-Token fail-closed,
// and injects per-principal GCP bearer tokens into request context.
type Authenticator struct {
	cfg   AuthenticatorConfig
	sigv4 *SigV4Verifier
	clock func() time.Time
}

// NewAuthenticator validates cfg and returns an Authenticator.
func NewAuthenticator(cfg AuthenticatorConfig) (*Authenticator, error) {
	if cfg.Mode == "" {
		cfg.Mode = AuthModeFederatedPrincipal
	}
	if !cfg.Mode.Valid() {
		return nil, ErrInvalidAuthMode
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}

	sigv4 := cfg.SigV4Verifier
	if sigv4 == nil && (cfg.Sealer != nil || cfg.SecretProvider != nil) {
		var err error
		sigv4, err = NewSigV4Verifier(SigV4Config{
			Resolver: &CompositeSigV4Resolver{
				Sealer:  cfg.Sealer,
				Secrets: cfg.SecretProvider,
				Clock:   clock,
			},
			Clock:              clock,
			TrustForwardedHost: cfg.TrustForwardedHost,
		})
		if err != nil {
			return nil, err
		}
	}

	return &Authenticator{
		cfg:   cfg,
		sigv4: sigv4,
		clock: clock,
	}, nil
}

// Mode returns the configured AuthMode.
func (a *Authenticator) Mode() AuthMode {
	return a.cfg.Mode
}

// Authenticate authenticates r according to the configured AuthMode and returns
// the resolved *CallerPrincipal and optional *StreamingSigV4Verifier.
func (a *Authenticator) Authenticate(ctx context.Context, r *http.Request) (*CallerPrincipal, *StreamingSigV4Verifier, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if r == nil {
		return nil, nil, ErrUnauthenticated
	}
	// Reject multiple Authorization headers in ALL auth modes (defeats header smuggling).
	if _, err := ExtractSingleAuthorizationHeader(r.Header); err != nil {
		return nil, nil, err
	}

	var (
		principal *CallerPrincipal
		streaming *StreamingSigV4Verifier
		err       error
	)

	switch a.cfg.Mode {
	case AuthModeWorkloadPassthrough:
		if IsUserDelegationSASRequest(r) && a.cfg.UDKDeriver != nil {
			sasP, sasErr := VerifyUserDelegationSASWithTrustedProxies(ctx, r, a.cfg.AzureAccountName, a.cfg.UDKDeriver, a.clock, a.cfg.TrustedProxyCIDRs)
			if sasErr != nil {
				return nil, nil, sasErr
			}
			principal = &CallerPrincipal{
				AuthMode:         AuthModeWorkloadPassthrough,
				AuthMethod:       AuthMethodAzureUserDelegationSAS,
				ActorVerified:    true,
				Cloud:            CloudAzure,
				FederatedSubject: sasP.SignedOid,
				ObjectID:         sasP.SignedOid,
				TenantID:         sasP.SignedTid,
				SASPermissions:   sasP.Permissions,
				GCPIdentityType:  GCPIdentityWorkloadADC,
				GCPPrincipal:     a.cfg.WorkloadPrincipal,
			}
			break
		}
		principal = &CallerPrincipal{
			AuthMode:        AuthModeWorkloadPassthrough,
			AuthMethod:      AuthMethodWorkloadPassthrough,
			ActorVerified:   false,
			Cloud:           inferCloud(r),
			AccountID:       a.cfg.AccountID,
			GCPIdentityType: GCPIdentityWorkloadADC,
			GCPPrincipal:    a.cfg.WorkloadPrincipal,
		}

	case AuthModeFederatedPrincipal:
		principal, streaming, err = a.authenticateFederated(ctx, r)
		if err != nil {
			return nil, nil, err
		}

	case AuthModeVerifiedHMACMapping:
		principal, streaming, err = a.authenticateVerifiedHMAC(ctx, r)
		if err != nil {
			return nil, nil, err
		}

	default:
		return nil, nil, ErrInvalidAuthMode
	}

	// Verify X-Bridge-Actor-Token whenever present (FAIL-CLOSED in ALL modes!).
	rawActor, err := extractActorTokenHeader(r.Header)
	if err != nil {
		return nil, nil, err
	}
	if rawActor != "" {
		if err := a.applyActorToken(ctx, principal, rawActor); err != nil {
			return nil, nil, err
		}
	}

	return principal, streaming, nil
}

func extractActorTokenHeader(h http.Header) (string, error) {
	vals := h.Values(HeaderBridgeActorToken)
	if len(vals) == 0 {
		return "", nil
	}
	var token string
	for _, v := range vals {
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			continue
		}
		if token != "" && token != trimmed {
			return "", ErrInvalidActorToken
		}
		token = trimmed
	}
	return token, nil
}

// ExtractSingleAuthorizationHeader returns the single trimmed Authorization
// header value from h, failing closed with ErrIncompleteSignature if multiple
// non-empty Authorization headers are present (defeating multi-header smuggling).
func ExtractSingleAuthorizationHeader(h http.Header) (string, error) {
	if h == nil {
		return "", nil
	}
	vals := h.Values("Authorization")
	if len(vals) == 0 {
		return "", nil
	}
	var found string
	for _, v := range vals {
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			continue
		}
		if found != "" {
			return "", ErrIncompleteSignature
		}
		found = trimmed
	}
	return found, nil
}

func (a *Authenticator) authenticateFederated(ctx context.Context, r *http.Request) (*CallerPrincipal, *StreamingSigV4Verifier, error) {
	// 1. Authorization: Bearer <JWT> (Azure Entra ID / OIDC) or Cosmos RBAC type=aad&ver=1.0&sig=<JWT>
	authHdr, err := ExtractSingleAuthorizationHeader(r.Header)
	if err != nil {
		return nil, nil, err
	}
	if rawJWT, ok := extractFederatedJWT(authHdr); ok {
		if a.cfg.JWKSVerifier == nil {
			return nil, nil, ErrInvalidIdentityToken
		}
		claims, err := a.cfg.JWKSVerifier.Verify(ctx, rawJWT)
		if err != nil {
			return nil, nil, err
		}
		sub := claims.PrimarySubject()
		gcpPrincipal := ""
		gcpIDType := GCPIdentityWorkforceFederation
		if a.cfg.WorkforcePoolID != "" && sub != "" {
			gcpPrincipal = formatPoolPrincipal(a.cfg.WorkforcePoolID, "workforcePools", sub)
		} else if a.cfg.WorkloadPoolID != "" && sub != "" {
			gcpPrincipal = formatPoolPrincipal(a.cfg.WorkloadPoolID, "workloadIdentityPools", sub)
			gcpIDType = GCPIdentityWorkloadFederation
		}

		p := &CallerPrincipal{
			AuthMode:         AuthModeFederatedPrincipal,
			AuthMethod:       AuthMethodAzureBearerJWT,
			ActorVerified:    true,
			Cloud:            CloudAzure,
			FederatedSubject: sub,
			ObjectID:         claims.ObjectID,
			TenantID:         claims.TenantID,
			GCPIdentityType:  gcpIDType,
			GCPPrincipal:     gcpPrincipal,
			TokenAuthMode:    claims.AuthMode,
			ActorClaims:      claims,
		}
		if a.cfg.TokenExchanger != nil {
			exchanged, err := a.cfg.TokenExchanger.ExchangeToken(ctx, TokenExchangeRequest{
				SubjectToken:  rawJWT,
				SubjectExpiry: claims.ExpiresAt,
			})
			if err != nil {
				return nil, nil, err
			}
			p.SetGCPAccessToken(exchanged.AccessToken, exchanged.ExpiresAt)
			if exchanged.Principal != "" {
				p.GCPPrincipal = exchanged.Principal
			}
		}
		return p, nil, nil
	}

	// 2. AWS SigV4 (header or presigned URL with sealed ASIA... X-Amz-Security-Token)
	if IsSigV4Request(r) {
		if a.sigv4 == nil {
			return nil, nil, ErrInvalidClientTokenId
		}
		res, err := a.sigv4.VerifyRequest(ctx, r)
		if err != nil {
			return nil, nil, err
		}
		if res.Credential.Session == nil {
			// FEDERATED_PRINCIPAL requires an STS-brokered sealed session, not static AKIA.
			return nil, nil, ErrInvalidClientTokenId
		}
		sess := res.Credential.Session
		p := &CallerPrincipal{
			AuthMode:         AuthModeFederatedPrincipal,
			AuthMethod:       AuthMethodAWSSigV4STS,
			ActorVerified:    sess.FederatedSubject != "",
			Cloud:            CloudAWS,
			AccountID:        sess.AccountID,
			ARN:              sess.AssumedRoleARN,
			UserID:           sess.AssumedRoleID,
			AccessKeyID:      sess.AccessKeyID,
			FederatedSubject: sess.FederatedSubject,
			ObjectID:         sess.ObjectID,
			TenantID:         sess.TenantID,
			RoleSessionName:  sess.RoleSessionName,
			SessionTags:      sess.SessionTags,
			GCPIdentityType:  GCPIdentityWorkforceFederation,
			GCPPrincipal:     sess.GCPPrincipal,
		}
		if sess.GCPAccessToken != "" {
			p.SetGCPAccessToken(sess.GCPAccessToken, time.Unix(sess.ExpiresAt, 0).UTC())
		} else if sess.TargetSA != "" && a.cfg.Impersonator != nil {
			tok, err := a.cfg.Impersonator.GenerateAccessToken(ctx, ImpersonateRequest{
				TargetServiceAccount: sess.TargetSA,
			})
			if err != nil {
				return nil, nil, err
			}
			p.GCPIdentityType = GCPIdentitySAImpersonation
			p.GCPPrincipal = sess.TargetSA
			p.SetGCPAccessToken(tok.AccessToken, tok.ExpiresAt)
		}
		return p, res.Streaming, nil
	}

	// 3. Azure User-Delegation SAS (?sig=...&skoid=...)
	if IsUserDelegationSASRequest(r) {
		sasP, err := VerifyUserDelegationSASWithTrustedProxies(ctx, r, a.cfg.AzureAccountName, a.cfg.UDKDeriver, a.clock, a.cfg.TrustedProxyCIDRs)
		if err != nil {
			return nil, nil, err
		}
		gcpPrincipal := ""
		if a.cfg.WorkforcePoolID != "" {
			gcpPrincipal = formatPoolPrincipal(a.cfg.WorkforcePoolID, "workforcePools", sasP.SignedOid)
		}
		p := &CallerPrincipal{
			AuthMode:         AuthModeFederatedPrincipal,
			AuthMethod:       AuthMethodAzureUserDelegationSAS,
			ActorVerified:    true,
			Cloud:            CloudAzure,
			FederatedSubject: sasP.SignedOid,
			ObjectID:         sasP.SignedOid,
			TenantID:         sasP.SignedTid,
			SASPermissions:   sasP.Permissions,
			GCPIdentityType:  GCPIdentityWorkforceFederation,
			GCPPrincipal:     gcpPrincipal,
		}
		return p, nil, nil
	}

	// 4. Optional X-Bridge-Actor-Token-only mode on authenticated workload pools.
	if a.cfg.AllowActorTokenOnly {
		actorTok, err := extractActorTokenHeader(r.Header)
		if err != nil {
			return nil, nil, err
		}
		if actorTok != "" {
			return &CallerPrincipal{
				AuthMode:        AuthModeFederatedPrincipal,
				AuthMethod:      AuthMethodActorToken,
				Cloud:           inferCloud(r),
				AccountID:       a.cfg.AccountID,
				GCPIdentityType: GCPIdentityWorkloadFederation,
			}, nil, nil
		}
	}

	return nil, nil, ErrUnauthenticated
}

func (a *Authenticator) authenticateVerifiedHMAC(ctx context.Context, r *http.Request) (*CallerPrincipal, *StreamingSigV4Verifier, error) {
	// 1. Static AWS SigV4 (AKIA... or sealed ASIA...)
	if IsSigV4Request(r) {
		if a.sigv4 == nil {
			return nil, nil, ErrInvalidClientTokenId
		}
		res, err := a.sigv4.VerifyRequest(ctx, r)
		if err != nil {
			return nil, nil, err
		}
		if res.Credential.Session != nil {
			sess := res.Credential.Session
			p := &CallerPrincipal{
				AuthMode:         AuthModeVerifiedHMACMapping,
				AuthMethod:       AuthMethodAWSSigV4STS,
				ActorVerified:    sess.FederatedSubject != "",
				Cloud:            CloudAWS,
				AccountID:        sess.AccountID,
				ARN:              sess.AssumedRoleARN,
				UserID:           sess.AssumedRoleID,
				AccessKeyID:      sess.AccessKeyID,
				FederatedSubject: sess.FederatedSubject,
				ObjectID:         sess.ObjectID,
				TenantID:         sess.TenantID,
				RoleSessionName:  sess.RoleSessionName,
				SessionTags:      sess.SessionTags,
				GCPIdentityType:  GCPIdentitySAImpersonation,
				GCPPrincipal:     sess.GCPPrincipal,
			}
			if sess.GCPAccessToken != "" {
				p.SetGCPAccessToken(sess.GCPAccessToken, time.Unix(sess.ExpiresAt, 0).UTC())
			} else if sess.TargetSA != "" && a.cfg.Impersonator != nil {
				tok, err := a.cfg.Impersonator.GenerateAccessToken(ctx, ImpersonateRequest{
					TargetServiceAccount: sess.TargetSA,
				})
				if err != nil {
					return nil, nil, err
				}
				p.GCPIdentityType = GCPIdentitySAImpersonation
				p.GCPPrincipal = sess.TargetSA
				p.SetGCPAccessToken(tok.AccessToken, tok.ExpiresAt)
			}
			return p, res.Streaming, nil
		}
		rec := res.Credential.HMACRecord
		if rec == nil {
			return nil, nil, ErrInvalidClientTokenId
		}
		p, err := a.buildImpersonatedPrincipal(ctx, AuthMethodAWSSigV4Static, CloudAWS, rec)
		if err != nil {
			return nil, nil, err
		}
		p.AccessKeyID = rec.KeyID
		p.AccountID = a.cfg.AccountID
		return p, res.Streaming, nil
	}

	authHdr, err := ExtractSingleAuthorizationHeader(r.Header)
	if err != nil {
		return nil, nil, err
	}

	// 2. Azure Storage SharedKey / SharedKeyLite
	if strings.HasPrefix(authHdr, "SharedKey ") || strings.HasPrefix(authHdr, "SharedKeyLite ") {
		rec, err := VerifyAzureSharedKey(ctx, r, a.cfg.SecretProvider, 15*time.Minute, a.clock)
		if err != nil {
			return nil, nil, err
		}
		p, err := a.buildImpersonatedPrincipal(ctx, AuthMethodAzureSharedKey, CloudAzure, rec)
		return p, nil, err
	}

	// 3. Azure Service Bus / Event Hubs SharedAccessSignature or Event Grid aeg-sas-token
	if strings.HasPrefix(authHdr, "SharedAccessSignature ") || r.Header.Get("aeg-sas-token") != "" {
		tokHdr := authHdr
		if tokHdr == "" {
			tokHdr = r.Header.Get("aeg-sas-token")
		}
		rec, err := VerifyAzureSharedAccessSignature(ctx, tokHdr, a.cfg.SecretProvider, a.clock)
		if err != nil {
			return nil, nil, err
		}
		p, err := a.buildImpersonatedPrincipal(ctx, AuthMethodAzureSAS, CloudAzure, rec)
		return p, nil, err
	}

	// 4. Azure Cosmos DB Master Key
	if strings.Contains(strings.ToLower(authHdr), "type=master") || strings.Contains(strings.ToLower(authHdr), "type%3dmaster") {
		rec, err := VerifyCosmosMasterKey(ctx, r, a.cfg.AzureAccountName, a.cfg.SecretProvider, 15*time.Minute, a.clock)
		if err != nil {
			return nil, nil, err
		}
		p, err := a.buildImpersonatedPrincipal(ctx, AuthMethodAPIKey, CloudAzure, rec)
		return p, nil, err
	}

	// 5. Event Grid / Azure OpenAI / API Key (aeg-sas-key, api-key)
	if apiKey := strings.TrimSpace(r.Header.Get("aeg-sas-key")); apiKey != "" {
		rec, err := verifyAPIKeyWithClock(ctx, "aeg-sas-key", apiKey, a.cfg.SecretProvider, a.clock)
		if err != nil {
			return nil, nil, err
		}
		p, err := a.buildImpersonatedPrincipal(ctx, AuthMethodAPIKey, CloudAzure, rec)
		return p, nil, err
	}
	if apiKey := strings.TrimSpace(r.Header.Get("api-key")); apiKey != "" {
		rec, err := verifyAPIKeyWithClock(ctx, "api-key", apiKey, a.cfg.SecretProvider, a.clock)
		if err != nil {
			return nil, nil, err
		}
		p, err := a.buildImpersonatedPrincipal(ctx, AuthMethodAPIKey, CloudAzure, rec)
		return p, nil, err
	}

	// 6. Azure Storage Account / Service SAS (?sv=...&sig=...)
	if IsAzureSASRequest(r) {
		sasP, rec, err := VerifyAccountOrServiceSASWithTrustedProxies(ctx, r, a.cfg.AzureAccountName, a.cfg.SecretProvider, a.clock, a.cfg.TrustedProxyCIDRs)
		if err != nil {
			return nil, nil, err
		}
		p, err := a.buildImpersonatedPrincipal(ctx, AuthMethodAzureSAS, CloudAzure, rec)
		if err != nil {
			return nil, nil, err
		}
		p.SASPermissions = sasP.Permissions
		return p, nil, nil
	}

	return nil, nil, ErrUnauthenticated
}

func (a *Authenticator) buildImpersonatedPrincipal(ctx context.Context, method AuthMethod, cloud Cloud, rec *HMACKeyRecord) (*CallerPrincipal, error) {
	p := &CallerPrincipal{
		AuthMode:        AuthModeVerifiedHMACMapping,
		AuthMethod:      method,
		ActorVerified:   true,
		Cloud:           cloud,
		AccessKeyID:     rec.KeyID,
		GCPIdentityType: GCPIdentitySAImpersonation,
		GCPPrincipal:    rec.TargetServiceAccount,
	}
	if rec.PrincipalLabel != "" {
		p.FederatedSubject = rec.PrincipalLabel
	}
	if rec.TargetServiceAccount != "" {
		p.DelegationChain = []string{rec.TargetServiceAccount}
		if a.cfg.Impersonator != nil {
			tok, err := a.cfg.Impersonator.GenerateAccessToken(ctx, ImpersonateRequest{
				TargetServiceAccount: rec.TargetServiceAccount,
			})
			if err != nil {
				return nil, err
			}
			p.SetGCPAccessToken(tok.AccessToken, tok.ExpiresAt)
		}
	}
	return p, nil
}

func (a *Authenticator) applyActorToken(ctx context.Context, p *CallerPrincipal, raw string) error {
	return verifyAndApplyActorToken(ctx, a.cfg.JWKSVerifier, p, raw)
}

func verifyAndApplyActorToken(ctx context.Context, verifier *JWKSVerifier, p *CallerPrincipal, raw string) error {
	if verifier == nil {
		return ErrInvalidActorToken
	}
	if tok, isBearer := ParseBearerToken(raw); isBearer {
		raw = tok
	}
	if strings.TrimSpace(raw) == "" {
		return ErrInvalidActorToken
	}
	claims, err := verifier.Verify(ctx, raw)
	if err != nil {
		return newAuthError(ErrInvalidActorToken, errmap.KindUnauthenticated, http.StatusUnauthorized, "InvalidClientTokenId", "AuthenticationFailed", "X-Bridge-Actor-Token verification failed: "+err.Error())
	}
	if p != nil {
		p.ActorVerified = true
		if sub := claims.PrimarySubject(); sub != "" {
			p.FederatedSubject = sub
		}
		if claims.ObjectID != "" {
			p.ObjectID = claims.ObjectID
		}
		if claims.TenantID != "" {
			p.TenantID = claims.TenantID
		}
		p.ActorClaims = claims
	}
	return nil
}

// Middleware returns an HTTP middleware that authenticates every request,
// fires OnAuthDecision on ALLOW and DENY, injects CallerPrincipal,
// gcpclient.WithBearerToken, and optional StreamingSigV4Verifier into ctx, and
// writes protocol-accurate wire errors on denial.
func (a *Authenticator) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		principal, streaming, err := a.Authenticate(ctx, r)
		if a.cfg.OnAuthDecision != nil {
			a.cfg.OnAuthDecision(ctx, r, principal, err)
		}
		if err != nil {
			cls, ok := protocol.ClassificationFromContext(ctx)
			if !ok {
				cls, _ = protocol.Classify(r)
			}
			_ = WriteAuthError(w, r, cls, err)
			return
		}

		ctx = ContextWithPrincipal(ctx, principal)
		if tok := principal.GCPAccessToken(); tok != "" {
			ctx = gcpclient.WithBearerToken(ctx, tok)
		}
		if streaming != nil {
			ctx = ContextWithStreamingSigV4(ctx, streaming)
		}
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

const loopbackAuthHint = "Hint (127.0.0.1 loopback dev): for local testing without OIDC/STS, set AUTH_MODE=WORKLOAD_PASSTHROUGH (and AUTO_PROVISION_DEV=true for local DDL); see examples/quickstart-dynamodb/ or examples/quickstart-cosmos/."

// AppendLoopbackAuthHint appends a concise single-line 127.0.0.1 local-dev
// remediation hint to msg when r originates strictly from a loopback RemoteAddr.
func AppendLoopbackAuthHint(r *http.Request, msg string) string {
	if !IsLoopbackRequest(r) {
		return msg
	}
	if strings.Contains(msg, "AUTH_MODE=WORKLOAD_PASSTHROUGH") {
		return msg
	}
	if strings.TrimSpace(msg) == "" {
		return loopbackAuthHint
	}
	return msg + " " + loopbackAuthHint
}

// WriteAuthError writes an authentication error onto w in the exact wire format
// of cls (AWS JSON, AWS Query/XML, S3 REST-XML, Azure Storage XML/Cosmos/JSON).
func WriteAuthError(w http.ResponseWriter, r *http.Request, cls protocol.Classification, err error) error {
	aeCopy := *AsAuthError(err)
	aeCopy.Message = AppendLoopbackAuthHint(r, aeCopy.Message)
	ae := &aeCopy

	switch cls.Protocol {
	case protocol.ProtocolAWSS3RESTXML:
		return errmap.WriteAWSS3XML(w, r, ae.ToDomainError(CloudAWS), r != nil && r.Method == http.MethodHead)

	case protocol.ProtocolAWSQuery:
		xmlns := "http://sns.amazonaws.com/doc/2010-03-31/"
		if cls.Service == "sts" {
			xmlns = STSXMLNamespace
		} else if cls.Service == "sqs" {
			xmlns = "http://queue.amazonaws.com/doc/2012-11-05/"
		}
		return errmap.WriteAWSQueryXML(w, ae.ToDomainError(CloudAWS), errmap.AWSQueryXMLOptions{Xmlns: xmlns})

	case protocol.ProtocolAWSJSON10, protocol.ProtocolAWSJSON11, protocol.ProtocolAWSJSONGeneric:
		de := ae.ToDomainError(CloudAWS)
		isBearer := hasAnyBearerAuthHeader(r)
		if cls.Service == "bedrock" && isBearer && (ae.Kind == errmap.KindUnauthenticated || ae.Kind == errmap.KindExpiredToken) {
			de.HTTPStatus = http.StatusUnauthorized
		} else if de.HTTPStatus == http.StatusForbidden || de.HTTPStatus == 0 {
			// AWS JSON services (DynamoDB, SQS, KMS, etc.) return 400 on auth/signature errors.
			de.HTTPStatus = http.StatusBadRequest
		}
		isDDB := cls.Service == "dynamodb" || cls.Service == "dynamodbstreams"
		isKinesis := cls.Service == "kinesis"
		isStates := cls.Service == "states" || cls.Service == "awsstepfunctions" || cls.Service == "amazonstatesservice"
		if (isDDB || isKinesis || isStates) && de.Code == "SignatureDoesNotMatch" {
			de.Code = "InvalidSignatureException"
		}
		if (isKinesis || isStates) && de.Code == "AccessDenied" {
			de.Code = "AccessDeniedException"
		}
		if (isKinesis || isStates) && de.Code == "ExpiredToken" {
			de.Code = "ExpiredTokenException"
		}
		if cls.Service == "cognito-idp" || cls.Service == "cognito-identity" {
			switch de.Code {
			case "AccessDenied":
				if cls.Service == "cognito-idp" {
					de.Code = "AccessDeniedException"
				} else {
					de.Code = "NotAuthorizedException"
				}
			case "MissingAuthenticationToken", "InvalidClientTokenId", "SignatureDoesNotMatch", "ExpiredToken", "InvalidIdentityToken", "IncompleteSignature":
				de.Code = "NotAuthorizedException"
			}
		}
		return errmap.WriteAWSJSON(w, de, errmap.AWSJSONOptions{
			Service:   awsJSONServiceFor(cls.Service),
			QueryMode: protocol.IsAWSQueryMode(r),
		})

	case protocol.ProtocolSmithyRPCv2CBOR, protocol.ProtocolAWSCBOR11:
		de := ae.ToDomainError(CloudAWS)
		if de.HTTPStatus == http.StatusForbidden || de.HTTPStatus == 0 {
			de.HTTPStatus = http.StatusBadRequest
		}
		isDDB := cls.Service == "dynamodb" || cls.Service == "dynamodbstreams"
		isKinesis := cls.Service == "kinesis"
		isStates := cls.Service == "states" || cls.Service == "awsstepfunctions" || cls.Service == "amazonstatesservice"
		if (isDDB || isKinesis || isStates) && de.Code == "SignatureDoesNotMatch" {
			de.Code = "InvalidSignatureException"
		}
		if (isKinesis || isStates) && de.Code == "AccessDenied" {
			de.Code = "AccessDeniedException"
		}
		if (isKinesis || isStates) && de.Code == "ExpiredToken" {
			de.Code = "ExpiredTokenException"
		}
		code := de.Code
		if code == "" {
			if svc := awsJSONServiceFor(cls.Service); svc != errmap.AWSJSONGeneric {
				_, code = errmap.AWSJSONErrorMapping(svc, de.Kind)
			}
			if code == "" {
				code = string(de.Kind)
			}
		}
		mode := protocol.CBORModeSmithyRPCv2
		if cls.Protocol == protocol.ProtocolAWSCBOR11 {
			mode = protocol.CBORModeAWS11
		}
		return protocol.WriteCBORError(w, mode, de.HTTPStatus, code, de.Message, protocol.CBORResponseOptions{
			IncludeCRC32: isDDB,
			ExtraHeaders: map[string]string{
				errmap.HeaderBridgeErrorOrigin: string(errmap.OriginBridgeAuth),
			},
		})

	case protocol.ProtocolAzureREST:
		de := ae.ToDomainError(CloudAzure)
		flavor := errmap.AzureFlavorJSON
		switch cls.AzureSurface {
		case "cosmos":
			flavor = errmap.AzureFlavorCosmos
		case "table":
			flavor = errmap.AzureFlavorTable
		case "blob", "queue":
			flavor = errmap.AzureFlavorStorageXML
		}
		isBearer := hasAnyBearerAuthHeader(r)
		if (ae.Kind == errmap.KindUnauthenticated || ae.Kind == errmap.KindExpiredToken) &&
			(isBearer || ae.HTTPStatus == http.StatusBadRequest) {
			de.HTTPStatus = http.StatusUnauthorized
		} else if cls.AzureSurface != "blob" && cls.AzureSurface != "queue" && de.HTTPStatus == http.StatusForbidden {
			de.HTTPStatus = http.StatusUnauthorized
		}
		return errmap.WriteAzureREST(w, r, de, errmap.AzureRESTOptions{Flavor: flavor})

	default:
		de := ae.ToDomainError(CloudAWS)
		if hasAnyBearerAuthHeader(r) && (ae.Kind == errmap.KindUnauthenticated || ae.Kind == errmap.KindExpiredToken) {
			de.HTTPStatus = http.StatusUnauthorized
		}
		return errmap.WriteAWSJSON(w, de, errmap.AWSJSONOptions{Service: errmap.AWSJSONGeneric})
	}
}

func awsJSONServiceFor(svc string) errmap.AWSJSONService {
	switch svc {
	case "dynamodb", "dynamodbstreams":
		return errmap.AWSJSONDynamoDB
	case "sqs":
		return errmap.AWSJSONSQS
	case "events":
		return errmap.AWSJSONEventBridge
	case "kinesis":
		return errmap.AWSJSONKinesis
	case "secretsmanager":
		return errmap.AWSJSONSecretsManager
	case "ssm":
		return errmap.AWSJSONSSM
	case "kms":
		return errmap.AWSJSONKMS
	case "states", "awsstepfunctions", "amazonstatesservice":
		return errmap.AWSJSONStepFunctions
	case "cognito-idp", "awscognitoidentityproviderservice":
		return errmap.AWSJSONCognitoIDP
	case "cognito-identity", "awscognitoidentityservice":
		return errmap.AWSJSONCognitoIdentity
	default:
		return errmap.AWSJSONGeneric
	}
}

func hasAnyBearerAuthHeader(r *http.Request) bool {
	if r == nil {
		return false
	}
	for _, v := range r.Header.Values("Authorization") {
		if _, ok := extractFederatedJWT(strings.TrimSpace(v)); ok {
			return true
		}
	}
	return false
}

// ParseBearerToken parses an HTTP Authorization (or actor token) header for a
// Bearer scheme prefix. It matches bare "Bearer" (case-insensitive) as well as
// "Bearer<SP|HTAB><token>", returning ("", true) when bare or empty and
// (token, true) when a token is present.
func ParseBearerToken(authHdr string) (tok string, isBearer bool) {
	trimmed := strings.TrimSpace(authHdr)
	if trimmed == "" {
		return "", false
	}
	if strings.EqualFold(trimmed, "Bearer") {
		return "", true
	}
	if len(trimmed) > 6 && strings.EqualFold(trimmed[:6], "Bearer") && (trimmed[6] == ' ' || trimmed[6] == '\t') {
		return strings.TrimSpace(trimmed[7:]), true
	}
	return "", false
}

func extractFederatedJWT(authHdr string) (string, bool) {
	if tok, isBearer := ParseBearerToken(authHdr); isBearer {
		return tok, true
	}
	trimmed := strings.TrimSpace(authHdr)
	if trimmed == "" {
		return "", false
	}
	lower := strings.ToLower(trimmed)
	if !strings.Contains(lower, "=") && !strings.Contains(lower, "%3d") {
		return "", false
	}
	if strings.HasPrefix(lower, "aws4-") ||
		strings.HasPrefix(lower, "sharedkey ") ||
		strings.HasPrefix(lower, "sharedkeylite ") ||
		strings.HasPrefix(lower, "sharedaccesssignature ") {
		return "", false
	}
	var hasAAD bool
	var typeCount int
	var sig string
	for _, part := range strings.Split(strings.ReplaceAll(trimmed, "%26", "&"), "&") {
		k, v, ok := splitCosmosAuthKV(part)
		if !ok {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(k)) {
		case "type":
			typeCount++
			if strings.EqualFold(strings.TrimSpace(v), "aad") {
				hasAAD = true
			}
		case "sig":
			sig = strings.TrimSpace(v)
		}
	}
	if !hasAAD {
		return "", false
	}
	if typeCount > 1 {
		return "", true
	}
	return sig, true
}

func splitCosmosAuthKV(part string) (string, string, bool) {
	eqIdx := strings.IndexByte(part, '=')
	pctIdx := indexFoldASCII(part, "%3d")
	var rawK, rawV string
	switch {
	case eqIdx >= 0 && (pctIdx < 0 || eqIdx < pctIdx):
		rawK, rawV = part[:eqIdx], part[eqIdx+1:]
	case pctIdx >= 0:
		rawK, rawV = part[:pctIdx], part[pctIdx+3:]
	default:
		return "", "", false
	}
	return unescapeCosmosComponent(rawK), unescapeCosmosComponent(rawV), true
}

func unescapeCosmosComponent(s string) string {
	if u, err := url.PathUnescape(s); err == nil {
		return u
	}
	return s
}

func indexFoldASCII(s, sub string) int {
	if len(sub) == 0 {
		return 0
	}
	if len(s) < len(sub) {
		return -1
	}
	for i := 0; i <= len(s)-len(sub); i++ {
		if strings.EqualFold(s[i:i+len(sub)], sub) {
			return i
		}
	}
	return -1
}

func inferCloud(r *http.Request) Cloud {
	if r == nil {
		return CloudAWS
	}
	if cls, ok := protocol.ClassificationFromContext(r.Context()); ok {
		if cls.Protocol == protocol.ProtocolAzureREST || cls.Protocol == protocol.ProtocolAMQPWebSocket {
			return CloudAzure
		}
		return CloudAWS
	}
	if r.Header.Get("x-ms-version") != "" || r.Header.Get("x-ms-date") != "" {
		return CloudAzure
	}
	return CloudAWS
}
