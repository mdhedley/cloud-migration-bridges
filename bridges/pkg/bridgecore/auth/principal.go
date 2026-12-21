package auth

import (
	"context"
	"strings"
	"time"

	"google.golang.org/grpc/credentials"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

// Cloud identifies the source or target cloud identity ecosystem.
type Cloud string

const (
	CloudAWS   Cloud = "aws"
	CloudAzure Cloud = "azure"
	CloudGCP   Cloud = "gcp"
)

// AuthMethod records the exact cryptographic verification mechanism used.
type AuthMethod string

const (
	AuthMethodAWSSigV4STS            AuthMethod = "aws_sigv4_sts"
	AuthMethodAWSSigV4Static         AuthMethod = "aws_sigv4_static"
	AuthMethodAzureBearerJWT         AuthMethod = "azure_bearer_jwt"
	AuthMethodAzureUserDelegationSAS AuthMethod = "azure_user_delegation_sas"
	AuthMethodAzureSharedKey         AuthMethod = "azure_shared_key"
	AuthMethodAzureSAS               AuthMethod = "azure_sas"
	AuthMethodAPIKey                 AuthMethod = "api_key"
	AuthMethodActorToken             AuthMethod = "actor_token"
	AuthMethodWorkloadPassthrough    AuthMethod = "workload_passthrough"
)

// GCPIdentityType identifies the Layer 1 GCP IAM identity backing outbound RPCs.
type GCPIdentityType string

const (
	GCPIdentityWorkforceFederation GCPIdentityType = "WORKFORCE_FEDERATION"
	GCPIdentityWorkloadFederation  GCPIdentityType = "WORKLOAD_FEDERATION"
	GCPIdentitySAImpersonation     GCPIdentityType = "SA_IMPERSONATION"
	GCPIdentityWorkloadADC         GCPIdentityType = "WORKLOAD_ADC"
)

// CallerPrincipal represents the verified (or loopback passthrough) identity
// propagated through request context to audit, cpguard, handlers, and gcpclient.
type CallerPrincipal struct {
	AuthMode         AuthMode          `json:"authMode"`
	AuthMethod       AuthMethod        `json:"authMethod"`
	ActorVerified    bool              `json:"actorVerified"`
	Cloud            Cloud             `json:"cloud"`
	AccountID        string            `json:"accountId,omitempty"`
	ARN              string            `json:"arn,omitempty"`
	UserID           string            `json:"userId,omitempty"`
	AccessKeyID      string            `json:"accessKeyId,omitempty"`
	FederatedSubject string            `json:"federatedSubject,omitempty"`
	ObjectID         string            `json:"objectId,omitempty"`
	TenantID         string            `json:"tenantId,omitempty"`
	RoleSessionName  string            `json:"roleSessionName,omitempty"`
	SessionTags      map[string]string `json:"sessionTags,omitempty"`
	SASPermissions   string            `json:"sasPermissions,omitempty"`
	TokenAuthMode    string            `json:"tokenAuthMode,omitempty"`

	GCPIdentityType GCPIdentityType `json:"gcpIdentityType"`
	GCPPrincipal    string          `json:"gcpPrincipal,omitempty"`
	DelegationChain []string        `json:"delegationChain,omitempty"`

	ActorClaims *JWTClaims `json:"-"`

	// Sensitive token material — NEVER serialized to JSON or logs.
	gcpAccessToken string
	tokenExpiry    time.Time
}

// GCPAccessToken returns the bound per-principal GCP OAuth2 bearer token, if any.
func (p *CallerPrincipal) GCPAccessToken() string {
	if p == nil {
		return ""
	}
	return p.gcpAccessToken
}

// TokenExpiry returns the expiry timestamp of the bound GCP bearer token.
func (p *CallerPrincipal) TokenExpiry() time.Time {
	if p == nil {
		return time.Time{}
	}
	return p.tokenExpiry
}

// SetGCPAccessToken binds a federated or impersonated GCP bearer token to p.
func (p *CallerPrincipal) SetGCPAccessToken(token string, expiry time.Time) {
	if p == nil {
		return
	}
	p.gcpAccessToken = strings.TrimSpace(token)
	p.tokenExpiry = expiry
}

// ActorLabel returns the highest-fidelity audit actor identifier for Layer 2/3/4
// attribution: FederatedSubject -> ARN -> AccessKeyID -> GCPPrincipal.
func (p *CallerPrincipal) ActorLabel() string {
	if p == nil {
		return ""
	}
	if p.FederatedSubject != "" {
		return p.FederatedSubject
	}
	if p.ARN != "" {
		return p.ARN
	}
	if p.AccessKeyID != "" {
		return p.AccessKeyID
	}
	return p.GCPPrincipal
}

type principalContextKey struct{}
type streamingSigV4ContextKey struct{}

// ContextWithPrincipal attaches p to ctx.
func ContextWithPrincipal(ctx context.Context, p *CallerPrincipal) context.Context {
	return context.WithValue(ctx, principalContextKey{}, p)
}

// PrincipalFromContext retrieves *CallerPrincipal from ctx, if present.
func PrincipalFromContext(ctx context.Context) (*CallerPrincipal, bool) {
	if ctx == nil {
		return nil, false
	}
	p, ok := ctx.Value(principalContextKey{}).(*CallerPrincipal)
	return p, ok && p != nil
}

// ContextWithStreamingSigV4 attaches a StreamingSigV4Verifier to ctx so S3
// handlers can wire it into protocol.AWSChunkedOptions via v.WireOptions(&opts).
func ContextWithStreamingSigV4(ctx context.Context, v *StreamingSigV4Verifier) context.Context {
	return context.WithValue(ctx, streamingSigV4ContextKey{}, v)
}

// StreamingSigV4FromContext retrieves a StreamingSigV4Verifier from ctx, if present.
func StreamingSigV4FromContext(ctx context.Context) (*StreamingSigV4Verifier, bool) {
	if ctx == nil {
		return nil, false
	}
	v, ok := ctx.Value(streamingSigV4ContextKey{}).(*StreamingSigV4Verifier)
	return v, ok && v != nil
}

// TokenSource resolves an outbound GCP OAuth2 bearer token (e.g., workload ADC fallback).
type TokenSource interface {
	Token(ctx context.Context) (string, error)
}

// TokenSourceFunc adapts a function to TokenSource.
type TokenSourceFunc func(ctx context.Context) (string, error)

// Token calls f(ctx).
func (f TokenSourceFunc) Token(ctx context.Context) (string, error) {
	return f(ctx)
}

// NewTokenProvider adapts fallback into a gcpclient.TokenProvider that prefers:
//  1. PrincipalFromContext(ctx).GCPAccessToken()
//  2. gcpclient.BearerTokenFromContext(ctx)
//  3. fallback.Token(ctx) (if non-nil)
func NewTokenProvider(fallback TokenSource) gcpclient.TokenProvider {
	return func(ctx context.Context) (string, error) {
		if p, ok := PrincipalFromContext(ctx); ok {
			if tok := p.GCPAccessToken(); tok != "" {
				return tok, nil
			}
		}
		if tok, ok := gcpclient.BearerTokenFromContext(ctx); ok {
			return tok, nil
		}
		if fallback != nil {
			return fallback.Token(ctx)
		}
		return "", gcpclient.ErrMissingBearerToken
	}
}

// NewPerRPCCredentials returns a credentials.PerRPCCredentials ready to pass
// to gcpclient.BuildDialConfig(svc, gcpclient.WithPerRPCCredentials(creds)).
func NewPerRPCCredentials(fallback TokenSource, opts ...gcpclient.BearerOption) credentials.PerRPCCredentials {
	return gcpclient.NewBearerTokenCredentials(NewTokenProvider(fallback), opts...)
}
