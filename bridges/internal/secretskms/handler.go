package secretskms

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cache"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

type principalReasonKey struct{}

// Authorizer performs resource-level authorization checks when explicitly configured.
// When nil, authorization is delegated to upstream GCP IAM via per-caller credentials.
type Authorizer interface {
	Authorize(ctx context.Context, principal, action, resource string) error
}

// HandlerOptions configures the unified 5-in-1 secrets/config/KMS handler.
type HandlerOptions struct {
	Backend      *Backend
	Cache        *cache.Cache
	JWKSVerifier *auth.JWKSVerifier
	OIDCIssuer   string
	FaultChecker *bridgeboot.FaultChecker
	Authorizer   Authorizer
	AuthMode     auth.AuthMode
}

// Handler serves AWS Secrets Manager, AWS SSM, AWS KMS, Azure Key Vault, and Azure App Configuration.
type Handler struct {
	backend      *Backend
	cache        *cache.Cache
	jwksVerifier *auth.JWKSVerifier
	oidcIssuer   string
	faultChecker *bridgeboot.FaultChecker
	authorizer   Authorizer
	authMode     auth.AuthMode

	invMu       sync.Mutex
	cachedKeys  map[string]map[cache.Key]struct{} // "ns|resource" -> deduplicated stamped keys to invalidate on mutation
	resourceGen map[string]uint64                 // "ns|resource" -> monotonic invalidation generation
}

// NewHandler constructs a Secrets/Config/KMS Handler.
func NewHandler(opts HandlerOptions) (*Handler, error) {
	c := opts.Cache
	if c == nil {
		var err error
		c, err = cache.New(cache.Config{
			DefaultTTL:     60 * time.Second,
			JitterFraction: 0.15,
			MaxEntries:     4096,
		})
		if err != nil {
			return nil, err
		}
	}
	issuer := strings.TrimSpace(opts.OIDCIssuer)
	if issuer == "" {
		issuer = "https://login.microsoftonline.com/common"
	}
	return &Handler{
		backend:      opts.Backend,
		cache:        c,
		jwksVerifier: opts.JWKSVerifier,
		oidcIssuer:   issuer,
		faultChecker: opts.FaultChecker,
		authorizer:   opts.Authorizer,
		authMode:     opts.AuthMode,
		cachedKeys:   make(map[string]map[cache.Key]struct{}),
		resourceGen:  make(map[string]uint64),
	}, nil
}

// OperationClassifier maps inbound requests to cpguard.EvalRequest.
func (h *Handler) OperationClassifier(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
	if r == nil {
		return cpguard.EvalRequest{}, false
	}
	target := r.Header.Get("X-Amz-Target")
	if svc, op, ok := strings.Cut(target, "."); ok {
		switch svc {
		case "secretsmanager":
			switch op {
			case "CreateSecret":
				return cpguard.EvalRequest{
					Operation: op,
					Class:     cpguard.ClassControlWrite,
					Resource:  "secret",
					Checker: func(_ context.Context, _ string) (bool, error) {
						return false, nil
					},
				}, true
			case "DeleteSecret":
				return cpguard.EvalRequest{
					Operation: op,
					Class:     cpguard.ClassControlDestructive,
					Resource:  "secret",
				}, true
			}
		case "TrentService":
			switch op {
			case "CreateKey", "CreateAlias":
				return cpguard.EvalRequest{
					Operation: op,
					Class:     cpguard.ClassControlWrite,
					Resource:  "kms",
					Checker: func(_ context.Context, _ string) (bool, error) {
						return false, nil
					},
				}, true
			case "ScheduleKeyDeletion":
				return cpguard.EvalRequest{
					Operation: op,
					Class:     cpguard.ClassControlDestructive,
					Resource:  "kms",
				}, true
			}
		}
		return cpguard.EvalRequest{
			Operation: op,
			Class:     cpguard.ClassData,
			Resource:  svc,
		}, true
	}

	_ = cls
	return cpguard.EvalRequest{
		Operation: r.Method + "_" + r.URL.Path,
		Class:     cpguard.ClassData,
		Resource:  r.URL.Path,
	}, true
}

// ExtractAuditTarget extracts Layer 4 audit metadata.
func ExtractAuditTarget(r *http.Request, _ protocol.Classification) audit.TargetInfo {
	if r == nil {
		return audit.TargetInfo{GCPService: "secretmanager.googleapis.com"}
	}
	target := r.Header.Get("X-Amz-Target")
	switch {
	case strings.HasPrefix(target, "TrentService."):
		return audit.TargetInfo{Resource: target, GCPService: "cloudkms.googleapis.com"}
	case strings.HasPrefix(target, "AmazonSSM."):
		return audit.TargetInfo{Resource: target, GCPService: "parametermanager.googleapis.com"}
	case strings.HasPrefix(target, "secretsmanager."):
		return audit.TargetInfo{Resource: target, GCPService: "secretmanager.googleapis.com"}
	default:
		p := ""
		if r.URL != nil {
			p = r.URL.Path
		}
		return audit.TargetInfo{Resource: p, RawKey: p, GCPService: "secretmanager.googleapis.com"}
	}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	if h.faultChecker != nil {
		if err := h.faultChecker.Check(ctx, "secretmanager", "kms", "parametermanager"); err != nil {
			h.writeFaultErr(w, r, err)
			return
		}
	}

	target := strings.TrimSpace(r.Header.Get("X-Amz-Target"))
	if _, err := auth.ExtractSingleAuthorizationHeader(r.Header); err != nil {
		if target != "" {
			writeAWSJSONErrWithOrigin(w, http.StatusBadRequest, "IncompleteSignature", "Conflicting or multiple Authorization headers are not permitted.", protocol.AWSJSONResponseOptions{Version: "1.1"}, errmap.OriginBridgeAuth)
			return
		}
		writeAzureJSONErrWithOrigin(w, http.StatusUnauthorized, "Unauthorized", "Conflicting or multiple Authorization headers are not permitted.", errmap.OriginBridgeAuth)
		return
	}
	if target != "" {
		svc, op, _ := strings.Cut(target, ".")
		switch svc {
		case "secretsmanager":
			h.handleSecretsManager(w, r, op)
		case "AmazonSSM":
			h.handleSSM(w, r, op)
		case "TrentService":
			h.handleKMS(w, r, op)
		default:
			writeAWSJSONErrWithOrigin(w, http.StatusBadRequest, "UnknownOperationException", "Unsupported X-Amz-Target", protocol.AWSJSONResponseOptions{Version: "1.1"}, errmap.OriginBridgeUnsupported)
		}
		return
	}

	path := r.URL.Path
	switch {
	case strings.HasPrefix(path, "/secrets") || strings.HasPrefix(path, "/keys") || strings.HasPrefix(path, "/certificates") || strings.HasPrefix(path, "/deletedsecrets"):
		h.handleKeyVault(w, r)
	case strings.HasPrefix(path, "/kv") || strings.HasPrefix(path, "/locks") || strings.HasPrefix(path, "/snapshots") || strings.HasPrefix(path, "/labels") || strings.HasPrefix(path, "/revisions"):
		h.handleAppConfig(w, r)
	default:
		writeAzureJSONErrWithOrigin(w, http.StatusNotFound, "NotFound", "Unsupported endpoint path", errmap.OriginBridgeUnsupported)
	}
}

func (h *Handler) resolvePrincipal(ctx context.Context, r *http.Request, requireBearer bool) (string, error) {
	authHdr, err := auth.ExtractSingleAuthorizationHeader(r.Header)
	if err != nil {
		return "", err
	}

	var bearerPrincipal string
	var hasBearer bool
	if rawJWT, isBearer := auth.ParseBearerToken(authHdr); isBearer {
		hasBearer = true
		if rawJWT == "" || h.jwksVerifier == nil {
			return "", auth.ErrInvalidIdentityToken
		}
		claims, err := h.jwksVerifier.Verify(ctx, rawJWT)
		if err != nil {
			return "", auth.ErrInvalidIdentityToken
		}
		switch {
		case claims.Email != "":
			bearerPrincipal = claims.Email
		case claims.Subject != "":
			bearerPrincipal = claims.Subject
		default:
			bearerPrincipal = claims.PrimarySubject()
		}
		if bearerPrincipal == "" {
			return "", auth.ErrInvalidIdentityToken
		}
	}

	var actorTok string
	for _, v := range r.Header.Values(auth.HeaderBridgeActorToken) {
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			continue
		}
		if actorTok != "" {
			return "", auth.ErrInvalidActorToken
		}
		actorTok = trimmed
	}
	if actorTok != "" {
		if h.jwksVerifier == nil {
			return "", auth.ErrInvalidActorToken
		}
		if tok, isBearer := auth.ParseBearerToken(actorTok); isBearer {
			actorTok = tok
		}
		if actorTok == "" {
			return "", auth.ErrInvalidActorToken
		}
		claims, err := h.jwksVerifier.Verify(ctx, actorTok)
		if err != nil {
			return "", auth.ErrInvalidActorToken
		}
		if claims.Email != "" {
			return claims.Email, nil
		}
		if claims.Subject != "" {
			return claims.Subject, nil
		}
		if sub := claims.PrimarySubject(); sub != "" {
			return sub, nil
		}
		return "", auth.ErrInvalidActorToken
	}

	if hasBearer {
		return bearerPrincipal, nil
	}
	if requireBearer {
		return "", auth.ErrUnauthenticated
	}
	if p, ok := auth.PrincipalFromContext(ctx); ok && p != nil {
		if lbl := p.ActorLabel(); lbl != "" {
			return lbl, nil
		}
		if p.FederatedSubject != "" {
			return p.FederatedSubject, nil
		}
	}
	if h.authMode != "" && h.authMode != auth.AuthModeWorkloadPassthrough {
		return "", auth.ErrUnauthenticated
	}
	return "anonymous", nil
}

func (h *Handler) authorize(ctx context.Context, principal, action, resource string) error {
	if h.authorizer == nil {
		return nil
	}
	return h.authorizer.Authorize(ctx, principal, action, resource)
}

type staleLoadError struct {
	val []byte
}

func (e *staleLoadError) Error() string {
	return "secretskms: load invalidated by concurrent rotation"
}

func stampCacheKey(key cache.Key, gen uint64) cache.Key {
	stamped := key
	stamped.Alias = key.Alias + "\x00v=" + strconv.FormatUint(gen, 10)
	return stamped
}

func (h *Handler) resourceGeneration(ns, resource string) uint64 {
	invKey := ns + "|" + resource
	h.invMu.Lock()
	defer h.invMu.Unlock()
	return h.resourceGen[invKey]
}

func (h *Handler) trackedKeyCount(ns, resource string) int {
	invKey := ns + "|" + resource
	h.invMu.Lock()
	defer h.invMu.Unlock()
	return len(h.cachedKeys[invKey])
}

func (h *Handler) trackKeyLocked(invKey string, stampedKey cache.Key) {
	set := h.cachedKeys[invKey]
	if set == nil {
		set = make(map[cache.Key]struct{})
		h.cachedKeys[invKey] = set
	}
	set[stampedKey] = struct{}{}
}

func (h *Handler) storeIfGeneration(key cache.Key, val []byte, expectedGen uint64) bool {
	invKey := key.Namespace + "|" + key.Resource
	stampedKey := stampCacheKey(key, expectedGen)

	h.invMu.Lock()
	if h.resourceGen[invKey] != expectedGen {
		h.invMu.Unlock()
		return false
	}
	h.trackKeyLocked(invKey, stampedKey)
	h.invMu.Unlock()

	if err := h.cache.Set(stampedKey, val, 0); err != nil {
		return false
	}

	h.invMu.Lock()
	if h.resourceGen[invKey] != expectedGen {
		h.invMu.Unlock()
		h.cache.Delete(stampedKey)
		return false
	}
	h.invMu.Unlock()
	return true
}

func (h *Handler) getCached(ctx context.Context, key cache.Key) ([]byte, bool, error) {
	gen := h.resourceGeneration(key.Namespace, key.Resource)
	return h.cache.Get(ctx, stampCacheKey(key, gen))
}

func (h *Handler) trackAndLoad(ctx context.Context, key cache.Key, loader cache.LoaderFunc) ([]byte, error) {
	invKey := key.Namespace + "|" + key.Resource
	gen := h.resourceGeneration(key.Namespace, key.Resource)
	stampedKey := stampCacheKey(key, gen)

	val, _, err := h.cache.GetOrLoad(ctx, stampedKey, func(lctx context.Context) ([]byte, error) {
		b, lerr := loader(lctx)
		if lerr != nil {
			return nil, lerr
		}
		h.invMu.Lock()
		if h.resourceGen[invKey] != gen {
			h.invMu.Unlock()
			return nil, &staleLoadError{val: b}
		}
		h.trackKeyLocked(invKey, stampedKey)
		h.invMu.Unlock()
		return b, nil
	})
	if err != nil {
		var stale *staleLoadError
		if errors.As(err, &stale) {
			return stale.val, nil
		}
		return nil, err
	}

	h.invMu.Lock()
	if h.resourceGen[invKey] != gen {
		h.invMu.Unlock()
		h.cache.Delete(stampedKey)
		return val, nil
	}
	h.trackKeyLocked(invKey, stampedKey)
	h.invMu.Unlock()
	return val, nil
}

func (h *Handler) invalidateResource(ns, resource string) {
	invKey := ns + "|" + resource
	h.invMu.Lock()
	h.resourceGen[invKey]++
	keySet := h.cachedKeys[invKey]
	delete(h.cachedKeys, invKey)
	h.invMu.Unlock()
	for k := range keySet {
		h.cache.Delete(k)
	}
}

// ---------------------------------------------------------------------------
// AWS Secrets Manager
// ---------------------------------------------------------------------------

const maxSecretsJSONBodyBytes int64 = 1 << 20

// ParseJSONObjectPayload strictly parses raw as a single JSON object (treating
// empty/whitespace-only payloads as an empty object) and rejects malformed JSON,
// non-object values, and trailing tokens.
func ParseJSONObjectPayload(raw []byte) (map[string]any, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return map[string]any{}, nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	var out map[string]any
	if err := dec.Decode(&out); err != nil {
		return nil, fmt.Errorf("malformed JSON payload: %w", err)
	}
	if out == nil {
		return nil, errors.New("JSON payload must be an object")
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, errors.New("unexpected trailing data after JSON object")
	}
	return out, nil
}

func decodeJSONObjectBody(r *http.Request, maxBytes int64) (map[string]any, int, string, string) {
	if r == nil || r.Body == nil {
		return map[string]any{}, 0, "", ""
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxBytes+1))
	if err != nil {
		return nil, http.StatusBadRequest, "SerializationException", "Failed to read JSON request body."
	}
	if int64(len(raw)) > maxBytes {
		return nil, http.StatusRequestEntityTooLarge, "RequestEntityTooLarge", fmt.Sprintf("Request body exceeds maximum size of %d bytes.", maxBytes)
	}
	req, perr := ParseJSONObjectPayload(raw)
	if perr != nil {
		return nil, http.StatusBadRequest, "SerializationException", "Malformed JSON request payload."
	}
	return req, 0, "", ""
}

func (h *Handler) handleSecretsManager(w http.ResponseWriter, r *http.Request, op string) {
	ctx := r.Context()
	smOpts := protocol.AWSJSONResponseOptions{Version: "1.1"}
	principal, err := h.resolvePrincipal(ctx, r, false)
	if err != nil {
		writeAWSJSONErrWithOrigin(w, http.StatusUnauthorized, "InvalidIdentityToken", errmap.SanitizeWireMessage(err.Error()), smOpts, errmap.OriginBridgeAuth)
		return
	}
	// Forward caller principal to backend context so mock/audit attribution records it.
	if attr, ok := audit.AttributionFromContext(ctx); !ok || strings.TrimSpace(attr.RequestReason) == "" {
		if principal != "" && principal != "anonymous" {
			ctx = context.WithValue(ctx, principalReasonKey{}, principal)
		}
	}
	req, status, errCode, errMsg := decodeJSONObjectBody(r, maxSecretsJSONBodyBytes)
	if status != 0 {
		writeAWSJSONErrWithOrigin(w, status, errCode, errMsg, smOpts, errmap.OriginBridgeValidation)
		return
	}

	switch op {
	case "CreateSecret":
		name := strField(req, "Name")
		val := strField(req, "SecretString")
		desc := strField(req, "Description")
		tok := strField(req, "ClientRequestToken")
		awsName, _ := NormalizeSecretName(name)
		if err := h.authorize(ctx, principal, "secretsmanager.CreateSecret", awsName); err != nil {
			h.writeAWSErr(w, err, protocol.AWSJSONResponseOptions{Version: "1.1"}, "ResourceNotFoundException", "ResourceExistsException")
			return
		}
		out, err := h.backend.CreateSecret(ctx, name, val, desc, nil, tok)
		if err != nil {
			h.writeAWSErr(w, err, protocol.AWSJSONResponseOptions{Version: "1.1"}, "ResourceNotFoundException", "ResourceExistsException")
			return
		}
		h.invalidateResource("secretsmanager", awsName)
		_ = protocol.WriteAWSJSONResponse(w, http.StatusOK, out, protocol.AWSJSONResponseOptions{Version: "1.1"})

	case "PutSecretValue":
		sid := strField(req, "SecretId")
		val := strField(req, "SecretString")
		tok := strField(req, "ClientRequestToken")
		awsName, _ := NormalizeSecretName(sid)
		if err := h.authorize(ctx, principal, "secretsmanager.PutSecretValue", awsName); err != nil {
			h.writeAWSErr(w, err, protocol.AWSJSONResponseOptions{Version: "1.1"}, "ResourceNotFoundException", "ResourceExistsException")
			return
		}
		out, err := h.backend.PutSecretValue(ctx, sid, val, tok, strSliceField(req, "VersionStages"))
		if err != nil {
			h.writeAWSErr(w, err, protocol.AWSJSONResponseOptions{Version: "1.1"}, "ResourceNotFoundException", "ResourceExistsException")
			return
		}
		h.invalidateResource("secretsmanager", awsName)
		_ = protocol.WriteAWSJSONResponse(w, http.StatusOK, out, protocol.AWSJSONResponseOptions{Version: "1.1"})

	case "GetSecretValue":
		sid := strField(req, "SecretId")
		vid := strField(req, "VersionId")
		stage := strField(req, "VersionStage")
		awsName, _ := NormalizeSecretName(sid)
		if err := h.authorize(ctx, principal, "secretsmanager.GetSecretValue", awsName); err != nil {
			h.writeAWSErr(w, err, protocol.AWSJSONResponseOptions{Version: "1.1"}, "ResourceNotFoundException", "ResourceExistsException")
			return
		}
		alias := stage
		if vid != "" {
			alias = "vid:" + vid
		}
		if alias == "" {
			alias = "AWSCURRENT"
		}
		raw, err := h.trackAndLoad(ctx, cache.Key{
			Principal: principal,
			Namespace: "secretsmanager",
			Resource:  awsName,
			Alias:     alias,
		}, func(lctx context.Context) ([]byte, error) {
			doc, gerr := h.backend.GetSecretValue(lctx, sid, vid, stage)
			if gerr != nil {
				return nil, gerr
			}
			return json.Marshal(doc)
		})
		if err != nil {
			h.writeAWSErr(w, err, protocol.AWSJSONResponseOptions{Version: "1.1"}, "ResourceNotFoundException", "ResourceExistsException")
			return
		}
		_ = protocol.WriteAWSJSONRaw(w, http.StatusOK, raw, protocol.AWSJSONResponseOptions{Version: "1.1"})

	case "DescribeSecret":
		sid := strField(req, "SecretId")
		awsName, _ := NormalizeSecretName(sid)
		if err := h.authorize(ctx, principal, "secretsmanager.DescribeSecret", awsName); err != nil {
			h.writeAWSErr(w, err, protocol.AWSJSONResponseOptions{Version: "1.1"}, "ResourceNotFoundException", "ResourceExistsException")
			return
		}
		out, err := h.backend.DescribeSecretCtx(ctx, sid)
		if err != nil {
			h.writeAWSErr(w, err, protocol.AWSJSONResponseOptions{Version: "1.1"}, "ResourceNotFoundException", "ResourceExistsException")
			return
		}
		_ = protocol.WriteAWSJSONResponse(w, http.StatusOK, out, protocol.AWSJSONResponseOptions{Version: "1.1"})

	case "DeleteSecret":
		sid := strField(req, "SecretId")
		awsName, _ := NormalizeSecretName(sid)
		if err := h.authorize(ctx, principal, "secretsmanager.DeleteSecret", awsName); err != nil {
			h.writeAWSErr(w, err, protocol.AWSJSONResponseOptions{Version: "1.1"}, "ResourceNotFoundException", "ResourceExistsException")
			return
		}
		force, _ := req["ForceDeleteWithoutRecovery"].(bool)
		var recoveryDays *int
		if _, hasWindow := req["RecoveryWindowInDays"]; hasWindow && req["RecoveryWindowInDays"] != nil {
			n, _, err := parseBoundedIntField(req, "RecoveryWindowInDays", MinRecoveryWindowDays, MaxRecoveryWindowDays)
			if err != nil {
				writeAWSJSONErrWithOrigin(w, http.StatusBadRequest, "InvalidParameterException", err.Error(), protocol.AWSJSONResponseOptions{Version: "1.1"}, errmap.OriginBridgeValidation)
				return
			}
			recoveryDays = &n
		}
		if _, err := ValidateDeleteSecretWindow(force, recoveryDays); err != nil {
			writeAWSJSONErrWithOrigin(w, http.StatusBadRequest, "InvalidParameterException", err.Error(), protocol.AWSJSONResponseOptions{Version: "1.1"}, errmap.OriginBridgeValidation)
			return
		}
		out, err := h.backend.DeleteSecretWithWindow(ctx, sid, force, recoveryDays)
		if err != nil {
			h.writeAWSErr(w, err, protocol.AWSJSONResponseOptions{Version: "1.1"}, "ResourceNotFoundException", "ResourceExistsException")
			return
		}
		h.invalidateResource("secretsmanager", awsName)
		_ = protocol.WriteAWSJSONResponse(w, http.StatusOK, out, protocol.AWSJSONResponseOptions{Version: "1.1"})

	case "ListSecrets":
		if err := h.authorize(ctx, principal, "secretsmanager.ListSecrets", "*"); err != nil {
			h.writeAWSErr(w, err, protocol.AWSJSONResponseOptions{Version: "1.1"}, "ResourceNotFoundException", "ResourceExistsException")
			return
		}
		_ = protocol.WriteAWSJSONResponse(w, http.StatusOK, map[string]any{"SecretList": h.backend.ListSecretsCtx(ctx)}, protocol.AWSJSONResponseOptions{Version: "1.1"})

	case "GetRandomPassword":
		length := 32
		if n, present, err := parseBoundedIntField(req, "PasswordLength", 1, 4096); err != nil {
			writeAWSJSONErrWithOrigin(w, http.StatusBadRequest, "InvalidParameterException", err.Error(), protocol.AWSJSONResponseOptions{Version: "1.1"}, errmap.OriginBridgeValidation)
			return
		} else if present {
			length = n
		}
		const chars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789!@#$%^&*()-_=+"
		buf := make([]byte, length)
		_, _ = rand.Read(buf)
		for i := range buf {
			buf[i] = chars[int(buf[i])%len(chars)]
		}
		_ = protocol.WriteAWSJSONResponse(w, http.StatusOK, map[string]any{"RandomPassword": string(buf)}, protocol.AWSJSONResponseOptions{Version: "1.1"})

	default:
		writeAWSJSONErrWithOrigin(w, http.StatusBadRequest, "InvalidRequestException", "Unsupported SecretsManager operation "+op, protocol.AWSJSONResponseOptions{Version: "1.1"}, errmap.OriginBridgeUnsupported)
	}
}

// ---------------------------------------------------------------------------
// AWS SSM Parameter Store
// ---------------------------------------------------------------------------

func (h *Handler) handleSSM(w http.ResponseWriter, r *http.Request, op string) {
	ctx := r.Context()
	ssmOpts := protocol.AWSJSONResponseOptions{
		Version:      "1.1",
		CacheControl: "no-store",
	}
	principal, err := h.resolvePrincipal(ctx, r, false)
	if err != nil {
		writeAWSJSONErrWithOrigin(w, http.StatusUnauthorized, "InvalidIdentityToken", errmap.SanitizeWireMessage(err.Error()), ssmOpts, errmap.OriginBridgeAuth)
		return
	}
	// Forward caller principal to backend context so mock/audit attribution records it.
	if attr, ok := audit.AttributionFromContext(ctx); !ok || strings.TrimSpace(attr.RequestReason) == "" {
		if principal != "" && principal != "anonymous" {
			ctx = context.WithValue(ctx, principalReasonKey{}, principal)
		}
	}
	req, status, errCode, errMsg := decodeJSONObjectBody(r, maxSecretsJSONBodyBytes)
	if status != 0 {
		writeAWSJSONErrWithOrigin(w, status, errCode, errMsg, ssmOpts, errmap.OriginBridgeValidation)
		return
	}

	switch op {
	case "PutParameter":
		name := strField(req, "Name")
		val := strField(req, "Value")
		pType := strField(req, "Type")
		desc := strField(req, "Description")
		overwrite, _ := req["Overwrite"].(bool)
		if err := h.authorize(ctx, principal, "ssm.PutParameter", name); err != nil {
			h.writeAWSErr(w, err, ssmOpts, "ParameterNotFound", "ParameterAlreadyExists")
			return
		}
		out, err := h.backend.PutParameter(ctx, name, val, pType, overwrite, desc)
		if err != nil {
			h.writeAWSErr(w, err, ssmOpts, "ParameterNotFound", "ParameterAlreadyExists")
			return
		}
		h.invalidateResource("ssm", name)
		_ = protocol.WriteAWSJSONResponse(w, http.StatusOK, out, ssmOpts)

	case "GetParameter":
		name := strField(req, "Name")
		withDec, _ := req["WithDecryption"].(bool)
		if err := h.authorize(ctx, principal, "ssm.GetParameter", name); err != nil {
			h.writeAWSErr(w, err, ssmOpts, "ParameterNotFound", "ParameterAlreadyExists")
			return
		}
		alias := "raw"
		if withDec {
			alias = "dec"
		}
		raw, err := h.trackAndLoad(ctx, cache.Key{
			Principal: principal,
			Namespace: "ssm",
			Resource:  name,
			Alias:     alias,
		}, func(lctx context.Context) ([]byte, error) {
			doc, gerr := h.backend.GetParameter(lctx, name, withDec)
			if gerr != nil {
				return nil, gerr
			}
			return json.Marshal(doc)
		})
		if err != nil {
			h.writeAWSErr(w, err, ssmOpts, "ParameterNotFound", "ParameterAlreadyExists")
			return
		}
		_ = protocol.WriteAWSJSONRaw(w, http.StatusOK, raw, ssmOpts)

	case "GetParameters":
		names := strSliceField(req, "Names")
		withDec, _ := req["WithDecryption"].(bool)
		var params []any
		var invalid []string
		for _, n := range names {
			if err := h.authorize(ctx, principal, "ssm.GetParameter", n); err != nil {
				h.writeAWSErr(w, err, ssmOpts, "ParameterNotFound", "ParameterAlreadyExists")
				return
			}
			doc, gerr := h.backend.GetParameter(ctx, n, withDec)
			if gerr != nil {
				invalid = append(invalid, n)
			} else {
				params = append(params, doc["Parameter"])
			}
		}
		_ = protocol.WriteAWSJSONResponse(w, http.StatusOK, map[string]any{
			"Parameters":        params,
			"InvalidParameters": invalid,
		}, ssmOpts)

	case "GetParametersByPath":
		path := strField(req, "Path")
		rec, _ := req["Recursive"].(bool)
		withDec, _ := req["WithDecryption"].(bool)
		list := h.backend.GetParametersByPath(path, rec, withDec)
		_ = protocol.WriteAWSJSONResponse(w, http.StatusOK, map[string]any{"Parameters": list}, ssmOpts)

	case "DeleteParameter":
		name := strField(req, "Name")
		if err := h.authorize(ctx, principal, "ssm.DeleteParameter", name); err != nil {
			h.writeAWSErr(w, err, ssmOpts, "ParameterNotFound", "ParameterAlreadyExists")
			return
		}
		if err := h.backend.DeleteParameterCtx(ctx, name); err != nil {
			h.writeAWSErr(w, err, ssmOpts, "ParameterNotFound", "ParameterAlreadyExists")
			return
		}
		h.invalidateResource("ssm", name)
		_ = protocol.WriteAWSJSONResponse(w, http.StatusOK, map[string]any{}, ssmOpts)

	default:
		writeAWSJSONErrWithOrigin(w, http.StatusBadRequest, "ValidationException", "Unsupported SSM operation "+op, ssmOpts, errmap.OriginBridgeUnsupported)
	}
}

// ---------------------------------------------------------------------------
// AWS KMS
// ---------------------------------------------------------------------------

func (h *Handler) handleKMS(w http.ResponseWriter, r *http.Request, op string) {
	ctx := r.Context()
	kmsOpts := protocol.AWSJSONResponseOptions{
		Version:      "1.1",
		CacheControl: "no-cache, no-store, must-revalidate, private",
		Pragma:       "no-cache",
		Expires:      "0",
	}
	principal, err := h.resolvePrincipal(ctx, r, false)
	if err != nil {
		writeAWSJSONErrWithOrigin(w, http.StatusUnauthorized, "InvalidIdentityToken", errmap.SanitizeWireMessage(err.Error()), kmsOpts, errmap.OriginBridgeAuth)
		return
	}
	// Forward caller principal to backend context so mock/audit attribution records it.
	if attr, ok := audit.AttributionFromContext(ctx); !ok || strings.TrimSpace(attr.RequestReason) == "" {
		if principal != "" && principal != "anonymous" {
			ctx = context.WithValue(ctx, principalReasonKey{}, principal)
		}
	}
	req, status, errCode, errMsg := decodeJSONObjectBody(r, maxSecretsJSONBodyBytes)
	if status != 0 {
		writeAWSJSONErrWithOrigin(w, status, errCode, errMsg, kmsOpts, errmap.OriginBridgeValidation)
		return
	}

	switch op {
	case "CreateKey":
		rec, err := h.backend.CreateKMSKey(ctx, strField(req, "KeySpec"), strField(req, "KeyUsage"), strField(req, "Description"))
		if err != nil {
			writeAWSJSONErrWithOrigin(w, http.StatusBadRequest, "KMSInvalidStateException", errmap.SanitizeWireMessage(err.Error()), kmsOpts, errmap.OriginFromError(errmap.FromError(err), http.StatusBadRequest))
			return
		}
		_ = protocol.WriteAWSJSONResponse(w, http.StatusOK, map[string]any{
			"KeyMetadata": map[string]any{
				"KeyId":    rec.KeyID,
				"Arn":      rec.ARN,
				"KeySpec":  rec.KeySpec,
				"KeyUsage": rec.KeyUsage,
				"KeyState": "Enabled",
				"Enabled":  rec.Enabled,
			},
		}, kmsOpts)

	case "CreateAlias":
		h.backend.CreateKMSAlias(strField(req, "AliasName"), strField(req, "TargetKeyId"))
		_ = protocol.WriteAWSJSONResponse(w, http.StatusOK, map[string]any{}, kmsOpts)

	case "DescribeKey":
		rec, err := h.backend.DescribeKMSKey(strField(req, "KeyId"))
		if err != nil {
			h.writeAWSErr(w, err, kmsOpts, "NotFoundException", "AlreadyExistsException")
			return
		}
		_ = protocol.WriteAWSJSONResponse(w, http.StatusOK, map[string]any{
			"KeyMetadata": map[string]any{
				"KeyId":    rec.KeyID,
				"Arn":      rec.ARN,
				"KeySpec":  rec.KeySpec,
				"KeyUsage": rec.KeyUsage,
				"KeyState": "Enabled",
				"Enabled":  rec.Enabled,
			},
		}, kmsOpts)

	case "Encrypt":
		keyID := strField(req, "KeyId")
		pt, err := base64.StdEncoding.DecodeString(strField(req, "Plaintext"))
		if err != nil {
			writeAWSJSONErrWithOrigin(w, http.StatusBadRequest, "InvalidCiphertextException", "invalid base64 Plaintext", kmsOpts, errmap.OriginBridgeValidation)
			return
		}
		encCtx := strMapField(req, "EncryptionContext")
		arn, ctB64, err := h.backend.KMSEncrypt(ctx, keyID, pt, encCtx)
		if err != nil {
			h.writeAWSErr(w, err, kmsOpts, "NotFoundException", "AlreadyExistsException")
			return
		}
		_ = protocol.WriteAWSJSONResponse(w, http.StatusOK, map[string]any{
			"CiphertextBlob":      ctB64,
			"KeyId":               arn,
			"EncryptionAlgorithm": "SYMMETRIC_DEFAULT",
		}, kmsOpts)

	case "Decrypt":
		ctBytes, err := base64.StdEncoding.DecodeString(strField(req, "CiphertextBlob"))
		if err != nil {
			writeAWSJSONErrWithOrigin(w, http.StatusBadRequest, "InvalidCiphertextException", "invalid base64 CiphertextBlob", kmsOpts, errmap.OriginBridgeValidation)
			return
		}
		encCtx := strMapField(req, "EncryptionContext")
		arn, matID, pt, err := h.backend.KMSDecrypt(ctx, strField(req, "KeyId"), ctBytes, encCtx)
		if err != nil {
			h.writeAWSErr(w, err, kmsOpts, "NotFoundException", "AlreadyExistsException")
			return
		}
		_ = protocol.WriteAWSJSONResponse(w, http.StatusOK, map[string]any{
			"Plaintext":           base64.StdEncoding.EncodeToString(pt),
			"KeyId":               arn,
			"KeyMaterialId":       matID,
			"EncryptionAlgorithm": "SYMMETRIC_DEFAULT",
		}, kmsOpts)

	case "GenerateDataKey", "GenerateDataKeyWithoutPlaintext":
		keyID := strField(req, "KeyId")
		spec := strings.ToUpper(strField(req, "KeySpec"))
		nBytes := 32
		if spec == "AES_128" {
			nBytes = 16
		}
		if nb, present, err := parseBoundedIntField(req, "NumberOfBytes", 1, 1024); err != nil {
			writeAWSJSONErrWithOrigin(w, http.StatusBadRequest, "ValidationException", err.Error(), kmsOpts, errmap.OriginBridgeValidation)
			return
		} else if present {
			nBytes = nb
		}
		dek := make([]byte, nBytes)
		_, _ = rand.Read(dek)
		encCtx := strMapField(req, "EncryptionContext")
		arn, ctB64, err := h.backend.KMSEncrypt(ctx, keyID, dek, encCtx)
		if err != nil {
			h.writeAWSErr(w, err, kmsOpts, "NotFoundException", "AlreadyExistsException")
			return
		}
		resp := map[string]any{
			"CiphertextBlob": ctB64,
			"KeyId":          arn,
		}
		if op == "GenerateDataKey" {
			resp["Plaintext"] = base64.StdEncoding.EncodeToString(dek)
		}
		_ = protocol.WriteAWSJSONResponse(w, http.StatusOK, resp, kmsOpts)

	case "Sign":
		keyID := strField(req, "KeyId")
		msg, err := base64.StdEncoding.DecodeString(strField(req, "Message"))
		if err != nil {
			writeAWSJSONErrWithOrigin(w, http.StatusBadRequest, "ValidationException", "invalid base64 Message", kmsOpts, errmap.OriginBridgeValidation)
			return
		}
		alg := strField(req, "SigningAlgorithm")
		if alg == "" {
			alg = "ECDSA_SHA_256"
		}
		msgType := strField(req, "MessageType")
		if msgType == "" {
			msgType = "RAW"
		}
		arn, sig, err := h.backend.KMSSign(ctx, keyID, msg, msgType, alg)
		if err != nil {
			h.writeAWSErr(w, err, kmsOpts, "NotFoundException", "AlreadyExistsException")
			return
		}
		_ = protocol.WriteAWSJSONResponse(w, http.StatusOK, map[string]any{
			"KeyId":            arn,
			"Signature":        base64.StdEncoding.EncodeToString(sig),
			"SigningAlgorithm": alg,
		}, kmsOpts)

	case "Verify":
		keyID := strField(req, "KeyId")
		msg, _ := base64.StdEncoding.DecodeString(strField(req, "Message"))
		sig, err := base64.StdEncoding.DecodeString(strField(req, "Signature"))
		if err != nil {
			writeAWSJSONErrWithOrigin(w, http.StatusBadRequest, "KMSInvalidSignatureException", "invalid base64 Signature", kmsOpts, errmap.OriginBridgeValidation)
			return
		}
		alg := strField(req, "SigningAlgorithm")
		if alg == "" {
			alg = "ECDSA_SHA_256"
		}
		msgType := strField(req, "MessageType")
		if msgType == "" {
			msgType = "RAW"
		}
		arn, valid, err := h.backend.KMSVerify(ctx, keyID, msg, msgType, alg, sig)
		if err != nil {
			h.writeAWSErr(w, err, kmsOpts, "NotFoundException", "AlreadyExistsException")
			return
		}
		_ = protocol.WriteAWSJSONResponse(w, http.StatusOK, map[string]any{
			"KeyId":            arn,
			"SignatureValid":   valid,
			"SigningAlgorithm": alg,
		}, kmsOpts)

	case "GetPublicKey":
		rec, err := h.backend.DescribeKMSKey(strField(req, "KeyId"))
		if err != nil {
			h.writeAWSErr(w, err, kmsOpts, "NotFoundException", "AlreadyExistsException")
			return
		}
		_ = protocol.WriteAWSJSONResponse(w, http.StatusOK, map[string]any{
			"KeyId":             rec.ARN,
			"KeySpec":           rec.KeySpec,
			"KeyUsage":          rec.KeyUsage,
			"PublicKey":         base64.StdEncoding.EncodeToString([]byte(rec.PublicPEM)),
			"SigningAlgorithms": []string{"ECDSA_SHA_256"},
		}, kmsOpts)

	default:
		writeAWSJSONErrWithOrigin(w, http.StatusBadRequest, "UnsupportedOperationException", "Unsupported KMS operation "+op, kmsOpts, errmap.OriginBridgeUnsupported)
	}
}

// ---------------------------------------------------------------------------
// Azure Key Vault (/secrets, /keys, /certificates)
// ---------------------------------------------------------------------------

func (h *Handler) handleKeyVault(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if _, err := h.resolvePrincipal(ctx, r, true); err != nil {
		w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer authorization=%q, resource="https://vault.azure.net"`, h.oidcIssuer))
		writeAzureJSONErr(w, http.StatusUnauthorized, "Unauthorized", "Authentication required.")
		return
	}

	segs := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(segs) < 2 {
		writeAzureJSONErr(w, http.StatusBadRequest, "BadParameter", "Invalid Key Vault path.")
		return
	}
	baseURL := "https://" + r.Host
	if r.TLS == nil {
		baseURL = "http://" + r.Host
	}

	switch segs[0] {
	case "secrets":
		name := segs[1]
		switch r.Method {
		case http.MethodPut:
			var req struct {
				Value       string            `json:"value"`
				ContentType string            `json:"contentType"`
				Tags        map[string]string `json:"tags"`
				Attributes  struct {
					Enabled *bool `json:"enabled"`
				} `json:"attributes"`
			}
			if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
				writeAzureJSONErr(w, http.StatusBadRequest, "BadParameter", "Malformed JSON body.")
				return
			}
			enabled := true
			if req.Attributes.Enabled != nil {
				enabled = *req.Attributes.Enabled
			}
			sec, err := h.backend.PutKVSecret(ctx, name, req.Value, req.ContentType, enabled, req.Tags)
			if err != nil {
				writeAzureJSONErrWithOrigin(w, http.StatusInternalServerError, "InternalError", errmap.NormalizeDomainError(err).Message, errmap.OriginFromError(errmap.FromError(err), http.StatusInternalServerError))
				return
			}
			writeKVJSON(w, http.StatusOK, map[string]any{
				"id":          fmt.Sprintf("%s/secrets/%s/%s", baseURL, name, sec.Version),
				"value":       sec.Value,
				"contentType": sec.ContentType,
				"tags":        sec.Tags,
				"attributes": map[string]any{
					"enabled": sec.Enabled,
					"created": sec.Created,
					"updated": sec.Updated,
				},
			})

		case http.MethodGet:
			sec, err := h.backend.GetKVSecretCtx(ctx, name)
			if err != nil {
				writeAzureJSONErr(w, http.StatusNotFound, "SecretNotFound", "Secret not found.")
				return
			}
			writeKVJSON(w, http.StatusOK, map[string]any{
				"id":          fmt.Sprintf("%s/secrets/%s/%s", baseURL, name, sec.Version),
				"value":       sec.Value,
				"contentType": sec.ContentType,
				"tags":        sec.Tags,
				"attributes": map[string]any{
					"enabled": sec.Enabled,
					"created": sec.Created,
					"updated": sec.Updated,
				},
			})
		}

	case "keys":
		name := segs[1]
		action := ""
		if len(segs) >= 3 && (segs[len(segs)-1] == "sign" || segs[len(segs)-1] == "verify" || segs[len(segs)-1] == "create") {
			action = segs[len(segs)-1]
		}
		if r.Method == http.MethodPost && action == "create" {
			reqMap, status, _, errMsg := decodeJSONObjectBody(r, 64*1024)
			if status != 0 {
				writeAzureJSONErr(w, status, "BadParameter", errMsg)
				return
			}
			k, _ := h.backend.EnsureKVKey(ctx, name, strField(reqMap, "kty"))
			writeKVJSON(w, http.StatusOK, formatKVKeyBundle(baseURL, k))
			return
		}
		if r.Method == http.MethodGet && action == "" {
			k, _ := h.backend.EnsureKVKey(ctx, name, "EC")
			writeKVJSON(w, http.StatusOK, formatKVKeyBundle(baseURL, k))
			return
		}
		if r.Method == http.MethodPost && action == "sign" {
			k, _ := h.backend.EnsureKVKey(ctx, name, "EC")
			var req struct {
				Alg   string `json:"alg"`
				Value string `json:"value"`
			}
			if err := json.NewDecoder(io.LimitReader(r.Body, 64*1024)).Decode(&req); err != nil {
				writeAzureJSONErr(w, http.StatusBadRequest, "BadParameter", "Malformed sign request.")
				return
			}
			digest, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(req.Value, "="))
			if err != nil {
				writeAzureJSONErr(w, http.StatusBadRequest, "BadParameter", "Invalid base64url digest.")
				return
			}
			sig, err := signKVKey(k, req.Alg, digest)
			if err != nil {
				writeAzureJSONErr(w, http.StatusBadRequest, "BadParameter", errmap.SanitizeWireMessage(err.Error()))
				return
			}
			writeKVJSON(w, http.StatusOK, map[string]any{
				"kid":   fmt.Sprintf("%s/keys/%s/%s", baseURL, k.Name, k.Version),
				"value": base64.RawURLEncoding.EncodeToString(sig),
			})
			return
		}
		if r.Method == http.MethodPost && action == "verify" {
			k, _ := h.backend.EnsureKVKey(ctx, name, "EC")
			var req struct {
				Alg    string `json:"alg"`
				Digest string `json:"digest"`
				Value  string `json:"value"`
			}
			if err := json.NewDecoder(io.LimitReader(r.Body, 64*1024)).Decode(&req); err != nil {
				writeAzureJSONErr(w, http.StatusBadRequest, "BadParameter", "Malformed verify request.")
				return
			}
			digest, _ := base64.RawURLEncoding.DecodeString(strings.TrimRight(req.Digest, "="))
			sig, _ := base64.RawURLEncoding.DecodeString(strings.TrimRight(req.Value, "="))
			ok := verifyKVKey(k, req.Alg, digest, sig)
			writeKVJSON(w, http.StatusOK, map[string]any{"value": ok})
			return
		}

	case "certificates":
		name := segs[1]
		c, _ := h.backend.EnsureKVCert(ctx, name)
		writeKVJSON(w, http.StatusOK, map[string]any{
			"id":  fmt.Sprintf("%s/certificates/%s/%s", baseURL, c.Name, c.Version),
			"cer": base64.StdEncoding.EncodeToString(c.CER),
			"x5t": base64.RawURLEncoding.EncodeToString(c.X5T),
			"attributes": map[string]any{
				"enabled": true,
				"created": c.Created,
				"updated": c.Updated,
			},
		})
	}
}

func formatKVKeyBundle(baseURL string, k *kvKey) map[string]any {
	kid := fmt.Sprintf("%s/keys/%s/%s", baseURL, k.Name, k.Version)
	jwk := map[string]any{
		"kid":     kid,
		"key_ops": []string{"sign", "verify"},
	}
	if k.EC != nil {
		jwk["kty"] = "EC"
		jwk["crv"] = "P-256"
		jwk["x"] = base64.RawURLEncoding.EncodeToString(pad32(k.EC.PublicKey.X.Bytes()))
		jwk["y"] = base64.RawURLEncoding.EncodeToString(pad32(k.EC.PublicKey.Y.Bytes()))
	} else if k.RSA != nil {
		jwk["kty"] = "RSA"
		jwk["n"] = base64.RawURLEncoding.EncodeToString(k.RSA.PublicKey.N.Bytes())
		jwk["e"] = base64.RawURLEncoding.EncodeToString(big.NewInt(int64(k.RSA.PublicKey.E)).Bytes())
	}
	return map[string]any{
		"key": jwk,
		"attributes": map[string]any{
			"enabled": k.Enabled,
			"created": k.Created,
			"updated": k.Updated,
		},
	}
}

func signKVKey(k *kvKey, alg string, digest []byte) ([]byte, error) {
	if k.EC != nil {
		r, s, err := ecdsa.Sign(rand.Reader, k.EC, digest)
		if err != nil {
			return nil, err
		}
		out := make([]byte, 64)
		copy(out[0:32], pad32(r.Bytes()))
		copy(out[32:64], pad32(s.Bytes()))
		return out, nil
	}
	if k.RSA != nil {
		hType := crypto.SHA256
		if strings.Contains(alg, "384") {
			hType = crypto.SHA384
		} else if strings.Contains(alg, "512") {
			hType = crypto.SHA512
		}
		return rsa.SignPKCS1v15(rand.Reader, k.RSA, hType, digest)
	}
	return nil, errors.New("no key material")
}

func verifyKVKey(k *kvKey, alg string, digest, sig []byte) bool {
	if k.EC != nil {
		if len(sig) == 64 {
			r := new(big.Int).SetBytes(sig[:32])
			s := new(big.Int).SetBytes(sig[32:])
			return ecdsa.Verify(&k.EC.PublicKey, digest, r, s)
		}
		return ecdsa.VerifyASN1(&k.EC.PublicKey, digest, sig)
	}
	if k.RSA != nil {
		hType := crypto.SHA256
		if strings.Contains(alg, "384") {
			hType = crypto.SHA384
		} else if strings.Contains(alg, "512") {
			hType = crypto.SHA512
		}
		return rsa.VerifyPKCS1v15(&k.RSA.PublicKey, hType, digest, sig) == nil
	}
	return false
}

func pad32(b []byte) []byte {
	if len(b) >= 32 {
		return b[len(b)-32:]
	}
	out := make([]byte, 32)
	copy(out[32-len(b):], b)
	return out
}

// ---------------------------------------------------------------------------
// Azure App Configuration (/kv, /locks)
// ---------------------------------------------------------------------------

func (h *Handler) handleAppConfig(w http.ResponseWriter, r *http.Request) {
	if _, err := h.resolvePrincipal(r.Context(), r, false); err != nil {
		writeAzureJSONErr(w, http.StatusUnauthorized, "Unauthorized", "Authentication required.")
		return
	}
	if syncTok := strings.TrimSpace(r.Header.Get("Sync-Token")); syncTok != "" {
		if err := h.backend.ValidateSyncToken(syncTok); err != nil {
			writeAzureJSONErr(w, http.StatusPreconditionFailed, "InvalidSyncToken", "The Sync-Token is invalid or expired.")
			return
		}
	}

	q := r.URL.Query()
	label := q.Get("label")
	path := r.URL.Path

	if strings.HasPrefix(path, "/locks/") {
		key, _ := url.PathUnescape(strings.TrimPrefix(path, "/locks/"))
		locked := r.Method == http.MethodPut
		entry, err := h.backend.SetAppConfigLock(key, label, locked)
		if err != nil {
			writeAzureJSONErr(w, http.StatusNotFound, "NotFound", "Key-value not found.")
			return
		}
		w.Header().Set("Sync-Token", h.backend.CurrentSyncToken())
		writeAppConfigJSON(w, http.StatusOK, "application/vnd.microsoft.appconfig.kv+json; charset=utf-8", formatAppCfgKV(entry))
		return
	}

	if path == "/kv" || path == "/kv/" {
		items := h.backend.ListAppConfigKVs(q.Get("key"), label)
		res := make([]map[string]any, 0, len(items))
		for _, it := range items {
			cp := it
			res = append(res, formatAppCfgKV(&cp))
		}
		w.Header().Set("Sync-Token", h.backend.CurrentSyncToken())
		writeAppConfigJSON(w, http.StatusOK, "application/vnd.microsoft.appconfig.kvset+json; charset=utf-8", map[string]any{"items": res})
		return
	}

	if strings.HasPrefix(path, "/kv/") {
		key, _ := url.PathUnescape(strings.TrimPrefix(path, "/kv/"))
		switch r.Method {
		case http.MethodPut:
			var req struct {
				Value       string            `json:"value"`
				ContentType string            `json:"content_type"`
				Tags        map[string]string `json:"tags"`
			}
			if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
				writeAzureJSONErr(w, http.StatusBadRequest, "InvalidInput", "Malformed JSON body.")
				return
			}
			entry, err := h.backend.PutAppConfigKV(key, label, req.Value, req.ContentType, r.Header.Get("If-Match"), r.Header.Get("If-None-Match"), req.Tags)
			if err != nil {
				switch {
				case errors.Is(err, errLocked):
					writeAzureJSONErr(w, http.StatusConflict, "Conflict", "Key-value is locked.")
				case errors.Is(err, errPrecondition):
					writeAzureJSONErr(w, http.StatusPreconditionFailed, "PreconditionFailed", "ETag condition not met.")
				default:
					writeAzureJSONErrWithOrigin(w, http.StatusInternalServerError, "InternalError", errmap.NormalizeDomainError(err).Message, errmap.OriginFromError(errmap.FromError(err), http.StatusInternalServerError))
				}
				return
			}
			w.Header().Set("ETag", `"`+entry.ETag+`"`)
			w.Header().Set("Sync-Token", h.backend.CurrentSyncToken())
			writeAppConfigJSON(w, http.StatusOK, "application/vnd.microsoft.appconfig.kv+json; charset=utf-8", formatAppCfgKV(entry))

		case http.MethodGet:
			entry, err := h.backend.GetAppConfigKV(key, label, r.Header.Get("If-None-Match"))
			if err != nil {
				if errors.Is(err, errNotModified) {
					w.Header().Set("ETag", `"`+strings.Trim(r.Header.Get("If-None-Match"), `"`)+`"`)
					w.Header().Set("Sync-Token", h.backend.CurrentSyncToken())
					w.WriteHeader(http.StatusNotModified)
					return
				}
				writeAzureJSONErr(w, http.StatusNotFound, "NotFound", "Key-value not found.")
				return
			}
			w.Header().Set("ETag", `"`+entry.ETag+`"`)
			w.Header().Set("Sync-Token", h.backend.CurrentSyncToken())
			writeAppConfigJSON(w, http.StatusOK, "application/vnd.microsoft.appconfig.kv+json; charset=utf-8", formatAppCfgKV(entry))

		case http.MethodDelete:
			entry, err := h.backend.DeleteAppConfigKV(key, label)
			if err != nil {
				switch {
				case errors.Is(err, errLocked):
					writeAzureJSONErr(w, http.StatusConflict, "Conflict", "Key-value is locked.")
				case errors.Is(err, errNotFound):
					w.Header().Set("Sync-Token", h.backend.CurrentSyncToken())
					w.WriteHeader(http.StatusNoContent)
				default:
					writeAzureJSONErrWithOrigin(w, http.StatusInternalServerError, "InternalError", errmap.NormalizeDomainError(err).Message, errmap.OriginFromError(errmap.FromError(err), http.StatusInternalServerError))
				}
				return
			}
			w.Header().Set("Sync-Token", h.backend.CurrentSyncToken())
			writeAppConfigJSON(w, http.StatusOK, "application/vnd.microsoft.appconfig.kv+json; charset=utf-8", formatAppCfgKV(entry))
		}
	}
}

func formatAppCfgKV(e *appConfigKV) map[string]any {
	var lbl any
	if e.Label != "" {
		lbl = e.Label
	}
	return map[string]any{
		"etag":          e.ETag,
		"key":           e.Key,
		"label":         lbl,
		"content_type":  e.ContentType,
		"value":         e.Value,
		"last_modified": e.LastModified,
		"locked":        e.Locked,
		"tags":          e.Tags,
	}
}

// ---------------------------------------------------------------------------
// Error & Response Helpers
// ---------------------------------------------------------------------------

func writeAWSJSONErrWithOrigin(w http.ResponseWriter, status int, code, msg string, opts protocol.AWSJSONResponseOptions, origin errmap.ErrorOrigin) {
	if status >= http.StatusBadRequest {
		if origin == "" {
			origin = errmap.StatusFallbackOrigin(status)
		}
		errmap.SetOriginHeader(w.Header(), origin)
	}
	_ = protocol.WriteAWSJSONError(w, status, code, msg, opts)
}

func (h *Handler) writeAWSErr(w http.ResponseWriter, err error, opts protocol.AWSJSONResponseOptions, notFoundCode, existsCode string) {
	switch {
	case errors.Is(err, errNotFound):
		writeAWSJSONErrWithOrigin(w, http.StatusBadRequest, notFoundCode, "The requested resource was not found.", opts, errmap.OriginGCPBackend)
	case errors.Is(err, errAlreadyExists):
		writeAWSJSONErrWithOrigin(w, http.StatusBadRequest, existsCode, "The specified resource already exists.", opts, errmap.OriginGCPBackend)
	case errors.Is(err, errInvalidCiphertext):
		writeAWSJSONErrWithOrigin(w, http.StatusBadRequest, "InvalidCiphertextException", "The ciphertext refers to a customer master key that does not exist, does not exist in this region, or you are not allowed to access.", opts, errmap.OriginBridgeValidation)
	case errors.Is(err, errInvalidSignature):
		writeAWSJSONErrWithOrigin(w, http.StatusBadRequest, "KMSInvalidSignatureException", "Signature verification failed.", opts, errmap.OriginBridgeValidation)
	case errors.Is(err, errIncorrectKey):
		writeAWSJSONErrWithOrigin(w, http.StatusBadRequest, "IncorrectKeyException", "The request was rejected because the specified KeyId does not match the key used to encrypt the ciphertext.", opts, errmap.OriginBridgeValidation)
	case errors.Is(err, errDisabledKey):
		writeAWSJSONErrWithOrigin(w, http.StatusBadRequest, "DisabledException", "The specified key is disabled.", opts, errmap.OriginBridgeValidation)
	case errors.Is(err, errInvalidKeyState):
		writeAWSJSONErrWithOrigin(w, http.StatusBadRequest, "KMSInvalidStateException", "The specified key is pending deletion.", opts, errmap.OriginBridgeValidation)
	case errors.Is(err, errInvalidKeyUsage):
		writeAWSJSONErrWithOrigin(w, http.StatusBadRequest, "InvalidKeyUsageException", "The key usage is invalid for this operation.", opts, errmap.OriginBridgeValidation)
	case errors.Is(err, errAccessDenied):
		msg := "User is not authorized to perform this operation."
		if detail := strings.TrimSpace(strings.TrimPrefix(err.Error(), errAccessDenied.Error())); detail != "" {
			detail = strings.TrimSpace(strings.TrimPrefix(detail, ":"))
			if detail != "" {
				msg = errmap.SanitizeWireMessage(msg + " " + detail)
			}
		}
		writeAWSJSONErrWithOrigin(w, http.StatusForbidden, "AccessDeniedException", msg, opts, errmap.OriginGCPIAM)
	default:
		origin := errmap.OriginFromError(errmap.FromError(err), http.StatusBadRequest)
		writeAWSJSONErrWithOrigin(w, http.StatusBadRequest, "InvalidRequestException", errmap.SanitizeWireMessage(err.Error()), opts, origin)
	}
}

func (h *Handler) writeFaultErr(w http.ResponseWriter, r *http.Request, err error) {
	w.Header().Set("Retry-After", "2")
	switch status.Code(err) {
	case codes.ResourceExhausted:
		if r.Header.Get("X-Amz-Target") != "" {
			writeAWSJSONErrWithOrigin(w, http.StatusTooManyRequests, "ThrottlingException", "Rate exceeded.", protocol.AWSJSONResponseOptions{Version: "1.1"}, errmap.OriginGCPQuota)
			return
		}
		writeAzureJSONErrWithOrigin(w, http.StatusTooManyRequests, "Throttled", "Too many requests.", errmap.OriginGCPQuota)
	default:
		if r.Header.Get("X-Amz-Target") != "" {
			writeAWSJSONErrWithOrigin(w, http.StatusServiceUnavailable, "InternalServiceError", "Upstream backend unavailable.", protocol.AWSJSONResponseOptions{Version: "1.1"}, errmap.OriginGCPBackend)
			return
		}
		writeAzureJSONErrWithOrigin(w, http.StatusServiceUnavailable, "ServiceUnavailable", "Upstream backend unavailable.", errmap.OriginGCPBackend)
	}
}

func writeKVJSON(w http.ResponseWriter, status int, v any) {
	b, _ := json.Marshal(v)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(b)))
	if status >= http.StatusBadRequest && w.Header().Get(errmap.HeaderBridgeErrorOrigin) == "" {
		errmap.SetOriginHeader(w.Header(), errmap.StatusFallbackOrigin(status))
	}
	w.WriteHeader(status)
	_, _ = w.Write(b)
}

func writeAppConfigJSON(w http.ResponseWriter, status int, ct string, v any) {
	b, _ := json.Marshal(v)
	w.Header().Set("Content-Type", ct)
	w.Header().Set("Content-Length", strconv.Itoa(len(b)))
	if status >= http.StatusBadRequest && w.Header().Get(errmap.HeaderBridgeErrorOrigin) == "" {
		errmap.SetOriginHeader(w.Header(), errmap.StatusFallbackOrigin(status))
	}
	w.WriteHeader(status)
	_, _ = w.Write(b)
}

func writeAzureJSONErr(w http.ResponseWriter, status int, code, msg string) {
	writeAzureJSONErrWithOrigin(w, status, code, msg, "")
}

func writeAzureJSONErrWithOrigin(w http.ResponseWriter, status int, code, msg string, origin errmap.ErrorOrigin) {
	b, _ := json.Marshal(map[string]any{
		"error": map[string]any{
			"code":    code,
			"message": msg,
		},
	})
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(b)))
	if status >= http.StatusBadRequest {
		if origin == "" {
			origin = errmap.StatusFallbackOrigin(status)
		}
		errmap.SetOriginHeader(w.Header(), origin)
	}
	w.WriteHeader(status)
	_, _ = w.Write(b)
}

func strField(m map[string]any, key string) string {
	v, _ := m[key].(string)
	return v
}

func parseBoundedIntField(req map[string]any, key string, minVal, maxVal int) (int, bool, error) {
	raw, exists := req[key]
	if !exists || raw == nil {
		return 0, false, nil
	}
	n, ok := raw.(float64)
	if !ok || math.IsNaN(n) || math.IsInf(n, 0) || math.Trunc(n) != n {
		return 0, true, fmt.Errorf("%s must be an integer between %d and %d", key, minVal, maxVal)
	}
	if n < float64(minVal) || n > float64(maxVal) {
		return 0, true, fmt.Errorf("%s must be between %d and %d", key, minVal, maxVal)
	}
	return int(n), true, nil
}

func strSliceField(m map[string]any, key string) []string {
	raw, ok := m[key].([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(raw))
	for _, it := range raw {
		if s, ok := it.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

func strMapField(m map[string]any, key string) map[string]string {
	raw, ok := m[key].(map[string]any)
	if !ok {
		return nil
	}
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		if s, ok := v.(string); ok {
			out[k] = s
		}
	}
	return out
}

var (
	_ = sha256.Size
	_ = sha512.Size
)
