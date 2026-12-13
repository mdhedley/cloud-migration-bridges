package genai

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/semantics"
)

const maxInboundBodyBytes = 16 << 20 // 16 MiB

// Handler routes AWS Bedrock Runtime and Azure OpenAI requests through
// validation, Model Armor guardrails, and Vertex AI translation.
type Handler struct {
	cfg     Config
	backend Backend
}

// NewHandler constructs a genai Handler.
func NewHandler(cfg Config, backend Backend) *Handler {
	return &Handler{
		cfg:     cfg,
		backend: backend,
	}
}

// OperationClassifier classifies Bedrock and Azure OpenAI routes for CPGuard.
func (h *Handler) OperationClassifier(r *http.Request, _ protocol.Classification) (cpguard.EvalRequest, bool) {
	if r == nil || r.URL == nil {
		return cpguard.EvalRequest{}, false
	}
	p := strings.ToLower(r.URL.Path)

	switch {
	case strings.HasPrefix(p, "/model-customization-jobs") && r.Method == http.MethodPost:
		return cpguard.EvalRequest{
			Operation: "CreateModelCustomizationJob",
			Class:     cpguard.ClassControlWrite,
			Resource:  p,
			Checker: func(context.Context, string) (bool, error) {
				return false, nil
			},
		}, true
	case strings.HasPrefix(p, "/guardrails") && (r.Method == http.MethodPost || r.Method == http.MethodPut):
		return cpguard.EvalRequest{
			Operation: "CreateGuardrail",
			Class:     cpguard.ClassControlWrite,
			Resource:  p,
			Checker: func(context.Context, string) (bool, error) {
				return false, nil
			},
		}, true
	case strings.HasPrefix(p, "/guardrails") && r.Method == http.MethodDelete:
		return cpguard.EvalRequest{
			Operation: "DeleteGuardrail",
			Class:     cpguard.ClassControlDestructive,
			Resource:  p,
		}, true
	case r.Method == http.MethodGet && (strings.HasPrefix(p, "/foundation-models") || strings.HasPrefix(p, "/guardrails")):
		return cpguard.EvalRequest{
			Operation: "ListFoundationModels",
			Class:     cpguard.ClassControlRead,
			Resource:  p,
		}, true
	default:
		return cpguard.EvalRequest{
			Operation: operationNameForPath(p),
			Class:     cpguard.ClassData,
			Resource:  r.URL.Path,
		}, true
	}
}

// AuditTargetExtractor supplies Layer 4 audit target attribution for Bedrock & AOAI.
func ExtractAuditTarget(r *http.Request, _ protocol.Classification) audit.TargetInfo {
	if r == nil || r.URL == nil {
		return audit.TargetInfo{GCPService: "aiplatform.googleapis.com"}
	}
	p := r.URL.Path
	if strings.HasPrefix(strings.ToLower(p), "/guardrail/") {
		return audit.TargetInfo{
			Resource:   p,
			RawKey:     p,
			GCPService: "modelarmor.googleapis.com",
		}
	}
	return audit.TargetInfo{
		Resource:   p,
		RawKey:     p,
		GCPService: "aiplatform.googleapis.com",
	}
}

// ServeHTTP handles requests when invoked directly without pipeline error mapping.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if err := h.HandleError(w, r); err != nil {
		cls, ok := protocol.ClassificationFromContext(r.Context())
		if !ok {
			cls, _ = protocol.Classify(r)
		}
		de := errmap.NormalizeDomainError(err)
		if cls.Protocol == protocol.ProtocolAzureREST {
			_ = errmap.WriteAzureREST(w, r, de, errmap.AzureRESTOptions{Flavor: errmap.AzureFlavorJSON})
			return
		}
		_ = errmap.WriteAWSJSON(w, de, errmap.AWSJSONOptions{Service: errmap.AWSJSONGeneric})
	}
}

// HandleError dispatches the request and returns domain/upstream errors to bridgecore.Pipeline.
func (h *Handler) HandleError(w http.ResponseWriter, r *http.Request) error {
	if err := h.verifyExplicitBearerToken(r.Context(), r); err != nil {
		return err
	}
	if r.Method != http.MethodPost {
		return &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			Code:       "MethodNotAllowed",
			HTTPStatus: http.StatusMethodNotAllowed,
			Message:    "POST method is required",
			ExtraHeaders: map[string]string{
				"X-Bridge-Error-Origin": "bridge-validation",
			},
		}
	}

	rawPath := r.URL.EscapedPath()
	if rawPath == "" {
		rawPath = r.URL.Path
	}

	// Bedrock routes: /model/{modelId}/{converse|converse-stream|invoke|invoke-with-response-stream}
	if modelID, action, ok := parseBedrockModelRoute(rawPath); ok {
		switch action {
		case "converse":
			return h.handleBedrockConverse(w, r, modelID, false)
		case "converse-stream":
			return h.handleBedrockConverse(w, r, modelID, true)
		case "invoke":
			return h.handleBedrockInvoke(w, r, modelID, false)
		case "invoke-with-response-stream":
			return h.handleBedrockInvoke(w, r, modelID, true)
		}
	}

	// Bedrock standalone guardrail apply: /guardrail/{id}/version/{ver}/apply
	if guardrailID, ok := parseBedrockGuardrailRoute(rawPath); ok {
		return h.handleBedrockApplyGuardrail(w, r, guardrailID)
	}

	// Azure OpenAI routes: /openai/deployments/{deployment}/{chat/completions|responses|embeddings}
	if deployment, action, ok := parseAOAIRoute(rawPath); ok {
		switch action {
		case "chat/completions":
			return h.handleAOAIChatCompletions(w, r, deployment)
		case "responses":
			return h.handleAOAIResponses(w, r, deployment)
		case "embeddings":
			return h.handleAOAIEmbeddings(w, r, deployment)
		}
	}

	return &errmap.DomainError{
		Kind:       errmap.KindNotFound,
		Code:       "NotFound",
		HTTPStatus: http.StatusNotFound,
		Message:    "unsupported GenAI bridge route: " + r.URL.Path,
		ExtraHeaders: map[string]string{
			"X-Bridge-Error-Origin": "bridge-validation",
		},
	}
}

func (h *Handler) verifyExplicitBearerToken(ctx context.Context, r *http.Request) error {
	if r == nil {
		return nil
	}
	authHdr, err := auth.ExtractSingleAuthorizationHeader(r.Header)
	if err != nil {
		return &errmap.DomainError{
			Kind:       errmap.KindUnauthenticated,
			HTTPStatus: http.StatusUnauthorized,
			Code:       "Unauthorized",
			Message:    "Conflicting or multiple Authorization headers are not permitted.",
			Cause:      err,
		}
	}
	if p, ok := auth.PrincipalFromContext(ctx); ok && p != nil && p.AuthMethod == auth.AuthMethodAzureBearerJWT {
		return nil
	}
	rawTok, isBearer := auth.ParseBearerToken(authHdr)
	if !isBearer {
		return nil
	}
	if rawTok == "" || h.cfg.JWKSVerifier == nil {
		return &errmap.DomainError{
			Kind:       errmap.KindUnauthenticated,
			HTTPStatus: http.StatusUnauthorized,
			Code:       "Unauthorized",
			Message:    "Invalid or unauthorized Bearer token.",
		}
	}
	claims, err := h.cfg.JWKSVerifier.Verify(ctx, rawTok)
	if err != nil {
		return &errmap.DomainError{
			Kind:       errmap.KindUnauthenticated,
			HTTPStatus: http.StatusUnauthorized,
			Code:       "Unauthorized",
			Message:    "Invalid or unauthorized Bearer token.",
			Cause:      err,
		}
	}
	if p, ok := auth.PrincipalFromContext(ctx); ok && p != nil {
		if sub := claims.PrimarySubject(); sub != "" {
			p.FederatedSubject = sub
			p.ObjectID = claims.ObjectID
			p.TenantID = claims.TenantID
			p.ActorVerified = true
			p.ActorClaims = claims
		}
	}
	return nil
}

func parseBedrockModelRoute(rawPath string) (modelID, action string, ok bool) {
	trimmed := strings.TrimPrefix(rawPath, "/")
	if !strings.HasPrefix(trimmed, "model/") {
		return "", "", false
	}
	rest := strings.TrimPrefix(trimmed, "model/")
	idx := strings.LastIndex(rest, "/")
	if idx <= 0 || idx >= len(rest)-1 {
		return "", "", false
	}
	modelID = rest[:idx]
	action = strings.ToLower(rest[idx+1:])
	switch action {
	case "converse", "converse-stream", "invoke", "invoke-with-response-stream":
		return modelID, action, true
	default:
		return "", "", false
	}
}

func parseBedrockGuardrailRoute(rawPath string) (guardrailID string, ok bool) {
	trimmed := strings.Trim(rawPath, "/")
	segs := strings.Split(trimmed, "/")
	if len(segs) == 5 && segs[0] == "guardrail" && segs[2] == "version" && segs[4] == "apply" && segs[1] != "" && segs[3] != "" {
		return segs[1], true
	}
	return "", false
}

func (h *Handler) resolveRouteForSurface(ctx context.Context, rawModelID, sourceOp string, isAOAI bool) (RouteTarget, error) {
	route, err := h.cfg.ResolveRoute(rawModelID)
	if err == nil {
		return route, nil
	}
	var de *errmap.DomainError
	if errors.As(err, &de) && de.Origin == errmap.OriginBridgeSemanticStrict {
		if sourceOp == "" {
			sourceOp = "unknown"
		}
		if h.cfg.Metrics != nil {
			h.cfg.Metrics.RecordSemanticRejection("genai-bedrock-aoai", sourceOp, SemanticGuardUnsupportedModel, semantics.MetricModeStrictRejected)
		}
		semantics.RecordContextGuard(ctx, SemanticGuardUnsupportedModel, semantics.MetricModeStrictRejected)
		if isAOAI {
			cp := *de
			cp.Kind = errmap.KindNotFound
			cp.Code = "DeploymentNotFound"
			cp.HTTPStatus = http.StatusNotFound
			if de.ExtraHeaders != nil {
				cp.ExtraHeaders = maps.Clone(de.ExtraHeaders)
			}
			return RouteTarget{}, &cp
		}
	}
	return RouteTarget{}, err
}

func parseAOAIRoute(rawPath string) (deployment, action string, ok bool) {
	trimmed := strings.TrimPrefix(rawPath, "/")
	lowerTrimmed := strings.ToLower(strings.TrimSuffix(trimmed, "/"))
	switch lowerTrimmed {
	case "openai/v1/responses", "v1/responses":
		return "", "responses", true
	case "openai/v1/chat/completions", "v1/chat/completions":
		return "", "chat/completions", true
	case "openai/v1/embeddings", "v1/embeddings":
		return "", "embeddings", true
	}
	if !strings.HasPrefix(trimmed, "openai/deployments/") {
		return "", "", false
	}
	rest := strings.TrimPrefix(trimmed, "openai/deployments/")
	slash := strings.IndexByte(rest, '/')
	if slash <= 0 || slash >= len(rest)-1 {
		return "", "", false
	}
	deployment = rest[:slash]
	action = strings.ToLower(strings.TrimSuffix(rest[slash+1:], "/"))
	switch action {
	case "chat/completions", "responses", "embeddings":
		return deployment, action, true
	default:
		return "", "", false
	}
}

func operationNameForPath(lowerPath string) string {
	switch {
	case strings.HasSuffix(lowerPath, "/converse"):
		return "Converse"
	case strings.HasSuffix(lowerPath, "/converse-stream"):
		return "ConverseStream"
	case strings.HasSuffix(lowerPath, "/invoke"):
		return "InvokeModel"
	case strings.HasSuffix(lowerPath, "/invoke-with-response-stream"):
		return "InvokeModelWithResponseStream"
	case strings.HasSuffix(lowerPath, "/apply"):
		return "ApplyGuardrail"
	case strings.HasSuffix(lowerPath, "/chat/completions"):
		return "ChatCompletionsCreate"
	case strings.HasSuffix(lowerPath, "/responses"):
		return "ResponsesCreate"
	case strings.HasSuffix(lowerPath, "/embeddings"):
		return "EmbeddingsCreate"
	default:
		return lowerPath
	}
}

func setResolvedModelHeader(w http.ResponseWriter, route RouteTarget) {
	if route.Mapped && route.ModelName != "" {
		w.Header().Set(HeaderBridgeResolvedModel, route.ModelName)
	}
}

func writeJSONResponse(w http.ResponseWriter, status int, payload any, extraHeaders map[string]string) {
	raw, _ := json.Marshal(payload)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	for k, val := range extraHeaders {
		w.Header().Set(k, val)
	}
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}
