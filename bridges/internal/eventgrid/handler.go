package eventgrid

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/protocol"
)

// Handler implements HTTP wire routing, CPGuard operation classification,
// and Layer 4 audit extraction for 06-azure-eventgrid.
type Handler struct {
	cfg     Config
	backend *Backend
}

// NewHandler constructs a Handler for backend.
func NewHandler(cfg Config, backend *Backend) *Handler {
	return &Handler{
		cfg:     cfg,
		backend: backend,
	}
}

// SkipAuth permits unauthenticated webhook validation probes ONLY on /_shim/webhook.
func (h *Handler) SkipAuth(r *http.Request, _ protocol.Classification) bool {
	if r == nil || r.URL == nil {
		return false
	}
	if r.Method != http.MethodPost && r.Method != http.MethodOptions {
		return false
	}
	if !strings.EqualFold(r.URL.Path, "/_shim/webhook") {
		return false
	}
	for _, v := range r.Header.Values("Authorization") {
		if strings.TrimSpace(v) != "" {
			return false
		}
	}
	for _, v := range r.Header.Values(auth.HeaderBridgeActorToken) {
		if strings.TrimSpace(v) != "" {
			return false
		}
	}
	if len(r.Header.Values("aeg-sas-key")) > 0 {
		return false
	}
	if len(r.Header.Values("aeg-sas-token")) > 0 {
		return false
	}
	return true
}

// OperationClassifier implements bridgecore.OperationClassifier for CPGuard.
func (h *Handler) OperationClassifier(r *http.Request, _ protocol.Classification) (cpguard.EvalRequest, bool) {
	if r == nil || r.URL == nil {
		return cpguard.EvalRequest{}, false
	}
	path := strings.ToLower(r.URL.Path)

	// Data-plane routes and webhook validation bypass ARM DDL checks.
	if path == "/_shim/webhook" ||
		path == "/api/events" ||
		strings.HasSuffix(path, "/api/events") ||
		strings.HasSuffix(path, ":publish") ||
		strings.HasSuffix(path, ":receive") ||
		strings.HasSuffix(path, ":acknowledge") ||
		strings.HasSuffix(path, ":release") ||
		strings.HasSuffix(path, ":reject") ||
		strings.HasSuffix(path, ":renewlock") {
		return cpguard.EvalRequest{
			Class:     cpguard.ClassData,
			Operation: classifyDataOp(r),
		}, true
	}

	// ARM / management control plane
	switch r.Method {
	case http.MethodGet, http.MethodHead:
		return cpguard.EvalRequest{
			Class:     cpguard.ClassControlRead,
			Operation: "GetEventGridResource",
			Resource:  r.URL.Path,
		}, true
	case http.MethodPut, http.MethodPatch:
		topicName, subName, isSub := parseARMPath(r.URL.Path)
		return cpguard.EvalRequest{
			Class:     cpguard.ClassControlWrite,
			Operation: "CreateEventSubscription",
			Resource:  r.URL.Path,
			Checker: func(context.Context, string) (bool, error) {
				if isSub {
					return h.backend.SubscriptionExists(topicName, subName), nil
				}
				return h.backend.TopicExists(topicName), nil
			},
		}, true
	case http.MethodDelete:
		return cpguard.EvalRequest{
			Class:     cpguard.ClassControlDestructive,
			Operation: "DeleteEventGridResource",
			Resource:  r.URL.Path,
		}, true
	default:
		return cpguard.EvalRequest{
			Class:     cpguard.ClassData,
			Operation: r.Method,
		}, true
	}
}

// AuditTargetExtractor implements bridgecore.AuditTargetExtractor for Layer 4 audit logs.
func (h *Handler) AuditTargetExtractor(r *http.Request, _ protocol.Classification) audit.TargetInfo {
	if r == nil || r.URL == nil {
		return audit.TargetInfo{GCPService: "eventarc.googleapis.com"}
	}
	res := h.resolveResourceLabel(r)
	cat := audit.CategoryDataWrite
	gcpSvc := "eventarc.googleapis.com"
	gcpRes := "projects/" + h.cfg.GCPProjectID + "/locations/" + h.cfg.GCPRegion + "/messageBuses/eg-" + sanitizeID(res)

	lower := strings.ToLower(r.URL.Path)
	switch {
	case strings.HasSuffix(lower, ":receive"):
		cat = audit.CategoryDataRead
		gcpSvc = "pubsub.googleapis.com"
		gcpRes = "projects/" + h.cfg.GCPProjectID + "/subscriptions/" + sanitizeID(res)
	case strings.HasSuffix(lower, ":acknowledge") || strings.HasSuffix(lower, ":release") || strings.HasSuffix(lower, ":reject") || strings.HasSuffix(lower, ":renewlock"):
		cat = audit.CategoryDataWrite
		gcpSvc = "pubsub.googleapis.com"
		gcpRes = "projects/" + h.cfg.GCPProjectID + "/subscriptions/" + sanitizeID(res)
	case lower == "/_shim/webhook":
		cat = audit.CategoryDataRead
	case !strings.HasSuffix(lower, "/api/events") && !strings.HasSuffix(lower, ":publish"):
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			cat = audit.CategoryAdminRead
		} else if r.Method == http.MethodPut || r.Method == http.MethodPatch || r.Method == http.MethodDelete {
			cat = audit.CategoryAdminWrite
		}
	}

	return audit.TargetInfo{
		Resource:    res,
		RawKey:      res,
		Category:    cat,
		GCPService:  gcpSvc,
		GCPResource: gcpRes,
	}
}

// HandleError implements bridgecore.ErrorHandler.
func (h *Handler) HandleError(w http.ResponseWriter, r *http.Request) error {
	if r == nil || r.URL == nil {
		return badRequestErr("Invalid request.")
	}
	ctx := r.Context()
	path := r.URL.Path
	lowerPath := strings.ToLower(path)

	// 1. Webhook validation handshake (unauthenticated when SkipAuth matched)
	if strings.EqualFold(path, "/_shim/webhook") {
		if err := h.verifyExplicitAuthHeaders(ctx, r); err != nil {
			return err
		}
		return h.handleWebhookValidation(w, r)
	}

	// 2. Enforce explicit Bearer/SAS verification in all modes (including WORKLOAD_PASSTHROUGH).
	if err := h.verifyExplicitAuthHeaders(ctx, r); err != nil {
		return err
	}

	// 3. Event Domains publish: POST /domains/{domain}/api/events
	if r.Method == http.MethodPost && strings.HasPrefix(lowerPath, "/domains/") && strings.HasSuffix(lowerPath, "/api/events") {
		domName := extractSegmentBetween(path, "/domains/", "/api/events")
		if domName == "" {
			return badRequestErr("Event domain name is required.")
		}
		events, err := h.parseInboundEvents(r, "/domains/"+domName, true)
		if err != nil {
			return err
		}
		if err := h.backend.PublishDomainEvents(ctx, domName, events, extractForwardHeaders(r)); err != nil {
			return err
		}
		w.Header().Set("x-ms-request-id", uuid.NewString())
		w.WriteHeader(http.StatusOK)
		return nil
	}

	// 4. Custom Topic publish: POST /topics/{topic}/api/events or bare POST /api/events
	if r.Method == http.MethodPost && (lowerPath == "/api/events" || strings.HasSuffix(lowerPath, "/api/events")) {
		topicName := ""
		if strings.HasPrefix(lowerPath, "/topics/") {
			topicName = extractSegmentBetween(path, "/topics/", "/api/events")
		}
		if topicName == "" {
			topicName = h.resolveTopicFromHostOrDefault(r)
		}
		events, err := h.parseInboundEvents(r, "/topics/"+topicName, false)
		if err != nil {
			return err
		}
		if err := h.backend.PublishTopicEvents(ctx, topicName, events, extractForwardHeaders(r)); err != nil {
			return err
		}
		w.Header().Set("x-ms-request-id", uuid.NewString())
		w.WriteHeader(http.StatusOK)
		return nil
	}

	// 5. Namespace publish: POST /topics/{topic}:publish
	if r.Method == http.MethodPost && strings.HasPrefix(lowerPath, "/topics/") && strings.HasSuffix(lowerPath, ":publish") {
		topicName := strings.Trim(path[len("/topics/"):len(path)-len(":publish")], "/")
		if topicName == "" {
			return badRequestErr("Topic name is required.")
		}
		events, err := h.parseInboundEvents(r, "/topics/"+topicName, false)
		if err != nil {
			return err
		}
		if err := h.backend.PublishTopicEvents(ctx, topicName, events, extractForwardHeaders(r)); err != nil {
			return err
		}
		w.Header().Set("x-ms-request-id", uuid.NewString())
		w.WriteHeader(http.StatusOK)
		return nil
	}

	// 6. Namespace Pull Delivery: POST /topics/{topic}/eventsubscriptions/{sub}:{action}
	if r.Method == http.MethodPost {
		if topicName, subName, action, ok := parseNamespaceSubAction(path); ok {
			return h.handleNamespaceSubAction(w, r, topicName, subName, action)
		}
	}

	// 7. ARM Control Plane (guarded by CPGuard)
	if err := h.handleARMControlPlane(w, r); err != nil {
		return err
	}
	return nil
}

func (h *Handler) verifyExplicitAuthHeaders(ctx context.Context, r *http.Request) error {
	authHdr, err := auth.ExtractSingleAuthorizationHeader(r.Header)
	if err != nil {
		return unauthErr("Conflicting or multiple Authorization headers are not permitted.")
	}
	if rawTok, isBearer := auth.ParseBearerToken(authHdr); isBearer {
		if rawTok == "" || h.cfg.JWKSVerifier == nil {
			return unauthErr("Invalid or unauthorized Bearer token.")
		}
		claims, err := h.cfg.JWKSVerifier.Verify(ctx, rawTok)
		if err != nil {
			return unauthErr("Invalid or unauthorized Bearer token.")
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
	}

	if strings.EqualFold(authHdr, "SharedAccessSignature") ||
		(len(authHdr) > len("SharedAccessSignature ") && strings.EqualFold(authHdr[:len("SharedAccessSignature ")], "SharedAccessSignature ")) {
		if h.cfg.AuthMode == auth.AuthModeFederatedPrincipal {
			return unauthErr("SharedAccessSignature is not permitted in FEDERATED_PRINCIPAL mode.")
		}
		if h.cfg.SecretProvider == nil {
			return unauthErr("Invalid SharedAccessSignature.")
		}
		if _, err := auth.VerifyAzureSharedAccessSignature(ctx, authHdr, h.cfg.SecretProvider, time.Now); err != nil {
			return unauthErr("Invalid SharedAccessSignature.")
		}
	}

	if vals := r.Header.Values("aeg-sas-key"); len(vals) > 0 {
		sasKey := strings.TrimSpace(vals[0])
		if h.cfg.AuthMode == auth.AuthModeFederatedPrincipal {
			return unauthErr("aeg-sas-key is not permitted in FEDERATED_PRINCIPAL mode.")
		}
		if sasKey == "" || h.cfg.SecretProvider == nil {
			return unauthErr("Invalid aeg-sas-key.")
		}
		if _, err := auth.VerifyAPIKey(ctx, "aeg-sas-key", sasKey, h.cfg.SecretProvider); err != nil {
			return unauthErr("Invalid aeg-sas-key.")
		}
	}

	if vals := r.Header.Values("aeg-sas-token"); len(vals) > 0 {
		sasTok := strings.TrimSpace(vals[0])
		if h.cfg.AuthMode == auth.AuthModeFederatedPrincipal {
			return unauthErr("aeg-sas-token is not permitted in FEDERATED_PRINCIPAL mode.")
		}
		if sasTok == "" || h.cfg.SecretProvider == nil {
			return unauthErr("Invalid aeg-sas-token.")
		}
		if _, err := auth.VerifyAzureSharedAccessSignature(ctx, sasTok, h.cfg.SecretProvider, time.Now); err != nil {
			return unauthErr("Invalid aeg-sas-token.")
		}
	}

	return nil
}

func (h *Handler) handleWebhookValidation(w http.ResponseWriter, r *http.Request) error {
	if r.Method == http.MethodOptions {
		w.Header().Set("WebHook-Allowed-Origin", "*")
		w.Header().Set("WebHook-Allowed-Rate", "*")
		w.Header().Set("x-ms-request-id", uuid.NewString())
		w.WriteHeader(http.StatusOK)
		return nil
	}
	if r.Method != http.MethodPost {
		return badRequestErr("Unsupported HTTP method for /_shim/webhook.")
	}
	raw, err := h.readBoundedBody(r)
	if err != nil {
		return err
	}
	var events []struct {
		EventType string `json:"eventType"`
		Data      struct {
			ValidationCode string `json:"validationCode"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &events); err != nil || len(events) == 0 {
		return badRequestErr("Invalid SubscriptionValidationEvent payload.")
	}
	if events[0].EventType != "Microsoft.EventGrid.SubscriptionValidationEvent" || strings.TrimSpace(events[0].Data.ValidationCode) == "" {
		return badRequestErr("Missing Microsoft.EventGrid.SubscriptionValidationEvent validationCode.")
	}
	return writeJSON(w, http.StatusOK, SubscriptionValidationResponse{
		ValidationResponse: events[0].Data.ValidationCode,
	})
}

func (h *Handler) parseInboundEvents(r *http.Request, defaultSource string, isDomain bool) ([]CloudEvent, error) {
	raw, err := h.readBoundedBody(r)
	if err != nil {
		return nil, err
	}

	mediaType := parseMediaType(r.Header.Get("Content-Type"))
	actor := ""
	if p, ok := auth.PrincipalFromContext(r.Context()); ok && p != nil {
		actor = p.ActorLabel()
	}
	tp := strings.TrimSpace(r.Header.Get("traceparent"))
	now := time.Now().UTC()

	// HTTP Binary CloudEvents mode (ce-specversion header takes precedence even when Content-Type is application/json).
	if ceSpec := strings.TrimSpace(r.Header.Get("ce-specversion")); ceSpec != "" {
		if ceSpec != "1.0" {
			return nil, invalidContentTypeErr("Unsupported CloudEvents specversion.")
		}
		var dataVal any
		if len(strings.TrimSpace(string(raw))) > 0 {
			if mediaType == "" || mediaType == "application/json" || strings.HasSuffix(mediaType, "+json") {
				if err := json.Unmarshal(raw, &dataVal); err != nil {
					return nil, badRequestErr("Malformed JSON body in CloudEvents binary mode.")
				}
			} else {
				dataVal = string(raw)
			}
		}
		exts := make(map[string]any)
		for k, vals := range r.Header {
			lk := strings.ToLower(k)
			if !strings.HasPrefix(lk, "ce-") || len(vals) == 0 {
				continue
			}
			extName := strings.TrimPrefix(lk, "ce-")
			switch extName {
			case "specversion", "id", "source", "type", "subject", "time", "datacontenttype", "dataschema":
				continue
			default:
				exts[extName] = vals[0]
			}
		}
		if actor != "" && exts["actorsubject"] == nil {
			exts["actorsubject"] = actor
		}
		if tp != "" && exts["traceparent"] == nil {
			exts["traceparent"] = tp
		}
		ce := CloudEvent{
			SpecVersion:     ceSpec,
			ID:              strings.TrimSpace(r.Header.Get("ce-id")),
			Source:          strings.TrimSpace(r.Header.Get("ce-source")),
			Type:            strings.TrimSpace(r.Header.Get("ce-type")),
			Subject:         strings.TrimSpace(r.Header.Get("ce-subject")),
			Time:            strings.TrimSpace(r.Header.Get("ce-time")),
			DataContentType: firstNonEmpty(mediaType, "application/json"),
			DataSchema:      strings.TrimSpace(r.Header.Get("ce-dataschema")),
			Data:            dataVal,
			Extensions:      exts,
		}
		if err := ValidateCloudEvent(ce); err != nil {
			return nil, badRequestErr(err.Error())
		}
		return []CloudEvent{ce}, nil
	}

	switch mediaType {
	case "application/cloudevents-batch+json":
		var batch []CloudEvent
		if err := json.Unmarshal(raw, &batch); err != nil || len(batch) == 0 {
			return nil, badRequestErr("Request body must be a non-empty CloudEvents batch JSON array.")
		}
		for i := range batch {
			if batch[i].SpecVersion != "1.0" {
				if batch[i].SpecVersion != "" {
					return nil, invalidContentTypeErr("Unsupported CloudEvents specversion.")
				}
				return nil, badRequestErr("CloudEvent.specversion is required.")
			}
			if err := ValidateCloudEvent(batch[i]); err != nil {
				return nil, badRequestErr(err.Error())
			}
		}
		return batch, nil

	case "application/cloudevents+json":
		var ce CloudEvent
		if err := json.Unmarshal(raw, &ce); err != nil {
			return nil, badRequestErr("Malformed CloudEvent JSON object.")
		}
		if ce.SpecVersion != "1.0" {
			if ce.SpecVersion != "" {
				return nil, invalidContentTypeErr("Unsupported CloudEvents specversion.")
			}
			return nil, badRequestErr("CloudEvent.specversion is required.")
		}
		if err := ValidateCloudEvent(ce); err != nil {
			return nil, badRequestErr(err.Error())
		}
		return []CloudEvent{ce}, nil

	case "application/json":
		var egEvents []EventGridEvent
		if err := json.Unmarshal(raw, &egEvents); err != nil || len(egEvents) == 0 {
			return nil, badRequestErr("Request body must be a non-empty EventGridEvent JSON array.")
		}
		out := make([]CloudEvent, 0, len(egEvents))
		for _, ev := range egEvents {
			if err := ValidateEventGridEvent(ev); err != nil {
				return nil, badRequestErr(err.Error())
			}
			out = append(out, NormalizeEventGridToCloudEvent(ev, defaultSource, isDomain, h.cfg.SchemaMode, actor, tp, now))
		}
		return out, nil

	default:
		return nil, invalidContentTypeErr("Unsupported Content-Type: must be application/json, application/cloudevents+json, or application/cloudevents-batch+json.")
	}
}

func (h *Handler) handleNamespaceSubAction(w http.ResponseWriter, r *http.Request, topicName, subName, action string) error {
	ctx := r.Context()
	switch action {
	case "receive":
		maxEvents := 1
		if raw := strings.TrimSpace(r.URL.Query().Get("maxEvents")); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n < 1 || n > 100 {
				return badRequestErr("maxEvents must be an integer between 1 and 100.")
			}
			maxEvents = n
		}
		var maxWait time.Duration
		if raw := strings.TrimSpace(r.URL.Query().Get("maxWaitTime")); raw != "" {
			s, err := strconv.Atoi(raw)
			if err != nil || s < 0 || s > 120 {
				return badRequestErr("maxWaitTime must be an integer between 0 and 120.")
			}
			maxWait = time.Duration(s) * time.Second
		}
		res, err := h.backend.Receive(ctx, topicName, subName, maxEvents, maxWait)
		if err != nil {
			return err
		}
		return writeJSON(w, http.StatusOK, res)

	case "acknowledge":
		req, err := h.decodeLockTokens(r)
		if err != nil {
			return err
		}
		res, err := h.backend.Acknowledge(ctx, topicName, subName, req.LockTokens)
		if err != nil {
			return err
		}
		return writeJSON(w, http.StatusOK, res)

	case "release":
		delay := 0
		if raw := strings.TrimSpace(r.URL.Query().Get("releaseDelayInSeconds")); raw != "" {
			d, err := strconv.Atoi(raw)
			if err != nil || (d != 0 && d != 10 && d != 60 && d != 600 && d != 3600) {
				return badRequestErr("releaseDelayInSeconds must be one of 0, 10, 60, 600, 3600.")
			}
			delay = d
		}
		req, err := h.decodeLockTokens(r)
		if err != nil {
			return err
		}
		res, err := h.backend.Release(ctx, topicName, subName, req.LockTokens, delay)
		if err != nil {
			return err
		}
		return writeJSON(w, http.StatusOK, res)

	case "reject":
		req, err := h.decodeLockTokens(r)
		if err != nil {
			return err
		}
		res, err := h.backend.Reject(ctx, topicName, subName, req.LockTokens)
		if err != nil {
			return err
		}
		return writeJSON(w, http.StatusOK, res)

	case "renewlock":
		req, err := h.decodeLockTokens(r)
		if err != nil {
			return err
		}
		res, err := h.backend.RenewLock(ctx, topicName, subName, req.LockTokens)
		if err != nil {
			return err
		}
		return writeJSON(w, http.StatusOK, res)

	default:
		return &errmap.DomainError{
			Kind:       errmap.KindNotFound,
			HTTPStatus: http.StatusNotFound,
			Code:       "ResourceNotFound",
			Message:    "Unsupported Event Grid operation.",
		}
	}
}

func (h *Handler) handleARMControlPlane(w http.ResponseWriter, r *http.Request) error {
	topicName, subName, isSub := parseARMPath(r.URL.Path)
	switch r.Method {
	case http.MethodGet:
		if topicName == "" {
			return writeJSON(w, http.StatusOK, map[string]any{"value": h.backend.ListTopics()})
		}
		if isSub {
			if !h.backend.SubscriptionExists(topicName, subName) {
				return &errmap.DomainError{
					Kind:       errmap.KindNotFound,
					HTTPStatus: http.StatusNotFound,
					Code:       "ResourceNotFound",
					Message:    "Event subscription not found.",
				}
			}
			return writeJSON(w, http.StatusOK, map[string]any{"name": subName, "topic": topicName})
		}
		if !h.backend.TopicExists(topicName) {
			return &errmap.DomainError{
				Kind:       errmap.KindNotFound,
				HTTPStatus: http.StatusNotFound,
				Code:       "ResourceNotFound",
				Message:    "Topic not found.",
			}
		}
		return writeJSON(w, http.StatusOK, map[string]any{"name": topicName})

	case http.MethodPut, http.MethodPatch:
		if topicName == "" {
			return badRequestErr("Topic name is required.")
		}
		if isSub {
			var body struct {
				Properties struct {
					Filter *SubscriptionFilter `json:"filter"`
				} `json:"properties"`
			}
			if raw, err := h.readBoundedBody(r); err == nil && len(strings.TrimSpace(string(raw))) > 0 {
				_ = json.Unmarshal(raw, &body)
			}
			if err := h.backend.EnsureSubscriptionDev(r.Context(), topicName, subName, body.Properties.Filter); err != nil {
				return err
			}
			return writeJSON(w, http.StatusOK, map[string]any{"name": subName, "topic": topicName})
		}
		if err := h.backend.EnsureTopicDev(r.Context(), topicName, "namespace"); err != nil {
			return err
		}
		return writeJSON(w, http.StatusOK, map[string]any{"name": topicName})

	case http.MethodDelete:
		if topicName == "" {
			return badRequestErr("Topic name is required.")
		}
		if err := h.backend.DeleteTopicDev(topicName); err != nil {
			return err
		}
		w.Header().Set("x-ms-request-id", uuid.NewString())
		w.WriteHeader(http.StatusOK)
		return nil

	default:
		return &errmap.DomainError{
			Kind:       errmap.KindNotFound,
			HTTPStatus: http.StatusNotFound,
			Code:       "ResourceNotFound",
			Message:    "Event Grid resource or operation not found.",
		}
	}
}

func (h *Handler) readBoundedBody(r *http.Request) ([]byte, error) {
	if r.Body == nil {
		return nil, nil
	}
	limit := int64(h.cfg.MaxEventBytes)
	if limit <= 0 {
		limit = DefaultMaxEventBytes
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		return nil, badRequestErr("Failed to read request body.")
	}
	if int64(len(raw)) > limit {
		return nil, &errmap.DomainError{
			Kind:       errmap.KindPayloadTooLarge,
			HTTPStatus: http.StatusRequestEntityTooLarge,
			Code:       "PayloadTooLarge",
			Message:    "Event payload exceeds maximum allowed size.",
		}
	}
	return raw, nil
}

func (h *Handler) decodeLockTokens(r *http.Request) (LockTokensRequest, error) {
	raw, err := h.readBoundedBody(r)
	if err != nil {
		return LockTokensRequest{}, err
	}
	var req LockTokensRequest
	if len(strings.TrimSpace(string(raw))) == 0 {
		return req, badRequestErr("lockTokens array is required.")
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return req, badRequestErr("Malformed lockTokens JSON payload.")
	}
	if len(req.LockTokens) == 0 {
		return req, badRequestErr("lockTokens must contain at least one token.")
	}
	return req, nil
}

func (h *Handler) resolveTopicFromHostOrDefault(r *http.Request) string {
	host := strings.TrimSpace(r.Host)
	if host != "" {
		if idx := strings.IndexByte(host, ':'); idx >= 0 {
			host = host[:idx]
		}
		if dot := strings.IndexByte(host, '.'); dot > 0 {
			prefix := host[:dot]
			if prefix != "127" && !strings.EqualFold(prefix, "localhost") && h.backend.TopicExists(prefix) {
				return prefix
			}
		}
	}
	return h.cfg.DefaultTopicName
}

func (h *Handler) resolveResourceLabel(r *http.Request) string {
	path := r.URL.Path
	lower := strings.ToLower(path)
	if strings.HasPrefix(lower, "/domains/") {
		return firstNonEmpty(extractSegmentBetween(path, "/domains/", "/api/events"), "orders-domain")
	}
	if strings.HasPrefix(lower, "/topics/") {
		if strings.HasSuffix(lower, "/api/events") {
			return firstNonEmpty(extractSegmentBetween(path, "/topics/", "/api/events"), h.cfg.DefaultTopicName)
		}
		if strings.HasSuffix(lower, ":publish") {
			return firstNonEmpty(strings.Trim(path[len("/topics/"):len(path)-len(":publish")], "/"), h.cfg.DefaultTopicName)
		}
		if t, s, _, ok := parseNamespaceSubAction(path); ok {
			return t + "/" + s
		}
	}
	if lower == "/api/events" {
		return h.resolveTopicFromHostOrDefault(r)
	}
	return strings.Trim(path, "/")
}

func parseNamespaceSubAction(path string) (topicName, subName, action string, ok bool) {
	trimmed := strings.Trim(path, "/")
	parts := strings.Split(trimmed, "/")
	// Expected: topics/{topic}/eventsubscriptions/{sub}:{action}
	if len(parts) != 4 || !strings.EqualFold(parts[0], "topics") || !strings.EqualFold(parts[2], "eventsubscriptions") {
		return "", "", "", false
	}
	colonIdx := strings.LastIndexByte(parts[3], ':')
	if colonIdx <= 0 || colonIdx == len(parts[3])-1 {
		return "", "", "", false
	}
	return parts[1], parts[3][:colonIdx], strings.ToLower(parts[3][colonIdx+1:]), true
}

func parseARMPath(path string) (topicName, subName string, isSub bool) {
	parts := strings.Split(strings.Trim(path, "/"), "/")
	for i := 0; i < len(parts); i++ {
		if strings.EqualFold(parts[i], "topics") && i+1 < len(parts) {
			topicName = parts[i+1]
		}
		if strings.EqualFold(parts[i], "eventsubscriptions") && i+1 < len(parts) {
			subName = parts[i+1]
			if idx := strings.IndexByte(subName, ':'); idx >= 0 {
				subName = subName[:idx]
			}
			isSub = true
		}
	}
	return topicName, subName, isSub
}

func extractSegmentBetween(path, prefix, suffix string) string {
	lower := strings.ToLower(path)
	if !strings.HasPrefix(lower, prefix) || !strings.HasSuffix(lower, suffix) {
		return ""
	}
	if len(path) < len(prefix)+len(suffix) {
		return ""
	}
	return strings.Trim(path[len(prefix):len(path)-len(suffix)], "/")
}

func classifyDataOp(r *http.Request) string {
	lower := strings.ToLower(r.URL.Path)
	switch {
	case lower == "/_shim/webhook":
		return "WebhookValidation"
	case strings.HasSuffix(lower, ":publish"):
		return "PublishNamespaceEvents"
	case strings.HasSuffix(lower, ":receive"):
		return "ReceiveCloudEvents"
	case strings.HasSuffix(lower, ":acknowledge"):
		return "AcknowledgeCloudEvents"
	case strings.HasSuffix(lower, ":release"):
		return "ReleaseCloudEvents"
	case strings.HasSuffix(lower, ":reject"):
		return "RejectCloudEvents"
	case strings.HasSuffix(lower, ":renewlock"):
		return "RenewCloudEventLocks"
	default:
		return "PublishEvents"
	}
}

func extractForwardHeaders(r *http.Request) ForwardAuthHeaders {
	if r == nil {
		return ForwardAuthHeaders{}
	}
	authHdr, _ := auth.ExtractSingleAuthorizationHeader(r.Header)
	return ForwardAuthHeaders{
		Authorization: authHdr,
		ActorToken:    r.Header.Get(auth.HeaderBridgeActorToken),
		Traceparent:   r.Header.Get("traceparent"),
	}
}

func parseMediaType(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	mt, _, err := mime.ParseMediaType(raw)
	if err == nil {
		return strings.ToLower(strings.TrimSpace(mt))
	}
	if semi := strings.IndexByte(raw, ';'); semi >= 0 {
		raw = raw[:semi]
	}
	return strings.ToLower(strings.TrimSpace(raw))
}

func writeJSON(w http.ResponseWriter, statusCode int, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("x-ms-request-id", uuid.NewString())
	if statusCode >= http.StatusBadRequest && w.Header().Get(errmap.HeaderBridgeErrorOrigin) == "" {
		errmap.SetOriginHeader(w.Header(), errmap.StatusFallbackOrigin(statusCode))
	}
	w.WriteHeader(statusCode)
	_, err = w.Write(raw)
	return err
}

func invalidContentTypeErr(msg string) *errmap.DomainError {
	return &errmap.DomainError{
		Kind:       errmap.KindInvalidArgument,
		Origin:     errmap.OriginBridgeValidation,
		HTTPStatus: http.StatusUnsupportedMediaType,
		Code:       "InvalidContentType",
		Message:    msg,
	}
}

func unauthErr(msg string) *errmap.DomainError {
	return &errmap.DomainError{
		Kind:       errmap.KindUnauthenticated,
		Origin:     errmap.OriginBridgeAuth,
		HTTPStatus: http.StatusUnauthorized,
		Code:       "Unauthorized",
		Message:    msg,
	}
}

var _ = errors.New
