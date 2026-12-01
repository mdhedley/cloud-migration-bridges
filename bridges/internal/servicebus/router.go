package servicebus

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/servicebus/amqp"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

// Router dispatches HTTP/WS/AtomPub/ServiceBusREST/QueueStorageREST requests
// and implements cpguard.OperationClassifier + audit.AuditTargetExtractor.
type Router struct {
	svc        *Service
	amqpServer *amqp.Server
}

// NewRouter constructs a Router wrapping svc and amqpServer.
func NewRouter(svc *Service, amqpServer *amqp.Server) *Router {
	return &Router{
		svc:        svc,
		amqpServer: amqpServer,
	}
}

// HandleError implements bridgecore.ErrorHandler.
func (rt *Router) HandleError(w http.ResponseWriter, r *http.Request) error {
	if rt.svc != nil && rt.svc.cfg.Chaos.Enabled && r != nil && r.URL != nil && strings.HasPrefix(r.URL.Path, "/_chaos/") {
		rt.handleChaos(w, r)
		return nil
	}
	cls, _ := protocol.ClassificationFromContext(r.Context())

	// Enforce Bearer JWT validation in ALL auth modes (including WORKLOAD_PASSTHROUGH)
	// so forged JWTs like "Authorization: Bearer bad.jwt.sig" ALWAYS fail closed with 401.
	if _, err := rt.svc.verifyBearerOrActorToken(r.Context(), r); err != nil {
		writeServiceBusHTTPError(w, &errmap.DomainError{
			Kind:       errmap.KindUnauthenticated,
			HTTPStatus: http.StatusUnauthorized,
			Code:       "Unauthorized",
			Message:    "Invalid or unauthorized Bearer token.",
			Cause:      err,
		})
		return nil
	}

	// 1. AMQPWSB10 WebSocket upgrade (/$servicebus/websocket)
	if cls.Protocol == protocol.ProtocolAMQPWebSocket || protocol.IsAMQPWebSocketUpgrade(r) {
		conn, err := amqp.UpgradeWebSocket(w, r)
		if err != nil {
			writeServiceBusHTTPError(w, &errmap.DomainError{
				Kind:       errmap.KindInvalidArgument,
				HTTPStatus: http.StatusBadRequest,
				Code:       "WebSocketUpgradeFailed",
				Message:    errmap.SanitizeWireMessage(err.Error()),
			})
			return nil
		}
		if rt.amqpServer != nil {
			_ = rt.amqpServer.ServeConn(r.Context(), conn)
		} else {
			_ = conn.Close()
		}
		return nil
	}

	// 2. Azure Queue Storage XML REST
	if rt.isQueueStorageRequest(r, cls) {
		rt.handleQueueStorage(w, r)
		return nil
	}

	// 3. Service Bus AtomPub Admin (?api-version=...)
	if r.URL != nil && strings.TrimSpace(r.URL.Query().Get("api-version")) != "" {
		rt.handleAtomPub(w, r)
		return nil
	}

	// 4. Service Bus $management HTTP
	lowerPath := strings.ToLower(strings.Trim(r.URL.Path, "/"))
	if lowerPath == "$management" || strings.HasSuffix(lowerPath, "/$management") {
		rt.handleManagementHTTP(w, r)
		return nil
	}

	// 5. Service Bus Sessions REST
	if strings.Contains(lowerPath, "/sessions/") {
		rt.handleSessionsREST(w, r)
		return nil
	}

	// 6. Service Bus Data REST
	rt.handleServiceBusREST(w, r)
	return nil
}

func (rt *Router) isQueueStorageRequest(r *http.Request, cls protocol.Classification) bool {
	if r == nil || r.URL == nil {
		return false
	}
	if cls.AzureSurface == "queue" {
		return true
	}
	if strings.TrimSpace(r.URL.Query().Get("api-version")) != "" {
		return false
	}
	lowerPath := strings.ToLower(strings.Trim(r.URL.Path, "/"))
	if strings.Contains(lowerPath, "/$deadletterqueue") ||
		strings.Contains(lowerPath, "/$management") ||
		strings.Contains(lowerPath, "/sessions/") ||
		strings.HasSuffix(lowerPath, "/messages/head") {
		return false
	}
	if r.Header.Get("BrokerProperties") != "" {
		return false
	}

	parts := strings.Split(lowerPath, "/")
	acct := strings.ToLower(rt.svc.cfg.StorageAccountName)
	if len(parts) >= 1 && parts[0] == acct {
		return true
	}
	q := r.URL.Query()
	if q.Has("popreceipt") || q.Has("numofmessages") || q.Has("peekonly") || q.Has("visibilitytimeout") || q.Has("messagettl") {
		return true
	}
	if r.Header.Get("x-ms-version") != "" && len(parts) >= 1 && len(parts) <= 4 {
		return true
	}
	return false
}

// OperationClassifier implements bridgecore.OperationClassifier for cpguard.
func (rt *Router) OperationClassifier(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
	if r == nil || r.URL == nil {
		return cpguard.EvalRequest{}, false
	}
	if rt.svc != nil && rt.svc.cfg.Chaos.Enabled && strings.HasPrefix(r.URL.Path, "/_chaos/") {
		return cpguard.EvalRequest{}, false
	}
	if cls.Protocol == protocol.ProtocolAMQPWebSocket || protocol.IsAMQPWebSocketUpgrade(r) {
		return cpguard.EvalRequest{
			Class:     cpguard.ClassData,
			Operation: "AMQPWebSocketConnect",
		}, true
	}

	// Queue Storage control plane vs data plane
	if rt.isQueueStorageRequest(r, cls) {
		acct, qName, isMessages, _, ok := parseQueueStoragePath(r.URL.Path, rt.svc.cfg.StorageAccountName)
		if !ok {
			return cpguard.EvalRequest{Class: cpguard.ClassData, Operation: r.Method}, true
		}
		if !isMessages {
			comp := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("comp")))
			switch r.Method {
			case http.MethodPut:
				op := "CreateQueue"
				if comp == "metadata" {
					op = "SetQueueMetadata"
				}
				return cpguard.EvalRequest{
					Class:     cpguard.ClassControlWrite,
					Operation: op,
					Resource:  qName,
					Checker: func(ctx context.Context, res string) (bool, error) {
						return rt.svc.backend.StorageQueueExists(ctx, acct, res), nil
					},
				}, true
			case http.MethodDelete:
				return cpguard.EvalRequest{
					Class:     cpguard.ClassControlDestructive,
					Operation: "DeleteQueue",
					Resource:  qName,
				}, true
			case http.MethodGet, http.MethodHead:
				op := "GetQueueMetadata"
				if comp == "list" || qName == "" {
					op = "ListQueues"
				}
				return cpguard.EvalRequest{
					Class:     cpguard.ClassControlRead,
					Operation: op,
					Resource:  qName,
				}, true
			}
		}
		return cpguard.EvalRequest{
			Class:     cpguard.ClassData,
			Operation: "QueueStorage." + r.Method,
			Resource:  qName,
		}, true
	}

	// AtomPub Admin (?api-version=...)
	if strings.TrimSpace(r.URL.Query().Get("api-version")) != "" {
		path := strings.Trim(r.URL.Path, "/")
		target := ParseEntityTarget(path)
		switch r.Method {
		case http.MethodGet:
			return cpguard.EvalRequest{
				Class:     cpguard.ClassControlRead,
				Operation: "AtomPubGet",
				Resource:  target.Entity,
			}, true
		case http.MethodPut:
			isTopicBody, isQueueBody := peekAtomPubEntityKind(r)
			return cpguard.EvalRequest{
				Class:     cpguard.ClassControlWrite,
				Operation: "AtomPubPut",
				Resource:  target.Entity,
				Checker: func(ctx context.Context, _ string) (bool, error) {
					if target.IsTopic && target.RuleName != "" {
						rules, rerr := rt.svc.backend.GetRules(ctx, target.QueueOrTopic, target.Subscription)
						if rerr != nil {
							return false, nil
						}
						for _, rl := range rules {
							if rl.Name == target.RuleName {
								return true, nil
							}
						}
						return false, nil
					}
					if target.IsTopic {
						return rt.svc.backend.SubscriptionExists(ctx, target.QueueOrTopic, target.Subscription), nil
					}
					if isTopicBody && !isQueueBody {
						return rt.svc.backend.TopicExists(ctx, target.QueueOrTopic), nil
					}
					if isQueueBody && !isTopicBody {
						return rt.svc.backend.QueueExists(ctx, target.QueueOrTopic), nil
					}
					return rt.svc.backend.QueueExists(ctx, target.QueueOrTopic) || rt.svc.backend.TopicExists(ctx, target.QueueOrTopic), nil
				},
			}, true
		case http.MethodDelete:
			return cpguard.EvalRequest{
				Class:     cpguard.ClassControlDestructive,
				Operation: "AtomPubDelete",
				Resource:  target.Entity,
			}, true
		}
	}

	// $management HTTP rules control plane vs data plane
	lowerPath := strings.ToLower(strings.Trim(r.URL.Path, "/"))
	if lowerPath == "$management" || strings.HasSuffix(lowerPath, "/$management") {
		entity := strings.TrimSuffix(strings.Trim(r.URL.Path, "/"), "/$management")
		entity = strings.TrimSuffix(entity, "/$MANAGEMENT")
		op := peekManagementOp(r)
		switch op {
		case protocol.AMQPOpGetRules:
			return cpguard.EvalRequest{
				Class:     cpguard.ClassControlRead,
				Operation: op,
				Resource:  entity,
			}, true
		case protocol.AMQPOpAddRule:
			return cpguard.EvalRequest{
				Class:     cpguard.ClassControlWrite,
				Operation: op,
				Resource:  entity,
			}, true
		case protocol.AMQPOpRemoveRule:
			return cpguard.EvalRequest{
				Class:     cpguard.ClassControlDestructive,
				Operation: op,
				Resource:  entity,
			}, true
		default:
			return cpguard.EvalRequest{
				Class:     cpguard.ClassData,
				Operation: op,
				Resource:  entity,
			}, true
		}
	}

	return cpguard.EvalRequest{
		Class:     cpguard.ClassData,
		Operation: "ServiceBus." + r.Method,
		Resource:  extractEntityFromPath(r.URL.Path),
	}, true
}

// AuditTargetExtractor implements bridgecore.AuditTargetExtractor for Layer 4 audit logs.
func (rt *Router) AuditTargetExtractor(r *http.Request, cls protocol.Classification) audit.TargetInfo {
	if r == nil || r.URL == nil {
		return audit.TargetInfo{GCPService: "pubsub.googleapis.com"}
	}
	res := extractEntityFromPath(r.URL.Path)
	if res == "" {
		res = "servicebus"
	}
	cat := audit.CategoryDataWrite
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		if strings.TrimSpace(r.URL.Query().Get("api-version")) != "" {
			cat = audit.CategoryAdminRead
		} else {
			cat = audit.CategoryDataRead
		}
	} else if strings.HasSuffix(strings.ToLower(r.URL.Path), "/messages/head") {
		cat = audit.CategoryDataRead
	} else if strings.TrimSpace(r.URL.Query().Get("api-version")) != "" && (r.Method == http.MethodPut || r.Method == http.MethodDelete) {
		cat = audit.CategoryAdminWrite
	}

	target := ParseEntityTarget(res)
	gcpRes := "projects/" + rt.svc.cfg.GCPProjectID + "/topics/" + target.TopicShort
	if rt.isQueueStorageRequest(r, cls) {
		acct, qName, _, _, ok := parseQueueStoragePath(r.URL.Path, rt.svc.cfg.StorageAccountName)
		if ok && qName != "" {
			res = acct + "/" + qName
			gcpRes = "projects/" + rt.svc.cfg.GCPProjectID + "/topics/azq-" + sanitizePubSubID(acct) + "-" + sanitizePubSubID(qName)
		}
	}

	return audit.TargetInfo{
		Resource:    res,
		RawKey:      res,
		Category:    cat,
		GCPService:  "pubsub.googleapis.com",
		GCPResource: gcpRes,
	}
}

func extractEntityFromPath(rawPath string) string {
	trimmed := strings.Trim(rawPath, "/")
	if trimmed == "" {
		return ""
	}
	lower := strings.ToLower(trimmed)
	for _, marker := range []string{"/messages", "/$management", "/sessions/", "/$deadletterqueue"} {
		if idx := strings.Index(lower, marker); idx > 0 {
			return trimmed[:idx]
		}
	}
	return trimmed
}

func peekManagementOp(r *http.Request) string {
	if r == nil || r.Body == nil {
		return "$management"
	}
	orig := r.Body
	raw, _ := io.ReadAll(io.LimitReader(orig, 256<<10))
	_ = orig.Close()
	r.Body = io.NopCloser(bytes.NewReader(raw))
	r.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(raw)), nil
	}
	var m struct {
		Operation string `json:"operation"`
	}
	if json.Unmarshal(raw, &m) == nil && m.Operation != "" {
		return m.Operation
	}
	return "$management"
}

func peekAtomPubEntityKind(r *http.Request) (isTopic, isQueue bool) {
	if r == nil || r.Body == nil {
		return false, false
	}
	orig := r.Body
	raw, _ := io.ReadAll(io.LimitReader(orig, 256<<10))
	_ = orig.Close()
	r.Body = io.NopCloser(bytes.NewReader(raw))
	r.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(raw)), nil
	}
	s := string(raw)
	return strings.Contains(s, "TopicDescription"), strings.Contains(s, "QueueDescription")
}

// Compile-time check that auth package is used cleanly if needed.
var _ = auth.ErrUnauthenticated

func (rt *Router) handleChaos(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/_chaos/modify-ack-fault":
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			Streak       int64  `json:"streak"`
			LeaseID      string `json:"lease_id"`
			Subscription string `json:"subscription"`
		}
		if raw, err := io.ReadAll(io.LimitReader(r.Body, 64<<10)); err == nil && len(bytes.TrimSpace(raw)) > 0 {
			if err := json.Unmarshal(raw, &req); err != nil {
				http.Error(w, "invalid json body", http.StatusBadRequest)
				return
			}
		}
		if s := strings.TrimSpace(r.URL.Query().Get("streak")); s != "" {
			n, err := strconv.ParseInt(s, 10, 64)
			if err != nil {
				http.Error(w, "invalid streak query param", http.StatusBadRequest)
				return
			}
			req.Streak = n
		}
		if req.Streak < 0 {
			http.Error(w, "streak must be >= 0", http.StatusBadRequest)
			return
		}
		if lid := strings.TrimSpace(r.URL.Query().Get("lease_id")); lid != "" {
			req.LeaseID = lid
		}
		if sub := strings.TrimSpace(r.URL.Query().Get("subscription")); sub != "" {
			req.Subscription = sub
		}
		rt.svc.chaos.setFault(req.Streak, req.LeaseID, req.Subscription)
		writeChaosJSON(w, http.StatusOK, map[string]any{
			"status":    "ok",
			"streak":    req.Streak,
			"remaining": req.Streak,
		})

	case "/_chaos/lease-stats":
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		writeChaosJSON(w, http.StatusOK, rt.svc.chaos.snapshot(rt.svc.leases.ActiveCount()))

	default:
		http.NotFound(w, r)
	}
}

func writeChaosJSON(w http.ResponseWriter, status int, v any) {
	raw, _ := json.Marshal(v)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}
