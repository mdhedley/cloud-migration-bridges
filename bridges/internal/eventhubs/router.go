package eventhubs

import (
	"context"
	"net/http"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/eventhubs/amqp"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

// Router dispatches HTTP REST, Admin DDL, and AMQPWSB10 WebSocket requests for Event Hubs.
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
	cls, _ := protocol.ClassificationFromContext(r.Context())

	// Enforce Bearer JWT validation in ALL auth modes (including WORKLOAD_PASSTHROUGH)
	// so forged JWTs like "Authorization: Bearer bad.jwt.sig" ALWAYS fail closed with 401.
	if _, err := rt.svc.verifyBearerOrActorToken(r.Context(), r); err != nil {
		writeEventHubsHTTPError(w, &errmap.DomainError{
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
			writeEventHubsHTTPError(w, &errmap.DomainError{
				Kind:       errmap.KindInvalidArgument,
				HTTPStatus: http.StatusBadRequest,
				Code:       "WebSocketUpgradeFailed",
				Message:    err.Error(),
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

	// 2. HTTP REST ingestion: POST /{hub}/messages or POST /{hub}/partitions/{id}/messages
	lowerPath := strings.ToLower(strings.Trim(r.URL.Path, "/"))
	if r.Method == http.MethodPost && strings.HasSuffix(lowerPath, "/messages") {
		rt.handlePublishREST(w, r)
		return nil
	}

	// 3. HTTP Admin DDL (?api-version=... or PUT/GET/DELETE /{hub}[/consumergroups/{cg}])
	if r.Method == http.MethodGet || r.Method == http.MethodPut || r.Method == http.MethodDelete {
		rt.handleAdminREST(w, r)
		return nil
	}

	writeEventHubsHTTPError(w, &errmap.DomainError{
		Kind:       errmap.KindNotFound,
		HTTPStatus: http.StatusNotFound,
		Code:       "NotFound",
		Message:    "Event Hubs resource or operation not found.",
	})
	return nil
}

// OperationClassifier implements bridgecore.OperationClassifier for cpguard.
func (rt *Router) OperationClassifier(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
	if r == nil || r.URL == nil {
		return cpguard.EvalRequest{}, false
	}
	if cls.Protocol == protocol.ProtocolAMQPWebSocket || protocol.IsAMQPWebSocketUpgrade(r) {
		return cpguard.EvalRequest{
			Class:     cpguard.ClassData,
			Operation: "AMQPWebSocketConnect",
		}, true
	}

	trimmed := strings.Trim(r.URL.Path, "/")
	lowerPath := strings.ToLower(trimmed)
	if r.Method == http.MethodPost && strings.HasSuffix(lowerPath, "/messages") {
		parsed := ParseAddress(trimmed)
		return cpguard.EvalRequest{
			Class:     cpguard.ClassData,
			Operation: "EventHubs.SendEvents",
			Resource:  parsed.Hub,
		}, true
	}

	parsed := ParseAddress(trimmed)
	switch r.Method {
	case http.MethodGet:
		return cpguard.EvalRequest{
			Class:     cpguard.ClassControlRead,
			Operation: "EventHubs.GetEntity",
			Resource:  parsed.Hub,
		}, true
	case http.MethodPut:
		return cpguard.EvalRequest{
			Class:     cpguard.ClassControlWrite,
			Operation: "EventHubs.PutEntity",
			Resource:  trimmed,
			Checker: func(ctx context.Context, _ string) (bool, error) {
				if parsed.ConsumerGroup != "" {
					return rt.svc.backend.ConsumerGroupExists(ctx, parsed.Hub, parsed.ConsumerGroup), nil
				}
				return rt.svc.backend.HubExists(ctx, parsed.Hub), nil
			},
		}, true
	case http.MethodDelete:
		return cpguard.EvalRequest{
			Class:     cpguard.ClassControlDestructive,
			Operation: "EventHubs.DeleteEntity",
			Resource:  trimmed,
		}, true
	}

	return cpguard.EvalRequest{
		Class:     cpguard.ClassData,
		Operation: "EventHubs." + r.Method,
		Resource:  parsed.Hub,
	}, true
}

// AuditTargetExtractor implements bridgecore.AuditTargetExtractor for Layer 4 audit logs.
func (rt *Router) AuditTargetExtractor(r *http.Request, _ protocol.Classification) audit.TargetInfo {
	if r == nil || r.URL == nil {
		return audit.TargetInfo{GCPService: "pubsub.googleapis.com"}
	}
	parsed := ParseAddress(r.URL.Path)
	res := parsed.Hub
	if res == "" {
		res = "eventhubs"
	}
	cat := audit.CategoryDataWrite
	switch r.Method {
	case http.MethodGet, http.MethodHead:
		cat = audit.CategoryAdminRead
	case http.MethodPut, http.MethodDelete:
		cat = audit.CategoryAdminWrite
	}
	topicShort := parsed.TopicShort
	if topicShort == "" {
		topicShort = "eh-default"
	}
	return audit.TargetInfo{
		Resource:    res,
		RawKey:      res,
		Category:    cat,
		GCPService:  "pubsub.googleapis.com",
		GCPResource: "projects/" + rt.svc.cfg.GCPProjectID + "/topics/" + topicShort,
	}
}
