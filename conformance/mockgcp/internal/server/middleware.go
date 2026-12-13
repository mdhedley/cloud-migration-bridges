package server

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/conformance/mockgcp/internal/state"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.status = code
	sr.ResponseWriter.WriteHeader(code)
}

func (sr *statusRecorder) Flush() {
	if f, ok := sr.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func hasCollection(path, name string) bool {
	return strings.Contains(path, "/"+name+"/") ||
		strings.HasSuffix(path, "/"+name) ||
		strings.Contains(path, "/"+name+":")
}

func isWorkflowsResourcePath(path string) bool {
	if strings.HasPrefix(path, "/_mockgcp/workflows/callbacks/") {
		return true
	}
	if strings.Contains(path, "/workflows/") && (strings.Contains(path, "/executions") || strings.Contains(path, "/stepEntries")) {
		return true
	}
	idx := strings.Index(path, "/locations/")
	if idx < 0 {
		return false
	}
	rest := path[idx+len("/locations/"):]
	slash := strings.IndexByte(rest, '/')
	if slash <= 0 {
		return false
	}
	afterLoc := rest[slash+1:]
	return afterLoc == "workflows" || strings.HasPrefix(afterLoc, "workflows/")
}

// ClassifyService maps an HTTP path to a canonical mockgcp service name.
func ClassifyService(path string) string {
	switch {
	case strings.HasPrefix(path, "/_debug/") ||
		path == "/_mockgcp/audit" ||
		path == "/_mockgcp/faults" ||
		path == "/_mockgcp/stats" ||
		path == "/audit/records":
		return "debug"
	case strings.HasPrefix(path, "/healthz"):
		return "health"
	case path == "/v1/token":
		return "sts"
	case strings.Contains(path, "/serviceAccounts/") && strings.HasSuffix(path, ":generateAccessToken"):
		return "iamcredentials"
	case strings.HasPrefix(path, "/v2/") && (hasCollection(path, "queues") || hasCollection(path, "tasks")):
		return "tasks"
	case isWorkflowsResourcePath(path):
		return "workflows"
	case strings.HasSuffix(path, ":publishEvents") || strings.Contains(path, "/messageBuses/") || strings.Contains(path, "/channels/"):
		return "eventarc"
	case strings.Contains(path, "/publishers/") || strings.Contains(path, "/endpoints/openapi/"):
		return "aiplatform"
	case strings.Contains(path, "/templates/") && (strings.HasSuffix(path, ":sanitizeUserPrompt") || strings.HasSuffix(path, ":sanitizeModelResponse")):
		return "modelarmor"
	case hasCollection(path, "keyRings") || (hasCollection(path, "cryptoKeys") && !hasCollection(path, "secrets") && !hasCollection(path, "parameters")):
		return "kms"
	case hasCollection(path, "secrets"):
		return "secretmanager"
	case hasCollection(path, "parameters"):
		return "parametermanager"
	case strings.HasPrefix(path, "/v1/accounts:") ||
		strings.Contains(path, "/accounts:") ||
		strings.HasPrefix(path, "/v1/accounts/") ||
		strings.Contains(path, "/accounts/mfaSignIn:"):
		return "identitytoolkit"
	case strings.HasPrefix(path, "/storage/"):
		return "storage"
	default:
		return "unknown"
	}
}

func withMiddleware(
	audit *state.AuditStore,
	faults *state.FaultStore,
	stats *state.Stats,
	next http.Handler,
) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stats.TotalRequests.Add(1)
		svc := ClassifyService(r.URL.Path)

		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		defer func() {
			audit.CaptureHTTPRequest(r, svc, rec.status)
		}()

		// Never inject faults on debug/health control paths so teardown & polling always succeed.
		if svc != "debug" && svc != "health" {
			if rule, matched := faults.Match(svc); matched {
				stats.FaultsInjected.Add(1)
				if rule.DelayMs > 0 {
					select {
					case <-time.After(time.Duration(rule.DelayMs) * time.Millisecond):
					case <-r.Context().Done():
						return
					}
				}
				rec.Header().Set("Content-Type", "application/json; charset=utf-8")
				rec.WriteHeader(rule.HTTPStatus)
				_ = json.NewEncoder(rec).Encode(map[string]any{
					"error": map[string]any{
						"code":    rule.HTTPStatus,
						"message": rule.Message,
						"status":  rule.Code,
					},
				})
				return
			}
		}

		next.ServeHTTP(rec, r)
	})
}

// ClassifyGRPCService maps a gRPC full method name (e.g. "/grpc.health.v1.Health/Check")
// to a canonical mockgcp service name.
func ClassifyGRPCService(fullMethod string) string {
	lower := strings.ToLower(strings.TrimSpace(fullMethod))
	switch {
	case strings.HasPrefix(lower, "/grpc.health."):
		return "health"
	case strings.Contains(lower, ".kms.") || strings.Contains(lower, "keymanagementservice"):
		return "kms"
	case strings.Contains(lower, ".secretmanager."):
		return "secretmanager"
	case strings.Contains(lower, ".parametermanager."):
		return "parametermanager"
	case strings.Contains(lower, ".tasks.") || strings.Contains(lower, "cloudtasks"):
		return "tasks"
	case strings.Contains(lower, ".eventarc."):
		return "eventarc"
	case strings.Contains(lower, ".aiplatform."):
		return "aiplatform"
	case strings.Contains(lower, ".modelarmor."):
		return "modelarmor"
	case strings.Contains(lower, ".workflows."):
		return "workflows"
	case strings.Contains(lower, ".firestore."):
		return "firestore"
	case strings.Contains(lower, ".pubsub."):
		return "pubsub"
	case strings.Contains(lower, ".storage."):
		return "storage"
	default:
		return "grpc"
	}
}

func matchGRPCFault(faults *state.FaultStore, svc string) (state.FaultRule, bool) {
	if svc == "health" {
		if rule, ok := faults.MatchExact("grpc-health"); ok {
			return rule, true
		}
		return faults.MatchExact("health")
	}
	if rule, ok := faults.Match(svc); ok {
		return rule, true
	}
	if svc != "grpc" {
		return faults.MatchExact("grpc")
	}
	return state.FaultRule{}, false
}

func injectGRPCFault(ctx context.Context, stats *state.Stats, rule state.FaultRule) error {
	stats.FaultsInjected.Add(1)
	if rule.DelayMs > 0 {
		select {
		case <-time.After(time.Duration(rule.DelayMs) * time.Millisecond):
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		}
	}
	return status.Error(state.DefaultGRPCCodeForName(rule.Code), rule.Message)
}

func grpcUnaryInterceptor(
	audit *state.AuditStore,
	faults *state.FaultStore,
	stats *state.Stats,
) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		stats.TotalRequests.Add(1)
		svc := ClassifyGRPCService(info.FullMethod)
		defer func() {
			code := codes.OK
			if err != nil {
				code = status.Code(err)
			}
			audit.CaptureGRPCRequest(ctx, info.FullMethod, svc, code)
		}()

		if rule, matched := matchGRPCFault(faults, svc); matched {
			return nil, injectGRPCFault(ctx, stats, rule)
		}
		return handler(ctx, req)
	}
}

func grpcStreamInterceptor(
	audit *state.AuditStore,
	faults *state.FaultStore,
	stats *state.Stats,
) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
		stats.TotalRequests.Add(1)
		svc := ClassifyGRPCService(info.FullMethod)
		ctx := ss.Context()
		defer func() {
			code := codes.OK
			if err != nil {
				code = status.Code(err)
			}
			audit.CaptureGRPCRequest(ctx, info.FullMethod, svc, code)
		}()

		if rule, matched := matchGRPCFault(faults, svc); matched {
			return injectGRPCFault(ctx, stats, rule)
		}
		return handler(srv, ss)
	}
}
