package azureshim

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/mdhedley/gcp-migration-bridges/sdks/go/core"
	"github.com/mdhedley/gcp-migration-bridges/sdks/go/serverless"
)

const strictMaxSyncBytes = 6 * 1024 * 1024

// HandlerOptions configures Stage 2 Azure Functions adapter behavior.
type HandlerOptions struct {
	SchemaMode      core.SchemaMode
	BoundAuditActor *core.AuditActor
	FunctionName    string
}

// HTTPResponse represents an Azure Functions HTTP trigger response.
type HTTPResponse struct {
	StatusCode int
	Headers    map[string]string
	Body       []byte
}

// NativeHTTPRequest exposes the underlying *http.Request from ctx.
func NativeHTTPRequest(ctx context.Context) *http.Request {
	return serverless.NativeHTTPRequest(ctx)
}

// HTTPHandler adapts an Azure Functions HTTP trigger onto net/http.Handler.
func HTTPHandler(fn func(context.Context, *http.Request) (HTTPResponse, error)) http.Handler {
	return HTTPHandlerWithOptions(fn, HandlerOptions{})
}

// HTTPHandlerWithOptions adapts an Azure Functions HTTP trigger with explicit options.
func HTTPHandlerWithOptions(
	fn func(context.Context, *http.Request) (HTTPResponse, error),
	opts HandlerOptions,
) http.Handler {
	mode, bound := resolveOptions(opts)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if mode == core.StrictEnvelope {
			body, err := io.ReadAll(io.LimitReader(r.Body, strictMaxSyncBytes+1))
			if err != nil {
				writeJSONError(w, http.StatusBadRequest, "read body failed")
				return
			}
			if len(body) > strictMaxSyncBytes {
				writeJSONError(w, http.StatusRequestEntityTooLarge, "request payload exceeds 6 MiB strict envelope limit")
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
		}
		ctx := applyActor(r.Context(), r, bound)
		resp, err := fn(ctx, r)
		if err != nil {
			writeJSONError(w, http.StatusInternalServerError, "azure http handler failed")
			return
		}
		for k, v := range resp.Headers {
			w.Header().Set(k, v)
		}
		if mode == core.StrictEnvelope && w.Header().Get("x-ms-invocation-id") == "" {
			invID := strings.TrimSpace(r.Header.Get("ce-id"))
			if invID == "" {
				invID = serverless.NewUUID()
			}
			w.Header().Set("x-ms-invocation-id", invID)
		}
		status := resp.StatusCode
		if status == 0 {
			status = http.StatusOK
		}
		w.WriteHeader(status)
		if len(resp.Body) > 0 {
			_, _ = w.Write(resp.Body)
		}
	})
}

// CosmosTriggerHandler adapts an Azure Functions CosmosDBTrigger onto Change Feed / Eventarc payloads.
func CosmosTriggerHandler(fn func(context.Context, []map[string]any) error) http.Handler {
	return CosmosTriggerHandlerWithOptions(fn, HandlerOptions{})
}

// CosmosTriggerHandlerWithOptions adapts an Azure Functions CosmosDBTrigger with explicit options.
func CosmosTriggerHandlerWithOptions(
	fn func(context.Context, []map[string]any) error,
	opts HandlerOptions,
) http.Handler {
	_, bound := resolveOptions(opts)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 10*1024*1024))
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "read body failed")
			return
		}
		trimmed := bytes.TrimSpace(body)
		docs := []map[string]any{}
		if len(trimmed) > 0 {
			if bytes.HasPrefix(trimmed, []byte("[")) {
				if err := json.Unmarshal(trimmed, &docs); err != nil || docs == nil {
					writeJSONError(w, http.StatusBadRequest, "invalid cosmos trigger JSON")
					return
				}
				for _, d := range docs {
					if d == nil {
						writeJSONError(w, http.StatusBadRequest, "invalid cosmos trigger JSON")
						return
					}
				}
			} else {
				var single map[string]any
				if err := json.Unmarshal(trimmed, &single); err != nil || single == nil {
					writeJSONError(w, http.StatusBadRequest, "invalid cosmos trigger JSON")
					return
				}
				if rawDocs, ok := single["Documents"]; ok && rawDocs != nil {
					rawBytes, _ := json.Marshal(rawDocs)
					if !bytes.HasPrefix(bytes.TrimSpace(rawBytes), []byte("[")) {
						writeJSONError(w, http.StatusBadRequest, "invalid cosmos Documents array")
						return
					}
					if err := json.Unmarshal(rawBytes, &docs); err != nil || docs == nil {
						writeJSONError(w, http.StatusBadRequest, "invalid cosmos Documents array")
						return
					}
					for _, d := range docs {
						if d == nil {
							writeJSONError(w, http.StatusBadRequest, "invalid cosmos Documents array")
							return
						}
					}
				} else {
					docs = []map[string]any{single}
				}
			}
		}
		ctx := applyActor(r.Context(), r, bound)
		if fn != nil {
			if err := fn(ctx, docs); err != nil {
				writeJSONError(w, http.StatusInternalServerError, "cosmos handler failed")
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":    "processed",
			"documents": len(docs),
		})
	})
}

// EventGridWebhookHandler handles Event Grid SubscriptionValidationEvent and OPTIONS handshakes.
func EventGridWebhookHandler(fn func(context.Context, []map[string]any) error) http.Handler {
	return EventGridWebhookHandlerWithOptions(fn, HandlerOptions{})
}

// EventGridWebhookHandlerWithOptions handles Event Grid webhooks with explicit options.
func EventGridWebhookHandlerWithOptions(
	fn func(context.Context, []map[string]any) error,
	opts HandlerOptions,
) http.Handler {
	_, bound := resolveOptions(opts)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodOptions {
			origin := strings.TrimSpace(r.Header.Get("WebHook-Request-Origin"))
			if origin == "" {
				origin = "*"
			}
			w.Header().Set("WebHook-Allowed-Origin", origin)
			w.Header().Set("WebHook-Allowed-Rate", "*")
			w.WriteHeader(http.StatusOK)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 10*1024*1024))
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "read body failed")
			return
		}
		trimmed := bytes.TrimSpace(body)
		var events []map[string]any
		if bytes.HasPrefix(trimmed, []byte("[")) {
			if err := json.Unmarshal(trimmed, &events); err != nil || events == nil {
				writeJSONError(w, http.StatusBadRequest, "invalid webhook JSON")
				return
			}
			for _, ev := range events {
				if ev == nil {
					writeJSONError(w, http.StatusBadRequest, "invalid webhook event object")
					return
				}
			}
		} else {
			var single map[string]any
			if err := json.Unmarshal(trimmed, &single); err != nil || single == nil {
				writeJSONError(w, http.StatusBadRequest, "invalid webhook JSON")
				return
			}
			events = []map[string]any{single}
		}
		isValHdr := strings.EqualFold(r.Header.Get("aeg-event-type"), "SubscriptionValidation")
		for _, ev := range events {
			if ev["eventType"] == "Microsoft.EventGrid.SubscriptionValidationEvent" || isValHdr {
				if data, ok := ev["data"].(map[string]any); ok {
					if code, ok := data["validationCode"].(string); ok && code != "" {
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(http.StatusOK)
						_ = json.NewEncoder(w).Encode(map[string]string{"validationResponse": code})
						return
					}
				}
			}
		}
		ctx := applyActor(r.Context(), r, bound)
		if fn != nil {
			if err := fn(ctx, events); err != nil {
				writeJSONError(w, http.StatusInternalServerError, "handler failed")
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"accepted"}`))
	})
}

func resolveOptions(opts HandlerOptions) (core.SchemaMode, *core.AuditActor) {
	mode := opts.SchemaMode
	if mode == "" {
		if m, err := core.SchemaModeFromEnv(); err == nil {
			mode = m
		} else {
			mode = core.BilingualNative
		}
	}
	return mode, opts.BoundAuditActor
}

func applyActor(ctx context.Context, r *http.Request, bound *core.AuditActor) context.Context {
	ctx = serverless.WithNativeHTTPRequest(ctx, r)
	if sub := strings.TrimSpace(r.Header.Get("ce-actorsubject")); sub != "" {
		return core.WithAuditActor(ctx, core.AuditActor{Actor: sub})
	}
	if bound != nil {
		return core.WithAuditActor(ctx, *bound)
	}
	return ctx
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
