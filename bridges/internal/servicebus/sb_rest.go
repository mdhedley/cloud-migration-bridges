package servicebus

import (
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

// handleServiceBusREST dispatches Service Bus Data REST routes:
//   - POST   /{entity}/messages
//   - POST   /{entity}/messages/head
//   - POST   /{entity}/$DeadLetterQueue/messages/head
//   - PUT    /{entity}/messages/{seq}/{lockToken}[?deadletter=true]
//   - DELETE /{entity}/messages/{seq}/{lockToken}
func (rt *Router) handleServiceBusREST(w http.ResponseWriter, r *http.Request) {
	path := strings.Trim(r.URL.Path, "/")
	ctx := r.Context()

	// POST /{entity}/messages/head (or /$DeadLetterQueue/messages/head)
	if r.Method == http.MethodPost && strings.HasSuffix(strings.ToLower(path), "/messages/head") {
		entity := strings.TrimSuffix(path[:len(path)-len("/messages/head")], "/")
		wait := 1 * time.Second
		if rawT := strings.TrimSpace(r.URL.Query().Get("timeout")); rawT != "" {
			if secs, err := strconv.Atoi(rawT); err == nil && secs >= 0 {
				if secs > 20 {
					secs = 20
				}
				wait = time.Duration(secs) * time.Second
			}
		}
		entries, err := rt.svc.ReceivePeekLock(ctx, entity, 1, "", wait, "")
		if err != nil {
			writeServiceBusHTTPError(w, err)
			return
		}
		if len(entries) == 0 {
			w.Header().Set("x-ms-request-id", uuid.NewString())
			w.WriteHeader(http.StatusNoContent)
			return
		}
		writePeekLockHTTPResponse(w, entries[0])
		return
	}

	// DELETE /{entity}/messages/{seq}/{lockToken} -> Complete
	// PUT    /{entity}/messages/{seq}/{lockToken}[?deadletter=true] -> Abandon or DeadLetter
	if (r.Method == http.MethodDelete || r.Method == http.MethodPut) && strings.Contains(strings.ToLower(path), "/messages/") {
		idx := strings.LastIndex(strings.ToLower(path), "/messages/")
		entity := path[:idx]
		rest := strings.Split(path[idx+len("/messages/"):], "/")
		if len(rest) == 2 {
			seq, _ := strconv.ParseInt(rest[0], 10, 64)
			lockToken := rest[1]
			if r.Method == http.MethodDelete {
				if err := rt.svc.CompleteMessage(ctx, lockToken, seq); err != nil {
					writeServiceBusHTTPError(w, err)
					return
				}
				w.Header().Set("x-ms-request-id", uuid.NewString())
				w.WriteHeader(http.StatusOK)
				return
			}
			// PUT: DeadLetter or Abandon
			dlqFlag := strings.EqualFold(r.URL.Query().Get("deadletter"), "true")
			if dlqFlag {
				reason := r.Header.Get("DeadLetterReason")
				desc := r.Header.Get("DeadLetterErrorDescription")
				if reason == "" && r.Body != nil {
					var body struct {
						DeadLetterReason           string `json:"DeadLetterReason"`
						DeadLetterErrorDescription string `json:"DeadLetterErrorDescription"`
					}
					if decodeJSONBody(r, &body) == nil {
						if body.DeadLetterReason != "" {
							reason = body.DeadLetterReason
						}
						if body.DeadLetterErrorDescription != "" {
							desc = body.DeadLetterErrorDescription
						}
					}
				}
				if err := rt.svc.DeadLetterMessage(ctx, entity, lockToken, seq, reason, desc); err != nil {
					writeServiceBusHTTPError(w, err)
					return
				}
				w.Header().Set("x-ms-request-id", uuid.NewString())
				w.WriteHeader(http.StatusOK)
				return
			}
			if err := rt.svc.AbandonMessage(ctx, lockToken, seq); err != nil {
				writeServiceBusHTTPError(w, err)
				return
			}
			w.Header().Set("x-ms-request-id", uuid.NewString())
			w.WriteHeader(http.StatusOK)
			return
		}
	}

	// POST /{entity}/messages -> Send / Schedule
	if r.Method == http.MethodPost && strings.HasSuffix(strings.ToLower(path), "/messages") {
		entity := strings.TrimSuffix(path[:len(path)-len("/messages")], "/")
		limit := int64(rt.svc.cfg.MaxSBMessageBytes)
		rawBody, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
		if err != nil {
			writeServiceBusHTTPError(w, &errmap.DomainError{
				Kind:       errmap.KindInvalidArgument,
				HTTPStatus: http.StatusBadRequest,
				Message:    "failed to read request body",
			})
			return
		}
		if int64(len(rawBody)) > limit {
			writeServiceBusHTTPError(w, &errmap.DomainError{
				Kind:       errmap.KindPayloadTooLarge,
				HTTPStatus: http.StatusRequestEntityTooLarge,
				Code:       "RequestEntityTooLarge",
				Message:    "Service Bus message payload exceeds maximum size limit.",
			})
			return
		}

		var bp BrokerProperties
		if rawBP := strings.TrimSpace(r.Header.Get("BrokerProperties")); rawBP != "" {
			if err := json.Unmarshal([]byte(rawBP), &bp); err != nil {
				writeServiceBusHTTPError(w, &errmap.DomainError{
					Kind:       errmap.KindInvalidArgument,
					HTTPStatus: http.StatusBadRequest,
					Code:       "InvalidBrokerProperties",
					Message:    "Malformed BrokerProperties header.",
				})
				return
			}
		}

		appProps := extractCustomSBHeaders(r.Header)
		ct := r.Header.Get("Content-Type")
		if bp.ContentType == "" && ct != "" {
			bp.ContentType = ct
		}
		msg := Message{
			MessageID:     bp.MessageId,
			Body:          rawBody,
			ContentType:   bp.ContentType,
			Properties:    bp,
			AppProperties: appProps,
		}
		seq, err := rt.svc.SendMessage(ctx, entity, msg)
		if err != nil {
			writeServiceBusHTTPError(w, err)
			return
		}
		w.Header().Set("x-ms-request-id", uuid.NewString())
		w.Header().Set("x-opt-sequence-number", strconv.FormatInt(seq, 10))
		w.WriteHeader(http.StatusCreated)
		return
	}

	writeServiceBusHTTPError(w, &errmap.DomainError{
		Kind:       errmap.KindNotFound,
		HTTPStatus: http.StatusNotFound,
		Code:       "NotFound",
		Message:    "Service Bus resource or operation not found.",
	})
}

func writePeekLockHTTPResponse(w http.ResponseWriter, entry *LockEntry) {
	msg := entry.Message
	bp := msg.Properties
	bp.LockToken = entry.LockToken
	bp.LockedUntilUtc = formatRFC1123UTC(entry.LockedUntil)
	bp.SequenceNumber = entry.SequenceNumber
	if bp.MessageId == "" {
		bp.MessageId = msg.MessageID
	}
	if bp.DeliveryCount <= 0 {
		bp.DeliveryCount = 1
	}
	bpJSON, _ := json.Marshal(bp)
	w.Header().Set("BrokerProperties", string(bpJSON))
	w.Header().Set("x-ms-request-id", uuid.NewString())
	if ct := msg.ContentType; ct != "" {
		w.Header().Set("Content-Type", ct)
	} else {
		w.Header().Set("Content-Type", "application/octet-stream")
	}
	for k, v := range msg.AppProperties {
		switch tv := v.(type) {
		case string:
			w.Header().Set(k, strconv.Quote(tv))
		default:
			if b, err := json.Marshal(tv); err == nil {
				w.Header().Set(k, string(b))
			}
		}
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(msg.Body)))
	w.WriteHeader(http.StatusCreated)
	_, _ = w.Write(msg.Body)
}

func extractCustomSBHeaders(h http.Header) map[string]any {
	out := make(map[string]any)
	for k, vs := range h {
		if len(vs) == 0 {
			continue
		}
		lk := strings.ToLower(k)
		switch lk {
		case "host", "user-agent", "accept", "accept-encoding", "connection",
			"content-type", "content-length", "authorization", "brokerproperties",
			"x-ms-version", "x-ms-date", "x-ms-client-request-id", "x-ms-request-id",
			"x-bridge-actor-token", "traceparent", "tracestate", "diagnostic-id",
			"x-client-id":
			continue
		}
		if strings.HasPrefix(lk, "x-amzn-") || strings.HasPrefix(lk, "x-amz-") {
			continue
		}
		raw := strings.TrimSpace(vs[0])
		var parsed any
		if json.Unmarshal([]byte(raw), &parsed) == nil {
			out[lk] = parsed
		} else {
			out[lk] = raw
		}
	}
	return out
}

func writeServiceBusHTTPError(w http.ResponseWriter, err error) {
	de := errmap.NormalizeDomainError(err)
	status := de.HTTPStatus
	if status == 0 {
		switch de.Kind {
		case errmap.KindNotFound, errmap.KindContainerNotFound:
			status = http.StatusNotFound
		case errmap.KindLockLost:
			status = http.StatusGone
		case errmap.KindSessionCannotBeLocked, errmap.KindAlreadyExists:
			status = http.StatusConflict
		case errmap.KindPayloadTooLarge:
			status = http.StatusRequestEntityTooLarge
		case errmap.KindUnauthenticated, errmap.KindExpiredToken:
			status = http.StatusUnauthorized
		case errmap.KindPermissionDenied:
			status = http.StatusForbidden
		case errmap.KindThrottled, errmap.KindUnavailable, errmap.KindDeadlineExceeded:
			status = http.StatusServiceUnavailable
		case errmap.KindInvalidArgument:
			status = http.StatusBadRequest
		default:
			status = http.StatusInternalServerError
		}
	}
	code := de.Code
	if code == "" {
		code = http.StatusText(status)
	}
	msg := errmap.SanitizeWireMessage(de.Message)
	if msg == "" {
		msg = code
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("x-ms-request-id", uuid.NewString())
	w.Header().Set("x-ms-error-code", code)
	if status == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", "2")
	}
	body, _ := json.Marshal(map[string]any{
		"statusCode":        status,
		"errorCondition":    code,
		"statusDescription": msg,
		"error": map[string]string{
			"code":    code,
			"message": msg,
		},
	})
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	errmap.SetOriginHeader(w.Header(), errmap.OriginFromError(de, status))
	w.WriteHeader(status)
	_, _ = w.Write(body)
}
