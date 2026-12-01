package servicebus

import (
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

// handleSessionsREST dispatches:
//   - POST   /{entity}/sessions/{sid}/lock
//   - DELETE /{entity}/sessions/{sid}/lock
//   - GET    /{entity}/sessions/{sid}/state
//   - PUT    /{entity}/sessions/{sid}/state
//   - POST   /{entity}/sessions/{sid}/messages/head
func (rt *Router) handleSessionsREST(w http.ResponseWriter, r *http.Request) {
	path := strings.Trim(r.URL.Path, "/")
	lower := strings.ToLower(path)
	idx := strings.LastIndex(lower, "/sessions/")
	if idx <= 0 {
		writeServiceBusHTTPError(w, &errmap.DomainError{Kind: errmap.KindNotFound, HTTPStatus: 404, Message: "invalid session path"})
		return
	}
	entity := path[:idx]
	rest := path[idx+len("/sessions/"):]
	parts := strings.Split(rest, "/")
	if len(parts) < 2 {
		writeServiceBusHTTPError(w, &errmap.DomainError{Kind: errmap.KindNotFound, HTTPStatus: 404, Message: "invalid session path"})
		return
	}
	sessionID := parts[0]
	action := strings.ToLower(strings.Join(parts[1:], "/"))
	ctx := r.Context()

	owner := strings.TrimSpace(r.Header.Get("X-Client-Id"))
	if owner == "" {
		if p, ok := auth.PrincipalFromContext(ctx); ok && p != nil {
			owner = p.ActorLabel()
		}
	}
	if owner == "" {
		owner = "anonymous"
	}

	switch action {
	case "lock":
		switch r.Method {
		case http.MethodPost:
			var info SessionLockInfo
			err := rt.svc.checkFaultAndObserve(ctx, "AcquireSessionLock", func() error {
				var aerr error
				info, aerr = rt.svc.backend.AcquireSessionLock(ctx, entity, sessionID, owner, rt.svc.effectiveSessionLockTTL(entity))
				return aerr
			})
			if err != nil {
				writeServiceBusHTTPError(w, err)
				return
			}
			w.Header().Set("x-ms-request-id", uuid.NewString())
			w.Header().Set("x-ms-locked-until", formatRFC1123UTC(info.LockedUntil))
			w.WriteHeader(http.StatusOK)

		case http.MethodDelete:
			err := rt.svc.checkFaultAndObserve(ctx, "ReleaseSessionLock", func() error {
				return rt.svc.backend.ReleaseSessionLock(ctx, entity, sessionID, owner)
			})
			if err != nil {
				writeServiceBusHTTPError(w, err)
				return
			}
			w.Header().Set("x-ms-request-id", uuid.NewString())
			w.WriteHeader(http.StatusNoContent)

		default:
			writeServiceBusHTTPError(w, &errmap.DomainError{Kind: errmap.KindInvalidArgument, HTTPStatus: 405, Message: "Method not allowed"})
		}

	case "state":
		switch r.Method {
		case http.MethodGet:
			var state []byte
			err := rt.svc.checkFaultAndObserve(ctx, "GetSessionState", func() error {
				var gerr error
				state, gerr = rt.svc.backend.GetSessionState(ctx, entity, sessionID)
				return gerr
			})
			if err != nil {
				writeServiceBusHTTPError(w, err)
				return
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("x-ms-request-id", uuid.NewString())
			w.Header().Set("Content-Length", strconv.Itoa(len(state)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(state)

		case http.MethodPut:
			raw, err := io.ReadAll(io.LimitReader(r.Body, DefaultMaxSessionStateSize+1))
			if err != nil {
				writeServiceBusHTTPError(w, &errmap.DomainError{Kind: errmap.KindInvalidArgument, HTTPStatus: 400, Message: "Failed reading session state"})
				return
			}
			if len(raw) > DefaultMaxSessionStateSize {
				writeServiceBusHTTPError(w, &errmap.DomainError{Kind: errmap.KindPayloadTooLarge, HTTPStatus: 413, Message: "Session state exceeds 256 KiB"})
				return
			}
			err = rt.svc.checkFaultAndObserve(ctx, "SetSessionState", func() error {
				return rt.svc.backend.SetSessionState(ctx, entity, sessionID, raw)
			})
			if err != nil {
				writeServiceBusHTTPError(w, err)
				return
			}
			w.Header().Set("x-ms-request-id", uuid.NewString())
			w.WriteHeader(http.StatusNoContent)

		default:
			writeServiceBusHTTPError(w, &errmap.DomainError{Kind: errmap.KindInvalidArgument, HTTPStatus: 405, Message: "Method not allowed"})
		}

	case "messages/head":
		if r.Method != http.MethodPost {
			writeServiceBusHTTPError(w, &errmap.DomainError{Kind: errmap.KindInvalidArgument, HTTPStatus: 405, Message: "Method not allowed"})
			return
		}
		wait := 1 * time.Second
		if rawT := strings.TrimSpace(r.URL.Query().Get("timeout")); rawT != "" {
			if secs, err := strconv.Atoi(rawT); err == nil && secs >= 0 {
				if secs > 20 {
					secs = 20
				}
				wait = time.Duration(secs) * time.Second
			}
		}
		entries, err := rt.svc.ReceivePeekLock(ctx, entity, 1, sessionID, wait, "")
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

	default:
		writeServiceBusHTTPError(w, &errmap.DomainError{Kind: errmap.KindNotFound, HTTPStatus: 404, Message: "Unknown session endpoint"})
	}
}
