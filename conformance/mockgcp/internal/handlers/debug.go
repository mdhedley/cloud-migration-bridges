package handlers

import (
	"encoding/json"
	"net/http"
	"sync"

	"github.com/mdhedley/cloud-migration-bridges/conformance/mockgcp/internal/state"
)

// EventarcEvent stores a captured CloudEvent published via Eventarc Publishing API.
type EventarcEvent struct {
	ChannelOrBus string            `json:"channelOrBus,omitempty"`
	ID           string            `json:"id,omitempty"`
	Source       string            `json:"source,omitempty"`
	SpecVersion  string            `json:"specversion,omitempty"`
	Type         string            `json:"type,omitempty"`
	CEType       string            `json:"ce-type,omitempty"`
	Traceparent  string            `json:"traceparent,omitempty"`
	Attributes   map[string]string `json:"attributes,omitempty"`
	Data         any               `json:"data,omitempty"`
}

// EventarcStore holds captured Eventarc published events for /_debug/eventarc.
type EventarcStore struct {
	mu     sync.RWMutex
	events []EventarcEvent
}

// NewEventarcStore creates an EventarcStore.
func NewEventarcStore() *EventarcStore {
	return &EventarcStore{events: make([]EventarcEvent, 0)}
}

// Add appends a published event.
func (s *EventarcStore) Add(ev EventarcEvent) {
	s.mu.Lock()
	if len(s.events) >= 2048 {
		copy(s.events, s.events[1:])
		s.events[len(s.events)-1] = ev
	} else {
		s.events = append(s.events, ev)
	}
	s.mu.Unlock()
}

// List returns a snapshot of captured events.
func (s *EventarcStore) List() []EventarcEvent {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]EventarcEvent, len(s.events))
	copy(out, s.events)
	return out
}

// Clear empties captured events.
func (s *EventarcStore) Clear() {
	s.mu.Lock()
	s.events = s.events[:0]
	s.mu.Unlock()
}

// DebugHandler handles health, audit inspection/ingestion, fault injection, stats, and eventarc capture.
type DebugHandler struct {
	Audit    *state.AuditStore
	Faults   *state.FaultStore
	Stats    *state.Stats
	Eventarc *EventarcStore
}

func (h *DebugHandler) HandleHealthLive(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "method not allowed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "alive"})
}

func (h *DebugHandler) HandleHealthReady(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "method not allowed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status": "ready",
		"checks": map[string]string{
			"mockgcp": "ok",
		},
	})
}

func (h *DebugHandler) HandleAuditLogs(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		records := h.Audit.List()
		writeJSON(w, http.StatusOK, records)
	case http.MethodPost:
		raw, err := readLimitedBody(r)
		if err != nil {
			writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "failed reading audit payload")
			return
		}
		n, err := h.Audit.IngestPayload(raw)
		if err != nil {
			writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid audit JSON/NDJSON payload: "+err.Error())
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]any{"ingested": n})
	case http.MethodDelete:
		h.Audit.Clear()
		w.WriteHeader(http.StatusNoContent)
	default:
		writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "method not allowed")
	}
}

func (h *DebugHandler) HandleFaults(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, h.Faults.List())
	case http.MethodPost:
		var rule state.FaultRule
		raw, err := readLimitedBody(r)
		if err != nil {
			writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "failed reading fault payload")
			return
		}
		if err := json.Unmarshal(raw, &rule); err != nil {
			writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid fault JSON: "+err.Error())
			return
		}
		created := h.Faults.Add(rule)
		writeJSON(w, http.StatusCreated, created)
	case http.MethodDelete:
		h.Faults.Clear()
		w.WriteHeader(http.StatusNoContent)
	default:
		writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "method not allowed")
	}
}

func (h *DebugHandler) HandleStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "method not allowed")
		return
	}
	writeJSON(w, http.StatusOK, h.Stats.Snapshot())
}

func (h *DebugHandler) HandleEventarcDebug(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		writeJSON(w, http.StatusOK, h.Eventarc.List())
	case http.MethodDelete:
		h.Eventarc.Clear()
		w.WriteHeader(http.StatusNoContent)
	default:
		writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "method not allowed")
	}
}
