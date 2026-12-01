package handlers

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/conformance/mockgcp/internal/state"
)

// EventarcHandler implements Eventarc Publishing v1 (:publishEvents on messageBuses & channels).
type EventarcHandler struct {
	Stats    *state.Stats
	Eventarc *EventarcStore
	Audit    *state.AuditStore
}

func (h *EventarcHandler) Handle(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "POST required")
		return
	}
	basePath, action := splitResourceAction(strings.TrimPrefix(r.URL.Path, "/v1/"))
	if action != "publishEvents" {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "unsupported Eventarc action: "+action)
		return
	}

	raw, err := readLimitedBody(r)
	if err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "failed reading publishEvents body")
		return
	}
	var req struct {
		Events []map[string]any `json:"events"`
	}
	if len(strings.TrimSpace(string(raw))) > 0 {
		if err := json.Unmarshal(raw, &req); err != nil {
			writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid publishEvents JSON")
			return
		}
	}

	tp := r.Header.Get("traceparent")
	if tp == "" {
		tp = r.Header.Get("ce-traceparent")
	}
	for _, evMap := range req.Events {
		ev := EventarcEvent{
			ChannelOrBus: basePath,
			ID:           stringVal(evMap["id"]),
			Source:       stringVal(evMap["source"]),
			SpecVersion:  stringVal(evMap["specversion"]),
			Type:         stringVal(evMap["type"]),
			CEType:       stringVal(evMap["type"]),
			Traceparent:  tp,
			Data:         evMap["data"],
		}
		if ev.Data == nil && evMap["textData"] != nil {
			ev.Data = evMap["textData"]
		}
		if attrs, ok := evMap["attributes"].(map[string]any); ok {
			ev.Attributes = make(map[string]string, len(attrs))
			for k, v := range attrs {
				ev.Attributes[k] = stringVal(v)
				if k == "traceparent" && ev.Traceparent == "" {
					ev.Traceparent = stringVal(v)
				}
			}
		}
		if ev.Type == "" {
			ev.Type = r.Header.Get("ce-type")
			ev.CEType = ev.Type
		}
		h.Eventarc.Add(ev)

		rawEv, _ := json.Marshal(ev)
		h.Audit.Append(state.AuditRecord{
			Timestamp:   time.Now().UTC().Format(time.RFC3339Nano),
			Service:     "eventarc",
			Method:      r.Method,
			Path:        r.URL.Path,
			Traceparent: ev.Traceparent,
			CloudEvents: ev.Attributes,
			RawRecord:   rawEv,
		})
	}

	h.Stats.EventarcPublishCalls.Add(int64(len(req.Events)))
	writeJSON(w, http.StatusOK, map[string]any{})
}

func stringVal(v any) string {
	s, _ := v.(string)
	return s
}
