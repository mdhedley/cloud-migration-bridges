package eventhubs

import (
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

type ehBrokerProperties struct {
	PartitionKey  string `json:"PartitionKey,omitempty"`
	MessageId     string `json:"MessageId,omitempty"`
	CorrelationId string `json:"CorrelationId,omitempty"`
	ContentType   string `json:"ContentType,omitempty"`
}

type ehBatchItem struct {
	Body             json.RawMessage     `json:"Body"`
	UserProperties   map[string]any      `json:"UserProperties,omitempty"`
	BrokerProperties *ehBrokerProperties `json:"BrokerProperties,omitempty"`
}

func (rt *Router) handlePublishREST(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	path := strings.Trim(r.URL.Path, "/")
	if !strings.HasSuffix(strings.ToLower(path), "/messages") {
		writeEventHubsHTTPError(w, hubNotFoundErr(path))
		return
	}
	entityPath := strings.TrimSuffix(path[:len(path)-len("/messages")], "/")
	hub, explicitPart, ok := parseRESTPublishEntity(entityPath)
	if !ok {
		writeEventHubsHTTPError(w, hubNotFoundErr(entityPath))
		return
	}

	limit := int64(rt.svc.cfg.MaxMessageBytes)
	if limit <= 0 {
		limit = DefaultMaxMessageBytes
	}
	rawBody, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		writeEventHubsHTTPError(w, &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			HTTPStatus: http.StatusBadRequest,
			Code:       "InvalidArgument",
			Message:    "Failed to read request body.",
		})
		return
	}
	if int64(len(rawBody)) > limit {
		writeEventHubsHTTPError(w, payloadTooLargeErr(len(rawBody), int(limit)))
		return
	}

	var hdrBP ehBrokerProperties
	if rawBP := strings.TrimSpace(r.Header.Get("BrokerProperties")); rawBP != "" {
		if err := json.Unmarshal([]byte(rawBP), &hdrBP); err != nil {
			writeEventHubsHTTPError(w, &errmap.DomainError{
				Kind:       errmap.KindInvalidArgument,
				HTTPStatus: http.StatusBadRequest,
				Code:       "InvalidBrokerProperties",
				Message:    "Malformed BrokerProperties header.",
			})
			return
		}
	}

	hdrProps := extractCustomEHHeaders(r.Header)
	ct := strings.TrimSpace(r.Header.Get("Content-Type"))
	mediaType := ""
	if ct != "" {
		if mt, _, err := mime.ParseMediaType(ct); err == nil {
			mediaType = strings.ToLower(strings.TrimSpace(mt))
		} else {
			mediaType = strings.ToLower(ct)
		}
	}

	var events []EventData
	if mediaType == "application/vnd.microsoft.servicebus.json" {
		var items []ehBatchItem
		if err := json.Unmarshal(rawBody, &items); err != nil {
			writeEventHubsHTTPError(w, &errmap.DomainError{
				Kind:       errmap.KindInvalidArgument,
				HTTPStatus: http.StatusBadRequest,
				Code:       "InvalidBatchPayload",
				Message:    "Malformed application/vnd.microsoft.servicebus.json batch array.",
			})
			return
		}
		if len(items) == 0 {
			writeEventHubsHTTPError(w, &errmap.DomainError{
				Kind:       errmap.KindInvalidArgument,
				HTTPStatus: http.StatusBadRequest,
				Code:       "EmptyBatch",
				Message:    "Batch array must contain at least one event.",
			})
			return
		}
		events = make([]EventData, 0, len(items))
		for _, item := range items {
			bodyBytes := decodeBatchItemBody(item.Body)
			bp := hdrBP
			if item.BrokerProperties != nil {
				if item.BrokerProperties.PartitionKey != "" {
					bp.PartitionKey = item.BrokerProperties.PartitionKey
				}
				if item.BrokerProperties.MessageId != "" {
					bp.MessageId = item.BrokerProperties.MessageId
				}
				if item.BrokerProperties.CorrelationId != "" {
					bp.CorrelationId = item.BrokerProperties.CorrelationId
				}
				if item.BrokerProperties.ContentType != "" {
					bp.ContentType = item.BrokerProperties.ContentType
				}
			}
			mergedProps := make(map[string]any, len(hdrProps)+len(item.UserProperties))
			for k, v := range hdrProps {
				mergedProps[k] = v
			}
			for k, v := range item.UserProperties {
				mergedProps[k] = v
			}
			events = append(events, EventData{
				Body:          bodyBytes,
				PartitionKey:  bp.PartitionKey,
				Properties:    mergedProps,
				MessageID:     bp.MessageId,
				CorrelationID: bp.CorrelationId,
				ContentType:   bp.ContentType,
			})
		}
	} else {
		msgCT := hdrBP.ContentType
		if msgCT == "" {
			msgCT = mediaType
		}
		events = []EventData{{
			Body:          rawBody,
			PartitionKey:  hdrBP.PartitionKey,
			Properties:    hdrProps,
			MessageID:     hdrBP.MessageId,
			CorrelationID: hdrBP.CorrelationId,
			ContentType:   msgCT,
		}}
	}

	seqs, err := rt.svc.SendEvents(ctx, hub, explicitPart, events)
	if err != nil {
		writeEventHubsHTTPError(w, err)
		return
	}

	w.Header().Set("x-ms-request-id", uuid.NewString())
	if len(seqs) > 0 {
		w.Header().Set("x-opt-sequence-number", strconv.FormatInt(seqs[len(seqs)-1], 10))
	}
	w.WriteHeader(http.StatusCreated)
}

func parseRESTPublishEntity(entityPath string) (hub string, explicitPart string, ok bool) {
	parts := strings.Split(strings.Trim(entityPath, "/"), "/")
	if len(parts) == 1 && parts[0] != "" {
		return parts[0], "", true
	}
	if len(parts) == 3 && parts[0] != "" && strings.EqualFold(parts[1], "partitions") && parts[2] != "" {
		return parts[0], parts[2], true
	}
	return "", "", false
}

func decodeBatchItemBody(raw json.RawMessage) []byte {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if json.Unmarshal(raw, &s) == nil {
			return []byte(s)
		}
	}
	return []byte(trimmed)
}

func (rt *Router) handleAdminREST(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	trimmed := strings.Trim(r.URL.Path, "/")
	if trimmed == "" {
		writeEventHubsHTTPError(w, &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			HTTPStatus: http.StatusBadRequest,
			Code:       "InvalidArgument",
			Message:    "Missing Event Hub entity path.",
		})
		return
	}

	parsed := ParseAddress(trimmed)
	if parsed.Hub == "" {
		writeEventHubsHTTPError(w, hubNotFoundErr(trimmed))
		return
	}

	switch r.Method {
	case http.MethodGet:
		if strings.EqualFold(trimmed, "$Resources/EventHubs") {
			hubs := rt.svc.backend.ListHubs(ctx)
			writeJSONOK(w, http.StatusOK, map[string]any{"eventHubs": hubs})
			return
		}
		hub, ok := rt.svc.backend.GetHub(ctx, parsed.Hub)
		if !ok {
			writeEventHubsHTTPError(w, hubNotFoundErr(parsed.Hub))
			return
		}
		if parsed.ConsumerGroup != "" {
			if !rt.svc.backend.ConsumerGroupExists(ctx, hub.Name, parsed.ConsumerGroup) {
				writeEventHubsHTTPError(w, consumerGroupNotFoundErr(hub.Name, parsed.ConsumerGroup))
				return
			}
			writeJSONOK(w, http.StatusOK, map[string]any{
				"eventHub":      hub.Name,
				"consumerGroup": parsed.ConsumerGroup,
			})
			return
		}
		writeJSONOK(w, http.StatusOK, map[string]any{
			"name":            hub.Name,
			"partition_count": hub.PartitionCount,
			"partition_ids":   hub.PartitionIDs,
			"consumer_groups": hub.ConsumerGroups,
		})

	case http.MethodPut:
		if parsed.ConsumerGroup != "" {
			if err := rt.svc.backend.EnsureConsumerGroup(ctx, parsed.Hub, parsed.ConsumerGroup); err != nil {
				writeEventHubsHTTPError(w, err)
				return
			}
			writeJSONOK(w, http.StatusOK, map[string]any{
				"eventHub":      parsed.Hub,
				"consumerGroup": parsed.ConsumerGroup,
			})
			return
		}
		var body struct {
			PartitionCount int      `json:"partitionCount"`
			RetentionDays  int      `json:"retentionDays"`
			ConsumerGroups []string `json:"consumerGroups"`
		}
		_ = decodeJSONBody(r, &body)
		meta, err := rt.svc.backend.EnsureHub(ctx, EventHubSeed{
			Name:           parsed.Hub,
			PartitionCount: body.PartitionCount,
			RetentionDays:  body.RetentionDays,
			ConsumerGroups: body.ConsumerGroups,
		})
		if err != nil {
			writeEventHubsHTTPError(w, err)
			return
		}
		writeJSONOK(w, http.StatusOK, map[string]any{
			"name":            meta.Name,
			"partition_count": meta.PartitionCount,
			"partition_ids":   meta.PartitionIDs,
			"consumer_groups": meta.ConsumerGroups,
		})

	case http.MethodDelete:
		if parsed.ConsumerGroup != "" {
			if err := rt.svc.backend.DeleteConsumerGroup(ctx, parsed.Hub, parsed.ConsumerGroup); err != nil {
				writeEventHubsHTTPError(w, err)
				return
			}
			w.Header().Set("x-ms-request-id", uuid.NewString())
			w.WriteHeader(http.StatusOK)
			return
		}
		if err := rt.svc.backend.DeleteHub(ctx, parsed.Hub); err != nil {
			writeEventHubsHTTPError(w, err)
			return
		}
		w.Header().Set("x-ms-request-id", uuid.NewString())
		w.WriteHeader(http.StatusOK)
	}
}

func writeJSONOK(w http.ResponseWriter, status int, payload any) {
	raw, _ := json.Marshal(payload)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("x-ms-request-id", uuid.NewString())
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

func extractCustomEHHeaders(h http.Header) map[string]any {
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
			out[k] = parsed
		} else {
			out[k] = raw
		}
	}
	return out
}

func writeEventHubsHTTPError(w http.ResponseWriter, err error) {
	de := errmap.NormalizeDomainError(err)
	status := de.HTTPStatus
	if status == 0 {
		switch de.Kind {
		case errmap.KindNotFound, errmap.KindContainerNotFound:
			status = http.StatusNotFound
		case errmap.KindLinkStolen, errmap.KindAlreadyExists:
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
	if status == http.StatusServiceUnavailable || status == http.StatusTooManyRequests {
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
