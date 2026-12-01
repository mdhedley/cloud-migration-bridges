package eventbridge

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

// CloudEventEnvelope represents a CloudEvents v1.0 message serialized for
// Eventarc Publishing v1 HTTP JSON (:publishEvents) and Pub/Sub attributes.
type CloudEventEnvelope struct {
	SpecVersion     string            `json:"specversion"`
	ID              string            `json:"id"`
	Source          string            `json:"source"`
	Type            string            `json:"type"`
	Time            string            `json:"time"`
	DataContentType string            `json:"datacontenttype"`
	Subject         string            `json:"subject,omitempty"`
	Attributes      map[string]string `json:"attributes,omitempty"`
	Data            any               `json:"data"`
	Traceparent     string            `json:"-"`
	TraceID         string            `json:"-"`
	OuterEnvelope   map[string]any    `json:"-"`
}

// ParseDetailObject validates that rawDetail parses as a single top-level JSON object.
func ParseDetailObject(rawDetail string) (map[string]any, error) {
	trimmed := strings.TrimSpace(rawDetail)
	if trimmed == "" || trimmed[0] != '{' {
		return nil, fmt.Errorf("Detail must be a valid JSON object")
	}
	dec := json.NewDecoder(bytes.NewReader([]byte(trimmed)))
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, fmt.Errorf("Detail is malformed: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("Detail contains trailing tokens")
	}
	obj, ok := v.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("Detail is malformed: must be a valid JSON object")
	}
	return obj, nil
}

// SanitizeCEToken normalizes arbitrary EventBridge Source/DetailType strings into
// token-safe CloudEvents type segments ([a-zA-Z0-9._-], zero whitespace).
func SanitizeCEToken(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "unknown"
	}
	var b strings.Builder
	b.Grow(len(trimmed))
	for i := 0; i < len(trimmed); i++ {
		c := trimmed[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

// NormalizeCEType produces a deterministic, whitespace-free CloudEvents type
// such as "eb.com.acme.checkout.Order_Completed".
func NormalizeCEType(source, detailType string) string {
	return "eb." + SanitizeCEToken(source) + "." + SanitizeCEToken(detailType)
}

// ResolveTraceparent converts an EventBridge entry TraceHeader (or HTTP fallback)
// into a W3C traceparent string and 32-hex trace ID.
func ResolveTraceparent(entryTraceHeader, httpXRay, httpTraceparent string) (traceparent string, traceID string) {
	for _, candidate := range []string{entryTraceHeader, httpXRay} {
		c := strings.TrimSpace(candidate)
		if c == "" {
			continue
		}
		if sc, err := telemetry.ParseXRayTraceID(c); err == nil {
			if tp, err := telemetry.FormatW3CTraceparent(sc); err == nil {
				return tp, sc.TraceID().String()
			}
		}
		if sc, err := telemetry.ParseW3CTraceparent(c); err == nil {
			if tp, err := telemetry.FormatW3CTraceparent(sc); err == nil {
				return tp, sc.TraceID().String()
			}
		}
	}
	if c := strings.TrimSpace(httpTraceparent); c != "" {
		if sc, err := telemetry.ParseW3CTraceparent(c); err == nil {
			if tp, err := telemetry.FormatW3CTraceparent(sc); err == nil {
				return tp, sc.TraceID().String()
			}
		}
	}
	return "", ""
}

// BuildCloudEvent constructs a CloudEvents v1.0 envelope for entry in either
// BILINGUAL_NATIVE (unwrapped Detail) or STRICT_ENVELOPE (full AWS envelope).
func BuildCloudEvent(
	entry PutEventsEntry,
	detailObj map[string]any,
	eventID string,
	schemaMode codec.SchemaMode,
	actor string,
	httpXRay string,
	httpTraceparent string,
	awsRegion string,
	awsAccount string,
	now time.Time,
) CloudEventEnvelope {
	evTime := now.UTC()
	if entry.Time != nil && !entry.Time.Time.IsZero() {
		evTime = entry.Time.Time.UTC()
	}
	timeStr := evTime.Format(time.RFC3339Nano)

	resources := entry.Resources
	if resources == nil {
		resources = []string{}
	}

	outer := map[string]any{
		"version":     "0",
		"id":          eventID,
		"detail-type": entry.DetailType,
		"source":      entry.Source,
		"account":     awsAccount,
		"time":        evTime.Format(time.RFC3339),
		"region":      awsRegion,
		"resources":   resources,
		"detail":      detailObj,
	}

	attrs := map[string]string{
		"ebdetailtype": entry.DetailType,
	}
	if len(resources) > 0 {
		if resJSON, err := json.Marshal(resources); err == nil {
			attrs["ebresources"] = string(resJSON)
		}
	}

	tp, tid := ResolveTraceparent(entry.TraceHeader, httpXRay, httpTraceparent)
	if tp != "" {
		attrs["traceparent"] = tp
	}
	if strings.TrimSpace(entry.TraceHeader) != "" {
		attrs["awstraceheader"] = strings.TrimSpace(entry.TraceHeader)
	}
	if actor != "" {
		for k, v := range audit.PubSubAuditAttributes(actor) {
			attrs[k] = v
		}
	}

	var data any = detailObj
	if schemaMode == codec.SchemaModeStrictEnvelope {
		data = outer
	}

	subject := ""
	if len(resources) > 0 {
		subject = resources[0]
	}

	return CloudEventEnvelope{
		SpecVersion:     "1.0",
		ID:              eventID,
		Source:          entry.Source,
		Type:            NormalizeCEType(entry.Source, entry.DetailType),
		Time:            timeStr,
		DataContentType: "application/json",
		Subject:         subject,
		Attributes:      attrs,
		Data:            data,
		Traceparent:     tp,
		TraceID:         tid,
		OuterEnvelope:   outer,
	}
}
