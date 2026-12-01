package eventgrid

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
)

// EventGridEvent represents Schema A (Azure Event Grid Event schema 2018-01-01).
type EventGridEvent struct {
	ID              string          `json:"id"`
	Topic           string          `json:"topic,omitempty"`
	Subject         string          `json:"subject"`
	Data            json.RawMessage `json:"data,omitempty"`
	EventType       string          `json:"eventType"`
	EventTime       string          `json:"eventTime"`
	MetadataVersion string          `json:"metadataVersion,omitempty"`
	DataVersion     string          `json:"dataVersion"`
}

// CloudEvent represents a CNCF CloudEvents v1.0 record (Schema B & Schema C)
// while preserving arbitrary extension attributes such as egdomaintopic and actorsubject.
type CloudEvent struct {
	SpecVersion     string         `json:"specversion"`
	ID              string         `json:"id"`
	Source          string         `json:"source"`
	Type            string         `json:"type"`
	Subject         string         `json:"subject,omitempty"`
	Time            string         `json:"time,omitempty"`
	DataContentType string         `json:"datacontenttype,omitempty"`
	DataSchema      string         `json:"dataschema,omitempty"`
	Data            any            `json:"data,omitempty"`
	DataBase64      string         `json:"data_base64,omitempty"`
	Extensions      map[string]any `json:"-"`
}

// MarshalJSON flattens Extensions alongside standard CloudEvents v1.0 fields.
func (ce CloudEvent) MarshalJSON() ([]byte, error) {
	m := make(map[string]any, 10+len(ce.Extensions))
	for k, v := range ce.Extensions {
		if !isStandardCloudEventField(k) {
			m[k] = v
		}
	}
	if ce.SpecVersion != "" {
		m["specversion"] = ce.SpecVersion
	}
	if ce.ID != "" {
		m["id"] = ce.ID
	}
	if ce.Source != "" {
		m["source"] = ce.Source
	}
	if ce.Type != "" {
		m["type"] = ce.Type
	}
	if ce.Subject != "" {
		m["subject"] = ce.Subject
	}
	if ce.Time != "" {
		m["time"] = ce.Time
	}
	if ce.DataContentType != "" {
		m["datacontenttype"] = ce.DataContentType
	}
	if ce.DataSchema != "" {
		m["dataschema"] = ce.DataSchema
	}
	if ce.Data != nil {
		m["data"] = ce.Data
	}
	if ce.DataBase64 != "" {
		m["data_base64"] = ce.DataBase64
	}
	return json.Marshal(m)
}

// UnmarshalJSON decodes standard CloudEvents v1.0 fields and stores unknown
// attributes in Extensions.
func (ce *CloudEvent) UnmarshalJSON(raw []byte) error {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return err
	}
	if m == nil {
		return fmt.Errorf("cloudevent must be a JSON object")
	}
	*ce = CloudEvent{}
	for k, v := range m {
		switch k {
		case "specversion":
			s, ok := v.(string)
			if !ok {
				return fmt.Errorf("specversion must be a string")
			}
			ce.SpecVersion = s
		case "id":
			s, ok := v.(string)
			if !ok {
				return fmt.Errorf("id must be a string")
			}
			ce.ID = s
		case "source":
			s, ok := v.(string)
			if !ok {
				return fmt.Errorf("source must be a string")
			}
			ce.Source = s
		case "type":
			s, ok := v.(string)
			if !ok {
				return fmt.Errorf("type must be a string")
			}
			ce.Type = s
		case "subject":
			if v != nil {
				s, ok := v.(string)
				if !ok {
					return fmt.Errorf("subject must be a string")
				}
				ce.Subject = s
			}
		case "time":
			if v != nil {
				s, ok := v.(string)
				if !ok {
					return fmt.Errorf("time must be a string")
				}
				ce.Time = s
			}
		case "datacontenttype":
			if v != nil {
				s, ok := v.(string)
				if !ok {
					return fmt.Errorf("datacontenttype must be a string")
				}
				ce.DataContentType = s
			}
		case "dataschema":
			if v != nil {
				s, ok := v.(string)
				if !ok {
					return fmt.Errorf("dataschema must be a string")
				}
				ce.DataSchema = s
			}
		case "data":
			ce.Data = v
		case "data_base64":
			if v != nil {
				s, ok := v.(string)
				if !ok {
					return fmt.Errorf("data_base64 must be a string")
				}
				ce.DataBase64 = s
			}
		default:
			if ce.Extensions == nil {
				ce.Extensions = make(map[string]any)
			}
			ce.Extensions[k] = v
		}
	}
	return nil
}

func isStandardCloudEventField(k string) bool {
	switch k {
	case "specversion", "id", "source", "type", "subject", "time", "datacontenttype", "dataschema", "data", "data_base64":
		return true
	default:
		return false
	}
}

// ExtensionString returns a string representation of an extension attribute if present.
func (ce CloudEvent) ExtensionString(key string) string {
	if ce.Extensions == nil {
		return ""
	}
	v, ok := ce.Extensions[key]
	if !ok || v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return strings.TrimSpace(s)
	}
	return fmt.Sprint(v)
}

// ValidateEventGridEvent enforces Schema A mandatory fields.
func ValidateEventGridEvent(ev EventGridEvent) error {
	if strings.TrimSpace(ev.ID) == "" {
		return fmt.Errorf("EventGridEvent.id is required")
	}
	if strings.TrimSpace(ev.EventType) == "" {
		return fmt.Errorf("EventGridEvent.eventType is required")
	}
	if strings.TrimSpace(ev.Subject) == "" {
		return fmt.Errorf("EventGridEvent.subject is required")
	}
	if strings.TrimSpace(ev.DataVersion) == "" {
		return fmt.Errorf("EventGridEvent.dataVersion is required")
	}
	if strings.TrimSpace(ev.EventTime) != "" {
		if _, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(ev.EventTime)); err != nil {
			return fmt.Errorf("EventGridEvent.eventTime must be valid RFC3339")
		}
	}
	return nil
}

// ValidateCloudEvent enforces CloudEvents v1.0 mandatory fields.
func ValidateCloudEvent(ce CloudEvent) error {
	if ce.SpecVersion != "1.0" {
		return fmt.Errorf("CloudEvent.specversion must be \"1.0\"")
	}
	if strings.TrimSpace(ce.ID) == "" {
		return fmt.Errorf("CloudEvent.id is required")
	}
	if strings.TrimSpace(ce.Source) == "" {
		return fmt.Errorf("CloudEvent.source is required")
	}
	if strings.TrimSpace(ce.Type) == "" {
		return fmt.Errorf("CloudEvent.type is required")
	}
	return nil
}

// ExtractDomainTopic extracts the leaf tenant topic name from an EventGridEvent.topic
// (for example "/subscriptions/.../domains/d1/topics/tenant-alpha" -> "tenant-alpha").
func ExtractDomainTopic(rawTopic string) string {
	t := strings.TrimSpace(rawTopic)
	if t == "" {
		return ""
	}
	lower := strings.ToLower(t)
	if idx := strings.LastIndex(lower, "/topics/"); idx >= 0 {
		rest := strings.Trim(t[idx+len("/topics/"):], "/")
		if rest != "" {
			return rest
		}
	}
	return strings.Trim(t, "/")
}

// NormalizeEventGridToCloudEvent translates a Schema A EventGridEvent into CloudEvents v1.0
// honoring BILINGUAL_NATIVE vs STRICT_ENVELOPE.
func NormalizeEventGridToCloudEvent(ev EventGridEvent, defaultSource string, isDomain bool, schemaMode codec.SchemaMode, actor, traceparent string, now time.Time) CloudEvent {
	src := defaultSource
	var domainTopic string
	if isDomain {
		domainTopic = ExtractDomainTopic(ev.Topic)
		if domainTopic != "" {
			src = strings.TrimRight(defaultSource, "/") + "/topics/" + domainTopic
		}
	} else if strings.TrimSpace(ev.Topic) != "" {
		src = strings.TrimSpace(ev.Topic)
	}
	if src == "" {
		src = "/topics/" + DefaultTopicName
	}

	evTime := strings.TrimSpace(ev.EventTime)
	if evTime == "" {
		evTime = now.UTC().Format(time.RFC3339Nano)
	}

	var decodedData any
	if len(ev.Data) > 0 && string(ev.Data) != "null" {
		if err := json.Unmarshal(ev.Data, &decodedData); err != nil {
			decodedData = string(ev.Data)
		}
	}

	exts := make(map[string]any)
	if ev.DataVersion != "" {
		exts["egdataversion"] = ev.DataVersion
	}
	if domainTopic != "" {
		exts["egdomaintopic"] = domainTopic
	}
	if actor != "" {
		exts["actorsubject"] = actor
	}
	if traceparent != "" {
		exts["traceparent"] = traceparent
	}

	payload := decodedData
	if schemaMode == codec.SchemaModeStrictEnvelope {
		payload = map[string]any{
			"schema": "gcp-bridge.eventgrid.v1",
			"format": "EventGridEvent",
			"raw":    ev,
		}
	}

	return CloudEvent{
		SpecVersion:     "1.0",
		ID:              ev.ID,
		Source:          src,
		Type:            ev.EventType,
		Subject:         ev.Subject,
		Time:            evTime,
		DataContentType: "application/json",
		Data:            payload,
		Extensions:      exts,
	}
}

// ReceiveResponse is the Namespaces 2024-06-01 :receive wire response.
type ReceiveResponse struct {
	Value []ReceiveDetail `json:"value"`
}

// ReceiveDetail represents one received CloudEvent + brokerProperties.
type ReceiveDetail struct {
	BrokerProperties BrokerProperties `json:"brokerProperties"`
	Event            CloudEvent       `json:"event"`
}

// BrokerProperties carries the EgV1 lockToken and deliveryCount.
type BrokerProperties struct {
	LockToken     string `json:"lockToken"`
	DeliveryCount int    `json:"deliveryCount"`
}

// LockTokensRequest is the request body for :acknowledge, :release, :reject, and :renewLock.
type LockTokensRequest struct {
	LockTokens []string `json:"lockTokens"`
}

// LockTokenError represents per-token settlement failures (for example TokenLost).
type LockTokenError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// FailedLockToken pairs a failed lockToken with its LockTokenError.
type FailedLockToken struct {
	LockToken string         `json:"lockToken"`
	Error     LockTokenError `json:"error"`
}

// SettlementResponse is the Namespaces 2024-06-01 settlement response.
type SettlementResponse struct {
	SucceededLockTokens []string          `json:"succeededLockTokens"`
	FailedLockTokens    []FailedLockToken `json:"failedLockTokens"`
}

// SubscriptionValidationResponse is echoed on POST /_shim/webhook SubscriptionValidation.
type SubscriptionValidationResponse struct {
	ValidationResponse string `json:"validationResponse"`
}
