package sbcore

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/batchcodec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
)

// BrokerProperties models Azure Service Bus BrokerProperties header/metadata.
type BrokerProperties struct {
	MessageId                  string     `json:"MessageId,omitempty"`
	CorrelationId              string     `json:"CorrelationId,omitempty"`
	SessionId                  string     `json:"SessionId,omitempty"`
	ReplyToSessionId           string     `json:"ReplyToSessionId,omitempty"`
	PartitionKey               string     `json:"PartitionKey,omitempty"`
	ViaPartitionKey            string     `json:"ViaPartitionKey,omitempty"`
	ReplyTo                    string     `json:"ReplyTo,omitempty"`
	To                         string     `json:"To,omitempty"`
	Label                      string     `json:"Label,omitempty"`
	Subject                    string     `json:"Subject,omitempty"`
	ContentType                string     `json:"ContentType,omitempty"`
	TimeToLive                 float64    `json:"TimeToLive,omitempty"`
	ScheduledEnqueueTimeUtc    string     `json:"ScheduledEnqueueTimeUtc,omitempty"`
	SequenceNumber             int64      `json:"SequenceNumber,omitempty"`
	LockToken                  string     `json:"LockToken,omitempty"`
	LockedUntilUtc             string     `json:"LockedUntilUtc,omitempty"`
	EnqueuedTimeUtc            string     `json:"EnqueuedTimeUtc,omitempty"`
	DeliveryCount              int        `json:"DeliveryCount,omitempty"`
	State                      string     `json:"State,omitempty"`
	DeadLetterReason           string     `json:"DeadLetterReason,omitempty"`
	DeadLetterErrorDescription string     `json:"DeadLetterErrorDescription,omitempty"`
	EnqueuedSequenceNumber     int64      `json:"EnqueuedSequenceNumber,omitempty"`
	LockedUntil                *time.Time `json:"-"`
}

// Message models a pulled/buffered Service Bus message across REST, AMQP, and Wasm ABI.
type Message struct {
	MessageID       string
	Body            []byte
	ContentType     string
	Properties      BrokerProperties
	AppProperties   map[string]any
	Attributes      map[string]string
	AckID           string
	SubPath         string
	SequenceNumber  int64
	DeliveryCount   int
	EnqueuedTimeUtc time.Time
	OrderingKey     string
}

// RuleFilterType identifies a Service Bus subscription rule filter kind.
type RuleFilterType string

const (
	RuleFilterTrue        RuleFilterType = "TrueFilter"
	RuleFilterFalse       RuleFilterType = "FalseFilter"
	RuleFilterSql         RuleFilterType = "SqlFilter"
	RuleFilterCorrelation RuleFilterType = "CorrelationFilter"
)

// CorrelationFilter models an Azure Service Bus CorrelationFilter.
type CorrelationFilter struct {
	CorrelationId    string         `json:"correlationId,omitempty"`
	MessageId        string         `json:"messageId,omitempty"`
	To               string         `json:"to,omitempty"`
	ReplyTo          string         `json:"replyTo,omitempty"`
	Subject          string         `json:"subject,omitempty"`
	SessionId        string         `json:"sessionId,omitempty"`
	ReplyToSessionId string         `json:"replyToSessionId,omitempty"`
	ContentType      string         `json:"contentType,omitempty"`
	Properties       map[string]any `json:"properties,omitempty"`
}

// RuleMeta describes a subscription filter rule.
type RuleMeta struct {
	Name        string             `json:"name"`
	FilterType  RuleFilterType     `json:"filterType"`
	SqlFilter   string             `json:"sqlExpression,omitempty"`
	Correlation *CorrelationFilter `json:"correlationFilter,omitempty"`
	Action      string             `json:"action,omitempty"`
}

// FormatRFC1123UTC formats t in canonical HTTP/Service Bus RFC1123 GMT format.
func FormatRFC1123UTC(t time.Time) string {
	return t.UTC().Format("Mon, 02 Jan 2006 15:04:05 GMT")
}

// IsStrictEnvelope reports whether mode requires strict lossless wire envelopes.
func IsStrictEnvelope(mode coretypes.SchemaMode) bool {
	return mode.IsStrictEnvelope()
}

// MessageFromBatchValue decodes a batchcodec.Value (KindObject or KindRawJSON)
// into a Message without reflection.
func MessageFromBatchValue(v batchcodec.Value) (Message, error) {
	if v.Kind == batchcodec.KindRawJSON {
		var err error
		v, err = batchcodec.DecodeJSONValue(v.Bytes)
		if err != nil {
			return Message{}, err
		}
	}
	if v.Kind != batchcodec.KindObject {
		return Message{}, fmt.Errorf("sbcore: expected object value for message, got %s", v.Kind)
	}

	msg := Message{
		AppProperties: make(map[string]any),
	}

	for _, f := range v.Object {
		val := f.Value
		if val.Kind == batchcodec.KindRawJSON {
			m, err := batchcodec.MaterializeValue(val)
			if err != nil {
				return Message{}, err
			}
			val = m
		}
		switch f.Key {
		case "messageId", "MessageId", "MessageID":
			if s, ok := batchValueString(val); ok {
				msg.MessageID = s
				msg.Properties.MessageId = s
			}
		case "contentType", "ContentType":
			if s, ok := batchValueString(val); ok {
				msg.ContentType = s
				msg.Properties.ContentType = s
			}
		case "subject", "Subject", "label", "Label":
			if s, ok := batchValueString(val); ok {
				msg.Properties.Label = s
				msg.Properties.Subject = s
			}
		case "correlationId", "CorrelationId", "CorrelationID":
			if s, ok := batchValueString(val); ok {
				msg.Properties.CorrelationId = s
			}
		case "sessionId", "SessionId", "SessionID":
			if s, ok := batchValueString(val); ok {
				msg.Properties.SessionId = s
			}
		case "replyTo", "ReplyTo":
			if s, ok := batchValueString(val); ok {
				msg.Properties.ReplyTo = s
			}
		case "replyToSessionId", "ReplyToSessionId":
			if s, ok := batchValueString(val); ok {
				msg.Properties.ReplyToSessionId = s
			}
		case "to", "To":
			if s, ok := batchValueString(val); ok {
				msg.Properties.To = s
			}
		case "partitionKey", "PartitionKey":
			if s, ok := batchValueString(val); ok {
				msg.Properties.PartitionKey = s
			}
		case "body", "Body":
			switch val.Kind {
			case batchcodec.KindBytes:
				msg.Body = append([]byte(nil), val.Bytes...)
			case batchcodec.KindString:
				msg.Body = []byte(val.Str)
			}
		case "sequenceNumber", "SequenceNumber":
			if n, ok := batchValueInt64(val); ok {
				msg.SequenceNumber = n
				msg.Properties.SequenceNumber = n
			}
		case "deliveryCount", "DeliveryCount":
			if n, ok := batchValueInt64(val); ok {
				dc := clampDeliveryCount(n)
				msg.DeliveryCount = dc
				msg.Properties.DeliveryCount = dc
			}
		case "orderingKey", "OrderingKey":
			if s, ok := batchValueString(val); ok {
				msg.OrderingKey = s
			}
		case "properties", "Properties":
			if val.Kind == batchcodec.KindObject {
				applyBrokerPropertiesFromObject(&msg.Properties, val.Object)
			}
		case "appProperties", "AppProperties", "applicationProperties", "ApplicationProperties", "userProperties", "UserProperties":
			if val.Kind == batchcodec.KindObject {
				for _, pf := range val.Object {
					mv, err := batchcodec.MaterializeValue(pf.Value)
					if err != nil {
						return Message{}, err
					}
					msg.AppProperties[pf.Key] = mv.ToAny()
				}
			}
		case "attributes", "Attributes":
			if val.Kind == batchcodec.KindObject {
				if msg.Attributes == nil {
					msg.Attributes = make(map[string]string, len(val.Object))
				}
				for _, af := range val.Object {
					if s, ok := batchValueString(af.Value); ok {
						msg.Attributes[af.Key] = s
					}
				}
			}
		}
	}

	if msg.MessageID == "" && msg.Properties.MessageId != "" {
		msg.MessageID = msg.Properties.MessageId
	}
	if msg.Properties.MessageId == "" && msg.MessageID != "" {
		msg.Properties.MessageId = msg.MessageID
	}
	if msg.ContentType == "" && msg.Properties.ContentType != "" {
		msg.ContentType = msg.Properties.ContentType
	}
	if msg.Properties.ContentType == "" && msg.ContentType != "" {
		msg.Properties.ContentType = msg.ContentType
	}
	return msg, nil
}

// MessageToBatchValue encodes msg into a deterministic batchcodec.Value without reflection.
func MessageToBatchValue(msg Message) (batchcodec.Value, error) {
	fields := make([]batchcodec.Field, 0, 8)
	if msg.MessageID != "" {
		fields = append(fields, batchcodec.Field{Key: "messageId", Value: batchcodec.StringValue(msg.MessageID)})
	}
	if msg.ContentType != "" {
		fields = append(fields, batchcodec.Field{Key: "contentType", Value: batchcodec.StringValue(msg.ContentType)})
	}
	if len(msg.Body) > 0 {
		fields = append(fields, batchcodec.Field{Key: "body", Value: batchcodec.BytesValue(msg.Body)})
	}
	if msg.SequenceNumber != 0 {
		fields = append(fields, batchcodec.Field{Key: "sequenceNumber", Value: batchcodec.Int64Value(msg.SequenceNumber)})
	}
	if msg.DeliveryCount != 0 {
		fields = append(fields, batchcodec.Field{Key: "deliveryCount", Value: batchcodec.Int64Value(int64(msg.DeliveryCount))})
	}
	if msg.OrderingKey != "" {
		fields = append(fields, batchcodec.Field{Key: "orderingKey", Value: batchcodec.StringValue(msg.OrderingKey)})
	}

	propFields := brokerPropertiesToFields(msg.Properties)
	if len(propFields) > 0 {
		fields = append(fields, batchcodec.Field{Key: "properties", Value: batchcodec.ObjectValue(propFields)})
	}

	if len(msg.AppProperties) > 0 {
		appVal, err := batchcodec.ValueFromAny(msg.AppProperties)
		if err != nil {
			return batchcodec.Value{}, err
		}
		fields = append(fields, batchcodec.Field{Key: "appProperties", Value: appVal})
	}

	if len(msg.Attributes) > 0 {
		keys := make([]string, 0, len(msg.Attributes))
		for k := range msg.Attributes {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		attrFields := make([]batchcodec.Field, len(keys))
		for i, k := range keys {
			attrFields[i] = batchcodec.Field{Key: k, Value: batchcodec.StringValue(msg.Attributes[k])}
		}
		fields = append(fields, batchcodec.Field{Key: "attributes", Value: batchcodec.ObjectValue(attrFields)})
	}

	return batchcodec.ObjectValue(fields), nil
}

// CorrelationFilterFromBatchValue decodes a batchcodec.Value into a CorrelationFilter.
func CorrelationFilterFromBatchValue(v batchcodec.Value) (*CorrelationFilter, error) {
	if v.Kind == batchcodec.KindRawJSON {
		var err error
		v, err = batchcodec.DecodeJSONValue(v.Bytes)
		if err != nil {
			return nil, err
		}
	}
	if v.Kind == batchcodec.KindNull {
		return nil, nil
	}
	if v.Kind != batchcodec.KindObject {
		return nil, fmt.Errorf("sbcore: expected object value for correlationFilter, got %s", v.Kind)
	}
	cf := &CorrelationFilter{}
	for _, f := range v.Object {
		val := f.Value
		if val.Kind == batchcodec.KindRawJSON {
			m, err := batchcodec.MaterializeValue(val)
			if err != nil {
				return nil, err
			}
			val = m
		}
		switch f.Key {
		case "correlationId", "CorrelationId":
			if s, ok := batchValueString(val); ok {
				cf.CorrelationId = s
			}
		case "messageId", "MessageId":
			if s, ok := batchValueString(val); ok {
				cf.MessageId = s
			}
		case "to", "To":
			if s, ok := batchValueString(val); ok {
				cf.To = s
			}
		case "replyTo", "ReplyTo":
			if s, ok := batchValueString(val); ok {
				cf.ReplyTo = s
			}
		case "subject", "Subject", "label", "Label":
			if s, ok := batchValueString(val); ok {
				cf.Subject = s
			}
		case "sessionId", "SessionId":
			if s, ok := batchValueString(val); ok {
				cf.SessionId = s
			}
		case "replyToSessionId", "ReplyToSessionId":
			if s, ok := batchValueString(val); ok {
				cf.ReplyToSessionId = s
			}
		case "contentType", "ContentType":
			if s, ok := batchValueString(val); ok {
				cf.ContentType = s
			}
		case "properties", "Properties":
			if val.Kind == batchcodec.KindObject {
				cf.Properties = make(map[string]any, len(val.Object))
				for _, pf := range val.Object {
					mv, err := batchcodec.MaterializeValue(pf.Value)
					if err != nil {
						return nil, err
					}
					cf.Properties[pf.Key] = mv.ToAny()
				}
			}
		}
	}
	return cf, nil
}

func applyBrokerPropertiesFromObject(bp *BrokerProperties, fields []batchcodec.Field) {
	for _, f := range fields {
		val := f.Value
		if val.Kind == batchcodec.KindRawJSON {
			if m, err := batchcodec.MaterializeValue(val); err == nil {
				val = m
			}
		}
		switch f.Key {
		case "MessageId", "messageId":
			if s, ok := batchValueString(val); ok {
				bp.MessageId = s
			}
		case "CorrelationId", "correlationId":
			if s, ok := batchValueString(val); ok {
				bp.CorrelationId = s
			}
		case "SessionId", "sessionId":
			if s, ok := batchValueString(val); ok {
				bp.SessionId = s
			}
		case "ReplyToSessionId", "replyToSessionId":
			if s, ok := batchValueString(val); ok {
				bp.ReplyToSessionId = s
			}
		case "PartitionKey", "partitionKey":
			if s, ok := batchValueString(val); ok {
				bp.PartitionKey = s
			}
		case "ViaPartitionKey", "viaPartitionKey":
			if s, ok := batchValueString(val); ok {
				bp.ViaPartitionKey = s
			}
		case "ReplyTo", "replyTo":
			if s, ok := batchValueString(val); ok {
				bp.ReplyTo = s
			}
		case "To", "to":
			if s, ok := batchValueString(val); ok {
				bp.To = s
			}
		case "Label", "label":
			if s, ok := batchValueString(val); ok {
				bp.Label = s
			}
		case "Subject", "subject":
			if s, ok := batchValueString(val); ok {
				bp.Subject = s
			}
		case "ContentType", "contentType":
			if s, ok := batchValueString(val); ok {
				bp.ContentType = s
			}
		case "TimeToLive", "timeToLive":
			if fv, ok := batchValueFloat64(val); ok {
				bp.TimeToLive = fv
			}
		case "ScheduledEnqueueTimeUtc", "scheduledEnqueueTimeUtc":
			if s, ok := batchValueString(val); ok {
				bp.ScheduledEnqueueTimeUtc = s
			}
		case "SequenceNumber", "sequenceNumber":
			if n, ok := batchValueInt64(val); ok {
				bp.SequenceNumber = n
			}
		case "LockToken", "lockToken":
			if s, ok := batchValueString(val); ok {
				bp.LockToken = s
			}
		case "LockedUntilUtc", "lockedUntilUtc":
			if s, ok := batchValueString(val); ok {
				bp.LockedUntilUtc = s
			}
		case "EnqueuedTimeUtc", "enqueuedTimeUtc":
			if s, ok := batchValueString(val); ok {
				bp.EnqueuedTimeUtc = s
			}
		case "DeliveryCount", "deliveryCount":
			if n, ok := batchValueInt64(val); ok {
				bp.DeliveryCount = clampDeliveryCount(n)
			}
		case "State", "state":
			if s, ok := batchValueString(val); ok {
				bp.State = s
			}
		case "DeadLetterReason", "deadLetterReason":
			if s, ok := batchValueString(val); ok {
				bp.DeadLetterReason = s
			}
		case "DeadLetterErrorDescription", "deadLetterErrorDescription":
			if s, ok := batchValueString(val); ok {
				bp.DeadLetterErrorDescription = s
			}
		case "EnqueuedSequenceNumber", "enqueuedSequenceNumber":
			if n, ok := batchValueInt64(val); ok {
				bp.EnqueuedSequenceNumber = n
			}
		}
	}
}

func brokerPropertiesToFields(bp BrokerProperties) []batchcodec.Field {
	var fields []batchcodec.Field
	if bp.MessageId != "" {
		fields = append(fields, batchcodec.Field{Key: "MessageId", Value: batchcodec.StringValue(bp.MessageId)})
	}
	if bp.CorrelationId != "" {
		fields = append(fields, batchcodec.Field{Key: "CorrelationId", Value: batchcodec.StringValue(bp.CorrelationId)})
	}
	if bp.SessionId != "" {
		fields = append(fields, batchcodec.Field{Key: "SessionId", Value: batchcodec.StringValue(bp.SessionId)})
	}
	if bp.ReplyToSessionId != "" {
		fields = append(fields, batchcodec.Field{Key: "ReplyToSessionId", Value: batchcodec.StringValue(bp.ReplyToSessionId)})
	}
	if bp.PartitionKey != "" {
		fields = append(fields, batchcodec.Field{Key: "PartitionKey", Value: batchcodec.StringValue(bp.PartitionKey)})
	}
	if bp.ViaPartitionKey != "" {
		fields = append(fields, batchcodec.Field{Key: "ViaPartitionKey", Value: batchcodec.StringValue(bp.ViaPartitionKey)})
	}
	if bp.ReplyTo != "" {
		fields = append(fields, batchcodec.Field{Key: "ReplyTo", Value: batchcodec.StringValue(bp.ReplyTo)})
	}
	if bp.To != "" {
		fields = append(fields, batchcodec.Field{Key: "To", Value: batchcodec.StringValue(bp.To)})
	}
	if bp.Label != "" {
		fields = append(fields, batchcodec.Field{Key: "Label", Value: batchcodec.StringValue(bp.Label)})
	}
	if bp.Subject != "" {
		fields = append(fields, batchcodec.Field{Key: "Subject", Value: batchcodec.StringValue(bp.Subject)})
	}
	if bp.ContentType != "" {
		fields = append(fields, batchcodec.Field{Key: "ContentType", Value: batchcodec.StringValue(bp.ContentType)})
	}
	if bp.TimeToLive != 0 {
		fields = append(fields, batchcodec.Field{Key: "TimeToLive", Value: batchcodec.Float64Value(bp.TimeToLive)})
	}
	if bp.ScheduledEnqueueTimeUtc != "" {
		fields = append(fields, batchcodec.Field{Key: "ScheduledEnqueueTimeUtc", Value: batchcodec.StringValue(bp.ScheduledEnqueueTimeUtc)})
	}
	if bp.SequenceNumber != 0 {
		fields = append(fields, batchcodec.Field{Key: "SequenceNumber", Value: batchcodec.Int64Value(bp.SequenceNumber)})
	}
	if bp.LockToken != "" {
		fields = append(fields, batchcodec.Field{Key: "LockToken", Value: batchcodec.StringValue(bp.LockToken)})
	}
	if bp.LockedUntilUtc != "" {
		fields = append(fields, batchcodec.Field{Key: "LockedUntilUtc", Value: batchcodec.StringValue(bp.LockedUntilUtc)})
	}
	if bp.EnqueuedTimeUtc != "" {
		fields = append(fields, batchcodec.Field{Key: "EnqueuedTimeUtc", Value: batchcodec.StringValue(bp.EnqueuedTimeUtc)})
	}
	if bp.DeliveryCount != 0 {
		fields = append(fields, batchcodec.Field{Key: "DeliveryCount", Value: batchcodec.Int64Value(int64(bp.DeliveryCount))})
	}
	if bp.State != "" {
		fields = append(fields, batchcodec.Field{Key: "State", Value: batchcodec.StringValue(bp.State)})
	}
	if bp.DeadLetterReason != "" {
		fields = append(fields, batchcodec.Field{Key: "DeadLetterReason", Value: batchcodec.StringValue(bp.DeadLetterReason)})
	}
	if bp.DeadLetterErrorDescription != "" {
		fields = append(fields, batchcodec.Field{Key: "DeadLetterErrorDescription", Value: batchcodec.StringValue(bp.DeadLetterErrorDescription)})
	}
	if bp.EnqueuedSequenceNumber != 0 {
		fields = append(fields, batchcodec.Field{Key: "EnqueuedSequenceNumber", Value: batchcodec.Int64Value(bp.EnqueuedSequenceNumber)})
	}
	return fields
}

func batchValueString(v batchcodec.Value) (string, bool) {
	if v.Kind == batchcodec.KindString {
		return v.Str, true
	}
	return "", false
}

func clampDeliveryCount(n int64) int {
	if n < 0 {
		return 0
	}
	if n > math.MaxInt32 {
		return math.MaxInt32
	}
	return int(n)
}

func batchValueInt64(v batchcodec.Value) (int64, bool) {
	switch v.Kind {
	case batchcodec.KindInt64:
		return v.Int64, true
	case batchcodec.KindUint64:
		if v.Uint64 <= math.MaxInt64 {
			return int64(v.Uint64), true
		}
		return 0, false
	case batchcodec.KindFloat64:
		if !math.IsNaN(v.Float64) && !math.IsInf(v.Float64, 0) && v.Float64 >= math.MinInt64 && v.Float64 < float64(math.MaxInt64) {
			return int64(v.Float64), true
		}
		return 0, false
	case batchcodec.KindString:
		n, err := strconv.ParseInt(v.Str, 10, 64)
		return n, err == nil
	default:
		return 0, false
	}
}

func batchValueFloat64(v batchcodec.Value) (float64, bool) {
	switch v.Kind {
	case batchcodec.KindFloat64:
		return v.Float64, true
	case batchcodec.KindInt64:
		return float64(v.Int64), true
	case batchcodec.KindUint64:
		return float64(v.Uint64), true
	case batchcodec.KindString:
		f, err := strconv.ParseFloat(v.Str, 64)
		return f, err == nil
	default:
		return 0, false
	}
}
