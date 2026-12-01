package eventhubs

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"hash/fnv"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

// EventHubMeta describes a provisioned Event Hub.
type EventHubMeta struct {
	Name              string
	PubSubTopic       string
	PartitionCount    int
	PartitionIDs      []string
	RetentionDuration time.Duration
	ConsumerGroups    []string
	CreatedAt         time.Time
}

// PartitionRuntimeInfo models $management com.microsoft:partition runtime metadata.
type PartitionRuntimeInfo struct {
	Name                       string
	PartitionID                string
	BeginSequenceNumber        int64
	LastEnqueuedSequenceNumber int64
	LastEnqueuedOffset         string
	LastEnqueuedTimeUTC        time.Time
	IsEmpty                    bool
}

// EventData represents a single Event Hubs event across AMQP, REST, and Pub/Sub.
type EventData struct {
	Body            []byte
	PartitionKey    string
	PartitionID     string
	Properties      map[string]any
	Attributes      map[string]string
	MessageID       string
	CorrelationID   string
	ContentType     string
	SequenceNumber  int64
	Offset          string
	EnqueuedTimeUTC time.Time
}

// ParsedAddress represents a parsed Event Hubs AMQP/REST entity address.
type ParsedAddress struct {
	Raw                  string
	Hub                  string
	PartitionID          string
	ConsumerGroup        string
	HasExplicitPartition bool
	IsConsumer           bool
	TopicShort           string
}

// ParseAddress parses Event Hubs link/URL paths:
//   - <hub>
//   - <hub>/Partitions/<id>
//   - <hub>/ConsumerGroups/<group>/Partitions/<id>
//   - <hub>/ConsumerGroups/<group>
func ParseAddress(raw string) ParsedAddress {
	clean := strings.TrimSpace(raw)
	if strings.Contains(clean, "://") {
		if u, err := url.Parse(clean); err == nil {
			clean = u.Path
		}
	}
	clean = strings.Trim(clean, "/")
	if clean == "" {
		return ParsedAddress{Raw: raw}
	}
	parts := strings.Split(clean, "/")
	hub := parts[0]
	out := ParsedAddress{
		Raw:        raw,
		Hub:        hub,
		TopicShort: TopicShortName(hub),
	}
	for i := 1; i < len(parts); i++ {
		if strings.EqualFold(parts[i], "consumergroups") && i+1 < len(parts) {
			out.ConsumerGroup = parts[i+1]
			out.IsConsumer = true
			i++
			continue
		}
		if strings.EqualFold(parts[i], "partitions") && i+1 < len(parts) {
			out.PartitionID = parts[i+1]
			out.HasExplicitPartition = true
			i++
			continue
		}
	}
	return out
}

// TopicShortName returns the canonical Pub/Sub topic short ID: eh-<sanitized_hub>.
func TopicShortName(hub string) string {
	return "eh-" + sanitizePubSubID(hub)
}

// SubscriptionShortName returns the canonical Pub/Sub subscription short ID:
// eh-<sanitized_hub>-cg-<sanitized_group>-p<partition_id>.
func SubscriptionShortName(hub, consumerGroup, partitionID string) string {
	return fmt.Sprintf("eh-%s-cg-%s-p%s",
		sanitizePubSubID(hub),
		sanitizeConsumerGroupID(consumerGroup),
		strings.TrimSpace(partitionID),
	)
}

func sanitizeConsumerGroupID(cg string) string {
	trimmed := strings.TrimSpace(cg)
	if strings.EqualFold(trimmed, DefaultConsumerGroup) {
		return "default"
	}
	trimmed = strings.TrimLeft(trimmed, "$")
	return sanitizePubSubID(trimmed)
}

func sanitizePubSubID(s string) string {
	lower := strings.ToLower(strings.TrimSpace(s))
	var out strings.Builder
	out.Grow(len(lower))
	for i := 0; i < len(lower); i++ {
		c := lower[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' {
			out.WriteByte(c)
		} else {
			out.WriteByte('-')
		}
	}
	res := strings.Trim(out.String(), "-")
	if res == "" {
		return "default"
	}
	return res
}

// HashPartitionKey maps a PartitionKey deterministically via IEEE CRC-32 modulo partitionCount.
func HashPartitionKey(partitionKey string, partitionCount int) int {
	if partitionCount <= 1 {
		return 0
	}
	return int(crc32.ChecksumIEEE([]byte(partitionKey)) % uint32(partitionCount))
}

// ValidatePartitionID validates a partition ID string against [0, partitionCount-1].
func ValidatePartitionID(partitionID string, partitionCount int) (int, error) {
	trimmed := strings.TrimSpace(partitionID)
	if trimmed == "" {
		return -1, invalidPartitionErr(partitionID, partitionCount)
	}
	idx, err := strconv.Atoi(trimmed)
	if err != nil || idx < 0 || idx >= partitionCount || strconv.Itoa(idx) != trimmed {
		return -1, invalidPartitionErr(partitionID, partitionCount)
	}
	return idx, nil
}

// SynthesizeSeqFromPubSub deterministically derives a monotonic 64-bit sequence number
// and 19-digit offset string from (publishTime, pubsubMessageID).
func SynthesizeSeqFromPubSub(pubTime time.Time, msgID string) (int64, string) {
	ms := pubTime.UTC().UnixMilli()
	if ms < EpochTimestampOffsetMs {
		ms = EpochTimestampOffsetMs
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(msgID))
	low19 := int64(h.Sum32() & ((1 << 19) - 1))
	seq := ((ms - EpochTimestampOffsetMs) << 19) | low19
	return seq, FormatOffset(seq)
}

// FormatOffset formats seqNum as a fixed-width 19-digit zero-padded string.
func FormatOffset(seqNum int64) string {
	if seqNum < 0 {
		return "-1"
	}
	return fmt.Sprintf("%019d", seqNum)
}

// ExtractPublishTimeFromSeq extracts the UTC publish timestamp encoded in a sequence number.
func ExtractPublishTimeFromSeq(seqNum int64) time.Time {
	if seqNum <= 0 {
		return time.UnixMilli(EpochTimestampOffsetMs).UTC()
	}
	ms := (seqNum >> 19) + EpochTimestampOffsetMs
	return time.UnixMilli(ms).UTC()
}

// ParseOffset parses a numeric Event Hubs offset string into its int64 sequence number.
func ParseOffset(offset string) (int64, error) {
	trimmed := strings.TrimSpace(offset)
	n, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid offset %q: %w", offset, err)
	}
	return n, nil
}

func hubNotFoundErr(hub string) error {
	return &errmap.DomainError{
		Kind:       errmap.KindNotFound,
		HTTPStatus: http.StatusNotFound,
		Code:       "com.microsoft:MessagingEntityNotFoundError",
		Message:    fmt.Sprintf("The Event Hub %q could not be found.", hub),
	}
}

func consumerGroupNotFoundErr(hub, cg string) error {
	return &errmap.DomainError{
		Kind:       errmap.KindNotFound,
		HTTPStatus: http.StatusNotFound,
		Code:       "com.microsoft:MessagingEntityNotFoundError",
		Message:    fmt.Sprintf("Consumer group %q on Event Hub %q could not be found.", cg, hub),
	}
}

func invalidPartitionErr(pid string, count int) error {
	return &errmap.DomainError{
		Kind:       errmap.KindInvalidArgument,
		HTTPStatus: http.StatusBadRequest,
		Code:       errmap.AMQPConditionInvalidField,
		Message:    fmt.Sprintf("Invalid partition ID %q (valid range 0..%d).", pid, count-1),
	}
}

func payloadTooLargeErr(size, limit int) error {
	return &errmap.DomainError{
		Kind:       errmap.KindPayloadTooLarge,
		HTTPStatus: http.StatusRequestEntityTooLarge,
		Code:       errmap.AMQPConditionMessageSizeExceeded,
		Message:    fmt.Sprintf("Event payload %d bytes exceeds Event Hubs limit %d bytes.", size, limit),
	}
}

func linkStolenErr(currentEpoch, newEpoch int64) error {
	return &errmap.DomainError{
		Kind:       errmap.KindLinkStolen,
		HTTPStatus: http.StatusConflict,
		Code:       errmap.AMQPConditionLinkStolen,
		Message:    fmt.Sprintf("New receiver with higher epoch of '%d' is created hence current receiver with epoch '%d' is getting disconnected.", newEpoch, currentEpoch),
	}
}

// encodeEventToPubSub translates an EventData into Pub/Sub Data, Attributes, and OrderingKey
// honoring BILINGUAL_NATIVE vs STRICT_ENVELOPE.
func encodeEventToPubSub(ev EventData, partID string, orderingKey string, mode codec.SchemaMode) ([]byte, map[string]string) {
	attrs := make(map[string]string, len(ev.Attributes)+len(ev.Properties)+8)
	for k, v := range ev.Attributes {
		attrs[k] = v
	}
	for k, v := range ev.Properties {
		switch tv := v.(type) {
		case string:
			attrs[k] = tv
		case bool:
			attrs[k] = strconv.FormatBool(tv)
			attrs["_t."+k] = "bool"
		case int, int32, int64:
			attrs[k] = fmt.Sprint(tv)
			attrs["_t."+k] = "int64"
		case float32, float64:
			attrs[k] = fmt.Sprint(tv)
			attrs["_t."+k] = "double"
		default:
			attrs[k] = fmt.Sprint(tv)
		}
	}
	attrs["_eh_part"] = partID
	if ev.SequenceNumber > 0 {
		attrs["_eh_seq"] = strconv.FormatInt(ev.SequenceNumber, 10)
	}
	if ev.Offset != "" {
		attrs["_eh_offset"] = ev.Offset
	}
	if ev.PartitionKey != "" {
		attrs["_eh_pk"] = ev.PartitionKey
	} else if orderingKey != "" {
		attrs["_eh_ord"] = orderingKey
	}
	if ev.MessageID != "" {
		attrs["ce-id"] = ev.MessageID
	}
	if ev.CorrelationID != "" {
		attrs["correlation-id"] = ev.CorrelationID
	}
	if ev.ContentType != "" {
		attrs["content-type"] = ev.ContentType
	}

	data := ev.Body
	if mode == codec.SchemaModeStrictEnvelope {
		env := map[string]any{
			"body_b64":       base64.StdEncoding.EncodeToString(ev.Body),
			"partition_key":  ev.PartitionKey,
			"message_id":     ev.MessageID,
			"correlation_id": ev.CorrelationID,
			"content_type":   ev.ContentType,
			"properties":     ev.Properties,
		}
		if raw, err := json.Marshal(env); err == nil {
			data = raw
			attrs["_bridge_envelope"] = "strict"
		}
	}
	return data, attrs
}

// decodePubSubToEvent reconstructs EventData from Pub/Sub message fields.
func decodePubSubToEvent(data []byte, attrs map[string]string, psMsgID string, pubTime time.Time, orderingKey string) EventData {
	body := append([]byte(nil), data...)
	props := make(map[string]any)
	pk := attrs["_eh_pk"]
	if pk == "" && orderingKey != "" && !strings.HasPrefix(orderingKey, "part-") {
		pk = orderingKey
	}
	msgID := attrs["ce-id"]
	if msgID == "" {
		msgID = attrs["_eh_mid"]
	}
	corrID := attrs["correlation-id"]
	if corrID == "" {
		corrID = attrs["_eh_cid"]
	}
	ct := attrs["content-type"]
	if ct == "" {
		ct = attrs["_eh_ct"]
	}

	if attrs["_bridge_envelope"] == "strict" {
		var env struct {
			BodyB64       string         `json:"body_b64"`
			PartitionKey  string         `json:"partition_key"`
			MessageID     string         `json:"message_id"`
			CorrelationID string         `json:"correlation_id"`
			ContentType   string         `json:"content_type"`
			Properties    map[string]any `json:"properties"`
		}
		if json.Unmarshal(data, &env) == nil {
			if dec, err := base64.StdEncoding.DecodeString(env.BodyB64); err == nil {
				body = dec
			}
			if env.PartitionKey != "" {
				pk = env.PartitionKey
			}
			if env.MessageID != "" {
				msgID = env.MessageID
			}
			if env.CorrelationID != "" {
				corrID = env.CorrelationID
			}
			if env.ContentType != "" {
				ct = env.ContentType
			}
			for k, v := range env.Properties {
				props[k] = v
			}
		}
	}

	for k, v := range attrs {
		propKey := k
		if strings.HasPrefix(k, "_eh_prop_") {
			propKey = strings.TrimPrefix(k, "_eh_prop_")
			if propKey == "" {
				continue
			}
		} else if isInternalEHAttr(k) {
			continue
		}
		typeHint := attrs["_t."+propKey]
		if typeHint == "" {
			typeHint = attrs["_t."+k]
		}
		switch typeHint {
		case "bool":
			if b, err := strconv.ParseBool(v); err == nil {
				props[propKey] = b
				continue
			}
		case "int64":
			if n, err := strconv.ParseInt(v, 10, 64); err == nil {
				props[propKey] = n
				continue
			}
		case "double":
			if f, err := strconv.ParseFloat(v, 64); err == nil {
				props[propKey] = f
				continue
			}
		}
		props[propKey] = v
	}

	var seqNum int64
	if rawSeq := attrs["_eh_seq"]; rawSeq != "" {
		if parsed, err := strconv.ParseInt(rawSeq, 10, 64); err == nil && parsed > 0 {
			seqNum = parsed
		}
	}
	offset := attrs["_eh_offset"]
	if seqNum <= 0 {
		seqNum, offset = SynthesizeSeqFromPubSub(pubTime, psMsgID)
	} else if offset == "" {
		offset = FormatOffset(seqNum)
	}

	attrCopy := make(map[string]string, len(attrs))
	for k, v := range attrs {
		attrCopy[k] = v
	}

	return EventData{
		Body:            body,
		PartitionKey:    pk,
		PartitionID:     attrs["_eh_part"],
		Properties:      props,
		Attributes:      attrCopy,
		MessageID:       msgID,
		CorrelationID:   corrID,
		ContentType:     ct,
		SequenceNumber:  seqNum,
		Offset:          offset,
		EnqueuedTimeUTC: pubTime.UTC(),
	}
}

func isInternalEHAttr(k string) bool {
	if k == "ce-actorsubject" || k == "ce-id" || k == "content-type" || k == "correlation-id" {
		return true
	}
	for _, p := range []string{"_bridge_", "googclient_", "x-bridge-", "_t.", "_eh_"} {
		if strings.HasPrefix(k, p) {
			return true
		}
	}
	return false
}
