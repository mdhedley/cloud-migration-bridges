package sqssns

import (
	"encoding/base64"
	"maps"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

// MessageAttribute mirrors AWS SQS/SNS MessageAttributeValue.
type MessageAttribute struct {
	DataType    string `json:"DataType"`
	StringValue string `json:"StringValue,omitempty"`
	BinaryValue []byte `json:"BinaryValue,omitempty"`
}

// IsInternalAttribute returns true for internal bridge/GCP attributes excluded
// from user-visible MessageAttributes and MD5OfMessageAttributes.
func IsInternalAttribute(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	return strings.HasPrefix(lower, "_bridge_") ||
		strings.HasPrefix(lower, "googclient_") ||
		strings.HasPrefix(lower, "x-bridge-") ||
		strings.HasPrefix(lower, "_t.") ||
		strings.HasPrefix(lower, "_sqs_") ||
		strings.HasPrefix(lower, "_dedup_id") ||
		strings.HasPrefix(lower, "_dlq_") ||
		lower == "ce-actorsubject"
}

// FilterUserAttributes returns a copy of attrs excluding all internal keys.
func FilterUserAttributes(attrs map[string]MessageAttribute) map[string]MessageAttribute {
	if len(attrs) == 0 {
		return nil
	}
	out := make(map[string]MessageAttribute, len(attrs))
	for k, v := range attrs {
		if IsInternalAttribute(k) {
			continue
		}
		out[k] = v
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// ComputeBodyMD5 returns the lowercase hex MD5 digest of the UTF-8 body.
func ComputeBodyMD5(body string) string {
	return protocol.ChecksumMD5Hex([]byte(body))
}

// ComputeMessageAttributesMD5 computes the canonical AWS MD5OfMessageAttributes
// excluding all internal attributes. Returns "" when no user attributes exist.
func ComputeMessageAttributesMD5(attrs map[string]MessageAttribute) string {
	filtered := FilterUserAttributes(attrs)
	if len(filtered) == 0 {
		return ""
	}
	protoAttrs := make(map[string]protocol.SQSMessageAttribute, len(filtered))
	for k, v := range filtered {
		protoAttrs[k] = protocol.SQSMessageAttribute{
			DataType:    v.DataType,
			StringValue: v.StringValue,
			BinaryValue: v.BinaryValue,
		}
	}
	return protocol.SQSMessageAttributesMD5(protoAttrs)
}

// EncodePubSubAttributes translates SQS/SNS MessageAttributes into BILINGUAL_NATIVE
// Pub/Sub string attributes (preserving "_t.<key>" type hints for non-String types).
func EncodePubSubAttributes(attrs map[string]MessageAttribute) map[string]string {
	if len(attrs) == 0 {
		return map[string]string{}
	}
	out := make(map[string]string, len(attrs)*2)
	for k, v := range attrs {
		if IsInternalAttribute(k) {
			continue
		}
		dt := strings.TrimSpace(v.DataType)
		if dt == "" {
			dt = "String"
		}
		if strings.HasPrefix(dt, "Binary") {
			out[k] = base64.StdEncoding.EncodeToString(v.BinaryValue)
			out["_t."+k] = dt
		} else {
			out[k] = v.StringValue
			if dt != "String" {
				out["_t."+k] = dt
			}
		}
	}
	return out
}

// DecodePubSubAttributes reconstructs user-visible SQS MessageAttributes from
// BILINGUAL_NATIVE Pub/Sub attributes, stripping internal bridge/GCP keys.
func DecodePubSubAttributes(psAttrs map[string]string) map[string]MessageAttribute {
	if len(psAttrs) == 0 {
		return nil
	}
	out := make(map[string]MessageAttribute)
	for k, rawVal := range psAttrs {
		if IsInternalAttribute(k) {
			continue
		}
		dt := strings.TrimSpace(psAttrs["_t."+k])
		if dt == "" {
			dt = "String"
		}
		if strings.HasPrefix(dt, "Binary") {
			rawBytes, err := base64.StdEncoding.DecodeString(rawVal)
			if err != nil {
				out[k] = MessageAttribute{DataType: "String", StringValue: rawVal}
				continue
			}
			out[k] = MessageAttribute{DataType: dt, BinaryValue: rawBytes}
		} else {
			out[k] = MessageAttribute{DataType: dt, StringValue: rawVal}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// CloneMessageAttributes returns a defensive copy of attrs.
func CloneMessageAttributes(attrs map[string]MessageAttribute) map[string]MessageAttribute {
	if len(attrs) == 0 {
		return nil
	}
	out := make(map[string]MessageAttribute, len(attrs))
	maps.Copy(out, attrs)
	for k, v := range out {
		if len(v.BinaryValue) > 0 {
			cp := make([]byte, len(v.BinaryValue))
			copy(cp, v.BinaryValue)
			v.BinaryValue = cp
			out[k] = v
		}
	}
	return out
}
