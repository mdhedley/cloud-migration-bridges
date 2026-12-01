package snscore

import (
	"crypto/md5"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"maps"
	"sort"
	"strings"
)

// MessageAttribute mirrors AWS SQS/SNS MessageAttributeValue.
type MessageAttribute struct {
	DataType    string `json:"DataType"`
	StringValue string `json:"StringValue,omitempty"`
	BinaryValue []byte `json:"BinaryValue,omitempty"`
}

// IsInternalSQSAttribute returns true for internal bridge/GCP attributes excluded
// from user-visible MessageAttributes and MD5OfMessageAttributes.
func IsInternalSQSAttribute(name string) bool {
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

// StripInternalAttributes returns a shallow copy of attrs excluding all internal
// bridge/GCP attributes. Unlike FilterUserAttributes, it always returns a
// non-nil map.
func StripInternalAttributes[V any](attrs map[string]V) map[string]V {
	out := make(map[string]V, len(attrs))
	for k, v := range attrs {
		if !IsInternalSQSAttribute(k) {
			out[k] = v
		}
	}
	return out
}

// FilterUserAttributes returns a copy of attrs excluding all internal keys, or
// nil when no user attributes remain.
func FilterUserAttributes(attrs map[string]MessageAttribute) map[string]MessageAttribute {
	if len(attrs) == 0 {
		return nil
	}
	out := make(map[string]MessageAttribute, len(attrs))
	for k, v := range attrs {
		if IsInternalSQSAttribute(k) {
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
	sum := md5.Sum([]byte(body))
	return hex.EncodeToString(sum[:])
}

// ComputeMessageAttributesMD5 computes the canonical AWS MD5OfMessageAttributes
// excluding all internal attributes. Returns "" when no user attributes exist.
func ComputeMessageAttributesMD5(attrs map[string]MessageAttribute) string {
	if len(attrs) == 0 {
		return ""
	}
	keys := make([]string, 0, len(attrs))
	for k := range attrs {
		if !IsInternalSQSAttribute(k) {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return ""
	}
	sort.Strings(keys)

	h := md5.New()
	var lenBuf [4]byte
	writeLP := func(b []byte) {
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(b)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write(b)
	}

	for _, name := range keys {
		attr := attrs[name]
		dt := attr.DataType
		if dt == "" {
			dt = "String"
		}
		writeLP([]byte(name))
		writeLP([]byte(dt))

		if strings.HasPrefix(dt, "Binary") {
			_, _ = h.Write([]byte{0x02})
			writeLP(attr.BinaryValue)
		} else {
			_, _ = h.Write([]byte{0x01})
			writeLP([]byte(attr.StringValue))
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

// EncodePubSubAttributes translates SQS/SNS MessageAttributes into BILINGUAL_NATIVE
// Pub/Sub string attributes (preserving "_t.<key>" type hints for non-String types).
func EncodePubSubAttributes(attrs map[string]MessageAttribute) map[string]string {
	if len(attrs) == 0 {
		return map[string]string{}
	}
	out := make(map[string]string, len(attrs)*2)
	for k, v := range attrs {
		if IsInternalSQSAttribute(k) {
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
		if IsInternalSQSAttribute(k) {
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

// MessageAttributeByteSize computes the total wire byte length of user
// MessageAttributes (name + DataType + value length).
func MessageAttributeByteSize(attrs map[string]MessageAttribute) int {
	total := 0
	for k, v := range attrs {
		dt := v.DataType
		if dt == "" {
			dt = "String"
		}
		total += len(k) + len(dt)
		if strings.HasPrefix(dt, "Binary") {
			total += len(v.BinaryValue)
		} else {
			total += len(v.StringValue)
		}
	}
	return total
}
