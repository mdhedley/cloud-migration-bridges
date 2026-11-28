package awssqssns

import (
	"crypto/md5"
	"encoding/binary"
	"encoding/hex"
	"sort"
	"strings"
)

type MessageAttributeValue struct {
	DataType    string
	StringValue string
	BinaryValue []byte
}

var sqsInternalPrefixes = []string{
	"_bridge_",
	"googclient_",
	"x-bridge-",
	"_t.",
	"_sqs_",
	"_dedup_id",
	"_dlq_",
}

const sqsInternalExactCeActorSubject = "ce-actorsubject"

// IsInternalSQSAttribute reports whether name is internal bridge/PubSub metadata excluded from AWS MD5.
func IsInternalSQSAttribute(name string) bool {
	lower := strings.ToLower(name)
	if lower == sqsInternalExactCeActorSubject {
		return true
	}
	for _, p := range sqsInternalPrefixes {
		if strings.HasPrefix(lower, p) {
			return true
		}
	}
	return false
}

// StripInternalAttributes returns a shallow copy without internal bridge/PubSub attributes.
func StripInternalAttributes[V any](attrs map[string]V) map[string]V {
	out := make(map[string]V, len(attrs))
	for k, v := range attrs {
		if !IsInternalSQSAttribute(k) {
			out[k] = v
		}
	}
	return out
}

// MD5OfMessageBody returns lowercase hex MD5 of body.
func MD5OfMessageBody(body string) string {
	sum := md5.Sum([]byte(body))
	return hex.EncodeToString(sum[:])
}

// MD5OfMessageAttributes computes AWS SQS MD5OfMessageAttributes excluding internal keys.
// Returns "" when zero user attributes remain.
func MD5OfMessageAttributes(attrs map[string]MessageAttributeValue) string {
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

	for _, k := range keys {
		v := attrs[k]
		dt := v.DataType
		if dt == "" {
			dt = "String"
		}
		writeLP([]byte(k))
		writeLP([]byte(dt))
		if strings.HasPrefix(dt, "Binary") {
			_, _ = h.Write([]byte{2})
			writeLP(v.BinaryValue)
		} else {
			_, _ = h.Write([]byte{1})
			writeLP([]byte(v.StringValue))
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}
