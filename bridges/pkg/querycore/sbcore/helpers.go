package sbcore

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
)

const (
	// MinPubSubAckDeadlineSeconds is the minimum GCP Pub/Sub ack deadline.
	MinPubSubAckDeadlineSeconds int32 = 10
	// MaxPubSubAckDeadlineSeconds is the maximum GCP Pub/Sub ack deadline.
	MaxPubSubAckDeadlineSeconds int32 = 600
)

// UUIDToDotNetGuidBytes encodes a 16-byte RFC 4122 UUID in mixed-endian
// Microsoft .NET Guid wire order: Data1 (4B LE), Data2 (2B LE), Data3 (2B LE), Data4 (8B BE).
func UUIDToDotNetGuidBytes(u [16]byte) []byte {
	return []byte{
		u[3], u[2], u[1], u[0],
		u[5], u[4],
		u[7], u[6],
		u[8], u[9], u[10], u[11], u[12], u[13], u[14], u[15],
	}
}

// DotNetGuidBytesToUUID decodes 16 mixed-endian Microsoft .NET Guid bytes
// into a 16-byte RFC 4122 UUID.
func DotNetGuidBytesToUUID(raw []byte) ([16]byte, error) {
	if len(raw) != 16 {
		return [16]byte{}, fmt.Errorf("expected 16 bytes for .NET Guid, got %d", len(raw))
	}
	return [16]byte{
		raw[3], raw[2], raw[1], raw[0],
		raw[5], raw[4],
		raw[7], raw[6],
		raw[8], raw[9], raw[10], raw[11], raw[12], raw[13], raw[14], raw[15],
	}, nil
}

// UUIDStringToDotNetGuidBytes parses a standard 36-char (or 32-hex-char) UUID
// string and encodes it in mixed-endian Microsoft .NET Guid wire order.
func UUIDStringToDotNetGuidBytes(s string) ([]byte, error) {
	u, err := parseUUIDString(s)
	if err != nil {
		return nil, err
	}
	return UUIDToDotNetGuidBytes(u), nil
}

// DotNetGuidBytesToUUIDString decodes 16 mixed-endian Microsoft .NET Guid bytes
// into a canonical lowercase hyphenated RFC 4122 UUID string.
func DotNetGuidBytesToUUIDString(raw []byte) (string, error) {
	u, err := DotNetGuidBytesToUUID(raw)
	if err != nil {
		return "", err
	}
	return formatUUIDBytes(u), nil
}

func parseUUIDString(s string) ([16]byte, error) {
	var u [16]byte
	cleaned := strings.TrimSpace(s)
	if len(cleaned) == 36 {
		if cleaned[8] != '-' || cleaned[13] != '-' || cleaned[18] != '-' || cleaned[23] != '-' {
			return u, fmt.Errorf("sbcore: invalid UUID format %q", s)
		}
		cleaned = cleaned[0:8] + cleaned[9:13] + cleaned[14:18] + cleaned[19:23] + cleaned[24:36]
	}
	if len(cleaned) != 32 {
		return u, fmt.Errorf("sbcore: invalid UUID length %d", len(s))
	}
	decoded, err := hex.DecodeString(cleaned)
	if err != nil || len(decoded) != 16 {
		return u, fmt.Errorf("sbcore: invalid UUID hex %q", s)
	}
	copy(u[:], decoded)
	return u, nil
}

func formatUUIDBytes(u [16]byte) string {
	var buf [36]byte
	hex.Encode(buf[0:8], u[0:4])
	buf[8] = '-'
	hex.Encode(buf[9:13], u[4:6])
	buf[13] = '-'
	hex.Encode(buf[14:18], u[6:8])
	buf[18] = '-'
	hex.Encode(buf[19:23], u[8:10])
	buf[23] = '-'
	hex.Encode(buf[24:36], u[10:16])
	return string(buf[:])
}

// ClampAckDeadline clamps a Pub/Sub ack deadline into [10, 600] seconds.
func ClampAckDeadline(seconds int32) int32 {
	if seconds < MinPubSubAckDeadlineSeconds {
		return MinPubSubAckDeadlineSeconds
	}
	if seconds > MaxPubSubAckDeadlineSeconds {
		return MaxPubSubAckDeadlineSeconds
	}
	return seconds
}

// SanitizeID normalizes an Azure Service Bus / Storage Queue entity identifier
// for Pub/Sub topic and subscription resource naming.
func SanitizeID(name string) string {
	s := strings.TrimSpace(strings.ToLower(name))
	s = strings.ReplaceAll(s, ".", "-")
	s = strings.ReplaceAll(s, "/", "-")
	s = strings.ReplaceAll(s, "$", "-")
	return s
}

// IsInternalSBAttribute reports whether a Pub/Sub message attribute key is
// bridge-internal metadata rather than a user ApplicationProperty.
func IsInternalSBAttribute(k string) bool {
	if k == "ce-actorsubject" || k == "ce-id" || k == "ce-subject" ||
		k == "content-type" || k == "correlation-id" {
		return true
	}
	for _, p := range []string{"_bridge_", "googclient_", "x-bridge-", "_t.", "_sb_", "_qs_"} {
		if strings.HasPrefix(k, p) {
			return true
		}
	}
	return false
}

// ExtractCustomHeaders extracts non-transport custom HTTP headers into typed
// Service Bus ApplicationProperties (JSON-decoding scalar/structured header values
// when valid, falling back to trimmed raw strings).
func ExtractCustomHeaders(headers map[string][]string) map[string]any {
	out := make(map[string]any)
	for k, vs := range headers {
		if len(vs) == 0 {
			continue
		}
		lk := strings.ToLower(k)
		switch lk {
		case "host", "user-agent", "accept", "accept-encoding", "connection",
			"content-type", "content-length", "authorization", "brokerproperties",
			"x-ms-version", "x-ms-date", "x-ms-client-request-id", "x-ms-request-id",
			"x-bridge-actor-token", "x-bridge-forwarded-host", "x-bridge-forwarded-proto",
			"traceparent", "tracestate", "diagnostic-id",
			"x-client-id":
			continue
		}
		if strings.HasPrefix(lk, "x-amzn-") || strings.HasPrefix(lk, "x-amz-") {
			continue
		}
		raw := strings.TrimSpace(vs[0])
		var parsed any
		if json.Unmarshal([]byte(raw), &parsed) == nil {
			out[lk] = parsed
		} else {
			out[lk] = raw
		}
	}
	return out
}
