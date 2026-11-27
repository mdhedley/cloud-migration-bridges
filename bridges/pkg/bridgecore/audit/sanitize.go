package audit

import "strings"

const (
	// DefaultMaxRequestReasonLen is the default safe byte cap for X-Goog-Request-Reason.
	DefaultMaxRequestReasonLen = 256
	// HardMaxRequestReasonLen is the absolute GCP ceiling for X-Goog-Request-Reason.
	HardMaxRequestReasonLen = 512
	// MaxGCSCustomAuditValueLen is the GCS x-goog-custom-audit-* value length cap.
	MaxGCSCustomAuditValueLen = 256
	// MaxSpannerRequestTagLen is the default Spanner RequestTag length cap.
	MaxSpannerRequestTagLen = 256
	// MaxPubSubAuditAttrLen is the conservative cap for Pub/Sub actor attributes
	// (well below the 1024-byte Pub/Sub attribute value limit).
	MaxPubSubAuditAttrLen = 256
)

// SanitizeHeaderValue keeps only printable ASCII bytes [0x20..0x7E], strips
// all control characters (including CR, LF, TAB, NUL) and non-ASCII bytes,
// trims leading/trailing spaces, and bounds output to maxLen bytes when > 0.
func SanitizeHeaderValue(s string, maxLen int) string {
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 0x20 && c <= 0x7E {
			b.WriteByte(c)
		}
	}
	out := strings.Trim(b.String(), " ")
	if maxLen > 0 && len(out) > maxLen {
		out = out[:maxLen]
		out = strings.TrimRight(out, " ")
	}
	return out
}

// SanitizeKVValue sanitizes a value embedded inside a structured "k=v;k2=v2"
// metadata string (X-Goog-Request-Reason, Spanner RequestTag). All control
// chars (< 0x20) and non-ASCII bytes (>= 0x7F) are stripped, and structural
// delimiters (';', '=', and ' ') are replaced with '_' to prevent delimiter
// injection.
func SanitizeKVValue(s string, maxLen int) string {
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x20 || c >= 0x7F {
			continue
		}
		switch c {
		case ';', '=', ' ':
			b.WriteByte('_')
		default:
			b.WriteByte(c)
		}
	}
	out := b.String()
	if maxLen > 0 && len(out) > maxLen {
		out = out[:maxLen]
	}
	return out
}

func clampRequestReasonMax(maxLen int) int {
	if maxLen <= 0 {
		return DefaultMaxRequestReasonLen
	}
	if maxLen > HardMaxRequestReasonLen {
		return HardMaxRequestReasonLen
	}
	return maxLen
}
