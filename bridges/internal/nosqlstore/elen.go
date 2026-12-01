package nosqlstore

import "github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"

const (
	// MaxDynamoDBSignificantDigits is DynamoDB's maximum numeric precision (38 digits).
	MaxDynamoDBSignificantDigits = coretypes.MaxDynamoDBSignificantDigits
)

var (
	// ErrInvalidDecimal is returned when a DynamoDB Number string is malformed, non-finite, or >38 significant digits.
	ErrInvalidDecimal = coretypes.ErrInvalidDecimal
)

// ValidateDecimal parses and validates a DynamoDB Number string (up to 38 significant digits).
func ValidateDecimal(raw string) error {
	return coretypes.ValidateDecimal(raw)
}

// CanonicalDecimal returns the normalized canonical representation of a valid DynamoDB Number string
// (preserving exact significant digits while normalizing "-0" -> "0", etc.).
func CanonicalDecimal(raw string) (string, error) {
	return coretypes.CanonicalDecimal(raw)
}

// CompareDecimal returns -1 if a < b, 0 if a == b, +1 if a > b using exact decimal math.
func CompareDecimal(a, b string) (int, error) {
	return coretypes.CompareDecimal(a, b)
}

// EncodeELEN converts an arbitrary DynamoDB decimal string (up to 38 significant digits)
// into an ASCII string whose UTF-8 byte order matches exact mathematical ascending order.
func EncodeELEN(raw string) (string, error) {
	return coretypes.EncodeELEN(raw)
}

// AddDecimals returns exact decimal sum a + b as a DynamoDB decimal string.
func AddDecimals(a, b string) (string, error) {
	return coretypes.AddDecimals(a, b)
}

// SubDecimals returns exact decimal difference a - b as a DynamoDB decimal string.
func SubDecimals(a, b string) (string, error) {
	return coretypes.SubDecimals(a, b)
}

// EncodeDocKeyComponent encodes an arbitrary string key into a Firestore-safe
// document ID segment without '/' or '..' or '__.*__'.
func EncodeDocKeyComponent(s string) string {
	return coretypes.EncodeDocKeyComponent(s)
}

// EncodeOrderedStringKey encodes an arbitrary UTF-8 string into a Firestore-safe
// segment that preserves strict byte-lexicographical order for safe ASCII keys
// and falls back to hex encoding when unsafe characters appear.
func EncodeOrderedStringKey(s string) string {
	return coretypes.EncodeOrderedStringKey(s)
}

// CompositeDocID returns "<enc_pk>#~#<enc_sk>" or "<enc_pk>" if sk is empty.
func CompositeDocID(encPK, encSK string) string {
	return coretypes.CompositeDocID(encPK, encSK)
}
