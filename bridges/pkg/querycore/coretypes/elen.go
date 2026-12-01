package coretypes

import (
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"strings"
)

const (
	// MaxDynamoDBSignificantDigits is DynamoDB's maximum numeric precision (38 digits).
	MaxDynamoDBSignificantDigits = 38
	elenExpOffset                = 500
	minDynamoDBExp               = -130
	maxDynamoDBExp               = 126
)

var (
	// ErrInvalidDecimal is returned when a DynamoDB Number string is malformed, non-finite, or >38 significant digits.
	ErrInvalidDecimal = errors.New("nosqlstore: invalid DynamoDB decimal number")
)

type parsedDecimal struct {
	negative bool
	zero     bool
	digits   string // significant digits without leading or trailing zeros
	exp      int    // normalized such that value = (+-)0.<digits> * 10^exp
}

// ValidateDecimal parses and validates a DynamoDB Number string (up to 38 significant digits).
func ValidateDecimal(raw string) error {
	_, err := parseDynamoDecimal(raw)
	return err
}

// CanonicalDecimal returns the normalized canonical representation of a valid DynamoDB Number string
// (preserving exact significant digits while normalizing "-0" -> "0", etc.).
func CanonicalDecimal(raw string) (string, error) {
	p, err := parseDynamoDecimal(raw)
	if err != nil {
		return "", err
	}
	if p.zero {
		return "0", nil
	}
	var b strings.Builder
	if p.negative {
		b.WriteByte('-')
	}
	d := p.digits
	e := p.exp
	if e <= 0 {
		b.WriteString("0.")
		for i := 0; i < -e; i++ {
			b.WriteByte('0')
		}
		b.WriteString(d)
		return b.String(), nil
	}
	if e >= len(d) {
		b.WriteString(d)
		for i := len(d); i < e; i++ {
			b.WriteByte('0')
		}
		return b.String(), nil
	}
	b.WriteString(d[:e])
	b.WriteByte('.')
	b.WriteString(d[e:])
	return b.String(), nil
}

// CompareDecimal returns -1 if a < b, 0 if a == b, +1 if a > b using exact decimal math.
func CompareDecimal(a, b string) (int, error) {
	ea, err := EncodeELEN(a)
	if err != nil {
		return 0, err
	}
	eb, err := EncodeELEN(b)
	if err != nil {
		return 0, err
	}
	switch {
	case ea < eb:
		return -1, nil
	case ea > eb:
		return 1, nil
	default:
		return 0, nil
	}
}

// EncodeELEN converts an arbitrary DynamoDB decimal string (up to 38 significant digits)
// into an ASCII string whose UTF-8 byte order matches exact mathematical ascending order.
func EncodeELEN(raw string) (string, error) {
	p, err := parseDynamoDecimal(raw)
	if err != nil {
		return "", err
	}
	if p.zero {
		return "1", nil
	}
	shiftedExp := p.exp + elenExpOffset
	if shiftedExp < 0 || shiftedExp > 999 {
		return "", fmt.Errorf("%w: exponent %d out of ELEN range", ErrInvalidDecimal, p.exp)
	}
	if !p.negative {
		return fmt.Sprintf("2%03d%s", shiftedExp, p.digits), nil
	}
	compExp := 999 - shiftedExp
	var b strings.Builder
	b.Grow(1 + 3 + len(p.digits) + 1)
	fmt.Fprintf(&b, "0%03d", compExp)
	for i := 0; i < len(p.digits); i++ {
		b.WriteByte('0' + ('9' - p.digits[i]))
	}
	b.WriteByte('~')
	return b.String(), nil
}

func parseDynamoDecimal(raw string) (parsedDecimal, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return parsedDecimal{}, fmt.Errorf("%w: empty string", ErrInvalidDecimal)
	}
	lower := strings.ToLower(s)
	if lower == "nan" || lower == "inf" || lower == "+inf" || lower == "-inf" || lower == "infinity" || lower == "+infinity" || lower == "-infinity" {
		return parsedDecimal{}, fmt.Errorf("%w: non-finite %q", ErrInvalidDecimal, raw)
	}

	neg := false
	switch s[0] {
	case '-':
		neg = true
		s = s[1:]
	case '+':
		s = s[1:]
	}
	if s == "" {
		return parsedDecimal{}, fmt.Errorf("%w: %q", ErrInvalidDecimal, raw)
	}

	// Split optional scientific exponent.
	mantissa := s
	expVal := 0
	if idx := strings.IndexAny(s, "eE"); idx >= 0 {
		mantissa = s[:idx]
		expStr := s[idx+1:]
		if mantissa == "" || expStr == "" {
			return parsedDecimal{}, fmt.Errorf("%w: %q", ErrInvalidDecimal, raw)
		}
		eSign := 1
		if expStr[0] == '-' {
			eSign = -1
			expStr = expStr[1:]
		} else if expStr[0] == '+' {
			expStr = expStr[1:]
		}
		if expStr == "" {
			return parsedDecimal{}, fmt.Errorf("%w: %q", ErrInvalidDecimal, raw)
		}
		for i := 0; i < len(expStr); i++ {
			if expStr[i] < '0' || expStr[i] > '9' {
				return parsedDecimal{}, fmt.Errorf("%w: %q", ErrInvalidDecimal, raw)
			}
			expVal = expVal*10 + int(expStr[i]-'0')
			if expVal > 10000 {
				return parsedDecimal{}, fmt.Errorf("%w: exponent overflow in %q", ErrInvalidDecimal, raw)
			}
		}
		expVal *= eSign
	}

	// Split integer & fraction parts.
	dotIdx := strings.IndexByte(mantissa, '.')
	var intPart, fracPart string
	if dotIdx >= 0 {
		intPart = mantissa[:dotIdx]
		fracPart = mantissa[dotIdx+1:]
		if strings.IndexByte(fracPart, '.') >= 0 {
			return parsedDecimal{}, fmt.Errorf("%w: %q", ErrInvalidDecimal, raw)
		}
	} else {
		intPart = mantissa
	}
	if intPart == "" && fracPart == "" {
		return parsedDecimal{}, fmt.Errorf("%w: %q", ErrInvalidDecimal, raw)
	}
	for i := 0; i < len(intPart); i++ {
		if intPart[i] < '0' || intPart[i] > '9' {
			return parsedDecimal{}, fmt.Errorf("%w: %q", ErrInvalidDecimal, raw)
		}
	}
	for i := 0; i < len(fracPart); i++ {
		if fracPart[i] < '0' || fracPart[i] > '9' {
			return parsedDecimal{}, fmt.Errorf("%w: %q", ErrInvalidDecimal, raw)
		}
	}

	combined := intPart + fracPart
	// Strip leading zeros.
	firstNonZero := -1
	for i := 0; i < len(combined); i++ {
		if combined[i] != '0' {
			firstNonZero = i
			break
		}
	}
	if firstNonZero < 0 {
		return parsedDecimal{zero: true}, nil
	}

	// Normalized exponent: value = 0.<sigDigits> * 10^normExp.
	normExp := expVal + len(intPart) - firstNonZero
	sig := strings.TrimRight(combined[firstNonZero:], "0")
	if len(sig) > MaxDynamoDBSignificantDigits {
		return parsedDecimal{}, fmt.Errorf("%w: exceeds %d significant digits", ErrInvalidDecimal, MaxDynamoDBSignificantDigits)
	}
	if normExp < minDynamoDBExp || normExp > maxDynamoDBExp+1 {
		return parsedDecimal{}, fmt.Errorf("%w: exponent %d out of DynamoDB range", ErrInvalidDecimal, normExp)
	}

	return parsedDecimal{
		negative: neg,
		digits:   sig,
		exp:      normExp,
	}, nil
}

// AddDecimals returns exact decimal sum a + b as a DynamoDB decimal string.
func AddDecimals(a, b string) (string, error) {
	ra, okA := new(big.Rat).SetString(strings.TrimSpace(a))
	rb, okB := new(big.Rat).SetString(strings.TrimSpace(b))
	if !okA || !okB {
		return "", ErrInvalidDecimal
	}
	sum := new(big.Rat).Add(ra, rb)
	return formatBigRatDecimal(sum)
}

// SubDecimals returns exact decimal difference a - b as a DynamoDB decimal string.
func SubDecimals(a, b string) (string, error) {
	ra, okA := new(big.Rat).SetString(strings.TrimSpace(a))
	rb, okB := new(big.Rat).SetString(strings.TrimSpace(b))
	if !okA || !okB {
		return "", ErrInvalidDecimal
	}
	diff := new(big.Rat).Sub(ra, rb)
	return formatBigRatDecimal(diff)
}

func formatBigRatDecimal(r *big.Rat) (string, error) {
	if r.Sign() == 0 {
		return "0", nil
	}
	// Try high enough scale for exact decimal representation up to 38 digits.
	f := r.FloatString(38)
	if strings.Contains(f, ".") {
		f = strings.TrimRight(f, "0")
		f = strings.TrimRight(f, ".")
	}
	if f == "-0" || f == "" {
		return "0", nil
	}
	return f, nil
}

// EncodeDocKeyComponent encodes an arbitrary string key into a Firestore-safe
// document ID segment without '/' or '..' or '__.*__'.
func EncodeDocKeyComponent(s string) string {
	if IsPlainSafeKey(s) {
		return s
	}
	return "~b64u~" + base64.RawURLEncoding.EncodeToString([]byte(s))
}

// EncodeOrderedStringKey encodes an arbitrary UTF-8 string into a Firestore-safe
// segment that preserves strict byte-lexicographical order for safe ASCII keys
// and falls back to hex encoding when unsafe characters appear.
func EncodeOrderedStringKey(s string) string {
	if IsPlainSafeKey(s) {
		return s
	}
	return "~x~" + hex.EncodeToString([]byte(s))
}

// IsPlainSafeKey reports whether s can be used directly as a Firestore document ID component
// without escaping.
func IsPlainSafeKey(s string) bool {
	if len(s) == 0 || len(s) > 256 {
		return false
	}
	if s == "." || s == ".." || (strings.HasPrefix(s, "__") && strings.HasSuffix(s, "__")) {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlnum := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
		if isAlnum || c == '_' || c == '-' || c == '#' || c == ':' || c == '@' || c == '.' {
			continue
		}
		return false
	}
	return true
}

// CompositeDocID returns "<enc_pk>#~#<enc_sk>" or "<enc_pk>" if sk is empty.
func CompositeDocID(encPK, encSK string) string {
	if encSK == "" {
		return encPK
	}
	return encPK + "#~#" + encSK
}
