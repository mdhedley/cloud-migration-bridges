package batchcodec

import (
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

var (
	// ErrInvalidJSON is returned when raw UTF-8 JSON cannot be parsed.
	ErrInvalidJSON = errors.New("batchcodec: invalid JSON")
)

// DecodeJSONValue parses raw UTF-8 JSON into a typed Value without using
// reflection or converting >2^53 integers into float64.
//
// Integers within [math.MinInt64, math.MaxInt64] decode as KindInt64; integers
// in (math.MaxInt64, math.MaxUint64] decode as KindUint64; decimals, exponents,
// or larger integers decode as KindFloat64.
func DecodeJSONValue(raw []byte) (Value, error) {
	p := jsonParser{src: raw}
	p.skipWS()
	v, err := p.parseValue(0)
	if err != nil {
		return Value{}, err
	}
	p.skipWS()
	if p.pos != len(p.src) {
		return Value{}, fmt.Errorf("%w: trailing token at offset %d", ErrInvalidJSON, p.pos)
	}
	return v, nil
}

// MaterializeValue resolves KindRawJSON values (including nested ones inside
// arrays or objects) into structured Value nodes using DecodeJSONValue.
func MaterializeValue(v Value) (Value, error) {
	return materializeDepth(v, 0)
}

func materializeDepth(v Value, depth int) (Value, error) {
	if depth > MaxNestingDepth {
		return Value{}, ErrMaxDepth
	}
	switch v.Kind {
	case KindRawJSON:
		return DecodeJSONValue(v.Bytes)
	case KindArray:
		var out []Value
		for i := range v.Array {
			mv, err := materializeDepth(v.Array[i], depth+1)
			if err != nil {
				return Value{}, err
			}
			if out != nil {
				out[i] = mv
			} else if mv.Kind != v.Array[i].Kind || v.Array[i].Kind == KindRawJSON || v.Array[i].Kind == KindArray || v.Array[i].Kind == KindObject {
				out = make([]Value, len(v.Array))
				copy(out[:i], v.Array[:i])
				out[i] = mv
			}
		}
		if out == nil {
			return v, nil
		}
		return ArrayValue(out), nil
	case KindObject:
		var out []Field
		for i := range v.Object {
			mv, err := materializeDepth(v.Object[i].Value, depth+1)
			if err != nil {
				return Value{}, err
			}
			if out != nil {
				out[i] = Field{Key: v.Object[i].Key, Value: mv}
			} else if mv.Kind != v.Object[i].Value.Kind || v.Object[i].Value.Kind == KindRawJSON || v.Object[i].Value.Kind == KindArray || v.Object[i].Value.Kind == KindObject {
				out = make([]Field, len(v.Object))
				copy(out[:i], v.Object[:i])
				out[i] = Field{Key: v.Object[i].Key, Value: mv}
			}
		}
		if out == nil {
			return v, nil
		}
		return ObjectValue(out), nil
	default:
		return v, nil
	}
}

// EncodeJSONValue serializes v as UTF-8 JSON without reflection.
// KindRawJSON is emitted verbatim, preserving >2^53 integers intact.
func EncodeJSONValue(v Value) ([]byte, error) {
	return AppendJSONValue(nil, v)
}

// AppendJSONValue appends the UTF-8 JSON encoding of v to dst.
func AppendJSONValue(dst []byte, v Value) ([]byte, error) {
	return appendJSONDepth(dst, v, 0)
}

func appendJSONDepth(dst []byte, v Value, depth int) ([]byte, error) {
	if depth > MaxNestingDepth {
		return nil, ErrMaxDepth
	}
	switch v.Kind {
	case KindNull:
		return append(dst, "null"...), nil
	case KindBool:
		if v.Bool {
			return append(dst, "true"...), nil
		}
		return append(dst, "false"...), nil
	case KindInt64:
		return strconv.AppendInt(dst, v.Int64, 10), nil
	case KindUint64:
		return strconv.AppendUint(dst, v.Uint64, 10), nil
	case KindFloat64:
		if math.IsNaN(v.Float64) || math.IsInf(v.Float64, 0) {
			return nil, fmt.Errorf("%w: non-finite float64", ErrUnsupportedVal)
		}
		return strconv.AppendFloat(dst, v.Float64, 'g', -1, 64), nil
	case KindString:
		return appendJSONString(dst, v.Str), nil
	case KindBytes:
		dst = append(dst, '"')
		encLen := base64.StdEncoding.EncodedLen(len(v.Bytes))
		start := len(dst)
		dst = append(dst, make([]byte, encLen)...)
		base64.StdEncoding.Encode(dst[start:], v.Bytes)
		return append(dst, '"'), nil
	case KindRawJSON:
		if len(v.Bytes) == 0 {
			return append(dst, "null"...), nil
		}
		return append(dst, v.Bytes...), nil
	case KindArray:
		dst = append(dst, '[')
		var err error
		for i := range v.Array {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst, err = appendJSONDepth(dst, v.Array[i], depth+1)
			if err != nil {
				return nil, err
			}
		}
		return append(dst, ']'), nil
	case KindObject:
		dst = append(dst, '{')
		var err error
		for i := range v.Object {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendJSONString(dst, v.Object[i].Key)
			dst = append(dst, ':')
			dst, err = appendJSONDepth(dst, v.Object[i].Value, depth+1)
			if err != nil {
				return nil, err
			}
		}
		return append(dst, '}'), nil
	default:
		return nil, fmt.Errorf("%w: unknown ValueKind %d", ErrUnsupportedVal, v.Kind)
	}
}

func appendJSONString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); {
		b := s[i]
		if b < utf8.RuneSelf {
			if b >= 0x20 && b != '"' && b != '\\' {
				i++
				continue
			}
			dst = append(dst, s[start:i]...)
			switch b {
			case '"':
				dst = append(dst, `\"`...)
			case '\\':
				dst = append(dst, `\\`...)
			case '\b':
				dst = append(dst, `\b`...)
			case '\f':
				dst = append(dst, `\f`...)
			case '\n':
				dst = append(dst, `\n`...)
			case '\r':
				dst = append(dst, `\r`...)
			case '\t':
				dst = append(dst, `\t`...)
			default:
				dst = append(dst, `\u00`...)
				const hexChars = "0123456789abcdef"
				dst = append(dst, hexChars[b>>4], hexChars[b&0x0f])
			}
			i++
			start = i
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			dst = append(dst, s[start:i]...)
			dst = append(dst, `\ufffd`...)
			i++
			start = i
			continue
		}
		i += size
	}
	dst = append(dst, s[start:]...)
	return append(dst, '"')
}

type jsonParser struct {
	src []byte
	pos int
}

func (p *jsonParser) skipWS() {
	for p.pos < len(p.src) {
		switch p.src[p.pos] {
		case ' ', '\t', '\r', '\n':
			p.pos++
		default:
			return
		}
	}
}

func (p *jsonParser) parseValue(depth int) (Value, error) {
	if depth > MaxNestingDepth {
		return Value{}, ErrMaxDepth
	}
	p.skipWS()
	if p.pos >= len(p.src) {
		return Value{}, fmt.Errorf("%w: unexpected EOF", ErrInvalidJSON)
	}
	switch p.src[p.pos] {
	case 'n':
		if p.pos+4 <= len(p.src) && string(p.src[p.pos:p.pos+4]) == "null" {
			p.pos += 4
			return NullValue(), nil
		}
		return Value{}, fmt.Errorf("%w: invalid literal at %d", ErrInvalidJSON, p.pos)
	case 't':
		if p.pos+4 <= len(p.src) && string(p.src[p.pos:p.pos+4]) == "true" {
			p.pos += 4
			return BoolValue(true), nil
		}
		return Value{}, fmt.Errorf("%w: invalid literal at %d", ErrInvalidJSON, p.pos)
	case 'f':
		if p.pos+5 <= len(p.src) && string(p.src[p.pos:p.pos+5]) == "false" {
			p.pos += 5
			return BoolValue(false), nil
		}
		return Value{}, fmt.Errorf("%w: invalid literal at %d", ErrInvalidJSON, p.pos)
	case '"':
		s, err := p.parseString()
		if err != nil {
			return Value{}, err
		}
		return StringValue(s), nil
	case '[':
		return p.parseArray(depth)
	case '{':
		return p.parseObject(depth)
	default:
		if p.src[p.pos] == '-' || (p.src[p.pos] >= '0' && p.src[p.pos] <= '9') {
			return p.parseNumber()
		}
		return Value{}, fmt.Errorf("%w: unexpected byte %q at %d", ErrInvalidJSON, p.src[p.pos], p.pos)
	}
}

func (p *jsonParser) parseArray(depth int) (Value, error) {
	p.pos++ // skip '['
	p.skipWS()
	if p.pos < len(p.src) && p.src[p.pos] == ']' {
		p.pos++
		return ArrayValue(nil), nil
	}
	var items []Value
	for {
		val, err := p.parseValue(depth + 1)
		if err != nil {
			return Value{}, err
		}
		items = append(items, val)
		p.skipWS()
		if p.pos >= len(p.src) {
			return Value{}, fmt.Errorf("%w: unterminated array", ErrInvalidJSON)
		}
		switch p.src[p.pos] {
		case ',':
			p.pos++
		case ']':
			p.pos++
			return ArrayValue(items), nil
		default:
			return Value{}, fmt.Errorf("%w: expected ',' or ']' at %d", ErrInvalidJSON, p.pos)
		}
	}
}

func (p *jsonParser) parseObject(depth int) (Value, error) {
	p.pos++ // skip '{'
	p.skipWS()
	if p.pos < len(p.src) && p.src[p.pos] == '}' {
		p.pos++
		return ObjectValue(nil), nil
	}
	var fields []Field
	for {
		p.skipWS()
		if p.pos >= len(p.src) || p.src[p.pos] != '"' {
			return Value{}, fmt.Errorf("%w: expected object key string at %d", ErrInvalidJSON, p.pos)
		}
		key, err := p.parseString()
		if err != nil {
			return Value{}, err
		}
		p.skipWS()
		if p.pos >= len(p.src) || p.src[p.pos] != ':' {
			return Value{}, fmt.Errorf("%w: expected ':' at %d", ErrInvalidJSON, p.pos)
		}
		p.pos++
		val, err := p.parseValue(depth + 1)
		if err != nil {
			return Value{}, err
		}
		fields = append(fields, Field{Key: key, Value: val})
		p.skipWS()
		if p.pos >= len(p.src) {
			return Value{}, fmt.Errorf("%w: unterminated object", ErrInvalidJSON)
		}
		switch p.src[p.pos] {
		case ',':
			p.pos++
		case '}':
			p.pos++
			return ObjectValue(fields), nil
		default:
			return Value{}, fmt.Errorf("%w: expected ',' or '}' at %d", ErrInvalidJSON, p.pos)
		}
	}
}

func (p *jsonParser) parseString() (string, error) {
	p.pos++ // skip opening '"'
	start := p.pos
	// Fast path: scan unescaped ASCII/UTF-8 until '"' or '\'.
	hasEscape := false
	for p.pos < len(p.src) {
		b := p.src[p.pos]
		if b == '"' {
			if !hasEscape {
				s := string(p.src[start:p.pos])
				p.pos++
				return s, nil
			}
			break
		}
		if b == '\\' {
			hasEscape = true
			break
		}
		if b < 0x20 {
			return "", fmt.Errorf("%w: unescaped control character at %d", ErrInvalidJSON, p.pos)
		}
		p.pos++
	}
	if !hasEscape {
		return "", fmt.Errorf("%w: unterminated string", ErrInvalidJSON)
	}

	var sb strings.Builder
	sb.Write(p.src[start:p.pos])
	for p.pos < len(p.src) {
		b := p.src[p.pos]
		if b == '"' {
			p.pos++
			return sb.String(), nil
		}
		if b < 0x20 {
			return "", fmt.Errorf("%w: unescaped control character at %d", ErrInvalidJSON, p.pos)
		}
		if b != '\\' {
			sb.WriteByte(b)
			p.pos++
			continue
		}
		p.pos++
		if p.pos >= len(p.src) {
			return "", fmt.Errorf("%w: unterminated escape", ErrInvalidJSON)
		}
		esc := p.src[p.pos]
		p.pos++
		switch esc {
		case '"', '\\', '/':
			sb.WriteByte(esc)
		case 'b':
			sb.WriteByte('\b')
		case 'f':
			sb.WriteByte('\f')
		case 'n':
			sb.WriteByte('\n')
		case 'r':
			sb.WriteByte('\r')
		case 't':
			sb.WriteByte('\t')
		case 'u':
			r1, err := p.parseHex4()
			if err != nil {
				return "", err
			}
			if utf16.IsSurrogate(r1) && p.pos+6 <= len(p.src) && p.src[p.pos] == '\\' && p.src[p.pos+1] == 'u' {
				saved := p.pos
				p.pos += 2
				r2, err2 := p.parseHex4()
				if err2 == nil {
					combined := utf16.DecodeRune(r1, r2)
					if combined != utf8.RuneError {
						sb.WriteRune(combined)
						continue
					}
				}
				p.pos = saved
			}
			sb.WriteRune(r1)
		default:
			return "", fmt.Errorf("%w: invalid escape \\%c", ErrInvalidJSON, esc)
		}
	}
	return "", fmt.Errorf("%w: unterminated string", ErrInvalidJSON)
}

func (p *jsonParser) parseHex4() (rune, error) {
	if p.pos+4 > len(p.src) {
		return 0, fmt.Errorf("%w: truncated \\u escape", ErrInvalidJSON)
	}
	var r rune
	for i := 0; i < 4; i++ {
		c := p.src[p.pos+i]
		r <<= 4
		switch {
		case c >= '0' && c <= '9':
			r |= rune(c - '0')
		case c >= 'a' && c <= 'f':
			r |= rune(c - 'a' + 10)
		case c >= 'A' && c <= 'F':
			r |= rune(c - 'A' + 10)
		default:
			return 0, fmt.Errorf("%w: invalid hex digit %q in \\u escape", ErrInvalidJSON, c)
		}
	}
	p.pos += 4
	return r, nil
}

func (p *jsonParser) parseNumber() (Value, error) {
	start := p.pos
	if p.src[p.pos] == '-' {
		p.pos++
	}
	if p.pos >= len(p.src) {
		return Value{}, fmt.Errorf("%w: incomplete number", ErrInvalidJSON)
	}
	if p.src[p.pos] == '0' {
		p.pos++
	} else if p.src[p.pos] >= '1' && p.src[p.pos] <= '9' {
		for p.pos < len(p.src) && p.src[p.pos] >= '0' && p.src[p.pos] <= '9' {
			p.pos++
		}
	} else {
		return Value{}, fmt.Errorf("%w: invalid number at %d", ErrInvalidJSON, start)
	}

	isFloat := false
	if p.pos < len(p.src) && p.src[p.pos] == '.' {
		isFloat = true
		p.pos++
		if p.pos >= len(p.src) || p.src[p.pos] < '0' || p.src[p.pos] > '9' {
			return Value{}, fmt.Errorf("%w: invalid fraction at %d", ErrInvalidJSON, p.pos)
		}
		for p.pos < len(p.src) && p.src[p.pos] >= '0' && p.src[p.pos] <= '9' {
			p.pos++
		}
	}
	if p.pos < len(p.src) && (p.src[p.pos] == 'e' || p.src[p.pos] == 'E') {
		isFloat = true
		p.pos++
		if p.pos < len(p.src) && (p.src[p.pos] == '+' || p.src[p.pos] == '-') {
			p.pos++
		}
		if p.pos >= len(p.src) || p.src[p.pos] < '0' || p.src[p.pos] > '9' {
			return Value{}, fmt.Errorf("%w: invalid exponent at %d", ErrInvalidJSON, p.pos)
		}
		for p.pos < len(p.src) && p.src[p.pos] >= '0' && p.src[p.pos] <= '9' {
			p.pos++
		}
	}

	numStr := string(p.src[start:p.pos])
	if !isFloat {
		return parseJSONNumberString(numStr)
	}
	f, err := strconv.ParseFloat(numStr, 64)
	if err != nil {
		return Value{}, fmt.Errorf("%w: %v", ErrInvalidJSON, err)
	}
	return Float64Value(f), nil
}

func parseJSONNumberString(s string) (Value, error) {
	if !strings.ContainsAny(s, ".eE") {
		if iv, err := strconv.ParseInt(s, 10, 64); err == nil {
			return Int64Value(iv), nil
		}
		if len(s) > 0 && s[0] != '-' {
			if uv, err := strconv.ParseUint(s, 10, 64); err == nil {
				return Uint64Value(uv), nil
			}
		}
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return Value{}, fmt.Errorf("%w: %v", ErrInvalidJSON, err)
	}
	return Float64Value(f), nil
}
