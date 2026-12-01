package amqp

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

const (
	maxAMQPDepth       = 32
	maxAMQPElements    = 65536
	maxAMQPPayloadSize = 16 << 20
)

// Explicit AMQP 1.0 typed wrappers when Go's untyped int/string would be ambiguous.
type Symbol string
type UByte uint8
type UShort uint16
type UInt uint32
type ULong uint64
type Timestamp time.Time
type UUID [16]byte

// Described represents an AMQP 1.0 described value (0x00 <descriptor> <value>).
type Described struct {
	Descriptor any
	Value      any
}

// AMQP 1.0 performative and section descriptors.
const (
	DescOpen        uint64 = 0x10
	DescBegin       uint64 = 0x11
	DescAttach      uint64 = 0x12
	DescFlow        uint64 = 0x13
	DescTransfer    uint64 = 0x14
	DescDisposition uint64 = 0x15
	DescDetach      uint64 = 0x16
	DescEnd         uint64 = 0x17
	DescClose       uint64 = 0x18

	DescError  uint64 = 0x1d
	DescSource uint64 = 0x28
	DescTarget uint64 = 0x29

	DescReceived uint64 = 0x23
	DescAccepted uint64 = 0x24
	DescRejected uint64 = 0x25
	DescReleased uint64 = 0x26
	DescModified uint64 = 0x27

	DescSASLMechanisms uint64 = 0x40
	DescSASLInit       uint64 = 0x41
	DescSASLChallenge  uint64 = 0x42
	DescSASLResponse   uint64 = 0x43
	DescSASLOutcome    uint64 = 0x44

	DescHeader                uint64 = 0x70
	DescDeliveryAnnotations   uint64 = 0x71
	DescMessageAnnotations    uint64 = 0x72
	DescProperties            uint64 = 0x73
	DescApplicationProperties uint64 = 0x74
	DescData                  uint64 = 0x75
	DescAmqpSequence          uint64 = 0x76
	DescAmqpValue             uint64 = 0x77
	DescFooter                uint64 = 0x78
)

var (
	ErrMalformedAMQP = errors.New("amqp: malformed AMQP 1.0 value")
)

// EncodeFrame serializes an AMQP 1.0 performative frame.
func EncodeFrame(descriptor uint64, fields []any, channel uint16, payload []byte, frameType uint8) ([]byte, error) {
	var body bytes.Buffer
	if err := EncodeValue(&body, Described{Descriptor: descriptor, Value: fields}); err != nil {
		return nil, err
	}
	if len(payload) > 0 {
		body.Write(payload)
	}
	var out bytes.Buffer
	err := protocol.WriteAMQPFrame(&out, &protocol.AMQPFrame{
		Type:    frameType,
		Channel: channel,
		Payload: body.Bytes(),
	})
	if err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

// DecodePerformative extracts descriptor, fields, and trailing payload from an AMQPFrame.
func DecodePerformative(f *protocol.AMQPFrame) (uint64, []any, []byte, error) {
	if f == nil || len(f.Payload) == 0 {
		return 0, nil, nil, nil
	}
	val, pos, err := DecodeValue(f.Payload, 0)
	if err != nil {
		return 0, nil, nil, err
	}
	desc, ok := val.(Described)
	if !ok {
		return 0, nil, nil, fmt.Errorf("%w: expected described performative", ErrMalformedAMQP)
	}
	dNum, ok := asUint64(desc.Descriptor)
	if !ok {
		return 0, nil, nil, fmt.Errorf("%w: non-numeric performative descriptor %T", ErrMalformedAMQP, desc.Descriptor)
	}
	var fields []any
	if list, ok := desc.Value.([]any); ok {
		fields = list
	}
	return dNum, fields, f.Payload[pos:], nil
}

// EncodeValue writes a single AMQP 1.0 value to buf.
func EncodeValue(buf *bytes.Buffer, val any) error {
	switch v := val.(type) {
	case nil:
		buf.WriteByte(0x40)
	case bool:
		if v {
			buf.WriteByte(0x41)
		} else {
			buf.WriteByte(0x42)
		}
	case UByte:
		buf.Write([]byte{0x50, byte(v)})
	case uint8:
		buf.Write([]byte{0x50, v})
	case UShort:
		var b [3]byte
		b[0] = 0x60
		binary.BigEndian.PutUint16(b[1:], uint16(v))
		buf.Write(b[:])
	case uint16:
		var b [3]byte
		b[0] = 0x60
		binary.BigEndian.PutUint16(b[1:], v)
		buf.Write(b[:])
	case UInt:
		writeUInt(buf, uint32(v))
	case uint32:
		writeUInt(buf, v)
	case ULong:
		writeULong(buf, uint64(v))
	case uint64:
		writeULong(buf, v)
	case int:
		writeInt64(buf, int64(v))
	case int32:
		writeInt32(buf, v)
	case int64:
		writeInt64(buf, v)
	case float32:
		var b [5]byte
		b[0] = 0x72
		binary.BigEndian.PutUint32(b[1:], math.Float32bits(v))
		buf.Write(b[:])
	case float64:
		var b [9]byte
		b[0] = 0x82
		binary.BigEndian.PutUint64(b[1:], math.Float64bits(v))
		buf.Write(b[:])
	case Timestamp:
		var b [9]byte
		b[0] = 0x83
		binary.BigEndian.PutUint64(b[1:], uint64(time.Time(v).UnixMilli()))
		buf.Write(b[:])
	case time.Time:
		var b [9]byte
		b[0] = 0x83
		binary.BigEndian.PutUint64(b[1:], uint64(v.UnixMilli()))
		buf.Write(b[:])
	case UUID:
		buf.WriteByte(0x98)
		buf.Write(v[:])
	case []byte:
		if len(v) <= math.MaxUint8 {
			buf.Write([]byte{0xa0, byte(len(v))})
		} else {
			var b [5]byte
			b[0] = 0xb0
			binary.BigEndian.PutUint32(b[1:], uint32(len(v)))
			buf.Write(b[:])
		}
		buf.Write(v)
	case Symbol:
		raw := []byte(v)
		if len(raw) <= math.MaxUint8 {
			buf.Write([]byte{0xa3, byte(len(raw))})
		} else {
			var b [5]byte
			b[0] = 0xb3
			binary.BigEndian.PutUint32(b[1:], uint32(len(raw)))
			buf.Write(b[:])
		}
		buf.Write(raw)
	case string:
		raw := []byte(v)
		if len(raw) <= math.MaxUint8 {
			buf.Write([]byte{0xa1, byte(len(raw))})
		} else {
			var b [5]byte
			b[0] = 0xb1
			binary.BigEndian.PutUint32(b[1:], uint32(len(raw)))
			buf.Write(b[:])
		}
		buf.Write(raw)
	case []Symbol:
		encodeSymbolArray(buf, v)
	case []string:
		items := make([]any, len(v))
		for i, s := range v {
			items[i] = s
		}
		return EncodeValue(buf, items)
	case []int64:
		items := make([]any, len(v))
		for i, n := range v {
			items[i] = n
		}
		return EncodeValue(buf, items)
	case []any:
		if len(v) == 0 {
			buf.WriteByte(0x45)
			return nil
		}
		var sub bytes.Buffer
		for _, item := range v {
			if err := EncodeValue(&sub, item); err != nil {
				return err
			}
		}
		var hdr [9]byte
		hdr[0] = 0xd0
		binary.BigEndian.PutUint32(hdr[1:5], uint32(sub.Len()+4))
		binary.BigEndian.PutUint32(hdr[5:9], uint32(len(v)))
		buf.Write(hdr[:])
		buf.Write(sub.Bytes())
	case map[string]any:
		var sub bytes.Buffer
		for k, mv := range v {
			if err := EncodeValue(&sub, k); err != nil {
				return err
			}
			if err := EncodeValue(&sub, mv); err != nil {
				return err
			}
		}
		var hdr [9]byte
		hdr[0] = 0xd1
		binary.BigEndian.PutUint32(hdr[1:5], uint32(sub.Len()+4))
		binary.BigEndian.PutUint32(hdr[5:9], uint32(len(v)*2))
		buf.Write(hdr[:])
		buf.Write(sub.Bytes())
	case map[Symbol]any:
		var sub bytes.Buffer
		for k, mv := range v {
			if err := EncodeValue(&sub, k); err != nil {
				return err
			}
			if err := EncodeValue(&sub, mv); err != nil {
				return err
			}
		}
		var hdr [9]byte
		hdr[0] = 0xd1
		binary.BigEndian.PutUint32(hdr[1:5], uint32(sub.Len()+4))
		binary.BigEndian.PutUint32(hdr[5:9], uint32(len(v)*2))
		buf.Write(hdr[:])
		buf.Write(sub.Bytes())
	case Described:
		buf.WriteByte(0x00)
		if dNum, ok := asUint64(v.Descriptor); ok {
			writeULong(buf, dNum)
		} else {
			if err := EncodeValue(buf, v.Descriptor); err != nil {
				return err
			}
		}
		return EncodeValue(buf, v.Value)
	default:
		return fmt.Errorf("amqp: unsupported encode type %T", val)
	}
	return nil
}

func writeUInt(buf *bytes.Buffer, v uint32) {
	if v == 0 {
		buf.WriteByte(0x43)
		return
	}
	if v <= 255 {
		buf.Write([]byte{0x52, byte(v)})
		return
	}
	var b [5]byte
	b[0] = 0x70
	binary.BigEndian.PutUint32(b[1:], v)
	buf.Write(b[:])
}

func writeULong(buf *bytes.Buffer, v uint64) {
	if v == 0 {
		buf.WriteByte(0x44)
		return
	}
	if v <= 255 {
		buf.Write([]byte{0x53, byte(v)})
		return
	}
	var b [9]byte
	b[0] = 0x80
	binary.BigEndian.PutUint64(b[1:], v)
	buf.Write(b[:])
}

func writeInt32(buf *bytes.Buffer, v int32) {
	if v >= -128 && v <= 127 {
		buf.Write([]byte{0x54, byte(int8(v))})
		return
	}
	var b [5]byte
	b[0] = 0x71
	binary.BigEndian.PutUint32(b[1:], uint32(v))
	buf.Write(b[:])
}

func writeInt64(buf *bytes.Buffer, v int64) {
	if v >= -128 && v <= 127 {
		buf.Write([]byte{0x55, byte(int8(v))})
		return
	}
	var b [9]byte
	b[0] = 0x81
	binary.BigEndian.PutUint64(b[1:], uint64(v))
	buf.Write(b[:])
}

// DecodeValue decodes a single AMQP 1.0 value from data starting at pos.
func DecodeValue(data []byte, pos int) (any, int, error) {
	return decodeValueDepth(data, pos, 0)
}

func decodeValueDepth(data []byte, pos, depth int) (any, int, error) {
	if depth > maxAMQPDepth {
		return nil, pos, fmt.Errorf("%w: nesting depth exceeded", ErrMalformedAMQP)
	}
	if pos < 0 || pos >= len(data) {
		return nil, pos, fmt.Errorf("%w: unexpected EOF at %d", ErrMalformedAMQP, pos)
	}
	code := data[pos]
	return decodeByCode(data, pos+1, code, depth)
}

func need(data []byte, pos, n int) error {
	if n < 0 || pos < 0 || n > len(data)-pos {
		return fmt.Errorf("%w: truncated %d bytes at %d", ErrMalformedAMQP, n, pos)
	}
	return nil
}

func decodeByCode(data []byte, pos int, code uint8, depth int) (any, int, error) {
	switch code {
	case 0x00:
		desc, next, err := decodeValueDepth(data, pos, depth+1)
		if err != nil {
			return nil, pos, err
		}
		val, end, err := decodeValueDepth(data, next, depth+1)
		if err != nil {
			return nil, pos, err
		}
		return Described{Descriptor: desc, Value: val}, end, nil
	case 0x40:
		return nil, pos, nil
	case 0x41:
		return true, pos, nil
	case 0x42:
		return false, pos, nil
	case 0x43:
		return uint32(0), pos, nil
	case 0x44:
		return uint64(0), pos, nil
	case 0x45:
		return []any{}, pos, nil
	case 0x50:
		if err := need(data, pos, 1); err != nil {
			return nil, pos, err
		}
		return uint8(data[pos]), pos + 1, nil
	case 0x51:
		if err := need(data, pos, 1); err != nil {
			return nil, pos, err
		}
		return int8(data[pos]), pos + 1, nil
	case 0x52:
		if err := need(data, pos, 1); err != nil {
			return nil, pos, err
		}
		return uint32(data[pos]), pos + 1, nil
	case 0x53:
		if err := need(data, pos, 1); err != nil {
			return nil, pos, err
		}
		return uint64(data[pos]), pos + 1, nil
	case 0x54:
		if err := need(data, pos, 1); err != nil {
			return nil, pos, err
		}
		return int32(int8(data[pos])), pos + 1, nil
	case 0x55:
		if err := need(data, pos, 1); err != nil {
			return nil, pos, err
		}
		return int64(int8(data[pos])), pos + 1, nil
	case 0x56:
		if err := need(data, pos, 1); err != nil {
			return nil, pos, err
		}
		return data[pos] != 0, pos + 1, nil
	case 0x60:
		if err := need(data, pos, 2); err != nil {
			return nil, pos, err
		}
		return binary.BigEndian.Uint16(data[pos : pos+2]), pos + 2, nil
	case 0x61:
		if err := need(data, pos, 2); err != nil {
			return nil, pos, err
		}
		return int16(binary.BigEndian.Uint16(data[pos : pos+2])), pos + 2, nil
	case 0x70:
		if err := need(data, pos, 4); err != nil {
			return nil, pos, err
		}
		return binary.BigEndian.Uint32(data[pos : pos+4]), pos + 4, nil
	case 0x71:
		if err := need(data, pos, 4); err != nil {
			return nil, pos, err
		}
		return int32(binary.BigEndian.Uint32(data[pos : pos+4])), pos + 4, nil
	case 0x72:
		if err := need(data, pos, 4); err != nil {
			return nil, pos, err
		}
		return math.Float32frombits(binary.BigEndian.Uint32(data[pos : pos+4])), pos + 4, nil
	case 0x73:
		if err := need(data, pos, 4); err != nil {
			return nil, pos, err
		}
		return rune(binary.BigEndian.Uint32(data[pos : pos+4])), pos + 4, nil
	case 0x80:
		if err := need(data, pos, 8); err != nil {
			return nil, pos, err
		}
		return binary.BigEndian.Uint64(data[pos : pos+8]), pos + 8, nil
	case 0x81, 0x83:
		if err := need(data, pos, 8); err != nil {
			return nil, pos, err
		}
		return int64(binary.BigEndian.Uint64(data[pos : pos+8])), pos + 8, nil
	case 0x82:
		if err := need(data, pos, 8); err != nil {
			return nil, pos, err
		}
		return math.Float64frombits(binary.BigEndian.Uint64(data[pos : pos+8])), pos + 8, nil
	case 0x98:
		if err := need(data, pos, 16); err != nil {
			return nil, pos, err
		}
		var u UUID
		copy(u[:], data[pos:pos+16])
		return u, pos + 16, nil
	case 0xa0, 0xa1, 0xa3:
		if err := need(data, pos, 1); err != nil {
			return nil, pos, err
		}
		ln := int(data[pos])
		if err := need(data, pos+1, ln); err != nil {
			return nil, pos, err
		}
		slice := data[pos+1 : pos+1+ln]
		if code == 0xa0 {
			cp := make([]byte, ln)
			copy(cp, slice)
			return cp, pos + 1 + ln, nil
		}
		if code == 0xa3 {
			return Symbol(slice), pos + 1 + ln, nil
		}
		return string(slice), pos + 1 + ln, nil
	case 0xb0, 0xb1, 0xb3:
		if err := need(data, pos, 4); err != nil {
			return nil, pos, err
		}
		ln64 := uint64(binary.BigEndian.Uint32(data[pos : pos+4]))
		if ln64 > maxAMQPPayloadSize {
			return nil, pos, fmt.Errorf("%w: variable length %d exceeds max", ErrMalformedAMQP, ln64)
		}
		ln := int(ln64)
		if err := need(data, pos+4, ln); err != nil {
			return nil, pos, err
		}
		slice := data[pos+4 : pos+4+ln]
		if code == 0xb0 {
			cp := make([]byte, ln)
			copy(cp, slice)
			return cp, pos + 4 + ln, nil
		}
		if code == 0xb3 {
			return Symbol(slice), pos + 4 + ln, nil
		}
		return string(slice), pos + 4 + ln, nil
	case 0xc0, 0xd0:
		sub, count, end, err := readListOrMapBounds(data, pos, code == 0xd0)
		if err != nil {
			return nil, pos, err
		}
		if count > maxAMQPElements {
			return nil, pos, fmt.Errorf("%w: list count %d exceeds max", ErrMalformedAMQP, count)
		}
		items := make([]any, 0, count)
		subPos := 0
		for i := 0; i < count; i++ {
			item, next, err := decodeValueDepth(sub, subPos, depth+1)
			if err != nil {
				return nil, pos, err
			}
			items = append(items, item)
			subPos = next
		}
		if subPos != len(sub) {
			return nil, pos, fmt.Errorf("%w: list trailing bytes", ErrMalformedAMQP)
		}
		return items, end, nil
	case 0xc1, 0xd1:
		sub, count, end, err := readListOrMapBounds(data, pos, code == 0xd1)
		if err != nil {
			return nil, pos, err
		}
		if count%2 != 0 || count > maxAMQPElements {
			return nil, pos, fmt.Errorf("%w: invalid map count %d", ErrMalformedAMQP, count)
		}
		m := make(map[string]any, count/2)
		subPos := 0
		for i := 0; i < count/2; i++ {
			k, next1, err := decodeValueDepth(sub, subPos, depth+1)
			if err != nil {
				return nil, pos, err
			}
			v, next2, err := decodeValueDepth(sub, next1, depth+1)
			if err != nil {
				return nil, pos, err
			}
			m[fmt.Sprint(k)] = v
			subPos = next2
		}
		if subPos != len(sub) {
			return nil, pos, fmt.Errorf("%w: map trailing bytes", ErrMalformedAMQP)
		}
		return m, end, nil
	case 0xe0, 0xf0:
		sub, count, end, err := readListOrMapBounds(data, pos, code == 0xf0)
		if err != nil {
			return nil, pos, err
		}
		if count > maxAMQPElements {
			return nil, pos, fmt.Errorf("%w: array count %d exceeds max", ErrMalformedAMQP, count)
		}
		if len(sub) < 1 {
			return nil, pos, fmt.Errorf("%w: missing array element ctor", ErrMalformedAMQP)
		}
		elemCode := sub[0]
		subPos := 1
		var elemDesc any
		hasDesc := false
		if elemCode == 0x00 {
			hasDesc = true
			elemDesc, subPos, err = decodeValueDepth(sub, subPos, depth+1)
			if err != nil {
				return nil, pos, err
			}
			if subPos >= len(sub) {
				return nil, pos, fmt.Errorf("%w: missing described array element code", ErrMalformedAMQP)
			}
			elemCode = sub[subPos]
			subPos++
		}
		arr := make([]any, 0, count)
		for i := 0; i < count; i++ {
			val, next, err := decodeByCode(sub, subPos, elemCode, depth+1)
			if err != nil {
				return nil, pos, err
			}
			if hasDesc {
				arr = append(arr, Described{Descriptor: elemDesc, Value: val})
			} else {
				arr = append(arr, val)
			}
			subPos = next
		}
		if subPos != len(sub) {
			return nil, pos, fmt.Errorf("%w: array trailing bytes", ErrMalformedAMQP)
		}
		return arr, end, nil
	default:
		return nil, pos, fmt.Errorf("%w: unsupported type code 0x%02x", ErrMalformedAMQP, code)
	}
}

func readListOrMapBounds(data []byte, pos int, wide bool) ([]byte, int, int, error) {
	if wide {
		if err := need(data, pos, 8); err != nil {
			return nil, 0, pos, err
		}
		sz := binary.BigEndian.Uint32(data[pos : pos+4])
		count := binary.BigEndian.Uint32(data[pos+4 : pos+8])
		if sz < 4 || uint64(sz) > maxAMQPPayloadSize {
			return nil, 0, pos, fmt.Errorf("%w: invalid 32-bit compound size %d", ErrMalformedAMQP, sz)
		}
		if err := need(data, pos+4, int(sz)); err != nil {
			return nil, 0, pos, err
		}
		return data[pos+8 : pos+4+int(sz)], int(count), pos + 4 + int(sz), nil
	}
	if err := need(data, pos, 2); err != nil {
		return nil, 0, pos, err
	}
	sz := int(data[pos])
	count := int(data[pos+1])
	if sz < 1 {
		return nil, 0, pos, fmt.Errorf("%w: invalid 8-bit compound size %d", ErrMalformedAMQP, sz)
	}
	if err := need(data, pos+1, sz); err != nil {
		return nil, 0, pos, err
	}
	return data[pos+2 : pos+1+sz], count, pos + 1 + sz, nil
}

// DecodeMessageSections decodes concatenated AMQP 1.0 message sections (0x70..0x78).
func DecodeMessageSections(payload []byte) (map[uint64]any, error) {
	sections := make(map[uint64]any)
	pos := 0
	for pos < len(payload) {
		val, next, err := DecodeValue(payload, pos)
		if err != nil {
			return nil, err
		}
		d, ok := val.(Described)
		if !ok {
			return nil, fmt.Errorf("%w: expected described message section", ErrMalformedAMQP)
		}
		code, ok := asUint64(d.Descriptor)
		if !ok {
			return nil, fmt.Errorf("%w: non-numeric section descriptor", ErrMalformedAMQP)
		}
		sections[code] = d.Value
		pos = next
	}
	return sections, nil
}

// EncodeMessageSections serializes a slice of AMQP message sections into bytes.
func EncodeMessageSections(sections []Described) ([]byte, error) {
	var buf bytes.Buffer
	for _, s := range sections {
		if err := EncodeValue(&buf, s); err != nil {
			return nil, err
		}
	}
	return buf.Bytes(), nil
}

func asUint64(v any) (uint64, bool) {
	switch tv := v.(type) {
	case uint64:
		return tv, true
	case uint32:
		return uint64(tv), true
	case uint16:
		return uint64(tv), true
	case uint8:
		return uint64(tv), true
	case int64:
		if tv >= 0 {
			return uint64(tv), true
		}
	case int32:
		if tv >= 0 {
			return uint64(tv), true
		}
	case int:
		if tv >= 0 {
			return uint64(tv), true
		}
	}
	return 0, false
}

func asInt64(v any) (int64, bool) {
	switch tv := v.(type) {
	case int64:
		return tv, true
	case int32:
		return int64(tv), true
	case int16:
		return int64(tv), true
	case int8:
		return int64(tv), true
	case int:
		return int64(tv), true
	case uint64:
		return int64(tv), true
	case uint32:
		return int64(tv), true
	case uint16:
		return int64(tv), true
	case uint8:
		return int64(tv), true
	}
	return 0, false
}

func encodeSymbolArray(buf *bytes.Buffer, v []Symbol) {
	useLongSym := false
	for _, s := range v {
		if len(s) > math.MaxUint8 {
			useLongSym = true
			break
		}
	}
	var elems bytes.Buffer
	if useLongSym {
		elems.WriteByte(0xb3)
		for _, s := range v {
			var lb [4]byte
			binary.BigEndian.PutUint32(lb[:], uint32(len(s)))
			elems.Write(lb[:])
			elems.WriteString(string(s))
		}
	} else {
		elems.WriteByte(0xa3)
		for _, s := range v {
			elems.WriteByte(byte(len(s)))
			elems.WriteString(string(s))
		}
	}
	if len(v) <= math.MaxUint8 && 1+elems.Len() <= math.MaxUint8 {
		buf.Write([]byte{0xe0, byte(1 + elems.Len()), byte(len(v))})
	} else {
		var hdr [9]byte
		hdr[0] = 0xf0
		binary.BigEndian.PutUint32(hdr[1:5], uint32(4+elems.Len()))
		binary.BigEndian.PutUint32(hdr[5:9], uint32(len(v)))
		buf.Write(hdr[:])
	}
	buf.Write(elems.Bytes())
}

func asString(v any) string {
	switch tv := v.(type) {
	case string:
		return tv
	case Symbol:
		return string(tv)
	case []byte:
		return string(tv)
	case UUID:
		return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", tv[0:4], tv[4:6], tv[6:8], tv[8:10], tv[10:16])
	case uint64:
		return strconv.FormatUint(tv, 10)
	case uint32:
		return strconv.FormatUint(uint64(tv), 10)
	default:
		return ""
	}
}
