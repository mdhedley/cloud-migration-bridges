package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"time"
)

// ContentTypeEventStream is the canonical MIME media type for AWS HTTP/2 Binary EventStream.
const ContentTypeEventStream = "application/vnd.amazon.eventstream"

const (
	// EventStreamMinFrameSize is 12-byte prelude + 4-byte message CRC32.
	EventStreamMinFrameSize uint32 = 16
	// EventStreamDefaultMaxFrameSize is the default 16 MiB upper guard on decoded frames.
	EventStreamDefaultMaxFrameSize uint32 = 16 * 1024 * 1024
	// EventStreamMaxHeadersSize is the 128 KiB AWS spec upper bound for the headers section.
	EventStreamMaxHeadersSize uint32 = 128 * 1024
)

var (
	// ErrEventStreamInvalid indicates structurally invalid EventStream framing.
	ErrEventStreamInvalid = errors.New("protocol: invalid eventstream frame")
	// ErrEventStreamPreludeCRC indicates a prelude CRC-32 mismatch (checked before payload allocation).
	ErrEventStreamPreludeCRC = errors.New("protocol: eventstream prelude crc32 mismatch")
	// ErrEventStreamMessageCRC indicates a full-message CRC-32 mismatch.
	ErrEventStreamMessageCRC = errors.New("protocol: eventstream message crc32 mismatch")
	// ErrEventStreamFrameTooLarge indicates total_byte_length exceeds the configured limit.
	ErrEventStreamFrameTooLarge = errors.New("protocol: eventstream frame exceeds max size")
)

// EventStreamValueType identifies the wire encoding of an AWS EventStream header value (0..9).
type EventStreamValueType uint8

const (
	EventStreamBoolTrue  EventStreamValueType = 0
	EventStreamBoolFalse EventStreamValueType = 1
	EventStreamByte      EventStreamValueType = 2
	EventStreamShort     EventStreamValueType = 3
	EventStreamInt       EventStreamValueType = 4
	EventStreamLong      EventStreamValueType = 5
	EventStreamByteArray EventStreamValueType = 6
	EventStreamString    EventStreamValueType = 7
	EventStreamTimestamp EventStreamValueType = 8
	EventStreamUUID      EventStreamValueType = 9
)

// EventStreamHeader represents a single typed header in an EventStream message.
type EventStreamHeader struct {
	Name  string
	Type  EventStreamValueType
	Value any
}

// EventStreamMessage represents a single AWS HTTP/2 Binary EventStream message frame.
type EventStreamMessage struct {
	Headers []EventStreamHeader
	Payload []byte
}

// Header returns the first header with the given name, if present.
func (m *EventStreamMessage) Header(name string) (EventStreamHeader, bool) {
	for _, h := range m.Headers {
		if h.Name == name {
			return h, true
		}
	}
	return EventStreamHeader{}, false
}

// StringHeader returns the string value of the first matching string header.
func (m *EventStreamMessage) StringHeader(name string) (string, bool) {
	h, ok := m.Header(name)
	if !ok || h.Type != EventStreamString {
		return "", false
	}
	s, ok := h.Value.(string)
	return s, ok
}

// NewEventMessage constructs a standard AWS EventStream ":message-type"="event" frame.
func NewEventMessage(eventType, contentType string, payload []byte) *EventStreamMessage {
	hdrs := []EventStreamHeader{
		{Name: ":message-type", Type: EventStreamString, Value: "event"},
		{Name: ":event-type", Type: EventStreamString, Value: eventType},
	}
	if contentType != "" {
		hdrs = append(hdrs, EventStreamHeader{Name: ":content-type", Type: EventStreamString, Value: contentType})
	}
	return &EventStreamMessage{
		Headers: hdrs,
		Payload: payload,
	}
}

// NewExceptionMessage constructs a standard AWS EventStream ":message-type"="exception" frame.
func NewExceptionMessage(exceptionType, contentType string, payload []byte) *EventStreamMessage {
	hdrs := []EventStreamHeader{
		{Name: ":message-type", Type: EventStreamString, Value: "exception"},
		{Name: ":exception-type", Type: EventStreamString, Value: exceptionType},
	}
	if contentType != "" {
		hdrs = append(hdrs, EventStreamHeader{Name: ":content-type", Type: EventStreamString, Value: contentType})
	}
	return &EventStreamMessage{
		Headers: hdrs,
		Payload: payload,
	}
}

// NewErrorMessage constructs a standard AWS EventStream ":message-type"="error" frame.
func NewErrorMessage(errorCode, errorMessage string) *EventStreamMessage {
	return &EventStreamMessage{
		Headers: []EventStreamHeader{
			{Name: ":message-type", Type: EventStreamString, Value: "error"},
			{Name: ":error-code", Type: EventStreamString, Value: errorCode},
			{Name: ":error-message", Type: EventStreamString, Value: errorMessage},
		},
	}
}

// EncodeEventStreamMessage encodes msg in AWS Binary EventStream wire format and writes it to w.
func EncodeEventStreamMessage(w io.Writer, msg *EventStreamMessage) error {
	if msg == nil {
		return fmt.Errorf("%w: nil message", ErrEventStreamInvalid)
	}

	var hdrBuf bytes.Buffer
	for _, h := range msg.Headers {
		if len(h.Name) == 0 || len(h.Name) > math.MaxUint8 {
			return fmt.Errorf("%w: invalid header name length %d", ErrEventStreamInvalid, len(h.Name))
		}
		hdrBuf.WriteByte(byte(len(h.Name)))
		hdrBuf.WriteString(h.Name)

		if err := encodeEventStreamHeaderValue(&hdrBuf, h); err != nil {
			return err
		}
	}

	if uint64(hdrBuf.Len()) > uint64(EventStreamMaxHeadersSize) {
		return fmt.Errorf("%w: headers byte length %d exceeds max %d", ErrEventStreamInvalid, hdrBuf.Len(), EventStreamMaxHeadersSize)
	}

	totalLen64 := uint64(EventStreamMinFrameSize) + uint64(hdrBuf.Len()) + uint64(len(msg.Payload))
	if totalLen64 > math.MaxUint32 {
		return fmt.Errorf("%w: total frame size overflows uint32", ErrEventStreamFrameTooLarge)
	}

	totalLen := uint32(totalLen64)
	headersLen := uint32(hdrBuf.Len())

	var prelude [12]byte
	binary.BigEndian.PutUint32(prelude[0:4], totalLen)
	binary.BigEndian.PutUint32(prelude[4:8], headersLen)
	preludeCRC := crc32.ChecksumIEEE(prelude[0:8])
	binary.BigEndian.PutUint32(prelude[8:12], preludeCRC)

	msgCRC := crc32.NewIEEE()
	_, _ = msgCRC.Write(prelude[:])
	_, _ = msgCRC.Write(hdrBuf.Bytes())
	_, _ = msgCRC.Write(msg.Payload)

	var trailer [4]byte
	binary.BigEndian.PutUint32(trailer[:], msgCRC.Sum32())

	if _, err := w.Write(prelude[:]); err != nil {
		return err
	}
	if hdrBuf.Len() > 0 {
		if _, err := w.Write(hdrBuf.Bytes()); err != nil {
			return err
		}
	}
	if len(msg.Payload) > 0 {
		if _, err := w.Write(msg.Payload); err != nil {
			return err
		}
	}
	_, err := w.Write(trailer[:])
	return err
}

func encodeEventStreamHeaderValue(buf *bytes.Buffer, h EventStreamHeader) error {
	switch h.Type {
	case EventStreamBoolTrue:
		buf.WriteByte(byte(EventStreamBoolTrue))
		return nil
	case EventStreamBoolFalse:
		buf.WriteByte(byte(EventStreamBoolFalse))
		return nil
	case EventStreamByte:
		v, ok := h.Value.(int8)
		if !ok {
			return fmt.Errorf("%w: header %q expects int8", ErrEventStreamInvalid, h.Name)
		}
		buf.WriteByte(byte(EventStreamByte))
		buf.WriteByte(byte(v))
		return nil
	case EventStreamShort:
		v, ok := h.Value.(int16)
		if !ok {
			return fmt.Errorf("%w: header %q expects int16", ErrEventStreamInvalid, h.Name)
		}
		buf.WriteByte(byte(EventStreamShort))
		var b [2]byte
		binary.BigEndian.PutUint16(b[:], uint16(v))
		buf.Write(b[:])
		return nil
	case EventStreamInt:
		v, ok := h.Value.(int32)
		if !ok {
			return fmt.Errorf("%w: header %q expects int32", ErrEventStreamInvalid, h.Name)
		}
		buf.WriteByte(byte(EventStreamInt))
		var b [4]byte
		binary.BigEndian.PutUint32(b[:], uint32(v))
		buf.Write(b[:])
		return nil
	case EventStreamLong:
		v, ok := h.Value.(int64)
		if !ok {
			return fmt.Errorf("%w: header %q expects int64", ErrEventStreamInvalid, h.Name)
		}
		buf.WriteByte(byte(EventStreamLong))
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], uint64(v))
		buf.Write(b[:])
		return nil
	case EventStreamByteArray:
		v, ok := h.Value.([]byte)
		if !ok {
			return fmt.Errorf("%w: header %q expects []byte", ErrEventStreamInvalid, h.Name)
		}
		if len(v) > math.MaxUint16 {
			return fmt.Errorf("%w: header %q byte array length %d exceeds uint16", ErrEventStreamInvalid, h.Name, len(v))
		}
		buf.WriteByte(byte(EventStreamByteArray))
		var lb [2]byte
		binary.BigEndian.PutUint16(lb[:], uint16(len(v)))
		buf.Write(lb[:])
		buf.Write(v)
		return nil
	case EventStreamString:
		v, ok := h.Value.(string)
		if !ok {
			return fmt.Errorf("%w: header %q expects string", ErrEventStreamInvalid, h.Name)
		}
		if len(v) > math.MaxUint16 {
			return fmt.Errorf("%w: header %q string length %d exceeds uint16", ErrEventStreamInvalid, h.Name, len(v))
		}
		buf.WriteByte(byte(EventStreamString))
		var lb [2]byte
		binary.BigEndian.PutUint16(lb[:], uint16(len(v)))
		buf.Write(lb[:])
		buf.WriteString(v)
		return nil
	case EventStreamTimestamp:
		v, ok := h.Value.(time.Time)
		if !ok {
			return fmt.Errorf("%w: header %q expects time.Time", ErrEventStreamInvalid, h.Name)
		}
		buf.WriteByte(byte(EventStreamTimestamp))
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], uint64(v.UnixMilli()))
		buf.Write(b[:])
		return nil
	case EventStreamUUID:
		v, ok := h.Value.([16]byte)
		if !ok {
			return fmt.Errorf("%w: header %q expects [16]byte", ErrEventStreamInvalid, h.Name)
		}
		buf.WriteByte(byte(EventStreamUUID))
		buf.Write(v[:])
		return nil
	default:
		return fmt.Errorf("%w: unsupported header value type %d", ErrEventStreamInvalid, h.Type)
	}
}

// DecodeEventStreamMessage decodes a single AWS Binary EventStream frame from r.
//
// Prelude CRC-32 and frame length limits are validated strictly BEFORE allocating
// memory for headers or payload. If maxFrameSize == 0, EventStreamDefaultMaxFrameSize is used.
func DecodeEventStreamMessage(r io.Reader, maxFrameSize uint32) (*EventStreamMessage, error) {
	if maxFrameSize == 0 {
		maxFrameSize = EventStreamDefaultMaxFrameSize
	}

	var prelude [12]byte
	if _, err := io.ReadFull(r, prelude[:]); err != nil {
		return nil, err
	}

	totalLen := binary.BigEndian.Uint32(prelude[0:4])
	headersLen := binary.BigEndian.Uint32(prelude[4:8])
	gotPreludeCRC := binary.BigEndian.Uint32(prelude[8:12])

	wantPreludeCRC := crc32.ChecksumIEEE(prelude[0:8])
	if gotPreludeCRC != wantPreludeCRC {
		return nil, fmt.Errorf("%w: got 0x%08x, want 0x%08x", ErrEventStreamPreludeCRC, gotPreludeCRC, wantPreludeCRC)
	}

	if totalLen < EventStreamMinFrameSize {
		return nil, fmt.Errorf("%w: total_byte_length %d < %d", ErrEventStreamInvalid, totalLen, EventStreamMinFrameSize)
	}
	if totalLen > maxFrameSize {
		return nil, fmt.Errorf("%w: total_byte_length %d > max %d", ErrEventStreamFrameTooLarge, totalLen, maxFrameSize)
	}
	if headersLen > EventStreamMaxHeadersSize {
		return nil, fmt.Errorf("%w: headers_byte_length %d > max %d", ErrEventStreamInvalid, headersLen, EventStreamMaxHeadersSize)
	}
	if headersLen > totalLen-EventStreamMinFrameSize {
		return nil, fmt.Errorf("%w: headers_byte_length %d exceeds available %d", ErrEventStreamInvalid, headersLen, totalLen-EventStreamMinFrameSize)
	}

	remainingLen := totalLen - 12
	var bodyAndTrailer []byte
	if remainingLen <= 64*1024 {
		bodyAndTrailer = make([]byte, remainingLen)
		if _, err := io.ReadFull(r, bodyAndTrailer); err != nil {
			return nil, fmt.Errorf("%w: truncated frame body: %v", ErrEventStreamInvalid, err)
		}
	} else {
		probe := make([]byte, 64*1024)
		if _, err := io.ReadFull(r, probe); err != nil {
			return nil, fmt.Errorf("%w: truncated frame body: %v", ErrEventStreamInvalid, err)
		}
		bodyAndTrailer = make([]byte, remainingLen)
		copy(bodyAndTrailer, probe)
		if _, err := io.ReadFull(r, bodyAndTrailer[len(probe):]); err != nil {
			return nil, fmt.Errorf("%w: truncated frame body: %v", ErrEventStreamInvalid, err)
		}
	}

	// Verify full-message CRC-32 covering prelude(12) + headers + payload.
	bodyLen := remainingLen - 4
	msgCRC := crc32.NewIEEE()
	_, _ = msgCRC.Write(prelude[:])
	_, _ = msgCRC.Write(bodyAndTrailer[:bodyLen])
	gotMsgCRC := binary.BigEndian.Uint32(bodyAndTrailer[bodyLen:])
	if gotMsgCRC != msgCRC.Sum32() {
		return nil, fmt.Errorf("%w: got 0x%08x, want 0x%08x", ErrEventStreamMessageCRC, gotMsgCRC, msgCRC.Sum32())
	}

	hdrBytes := bodyAndTrailer[:headersLen]
	headers, err := decodeEventStreamHeaders(hdrBytes)
	if err != nil {
		return nil, err
	}

	payloadLen := bodyLen - headersLen
	var payload []byte
	if payloadLen > 0 {
		payload = make([]byte, payloadLen)
		copy(payload, bodyAndTrailer[headersLen:bodyLen])
	}

	return &EventStreamMessage{
		Headers: headers,
		Payload: payload,
	}, nil
}

func decodeEventStreamHeaders(b []byte) ([]EventStreamHeader, error) {
	var headers []EventStreamHeader
	off := 0
	for off < len(b) {
		nameLen := int(b[off])
		off++
		if nameLen == 0 {
			return nil, fmt.Errorf("%w: zero-length header name", ErrEventStreamInvalid)
		}
		if off+nameLen+1 > len(b) {
			return nil, fmt.Errorf("%w: truncated header name or type", ErrEventStreamInvalid)
		}
		name := string(b[off : off+nameLen])
		off += nameLen
		valType := EventStreamValueType(b[off])
		off++

		var val any
		switch valType {
		case EventStreamBoolTrue:
			val = true
		case EventStreamBoolFalse:
			val = false
		case EventStreamByte:
			if off+1 > len(b) {
				return nil, fmt.Errorf("%w: truncated byte header %q", ErrEventStreamInvalid, name)
			}
			val = int8(b[off])
			off++
		case EventStreamShort:
			if off+2 > len(b) {
				return nil, fmt.Errorf("%w: truncated short header %q", ErrEventStreamInvalid, name)
			}
			val = int16(binary.BigEndian.Uint16(b[off : off+2]))
			off += 2
		case EventStreamInt:
			if off+4 > len(b) {
				return nil, fmt.Errorf("%w: truncated int header %q", ErrEventStreamInvalid, name)
			}
			val = int32(binary.BigEndian.Uint32(b[off : off+4]))
			off += 4
		case EventStreamLong:
			if off+8 > len(b) {
				return nil, fmt.Errorf("%w: truncated long header %q", ErrEventStreamInvalid, name)
			}
			val = int64(binary.BigEndian.Uint64(b[off : off+8]))
			off += 8
		case EventStreamByteArray:
			if off+2 > len(b) {
				return nil, fmt.Errorf("%w: truncated byte array length for %q", ErrEventStreamInvalid, name)
			}
			n := int(binary.BigEndian.Uint16(b[off : off+2]))
			off += 2
			if off+n > len(b) {
				return nil, fmt.Errorf("%w: truncated byte array value for %q", ErrEventStreamInvalid, name)
			}
			cp := make([]byte, n)
			copy(cp, b[off:off+n])
			val = cp
			off += n
		case EventStreamString:
			if off+2 > len(b) {
				return nil, fmt.Errorf("%w: truncated string length for %q", ErrEventStreamInvalid, name)
			}
			n := int(binary.BigEndian.Uint16(b[off : off+2]))
			off += 2
			if off+n > len(b) {
				return nil, fmt.Errorf("%w: truncated string value for %q", ErrEventStreamInvalid, name)
			}
			val = string(b[off : off+n])
			off += n
		case EventStreamTimestamp:
			if off+8 > len(b) {
				return nil, fmt.Errorf("%w: truncated timestamp header %q", ErrEventStreamInvalid, name)
			}
			ms := int64(binary.BigEndian.Uint64(b[off : off+8]))
			val = time.UnixMilli(ms).UTC()
			off += 8
		case EventStreamUUID:
			if off+16 > len(b) {
				return nil, fmt.Errorf("%w: truncated uuid header %q", ErrEventStreamInvalid, name)
			}
			var u [16]byte
			copy(u[:], b[off:off+16])
			val = u
			off += 16
		default:
			return nil, fmt.Errorf("%w: unknown header value type %d for %q", ErrEventStreamInvalid, valType, name)
		}

		headers = append(headers, EventStreamHeader{
			Name:  name,
			Type:  valType,
			Value: val,
		})
	}
	return headers, nil
}
