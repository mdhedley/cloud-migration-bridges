package protocol

import (
	"bytes"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"time"
)

// AMQP 1.0 8-byte protocol headers (AMQP 1.0 Part 2 §2.2).
var (
	AMQPHeaderBare = [8]byte{'A', 'M', 'Q', 'P', 0, 1, 0, 0}
	AMQPHeaderTLS  = [8]byte{'A', 'M', 'Q', 'P', 2, 1, 0, 0}
	AMQPHeaderSASL = [8]byte{'A', 'M', 'Q', 'P', 3, 1, 0, 0}
)

// AMQP 1.0 frame type constants (AMQP 1.0 Part 2 §2.3.1).
const (
	AMQPFrameTypeAMQP uint8 = 0x00
	AMQPFrameTypeSASL uint8 = 0x01

	AMQPMinFrameSize        uint32 = 8
	AMQPSpecMinMaxFrameSize uint32 = 512
	AMQPDefaultMaxFrameSize uint32 = 1 << 20 // 1 MiB
)

// AMQP-over-WebSockets (AMQPWSB10) and Azure Service Bus / Event Hubs node constants.
const (
	AMQPWebSocketSubprotocol = "AMQPWSB10"
	AMQPWebSocketPath        = "/$servicebus/websocket"
	webSocketGUID            = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

	AMQPCBSAddress        = "$cbs"
	AMQPManagementAddress = "$management"

	// AMQPBatchMessageFormat is the Azure Service Bus & Event Hubs batched message format code.
	AMQPBatchMessageFormat uint32 = 0x80013700

	// AMQP $cbs application-property keys.
	AMQPCBSPropOperation         = "operation"
	AMQPCBSPropType              = "type"
	AMQPCBSPropName              = "name"
	AMQPCBSPropExpiration        = "expiration"
	AMQPCBSPropStatusCode        = "status-code"
	AMQPCBSPropStatusDescription = "status-description"

	// AMQP $cbs operation and token type values.
	AMQPCBSOpPutToken    = "put-token"
	AMQPCBSOpDeleteToken = "delete-token"
	AMQPCBSTypeJWT       = "jwt"
	AMQPCBSTypeBearer    = "bearer"
	AMQPCBSTypeSASToken  = "servicebus.windows.net:sastoken"

	// Service Bus $management response property keys (camelCase per Microsoft spec).
	AMQPServiceBusStatusCode        = "statusCode"
	AMQPServiceBusStatusDescription = "statusDescription"

	// Event Hubs $management response property keys (kebab-case per Microsoft spec).
	AMQPEventHubsStatusCode        = "status-code"
	AMQPEventHubsStatusDescription = "status-description"

	// Service Bus $management operation names.
	AMQPOpRenewLock               = "com.microsoft:renew-lock"
	AMQPOpScheduleMessage         = "com.microsoft:schedule-message"
	AMQPOpCancelScheduledMessage  = "com.microsoft:cancel-scheduled-message"
	AMQPOpReceiveBySequenceNumber = "com.microsoft:receive-by-sequence-number"
	AMQPOpUpdateDisposition       = "com.microsoft:update-disposition"
	AMQPOpPeekMessage             = "com.microsoft:peek-message"
	AMQPOpRenewSessionLock        = "com.microsoft:renew-session-lock"
	AMQPOpGetSessionState         = "com.microsoft:get-session-state"
	AMQPOpSetSessionState         = "com.microsoft:set-session-state"
	AMQPOpGetRules                = "com.microsoft:get-rules"
	AMQPOpAddRule                 = "com.microsoft:add-rule"
	AMQPOpRemoveRule              = "com.microsoft:remove-rule"
	AMQPOpEventHubRead            = "READ"
	AMQPEventHubTypeEntity        = "com.microsoft:eventhub"
	AMQPEventHubTypePartition     = "com.microsoft:partition"
	AMQPDefaultMaxBatchBytes      = 16 << 20 // 16 MiB
)

var (
	// ErrInvalidAMQPProtocolHeader indicates an invalid or unsupported 8-byte AMQP protocol header.
	ErrInvalidAMQPProtocolHeader = errors.New("protocol: invalid AMQP 1.0 protocol header")
	// ErrInvalidAMQPFrame indicates a malformed AMQP 1.0 frame header or payload.
	ErrInvalidAMQPFrame = errors.New("protocol: invalid AMQP 1.0 frame")
	// ErrAMQPFrameTooLarge indicates a frame exceeding maxFrameSize.
	ErrAMQPFrameTooLarge = errors.New("protocol: AMQP 1.0 frame exceeds max size")
	// ErrInvalidAMQPBatch indicates a malformed 0x80013700 batched message payload.
	ErrInvalidAMQPBatch = errors.New("protocol: invalid AMQP 0x80013700 batch payload")
	// ErrInvalidDotNetGUID indicates a malformed UUID/.NET Guid string.
	ErrInvalidDotNetGUID = errors.New("protocol: invalid .NET Guid string")
)

// ReadAMQPProtocolHeader reads an 8-byte AMQP protocol header and validates the "AMQP" prefix.
func ReadAMQPProtocolHeader(r io.Reader) ([8]byte, error) {
	var hdr [8]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return hdr, err
	}
	if hdr[0] != 'A' || hdr[1] != 'M' || hdr[2] != 'Q' || hdr[3] != 'P' {
		return hdr, fmt.Errorf("%w: bad magic %q", ErrInvalidAMQPProtocolHeader, hdr[:4])
	}
	return hdr, nil
}

// WriteAMQPProtocolHeader writes an 8-byte AMQP protocol header to w.
func WriteAMQPProtocolHeader(w io.Writer, hdr [8]byte) error {
	_, err := w.Write(hdr[:])
	return err
}

// NegotiateAMQPProtocolHeader performs server-side AMQP 1.0 protocol header
// negotiation: reads the client's 8-byte header, echoes it if it matches one of
// supported, or otherwise writes preferred and returns ErrInvalidAMQPProtocolHeader.
func NegotiateAMQPProtocolHeader(rw io.ReadWriter, preferred [8]byte, supported ...[8]byte) ([8]byte, error) {
	got, err := ReadAMQPProtocolHeader(rw)
	if err != nil {
		return got, err
	}
	for _, s := range supported {
		if got == s {
			if err := WriteAMQPProtocolHeader(rw, got); err != nil {
				return got, err
			}
			return got, nil
		}
	}
	_ = WriteAMQPProtocolHeader(rw, preferred)
	return got, fmt.Errorf("%w: unsupported header id=%d version=%d.%d.%d", ErrInvalidAMQPProtocolHeader, got[4], got[5], got[6], got[7])
}

// AMQPFrame represents a single AMQP 1.0 transport frame.
type AMQPFrame struct {
	Type           uint8
	Channel        uint16
	ExtendedHeader []byte // length must be a multiple of 4
	Payload        []byte // empty for AMQP Heartbeat frames
}

// IsHeartbeat reports whether f is an empty AMQP 1.0 keepalive heartbeat frame.
func (f *AMQPFrame) IsHeartbeat() bool {
	return f != nil && f.Type == AMQPFrameTypeAMQP && len(f.Payload) == 0 && len(f.ExtendedHeader) == 0
}

// ReadAMQPFrame reads a single AMQP 1.0 frame from r enforcing maxFrameSize
// (defaults to AMQPDefaultMaxFrameSize if 0) and AMQP Part 2 §2.3.1 bounds.
func ReadAMQPFrame(r io.Reader, maxFrameSize uint32) (*AMQPFrame, error) {
	if maxFrameSize == 0 {
		maxFrameSize = AMQPDefaultMaxFrameSize
	}

	var hdr [8]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}

	size := binary.BigEndian.Uint32(hdr[0:4])
	doff := hdr[4]
	frameType := hdr[5]
	channel := binary.BigEndian.Uint16(hdr[6:8])

	if size < AMQPMinFrameSize {
		return nil, fmt.Errorf("%w: size %d < 8", ErrInvalidAMQPFrame, size)
	}
	if size > maxFrameSize {
		return nil, fmt.Errorf("%w: size %d > max %d", ErrAMQPFrameTooLarge, size, maxFrameSize)
	}
	if doff < 2 {
		return nil, fmt.Errorf("%w: doff %d < 2", ErrInvalidAMQPFrame, doff)
	}
	headerBytes := uint32(doff) * 4
	if headerBytes > size {
		return nil, fmt.Errorf("%w: doff*4 (%d) > size (%d)", ErrInvalidAMQPFrame, headerBytes, size)
	}
	if frameType != AMQPFrameTypeAMQP && frameType != AMQPFrameTypeSASL {
		return nil, fmt.Errorf("%w: unknown frame type 0x%02x", ErrInvalidAMQPFrame, frameType)
	}
	if frameType == AMQPFrameTypeSASL && channel != 0 {
		return nil, fmt.Errorf("%w: SASL frame channel must be 0, got %d", ErrInvalidAMQPFrame, channel)
	}

	extLen := headerBytes - 8
	payloadLen := size - headerBytes

	var ext []byte
	if extLen > 0 {
		ext = make([]byte, extLen)
		if _, err := io.ReadFull(r, ext); err != nil {
			return nil, fmt.Errorf("%w: truncated extended header: %v", ErrInvalidAMQPFrame, err)
		}
	}

	var payload []byte
	if payloadLen > 0 {
		payload = make([]byte, payloadLen)
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil, fmt.Errorf("%w: truncated payload: %v", ErrInvalidAMQPFrame, err)
		}
	}

	return &AMQPFrame{
		Type:           frameType,
		Channel:        channel,
		ExtendedHeader: ext,
		Payload:        payload,
	}, nil
}

// WriteAMQPFrame serializes f as an AMQP 1.0 frame and writes it to w.
func WriteAMQPFrame(w io.Writer, f *AMQPFrame) error {
	if f == nil {
		return fmt.Errorf("%w: nil frame", ErrInvalidAMQPFrame)
	}
	if len(f.ExtendedHeader)%4 != 0 {
		return fmt.Errorf("%w: extended header length %d must be a multiple of 4", ErrInvalidAMQPFrame, len(f.ExtendedHeader))
	}
	doffInt := 2 + len(f.ExtendedHeader)/4
	if doffInt > math.MaxUint8 {
		return fmt.Errorf("%w: extended header overflows doff", ErrInvalidAMQPFrame)
	}
	if f.Type == AMQPFrameTypeSASL && f.Channel != 0 {
		return fmt.Errorf("%w: SASL frame channel must be 0", ErrInvalidAMQPFrame)
	}
	totalSize64 := uint64(8) + uint64(len(f.ExtendedHeader)) + uint64(len(f.Payload))
	if totalSize64 > math.MaxUint32 {
		return fmt.Errorf("%w: frame size overflows uint32", ErrAMQPFrameTooLarge)
	}

	var hdr [8]byte
	binary.BigEndian.PutUint32(hdr[0:4], uint32(totalSize64))
	hdr[4] = uint8(doffInt)
	hdr[5] = f.Type
	binary.BigEndian.PutUint16(hdr[6:8], f.Channel)

	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if len(f.ExtendedHeader) > 0 {
		if _, err := w.Write(f.ExtendedHeader); err != nil {
			return err
		}
	}
	if len(f.Payload) > 0 {
		if _, err := w.Write(f.Payload); err != nil {
			return err
		}
	}
	return nil
}

// WriteAMQPHeartbeat writes an 8-byte AMQP 1.0 empty heartbeat frame.
func WriteAMQPHeartbeat(w io.Writer) error {
	return WriteAMQPFrame(w, &AMQPFrame{Type: AMQPFrameTypeAMQP, Channel: 0})
}

// IsAMQPWebSocketUpgrade reports whether r is an AMQP-over-WebSockets (AMQPWSB10)
// upgrade handshake request.
func IsAMQPWebSocketUpgrade(r *http.Request) bool {
	if r == nil || r.URL == nil {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(r.Header.Get("Upgrade")), "websocket") {
		return false
	}
	hasUpgradeConn := false
	for _, v := range r.Header.Values("Connection") {
		for _, tok := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(tok), "upgrade") {
				hasUpgradeConn = true
				break
			}
		}
	}
	if !hasUpgradeConn {
		return false
	}

	for _, v := range r.Header.Values("Sec-WebSocket-Protocol") {
		for _, tok := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(tok), AMQPWebSocketSubprotocol) {
				return true
			}
		}
	}
	path := strings.TrimSuffix(r.URL.Path, "/")
	return strings.EqualFold(path, AMQPWebSocketPath)
}

// AcceptAMQPWebSocketKey computes the RFC 6455 Sec-WebSocket-Accept response header
// value from the client's Sec-WebSocket-Key.
func AcceptAMQPWebSocketKey(clientKey string) string {
	sum := sha1.Sum([]byte(strings.TrimSpace(clientKey) + webSocketGUID))
	return base64.StdEncoding.EncodeToString(sum[:])
}

// AMQPCBSRequest models an Azure AMQP $cbs put-token/delete-token envelope.
type AMQPCBSRequest struct {
	MessageID  string
	Operation  string
	TokenType  string
	Audience   string
	Expiration *time.Time
	Token      string
}

// AMQPCBSResponse models an Azure AMQP $cbs response envelope (kebab-case status-code).
type AMQPCBSResponse struct {
	CorrelationID     string
	StatusCode        int32
	StatusDescription string
}

// ApplicationProperties formats the $cbs response application-properties map.
func (r AMQPCBSResponse) ApplicationProperties() map[string]any {
	return map[string]any{
		AMQPCBSPropStatusCode:        r.StatusCode,
		AMQPCBSPropStatusDescription: r.StatusDescription,
	}
}

// AMQPManagementResponse models a Service Bus or Event Hubs $management response envelope.
type AMQPManagementResponse struct {
	CorrelationID     string
	StatusCode        int32
	StatusDescription string
	// ServiceBusCasing emits camelCase statusCode/statusDescription when true,
	// or Event Hubs kebab-case status-code/status-description when false.
	ServiceBusCasing bool
	Body             map[string]any
}

// ApplicationProperties returns the wire-accurate application-properties map for
// either Service Bus (camelCase) or Event Hubs (kebab-case).
func (r AMQPManagementResponse) ApplicationProperties() map[string]any {
	if r.ServiceBusCasing {
		return map[string]any{
			AMQPServiceBusStatusCode:        r.StatusCode,
			AMQPServiceBusStatusDescription: r.StatusDescription,
		}
	}
	return map[string]any{
		AMQPEventHubsStatusCode:        r.StatusCode,
		AMQPEventHubsStatusDescription: r.StatusDescription,
	}
}

// EncodeAMQPBatch encodes one or more inner AMQP message payloads into an Azure
// 0x80013700 batched message body consisting of consecutive AMQP Data (0x75) sections.
func EncodeAMQPBatch(messages [][]byte) ([]byte, error) {
	if len(messages) == 0 {
		return nil, fmt.Errorf("%w: empty batch", ErrInvalidAMQPBatch)
	}
	var buf bytes.Buffer
	for _, msg := range messages {
		// Described type constructor (0x00) + smallulong (0x53) + Data descriptor (0x75)
		buf.Write([]byte{0x00, 0x53, 0x75})
		if len(msg) <= math.MaxUint8 {
			buf.WriteByte(0xa0) // vbin8
			buf.WriteByte(byte(len(msg)))
		} else if uint64(len(msg)) <= math.MaxUint32 {
			buf.WriteByte(0xb0) // vbin32
			var lb [4]byte
			binary.BigEndian.PutUint32(lb[:], uint32(len(msg)))
			buf.Write(lb[:])
		} else {
			return nil, fmt.Errorf("%w: message exceeds uint32 length", ErrInvalidAMQPBatch)
		}
		buf.Write(msg)
	}
	return buf.Bytes(), nil
}

// DecodeAMQPBatch unpacks an Azure 0x80013700 batched AMQP message body into
// individual inner AMQP message byte slices. Optional leading AMQP sections
// (Header 0x70 .. ApplicationProperties 0x74) are skipped cleanly.
func DecodeAMQPBatch(raw []byte, maxBytes int) ([][]byte, error) {
	if maxBytes <= 0 {
		maxBytes = AMQPDefaultMaxBatchBytes
	}
	if len(raw) == 0 {
		return nil, fmt.Errorf("%w: empty batch payload", ErrInvalidAMQPBatch)
	}
	if len(raw) > maxBytes {
		return nil, fmt.Errorf("%w: batch size %d exceeds max %d", ErrInvalidAMQPBatch, len(raw), maxBytes)
	}

	var msgs [][]byte
	off := 0
	for off < len(raw) {
		if raw[off] != 0x00 {
			return nil, fmt.Errorf("%w: expected described section 0x00 at offset %d, got 0x%02x", ErrInvalidAMQPBatch, off, raw[off])
		}
		off++
		desc, err := readAMQPUlongDescriptor(raw, &off)
		if err != nil {
			return nil, err
		}
		switch desc {
		case 0x75: // AMQP Data section
			payload, err := readAMQPBinary(raw, &off)
			if err != nil {
				return nil, err
			}
			msgs = append(msgs, payload)
		case 0x70, 0x71, 0x72, 0x73, 0x74, 0x78: // Leading/trailing metadata sections
			if err := skipAMQPValue(raw, &off, 0); err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("%w: unexpected AMQP section descriptor 0x%x at offset %d", ErrInvalidAMQPBatch, desc, off)
		}
	}
	if len(msgs) == 0 {
		return nil, fmt.Errorf("%w: no AMQP Data (0x75) sections found", ErrInvalidAMQPBatch)
	}
	return msgs, nil
}

func readAMQPUlongDescriptor(b []byte, off *int) (uint64, error) {
	if *off >= len(b) {
		return 0, fmt.Errorf("%w: truncated descriptor", ErrInvalidAMQPBatch)
	}
	ctor := b[*off]
	*off++
	switch ctor {
	case 0x44: // ulong0
		return 0, nil
	case 0x53: // smallulong
		if *off+1 > len(b) {
			return 0, fmt.Errorf("%w: truncated smallulong descriptor", ErrInvalidAMQPBatch)
		}
		v := uint64(b[*off])
		*off++
		return v, nil
	case 0x80: // ulong
		if *off+8 > len(b) {
			return 0, fmt.Errorf("%w: truncated ulong descriptor", ErrInvalidAMQPBatch)
		}
		v := binary.BigEndian.Uint64(b[*off : *off+8])
		*off += 8
		return v, nil
	default:
		return 0, fmt.Errorf("%w: unsupported descriptor constructor 0x%02x", ErrInvalidAMQPBatch, ctor)
	}
}

func readAMQPBinary(b []byte, off *int) ([]byte, error) {
	if *off >= len(b) {
		return nil, fmt.Errorf("%w: truncated binary constructor", ErrInvalidAMQPBatch)
	}
	ctor := b[*off]
	*off++
	var n int
	switch ctor {
	case 0xa0: // vbin8
		if *off+1 > len(b) {
			return nil, fmt.Errorf("%w: truncated vbin8 length", ErrInvalidAMQPBatch)
		}
		n = int(b[*off])
		*off++
	case 0xb0: // vbin32
		if *off+4 > len(b) {
			return nil, fmt.Errorf("%w: truncated vbin32 length", ErrInvalidAMQPBatch)
		}
		n32 := binary.BigEndian.Uint32(b[*off : *off+4])
		*off += 4
		if uint64(n32) > uint64(len(b)-*off) {
			return nil, fmt.Errorf("%w: vbin32 length %d exceeds remaining %d", ErrInvalidAMQPBatch, n32, len(b)-*off)
		}
		n = int(n32)
	default:
		return nil, fmt.Errorf("%w: expected vbin8/vbin32 (0xa0/0xb0), got 0x%02x", ErrInvalidAMQPBatch, ctor)
	}
	if *off+n > len(b) {
		return nil, fmt.Errorf("%w: truncated binary payload", ErrInvalidAMQPBatch)
	}
	out := make([]byte, n)
	copy(out, b[*off:*off+n])
	*off += n
	return out, nil
}

func skipAMQPValue(b []byte, off *int, depth int) error {
	if depth > 32 {
		return fmt.Errorf("%w: amqp nesting depth exceeded", ErrInvalidAMQPBatch)
	}
	if *off >= len(b) {
		return fmt.Errorf("%w: truncated amqp value", ErrInvalidAMQPBatch)
	}
	ctor := b[*off]
	*off++
	if ctor == 0x00 {
		if err := skipAMQPValue(b, off, depth+1); err != nil {
			return err
		}
		return skipAMQPValue(b, off, depth+1)
	}
	// AMQP 1.0 format code high nibble determines width class:
	// 0x4_ = fixed 0 bytes, 0x5_ = fixed 1, 0x6_ = fixed 2, 0x7_ = fixed 4,
	// 0x8_ = fixed 8, 0x9_ = fixed 16,
	// 0xa_/0xc_/0xe_ = 1-byte size, 0xb_/0xd_/0xf_ = 4-byte size.
	switch ctor >> 4 {
	case 0x4:
		return nil
	case 0x5:
		return advance(b, off, 1)
	case 0x6:
		return advance(b, off, 2)
	case 0x7:
		return advance(b, off, 4)
	case 0x8:
		return advance(b, off, 8)
	case 0x9:
		return advance(b, off, 16)
	case 0xa, 0xc, 0xe:
		if *off+1 > len(b) {
			return fmt.Errorf("%w: truncated 1-byte size", ErrInvalidAMQPBatch)
		}
		n := int(b[*off])
		*off++
		return advance(b, off, n)
	case 0xb, 0xd, 0xf:
		if *off+4 > len(b) {
			return fmt.Errorf("%w: truncated 4-byte size", ErrInvalidAMQPBatch)
		}
		n := binary.BigEndian.Uint32(b[*off : *off+4])
		*off += 4
		if uint64(n) > uint64(len(b)-*off) {
			return fmt.Errorf("%w: 4-byte size %d exceeds remaining %d", ErrInvalidAMQPBatch, n, len(b)-*off)
		}
		*off += int(n)
		return nil
	default:
		return fmt.Errorf("%w: unsupported AMQP constructor 0x%02x", ErrInvalidAMQPBatch, ctor)
	}
}

func advance(b []byte, off *int, n int) error {
	if n < 0 || *off+n > len(b) {
		return fmt.Errorf("%w: truncated AMQP value", ErrInvalidAMQPBatch)
	}
	*off += n
	return nil
}

// UUIDToDotNetGUIDBytes converts standard RFC 4122 big-endian UUID bytes into
// Microsoft .NET Guid.ToByteArray() mixed-endian wire order used by Azure
// Service Bus AMQP 16-byte LockToken delivery tags.
//
// Layout: [3 2 1 0 | 5 4 | 7 6 | 8 9 10 11 12 13 14 15].
func UUIDToDotNetGUIDBytes(u [16]byte) [16]byte {
	return [16]byte{
		u[3], u[2], u[1], u[0],
		u[5], u[4],
		u[7], u[6],
		u[8], u[9], u[10], u[11], u[12], u[13], u[14], u[15],
	}
}

// DotNetGUIDBytesToUUID converts Microsoft .NET Guid mixed-endian wire bytes
// back to standard RFC 4122 UUID byte order (self-inverse involution).
func DotNetGUIDBytesToUUID(b [16]byte) [16]byte {
	return UUIDToDotNetGUIDBytes(b)
}

// FormatDotNetGUID formats a 16-byte .NET mixed-endian LockToken into canonical
// lowercase hyphenated GUID string form ("xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx").
func FormatDotNetGUID(dotNetBytes [16]byte) string {
	u := DotNetGUIDBytesToUUID(dotNetBytes)
	var dst [36]byte
	hex.Encode(dst[0:8], u[0:4])
	dst[8] = '-'
	hex.Encode(dst[9:13], u[4:6])
	dst[13] = '-'
	hex.Encode(dst[14:18], u[6:8])
	dst[18] = '-'
	hex.Encode(dst[19:23], u[8:10])
	dst[23] = '-'
	hex.Encode(dst[24:36], u[10:16])
	return string(dst[:])
}

// ParseDotNetGUID parses a canonical hyphenated GUID string (optionally wrapped
// in `{...}`) into 16-byte .NET mixed-endian LockToken wire bytes.
func ParseDotNetGUID(s string) ([16]byte, error) {
	var zero [16]byte
	s = strings.TrimSpace(s)
	if len(s) == 38 && s[0] == '{' && s[37] == '}' {
		s = s[1:37]
	}
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return zero, fmt.Errorf("%w: %q", ErrInvalidDotNetGUID, s)
	}
	clean := s[0:8] + s[9:13] + s[14:18] + s[19:23] + s[24:36]
	raw, err := hex.DecodeString(clean)
	if err != nil || len(raw) != 16 {
		return zero, fmt.Errorf("%w: %q", ErrInvalidDotNetGUID, s)
	}
	var u [16]byte
	copy(u[:], raw)
	return UUIDToDotNetGUIDBytes(u), nil
}
