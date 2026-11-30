package chaos_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"sync"
	"time"
)

var amqpBareHeader = [8]byte{'A', 'M', 'Q', 'P', 0, 1, 0, 0}

const (
	amqpDescOpen        uint64 = 0x10
	amqpDescBegin       uint64 = 0x11
	amqpDescAttach      uint64 = 0x12
	amqpDescFlow        uint64 = 0x13
	amqpDescTransfer    uint64 = 0x14
	amqpDescDisposition uint64 = 0x15
	amqpDescDetach      uint64 = 0x16
	amqpDescClose       uint64 = 0x18

	amqpDescAccepted uint64 = 0x24
	amqpDescReleased uint64 = 0x26
	amqpDescSource   uint64 = 0x28
	amqpDescTarget   uint64 = 0x29

	amqpDescHeader                uint64 = 0x70
	amqpDescMessageAnnotations    uint64 = 0x72
	amqpDescProperties            uint64 = 0x73
	amqpDescApplicationProperties uint64 = 0x74
	amqpDescData                  uint64 = 0x75
)

type amqpSymbol string

type amqpDescribed struct {
	Descriptor uint64
	Value      any
}

type amqpDelivery struct {
	Handle         uint32
	DeliveryID     uint32
	DeliveryTag    []byte
	MessageID      string
	SessionID      string
	SequenceNumber int64
	DeliveryCount  int
	Body           []byte
}

type chaosAMQPConn struct {
	conn    net.Conn
	writeMu sync.Mutex
	nextH   uint32
}

func dialChaosAMQP(addr, containerID string) (*chaosAMQPConn, error) {
	c, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	if _, err := c.Write(amqpBareHeader[:]); err != nil {
		_ = c.Close()
		return nil, err
	}
	var hdr [8]byte
	if _, err := io.ReadFull(c, hdr[:]); err != nil {
		_ = c.Close()
		return nil, err
	}
	if hdr != amqpBareHeader {
		_ = c.Close()
		return nil, fmt.Errorf("unexpected AMQP header %v", hdr)
	}
	ac := &chaosAMQPConn{conn: c}

	if err := ac.writePerformative(0, amqpDescOpen, []any{containerID, "localhost", uint32(65536)}, nil); err != nil {
		_ = c.Close()
		return nil, err
	}
	if _, _, _, err := ac.readFrame(5 * time.Second); err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("read OPEN: %w", err)
	}
	if err := ac.writePerformative(0, amqpDescBegin, []any{nil, uint32(0), uint32(100), uint32(100)}, nil); err != nil {
		_ = c.Close()
		return nil, err
	}
	if _, _, _, err := ac.readFrame(5 * time.Second); err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("read BEGIN: %w", err)
	}
	return ac, nil
}

// AbruptKill tears down the TCP socket immediately with RST (SO_LINGER=0) for Nemesis-2.
func (c *chaosAMQPConn) AbruptKill() error {
	if tcp, ok := c.conn.(*net.TCPConn); ok {
		_ = tcp.SetLinger(0)
	}
	return c.conn.Close()
}

func (c *chaosAMQPConn) Close() error {
	_ = c.writePerformative(0, amqpDescClose, []any{}, nil)
	return c.conn.Close()
}

func (c *chaosAMQPConn) AttachReceiver(linkName, address, sessionFilter string) (uint32, error) {
	handle := c.nextH
	c.nextH++

	var sourceFields []any
	if sessionFilter != "" {
		sourceFields = []any{
			address,
			nil, nil, nil, nil, nil, nil,
			map[amqpSymbol]any{
				"com.microsoft:session-filter": sessionFilter,
			},
		}
	} else {
		sourceFields = []any{address}
	}

	// clientIsReceiver=true, sndSettle=0 (unsettled), rcvSettle=1 (PeekLock)
	fields := []any{
		linkName,
		handle,
		true,
		uint8(0),
		uint8(1),
		amqpDescribed{Descriptor: amqpDescSource, Value: sourceFields},
		amqpDescribed{Descriptor: amqpDescTarget, Value: []any{""}},
	}
	if err := c.writePerformative(0, amqpDescAttach, fields, nil); err != nil {
		return 0, err
	}
	desc, flds, _, err := c.readFrame(5 * time.Second)
	if err != nil {
		return 0, err
	}
	if desc != amqpDescAttach {
		return 0, fmt.Errorf("expected ATTACH, got 0x%x", desc)
	}
	_ = flds
	return handle, nil
}

func (c *chaosAMQPConn) Flow(handle, credit uint32) error {
	return c.writePerformative(0, amqpDescFlow, []any{
		uint32(0), uint32(1000), uint32(0), uint32(1000),
		handle, uint32(0), credit,
	}, nil)
}

func (c *chaosAMQPConn) Dispose(deliveryID uint32, accepted bool) error {
	stateDesc := amqpDescReleased
	if accepted {
		stateDesc = amqpDescAccepted
	}
	return c.writePerformative(0, amqpDescDisposition, []any{
		true,
		deliveryID,
		deliveryID,
		true,
		amqpDescribed{Descriptor: stateDesc, Value: []any{}},
	}, nil)
}

func (c *chaosAMQPConn) ReadTransfer(timeout time.Duration) (amqpDelivery, error) {
	deadline := time.Now().Add(timeout)
	for {
		rem := time.Until(deadline)
		if rem <= 0 {
			return amqpDelivery{}, net.ErrClosed
		}
		desc, fields, payload, err := c.readFrame(rem)
		if err != nil {
			return amqpDelivery{}, err
		}
		if desc == amqpDescDetach {
			return amqpDelivery{}, fmt.Errorf("link detached: %v", fields)
		}
		if desc != amqpDescTransfer {
			continue
		}
		var d amqpDelivery
		if len(fields) > 0 {
			if h, ok := toUint64(fields[0]); ok {
				d.Handle = uint32(h)
			}
		}
		if len(fields) > 1 {
			if id, ok := toUint64(fields[1]); ok {
				d.DeliveryID = uint32(id)
			}
		}
		if len(fields) > 2 {
			if tag, ok := fields[2].([]byte); ok {
				d.DeliveryTag = append([]byte(nil), tag...)
			}
		}
		secs, err := decodeAMQPSections(payload)
		if err != nil {
			return d, err
		}
		if hdr, ok := secs[amqpDescHeader].([]any); ok && len(hdr) > 4 {
			if dc, ok2 := toUint64(hdr[4]); ok2 {
				d.DeliveryCount = int(dc) + 1
			}
		}
		if d.DeliveryCount <= 0 {
			d.DeliveryCount = 1
		}
		if ma, ok := secs[amqpDescMessageAnnotations].(map[string]any); ok {
			if seq, ok2 := toInt64(ma["x-opt-sequence-number"]); ok2 {
				d.SequenceNumber = seq
			}
		}
		if props, ok := secs[amqpDescProperties].([]any); ok {
			if len(props) > 0 && props[0] != nil {
				d.MessageID = fmt.Sprint(props[0])
			}
			if len(props) > 10 && props[10] != nil {
				d.SessionID = fmt.Sprint(props[10])
			}
		}
		if body, ok := secs[amqpDescData].([]byte); ok {
			d.Body = body
		}
		return d, nil
	}
}

func (c *chaosAMQPConn) writePerformative(ch uint16, desc uint64, fields []any, payload []byte) error {
	var body bytes.Buffer
	if err := encodeAMQPVal(&body, amqpDescribed{Descriptor: desc, Value: fields}); err != nil {
		return err
	}
	if len(payload) > 0 {
		body.Write(payload)
	}
	total := 8 + body.Len()
	frame := make([]byte, total)
	binary.BigEndian.PutUint32(frame[0:4], uint32(total))
	frame[4] = 2 // doff = 2 (8 bytes)
	frame[5] = 0 // AMQP frame type
	binary.BigEndian.PutUint16(frame[6:8], ch)
	copy(frame[8:], body.Bytes())

	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_ = c.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_, err := c.conn.Write(frame)
	return err
}

func (c *chaosAMQPConn) readFrame(timeout time.Duration) (uint64, []any, []byte, error) {
	_ = c.conn.SetReadDeadline(time.Now().Add(timeout))
	var hdr [8]byte
	if _, err := io.ReadFull(c.conn, hdr[:]); err != nil {
		return 0, nil, nil, err
	}
	size := binary.BigEndian.Uint32(hdr[0:4])
	doff := int(hdr[4]) * 4
	if size < 8 || doff < 8 || int(size) < doff || size > 4<<20 {
		return 0, nil, nil, fmt.Errorf("invalid AMQP frame size=%d doff=%d", size, doff)
	}
	if doff > 8 {
		ext := make([]byte, doff-8)
		if _, err := io.ReadFull(c.conn, ext); err != nil {
			return 0, nil, nil, err
		}
	}
	bodyLen := int(size) - doff
	if bodyLen == 0 {
		return 0, nil, nil, nil
	}
	body := make([]byte, bodyLen)
	if _, err := io.ReadFull(c.conn, body); err != nil {
		return 0, nil, nil, err
	}
	v, pos, err := decodeAMQPVal(body, 0)
	if err != nil {
		return 0, nil, nil, err
	}
	d, ok := v.(amqpDescribed)
	if !ok {
		return 0, nil, nil, fmt.Errorf("expected described performative, got %T", v)
	}
	fields, _ := d.Value.([]any)
	return d.Descriptor, fields, body[pos:], nil
}

func decodeAMQPSections(data []byte) (map[uint64]any, error) {
	out := make(map[uint64]any)
	pos := 0
	for pos < len(data) {
		v, next, err := decodeAMQPVal(data, pos)
		if err != nil {
			return nil, err
		}
		if d, ok := v.(amqpDescribed); ok {
			out[d.Descriptor] = d.Value
		}
		pos = next
	}
	return out, nil
}

func encodeAMQPVal(buf *bytes.Buffer, val any) error {
	switch v := val.(type) {
	case nil:
		buf.WriteByte(0x40)
	case bool:
		if v {
			buf.WriteByte(0x41)
		} else {
			buf.WriteByte(0x42)
		}
	case uint8:
		buf.Write([]byte{0x50, v})
	case uint32:
		if v == 0 {
			buf.WriteByte(0x43)
		} else if v <= 255 {
			buf.Write([]byte{0x52, byte(v)})
		} else {
			var b [5]byte
			b[0] = 0x70
			binary.BigEndian.PutUint32(b[1:], v)
			buf.Write(b[:])
		}
	case uint64:
		if v == 0 {
			buf.WriteByte(0x44)
		} else if v <= 255 {
			buf.Write([]byte{0x53, byte(v)})
		} else {
			var b [9]byte
			b[0] = 0x80
			binary.BigEndian.PutUint64(b[1:], v)
			buf.Write(b[:])
		}
	case amqpSymbol:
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
	case []any:
		if len(v) == 0 {
			buf.WriteByte(0x45)
			return nil
		}
		var sub bytes.Buffer
		for _, item := range v {
			if err := encodeAMQPVal(&sub, item); err != nil {
				return err
			}
		}
		var hdr [9]byte
		hdr[0] = 0xd0
		binary.BigEndian.PutUint32(hdr[1:5], uint32(sub.Len()+4))
		binary.BigEndian.PutUint32(hdr[5:9], uint32(len(v)))
		buf.Write(hdr[:])
		buf.Write(sub.Bytes())
	case map[amqpSymbol]any:
		var sub bytes.Buffer
		for k, mv := range v {
			if err := encodeAMQPVal(&sub, k); err != nil {
				return err
			}
			if err := encodeAMQPVal(&sub, mv); err != nil {
				return err
			}
		}
		var hdr [9]byte
		hdr[0] = 0xd1
		binary.BigEndian.PutUint32(hdr[1:5], uint32(sub.Len()+4))
		binary.BigEndian.PutUint32(hdr[5:9], uint32(len(v)*2))
		buf.Write(hdr[:])
		buf.Write(sub.Bytes())
	case amqpDescribed:
		buf.WriteByte(0x00)
		if err := encodeAMQPVal(buf, v.Descriptor); err != nil {
			return err
		}
		return encodeAMQPVal(buf, v.Value)
	default:
		return fmt.Errorf("unsupported AMQP encode type %T", val)
	}
	return nil
}

func decodeAMQPVal(data []byte, pos int) (any, int, error) {
	if pos >= len(data) {
		return nil, pos, errors.New("amqp EOF")
	}
	code := data[pos]
	pos++
	switch code {
	case 0x00:
		descVal, next, err := decodeAMQPVal(data, pos)
		if err != nil {
			return nil, pos, err
		}
		val, end, err := decodeAMQPVal(data, next)
		if err != nil {
			return nil, pos, err
		}
		dn, _ := toUint64(descVal)
		return amqpDescribed{Descriptor: dn, Value: val}, end, nil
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
		return uint8(data[pos]), pos + 1, nil
	case 0x51:
		return int8(data[pos]), pos + 1, nil
	case 0x52:
		return uint32(data[pos]), pos + 1, nil
	case 0x53:
		return uint64(data[pos]), pos + 1, nil
	case 0x54:
		return int32(int8(data[pos])), pos + 1, nil
	case 0x55:
		return int64(int8(data[pos])), pos + 1, nil
	case 0x56:
		return data[pos] != 0, pos + 1, nil
	case 0x60:
		return binary.BigEndian.Uint16(data[pos : pos+2]), pos + 2, nil
	case 0x70:
		return binary.BigEndian.Uint32(data[pos : pos+4]), pos + 4, nil
	case 0x71:
		return int32(binary.BigEndian.Uint32(data[pos : pos+4])), pos + 4, nil
	case 0x80:
		return binary.BigEndian.Uint64(data[pos : pos+8]), pos + 8, nil
	case 0x81, 0x83:
		return int64(binary.BigEndian.Uint64(data[pos : pos+8])), pos + 8, nil
	case 0x98:
		var u [16]byte
		copy(u[:], data[pos:pos+16])
		return u, pos + 16, nil
	case 0xa0:
		n := int(data[pos])
		pos++
		return append([]byte(nil), data[pos:pos+n]...), pos + n, nil
	case 0xa1, 0xa3:
		n := int(data[pos])
		pos++
		return string(data[pos : pos+n]), pos + n, nil
	case 0xb0:
		n := int(binary.BigEndian.Uint32(data[pos : pos+4]))
		pos += 4
		return append([]byte(nil), data[pos:pos+n]...), pos + n, nil
	case 0xb1, 0xb3:
		n := int(binary.BigEndian.Uint32(data[pos : pos+4]))
		pos += 4
		return string(data[pos : pos+n]), pos + n, nil
	case 0xc0:
		sz := int(data[pos])
		cnt := int(data[pos+1])
		return decodeAMQPList(data, pos+2, pos+1+sz, cnt)
	case 0xd0:
		sz := int(binary.BigEndian.Uint32(data[pos : pos+4]))
		cnt := int(binary.BigEndian.Uint32(data[pos+4 : pos+8]))
		return decodeAMQPList(data, pos+8, pos+4+sz, cnt)
	case 0xc1:
		sz := int(data[pos])
		cnt := int(data[pos+1])
		return decodeAMQPMap(data, pos+2, pos+1+sz, cnt)
	case 0xd1:
		sz := int(binary.BigEndian.Uint32(data[pos : pos+4]))
		cnt := int(binary.BigEndian.Uint32(data[pos+4 : pos+8]))
		return decodeAMQPMap(data, pos+8, pos+4+sz, cnt)
	case 0xe0, 0xf0:
		// Skip arrays cleanly if encountered.
		var sz int
		if code == 0xe0 {
			sz = int(data[pos])
			pos++
		} else {
			sz = int(binary.BigEndian.Uint32(data[pos : pos+4]))
			pos += 4
		}
		return nil, pos + sz, nil
	default:
		return nil, pos, fmt.Errorf("unsupported AMQP code 0x%02x", code)
	}
}

func decodeAMQPList(data []byte, pos, end, cnt int) ([]any, int, error) {
	items := make([]any, 0, cnt)
	for i := 0; i < cnt && pos < end; i++ {
		v, next, err := decodeAMQPVal(data, pos)
		if err != nil {
			return nil, pos, err
		}
		items = append(items, v)
		pos = next
	}
	return items, end, nil
}

func decodeAMQPMap(data []byte, pos, end, cnt int) (map[string]any, int, error) {
	m := make(map[string]any, cnt/2)
	for i := 0; i+1 < cnt && pos < end; i += 2 {
		k, next, err := decodeAMQPVal(data, pos)
		if err != nil {
			return nil, pos, err
		}
		v, next2, err := decodeAMQPVal(data, next)
		if err != nil {
			return nil, pos, err
		}
		m[fmt.Sprint(k)] = v
		pos = next2
	}
	return m, end, nil
}

func toUint64(v any) (uint64, bool) {
	switch tv := v.(type) {
	case uint8:
		return uint64(tv), true
	case uint16:
		return uint64(tv), true
	case uint32:
		return uint64(tv), true
	case uint64:
		return tv, true
	case int32:
		if tv >= 0 {
			return uint64(tv), true
		}
	case int64:
		if tv >= 0 {
			return uint64(tv), true
		}
	}
	return 0, false
}

func toInt64(v any) (int64, bool) {
	switch tv := v.(type) {
	case int8:
		return int64(tv), true
	case int32:
		return int64(tv), true
	case int64:
		return tv, true
	case uint32:
		return int64(tv), true
	case uint64:
		return int64(tv), true
	}
	return 0, false
}
