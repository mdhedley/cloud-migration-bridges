package amqp

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

const maxWSFrameSize = 16 << 20

// UpgradeWebSocket performs an RFC 6455 HTTP/1.1 WebSocket upgrade for AMQPWSB10
// using http.NewResponseController(w).Hijack() so otelhttp & bridgecore wrappers unwrap cleanly.
func UpgradeWebSocket(w http.ResponseWriter, r *http.Request) (net.Conn, error) {
	if r == nil {
		return nil, errors.New("nil request")
	}
	key := strings.TrimSpace(r.Header.Get("Sec-WebSocket-Key"))
	if key == "" {
		return nil, errors.New("missing Sec-WebSocket-Key header")
	}
	ver := strings.TrimSpace(r.Header.Get("Sec-WebSocket-Version"))
	if ver != "" && ver != "13" {
		return nil, fmt.Errorf("unsupported Sec-WebSocket-Version %q", ver)
	}

	rc := http.NewResponseController(w)
	conn, brw, err := rc.Hijack()
	if err != nil {
		return nil, fmt.Errorf("websocket hijack failed: %w", err)
	}

	accept := protocol.AcceptAMQPWebSocketKey(key)
	var resp bytes.Buffer
	resp.WriteString("HTTP/1.1 101 Switching Protocols\r\n")
	resp.WriteString("Upgrade: websocket\r\n")
	resp.WriteString("Connection: Upgrade\r\n")
	resp.WriteString("Sec-WebSocket-Accept: " + accept + "\r\n")
	resp.WriteString("Sec-WebSocket-Protocol: " + protocol.AMQPWebSocketSubprotocol + "\r\n")
	resp.WriteString("\r\n")

	if _, err := brw.Write(resp.Bytes()); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if err := brw.Flush(); err != nil {
		_ = conn.Close()
		return nil, err
	}

	return &wsNetConn{
		rawConn: conn,
		reader:  brw.Reader,
	}, nil
}

type wsNetConn struct {
	rawConn net.Conn
	reader  *bufio.Reader
	readMu  sync.Mutex
	writeMu sync.Mutex
	pending bytes.Buffer
	closed  bool
}

func (c *wsNetConn) Read(p []byte) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()

	for c.pending.Len() == 0 {
		if err := c.readNextFrameLocked(); err != nil {
			return 0, err
		}
	}
	return c.pending.Read(p)
}

func (c *wsNetConn) readNextFrameLocked() error {
	var msgBuf bytes.Buffer
	for {
		var hdr [2]byte
		if _, err := io.ReadFull(c.reader, hdr[:]); err != nil {
			return err
		}
		fin := (hdr[0] & 0x80) != 0
		opcode := hdr[0] & 0x0f
		masked := (hdr[1] & 0x80) != 0
		length := uint64(hdr[1] & 0x7f)

		switch length {
		case 126:
			var ext [2]byte
			if _, err := io.ReadFull(c.reader, ext[:]); err != nil {
				return err
			}
			length = uint64(binary.BigEndian.Uint16(ext[:]))
		case 127:
			var ext [8]byte
			if _, err := io.ReadFull(c.reader, ext[:]); err != nil {
				return err
			}
			length = binary.BigEndian.Uint64(ext[:])
		}
		if length > maxWSFrameSize {
			return fmt.Errorf("websocket frame size %d exceeds %d", length, maxWSFrameSize)
		}
		var maskKey [4]byte
		if masked {
			if _, err := io.ReadFull(c.reader, maskKey[:]); err != nil {
				return err
			}
		}
		var payload []byte
		if length > 0 {
			payload = make([]byte, length)
			if _, err := io.ReadFull(c.reader, payload); err != nil {
				return err
			}
			if masked {
				for i := range payload {
					payload[i] ^= maskKey[i&3]
				}
			}
		}

		switch opcode {
		case 0x08: // Close
			_ = c.writeFrame(0x08, nil)
			return io.EOF
		case 0x09: // Ping -> Pong
			_ = c.writeFrame(0x0a, payload)
			continue
		case 0x0a: // Pong
			continue
		case 0x00, 0x01, 0x02:
			if uint64(msgBuf.Len())+uint64(len(payload)) > maxWSFrameSize {
				return fmt.Errorf("websocket message size %d exceeds %d", uint64(msgBuf.Len())+uint64(len(payload)), maxWSFrameSize)
			}
			msgBuf.Write(payload)
			if fin {
				c.pending.Write(msgBuf.Bytes())
				return nil
			}
		default:
			return fmt.Errorf("unsupported websocket opcode 0x%02x", opcode)
		}
	}
}

func (c *wsNetConn) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if err := c.writeFrame(0x02, p); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (c *wsNetConn) writeFrame(opcode byte, payload []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed {
		return net.ErrClosed
	}

	var hdr [10]byte
	hdr[0] = 0x80 | (opcode & 0x0f)
	n := len(payload)
	if n > maxWSFrameSize {
		return fmt.Errorf("websocket frame payload %d exceeds limit %d", n, maxWSFrameSize)
	}
	hdrLen := 2
	switch {
	case n < 126:
		hdr[1] = byte(n)
	case n <= 0xffff:
		hdr[1] = 126
		binary.BigEndian.PutUint16(hdr[2:4], uint16(n))
		hdrLen = 4
	default:
		hdr[1] = 127
		binary.BigEndian.PutUint64(hdr[2:10], uint64(n))
		hdrLen = 10
	}
	frame := make([]byte, hdrLen+n)
	copy(frame[:hdrLen], hdr[:hdrLen])
	if n > 0 {
		copy(frame[hdrLen:], payload)
	}
	_, err := c.rawConn.Write(frame)
	return err
}

func (c *wsNetConn) Close() error {
	c.writeMu.Lock()
	c.closed = true
	c.writeMu.Unlock()
	return c.rawConn.Close()
}

func (c *wsNetConn) LocalAddr() net.Addr                { return c.rawConn.LocalAddr() }
func (c *wsNetConn) RemoteAddr() net.Addr               { return c.rawConn.RemoteAddr() }
func (c *wsNetConn) SetDeadline(t time.Time) error      { return c.rawConn.SetDeadline(t) }
func (c *wsNetConn) SetReadDeadline(t time.Time) error  { return c.rawConn.SetReadDeadline(t) }
func (c *wsNetConn) SetWriteDeadline(t time.Time) error { return c.rawConn.SetWriteDeadline(t) }
