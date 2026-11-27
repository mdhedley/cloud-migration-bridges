package protocol

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestAMQPProtocolHeaderNegotiation(t *testing.T) {
	// Supported SASL header echoed back.
	var rw bytes.Buffer
	rw.Write(AMQPHeaderSASL[:])
	got, err := NegotiateAMQPProtocolHeader(&rw, AMQPHeaderBare, AMQPHeaderBare, AMQPHeaderSASL)
	if err != nil {
		t.Fatalf("NegotiateAMQPProtocolHeader err: %v", err)
	}
	if got != AMQPHeaderSASL {
		t.Fatalf("got header %x, want SASL", got)
	}
	if !bytes.Equal(rw.Bytes(), AMQPHeaderSASL[:]) {
		t.Fatalf("echoed header %x, want SASL", rw.Bytes())
	}

	// Unsupported TLS header -> echoes preferred Bare and returns error.
	var badRW bytes.Buffer
	badRW.Write(AMQPHeaderTLS[:])
	_, err = NegotiateAMQPProtocolHeader(&badRW, AMQPHeaderBare, AMQPHeaderBare, AMQPHeaderSASL)
	if !errors.Is(err, ErrInvalidAMQPProtocolHeader) {
		t.Fatalf("err = %v, want ErrInvalidAMQPProtocolHeader", err)
	}
	if !bytes.Equal(badRW.Bytes(), AMQPHeaderBare[:]) {
		t.Fatalf("fallback preferred header %x, want Bare", badRW.Bytes())
	}
}

func TestAMQPFrameEncodeDecodeAndBounds(t *testing.T) {
	// Heartbeat
	var hb bytes.Buffer
	if err := WriteAMQPHeartbeat(&hb); err != nil {
		t.Fatalf("WriteAMQPHeartbeat err: %v", err)
	}
	if hb.Len() != 8 {
		t.Fatalf("heartbeat len = %d, want 8", hb.Len())
	}
	f, err := ReadAMQPFrame(&hb, 0)
	if err != nil {
		t.Fatalf("ReadAMQPFrame(hb) err: %v", err)
	}
	if !f.IsHeartbeat() {
		t.Fatalf("expected IsHeartbeat() == true")
	}

	// Normal AMQP frame with extended header
	orig := &AMQPFrame{
		Type:           AMQPFrameTypeAMQP,
		Channel:        7,
		ExtendedHeader: []byte{1, 2, 3, 4},
		Payload:        []byte("performative-payload"),
	}
	var buf bytes.Buffer
	if err := WriteAMQPFrame(&buf, orig); err != nil {
		t.Fatalf("WriteAMQPFrame err: %v", err)
	}
	dec, err := ReadAMQPFrame(&buf, 1024)
	if err != nil {
		t.Fatalf("ReadAMQPFrame err: %v", err)
	}
	if dec.Type != orig.Type || dec.Channel != orig.Channel || !bytes.Equal(dec.ExtendedHeader, orig.ExtendedHeader) || !bytes.Equal(dec.Payload, orig.Payload) {
		t.Fatalf("decoded frame mismatch: got %+v, want %+v", dec, orig)
	}

	// Bounds checks
	badCases := []struct {
		name string
		raw  [8]byte
		want error
	}{
		{"size_lt_8", [8]byte{0, 0, 0, 4, 2, 0, 0, 0}, ErrInvalidAMQPFrame},
		{"doff_lt_2", [8]byte{0, 0, 0, 8, 1, 0, 0, 0}, ErrInvalidAMQPFrame},
		{"doff_gt_size", [8]byte{0, 0, 0, 8, 3, 0, 0, 0}, ErrInvalidAMQPFrame},
		{"sasl_nonzero_channel", [8]byte{0, 0, 0, 8, 2, 1, 0, 1}, ErrInvalidAMQPFrame},
		{"exceeds_max", [8]byte{0, 0, 1, 0, 2, 0, 0, 0}, ErrAMQPFrameTooLarge},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ReadAMQPFrame(bytes.NewReader(tc.raw[:]), 64)
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestAMQPWebSocketAndCasingConstants(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "https://ns.servicebus.windows.net/$servicebus/websocket", nil)
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Sec-WebSocket-Protocol", "AMQPWSB10")
	if !IsAMQPWebSocketUpgrade(req) {
		t.Fatalf("expected IsAMQPWebSocketUpgrade == true")
	}

	// RFC 6455 official Sec-WebSocket-Accept test vector
	if got := AcceptAMQPWebSocketKey("dGhlIHNhbXBsZSBub25jZQ=="); got != "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=" {
		t.Fatalf("AcceptAMQPWebSocketKey = %q, want RFC 6455 vector", got)
	}

	// Verify Service Bus camelCase vs Event Hubs / $cbs kebab-case property keys.
	cbsProps := AMQPCBSResponse{StatusCode: 202, StatusDescription: "Accepted"}.ApplicationProperties()
	if cbsProps["status-code"] != int32(202) || cbsProps["status-description"] != "Accepted" {
		t.Errorf("unexpected $cbs props: %+v", cbsProps)
	}
	sbProps := AMQPManagementResponse{StatusCode: 200, StatusDescription: "OK", ServiceBusCasing: true}.ApplicationProperties()
	if sbProps["statusCode"] != int32(200) || sbProps["statusDescription"] != "OK" {
		t.Errorf("unexpected Service Bus $management props: %+v", sbProps)
	}
	ehProps := AMQPManagementResponse{StatusCode: 200, StatusDescription: "OK", ServiceBusCasing: false}.ApplicationProperties()
	if ehProps["status-code"] != int32(200) || ehProps["status-description"] != "OK" {
		t.Errorf("unexpected Event Hubs $management props: %+v", ehProps)
	}
}

func TestAMQPBatch0x80013700RoundTripAndLeadingSection(t *testing.T) {
	largeMsg := bytes.Repeat([]byte("X"), 512) // exercises vbin32
	msgs := [][]byte{
		[]byte("msg-1"),
		largeMsg,
		[]byte("msg-3"),
	}
	encoded, err := EncodeAMQPBatch(msgs)
	if err != nil {
		t.Fatalf("EncodeAMQPBatch err: %v", err)
	}

	// Prepend an outer AMQP MessageAnnotations (0x72) section with an empty map (0xc1, 0x01, 0x00)
	// to verify leading sections are skipped cleanly.
	withHeader := append([]byte{0x00, 0x53, 0x72, 0xc1, 0x01, 0x00}, encoded...)

	decoded, err := DecodeAMQPBatch(withHeader, 0)
	if err != nil {
		t.Fatalf("DecodeAMQPBatch err: %v", err)
	}
	if len(decoded) != len(msgs) {
		t.Fatalf("decoded count = %d, want %d", len(decoded), len(msgs))
	}
	for i := range msgs {
		if !bytes.Equal(decoded[i], msgs[i]) {
			t.Errorf("batch msg[%d] mismatch", i)
		}
	}
}

func TestDotNetGUIDLockTokenMixedEndian(t *testing.T) {
	const uuidStr = "01020304-0506-0708-090a-0b0c0d0e0f10"
	const wantDotNetHex = "0403020106050807090a0b0c0d0e0f10"
	const wantRFC4122Hex = "0102030405060708090a0b0c0d0e0f10"

	dotNetBytes, err := ParseDotNetGUID(uuidStr)
	if err != nil {
		t.Fatalf("ParseDotNetGUID err: %v", err)
	}
	if gotHex := hex.EncodeToString(dotNetBytes[:]); gotHex != wantDotNetHex {
		t.Fatalf("ParseDotNetGUID wire bytes = %s, want %s", gotHex, wantDotNetHex)
	}
	if gotStr := FormatDotNetGUID(dotNetBytes); gotStr != uuidStr {
		t.Fatalf("FormatDotNetGUID = %q, want %q", gotStr, uuidStr)
	}

	rfc := DotNetGUIDBytesToUUID(dotNetBytes)
	if gotRFC := hex.EncodeToString(rfc[:]); gotRFC != wantRFC4122Hex {
		t.Fatalf("DotNetGUIDBytesToUUID = %s, want %s", gotRFC, wantRFC4122Hex)
	}
	if UUIDToDotNetGUIDBytes(rfc) != dotNetBytes {
		t.Fatalf("UUIDToDotNetGUIDBytes is not inverse of DotNetGUIDBytesToUUID")
	}

	// Braced GUID form
	braced, err := ParseDotNetGUID("{" + uuidStr + "}")
	if err != nil || braced != dotNetBytes {
		t.Fatalf("braced ParseDotNetGUID failed: %v", err)
	}
	if _, err := ParseDotNetGUID("not-a-guid"); !errors.Is(err, ErrInvalidDotNetGUID) {
		t.Fatalf("invalid guid err = %v, want ErrInvalidDotNetGUID", err)
	}
}

func FuzzReadAMQPFrame(f *testing.F) {
	var hb [8]byte
	binary.BigEndian.PutUint32(hb[0:4], 8)
	hb[4] = 2
	f.Add(hb[:])
	f.Add([]byte{0, 0, 0, 12, 2, 0, 0, 1, 'a', 'b', 'c', 'd'})

	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = ReadAMQPFrame(bytes.NewReader(data), 1<<20)
	})
}

func FuzzDecodeAMQPBatch(f *testing.F) {
	b, _ := EncodeAMQPBatch([][]byte{[]byte("a"), []byte("bc")})
	f.Add(b)
	f.Add([]byte{0x00, 0x53, 0x75, 0xa0, 0x02, 'h', 'i'})

	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = DecodeAMQPBatch(data, 1<<20)
	})
}
