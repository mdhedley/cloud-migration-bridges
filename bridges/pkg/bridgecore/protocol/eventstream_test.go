package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"testing"
	"time"
)

func TestEventStreamRoundTripAll10HeaderTypes(t *testing.T) {
	ts := time.Date(2026, 11, 27, 21, 30, 0, 123_000_000, time.UTC)
	u := [16]byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10}

	in := &EventStreamMessage{
		Headers: []EventStreamHeader{
			{Name: "b_true", Type: EventStreamBoolTrue, Value: true},
			{Name: "b_false", Type: EventStreamBoolFalse, Value: false},
			{Name: "h_byte", Type: EventStreamByte, Value: int8(-42)},
			{Name: "h_short", Type: EventStreamShort, Value: int16(-12345)},
			{Name: "h_int", Type: EventStreamInt, Value: int32(0x12345678)},
			{Name: "h_long", Type: EventStreamLong, Value: int64(-987654321012345)},
			{Name: "h_bytes", Type: EventStreamByteArray, Value: []byte{0xde, 0xad, 0xbe, 0xef}},
			{Name: "h_str", Type: EventStreamString, Value: "SubscribeToShardEvent"},
			{Name: "h_ts", Type: EventStreamTimestamp, Value: ts},
			{Name: "h_uuid", Type: EventStreamUUID, Value: u},
		},
		Payload: []byte(`{"Records":[{"Data":"aGVsbG8="}]}`),
	}

	var wire bytes.Buffer
	if err := EncodeEventStreamMessage(&wire, in); err != nil {
		t.Fatalf("EncodeEventStreamMessage err = %v", err)
	}

	out, err := DecodeEventStreamMessage(&wire, 0)
	if err != nil {
		t.Fatalf("DecodeEventStreamMessage err = %v", err)
	}

	if !bytes.Equal(out.Payload, in.Payload) {
		t.Fatalf("Payload mismatch: got %q, want %q", out.Payload, in.Payload)
	}
	if len(out.Headers) != len(in.Headers) {
		t.Fatalf("Header count = %d, want %d", len(out.Headers), len(in.Headers))
	}

	for i, wantH := range in.Headers {
		gotH := out.Headers[i]
		if gotH.Name != wantH.Name || gotH.Type != wantH.Type {
			t.Fatalf("header[%d] meta = (%q,%d), want (%q,%d)", i, gotH.Name, gotH.Type, wantH.Name, wantH.Type)
		}
		switch wantH.Type {
		case EventStreamByteArray:
			if !bytes.Equal(gotH.Value.([]byte), wantH.Value.([]byte)) {
				t.Errorf("header %q bytes mismatch", wantH.Name)
			}
		case EventStreamTimestamp:
			if !gotH.Value.(time.Time).Equal(wantH.Value.(time.Time)) {
				t.Errorf("header %q timestamp = %v, want %v", wantH.Name, gotH.Value, wantH.Value)
			}
		default:
			if gotH.Value != wantH.Value {
				t.Errorf("header %q = %#v, want %#v", wantH.Name, gotH.Value, wantH.Value)
			}
		}
	}
}

func TestEventStreamConstructorsAndErrors(t *testing.T) {
	ev := NewEventMessage("SubscribeToShardEvent", "application/json", []byte(`{"ok":true}`))
	var buf bytes.Buffer
	if err := EncodeEventStreamMessage(&buf, ev); err != nil {
		t.Fatalf("encode event: %v", err)
	}
	dec, err := DecodeEventStreamMessage(bytes.NewReader(buf.Bytes()), 0)
	if err != nil {
		t.Fatalf("decode event: %v", err)
	}
	if v, ok := dec.StringHeader(":event-type"); !ok || v != "SubscribeToShardEvent" {
		t.Fatalf(":event-type = (%q, %v)", v, ok)
	}

	// Exception and error constructors
	exc := NewExceptionMessage("ResourceNotFoundException", "application/json", []byte(`{}`))
	if v, ok := exc.StringHeader(":message-type"); !ok || v != "exception" {
		t.Fatalf("exception :message-type = (%q, %v)", v, ok)
	}
	errMsg := NewErrorMessage("InternalFailure", "boom")
	if v, ok := errMsg.StringHeader(":error-code"); !ok || v != "InternalFailure" {
		t.Fatalf("error :error-code = (%q, %v)", v, ok)
	}

	// Prelude CRC checked BEFORE payload allocation (bogus 4 GiB total length!)
	badPrelude := make([]byte, 12)
	binary.BigEndian.PutUint32(badPrelude[0:4], 0xffffffff)
	binary.BigEndian.PutUint32(badPrelude[4:8], 0)
	binary.BigEndian.PutUint32(badPrelude[8:12], 0xdeadbeef)
	_, err = DecodeEventStreamMessage(bytes.NewReader(badPrelude), 0)
	if !errors.Is(err, ErrEventStreamPreludeCRC) {
		t.Fatalf("bad prelude err = %v, want ErrEventStreamPreludeCRC", err)
	}

	// Valid prelude CRC but frame size exceeds maxFrameSize
	tooBig := make([]byte, 12)
	binary.BigEndian.PutUint32(tooBig[0:4], 2048)
	binary.BigEndian.PutUint32(tooBig[4:8], 0)
	binary.BigEndian.PutUint32(tooBig[8:12], crc32.ChecksumIEEE(tooBig[0:8]))
	_, err = DecodeEventStreamMessage(bytes.NewReader(tooBig), 1024)
	if !errors.Is(err, ErrEventStreamFrameTooLarge) {
		t.Fatalf("too large err = %v, want ErrEventStreamFrameTooLarge", err)
	}

	// Corrupt message CRC
	corrupt := append([]byte(nil), buf.Bytes()...)
	corrupt[len(corrupt)-1] ^= 0xff
	_, err = DecodeEventStreamMessage(bytes.NewReader(corrupt), 0)
	if !errors.Is(err, ErrEventStreamMessageCRC) {
		t.Fatalf("bad message CRC err = %v, want ErrEventStreamMessageCRC", err)
	}
}

func FuzzDecodeEventStream(f *testing.F) {
	var buf bytes.Buffer
	_ = EncodeEventStreamMessage(&buf, NewEventMessage("Ping", "application/json", []byte(`{}`)))
	f.Add(buf.Bytes())
	f.Add([]byte{0, 0, 0, 16, 0, 0, 0, 0})

	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = DecodeEventStreamMessage(bytes.NewReader(data), 1<<20)
	})
}
