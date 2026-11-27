package protocol

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/fxamacker/cbor/v2"
)

type sampleCBORRecord struct {
	Data                        []byte    `cbor:"Data"`
	ApproximateArrivalTimestamp time.Time `cbor:"ApproximateArrivalTimestamp"`
	PartitionKey                string    `cbor:"PartitionKey"`
}

func TestCBORSmithyRPCv2AndAWS11(t *testing.T) {
	ts := time.Date(2026, 11, 27, 21, 0, 0, 250_000_000, time.UTC)
	in := sampleCBORRecord{
		Data:                        []byte{0x01, 0x02, 0xff, 0xfe},
		ApproximateArrivalTimestamp: ts,
		PartitionKey:                "pk-1",
	}

	t.Run("smithy_rpc_v2_cbor_seconds", func(t *testing.T) {
		raw, err := MarshalCBOR(CBORModeSmithyRPCv2, in)
		if err != nil {
			t.Fatalf("MarshalCBOR err: %v", err)
		}
		var out sampleCBORRecord
		if err := UnmarshalCBOR(CBORModeSmithyRPCv2, raw, &out); err != nil {
			t.Fatalf("UnmarshalCBOR err: %v", err)
		}
		if !bytes.Equal(out.Data, in.Data) {
			t.Errorf("Data mismatch: got %x, want %x", out.Data, in.Data)
		}
		if out.PartitionKey != in.PartitionKey {
			t.Errorf("PartitionKey = %q, want %q", out.PartitionKey, in.PartitionKey)
		}
		if out.ApproximateArrivalTimestamp.Sub(ts).Abs() > time.Millisecond {
			t.Errorf("Timestamp = %v, want %v", out.ApproximateArrivalTimestamp, ts)
		}
	})

	t.Run("aws_cbor_1_1_millis_roundtrip", func(t *testing.T) {
		raw, err := MarshalCBOR(CBORModeAWS11, in)
		if err != nil {
			t.Fatalf("MarshalCBOR(AWS11) err: %v", err)
		}

		// Verify raw wire encoding actually uses CBOR Tag 1 with int64 Unix milliseconds!
		var generic map[string]cbor.RawMessage
		if err := cbor.Unmarshal(raw, &generic); err != nil {
			t.Fatalf("raw cbor decode err: %v", err)
		}
		var tag cbor.RawTag
		if err := cbor.Unmarshal(generic["ApproximateArrivalTimestamp"], &tag); err != nil {
			t.Fatalf("tag decode err: %v", err)
		}
		if tag.Number != 1 {
			t.Fatalf("Tag number = %d, want 1", tag.Number)
		}
		var ms int64
		if err := cbor.Unmarshal(tag.Content, &ms); err != nil {
			t.Fatalf("Tag 1 content not integer millis: %v", err)
		}
		if ms != ts.UnixMilli() {
			t.Fatalf("Tag 1 millis = %d, want %d", ms, ts.UnixMilli())
		}

		// Now unmarshal back via CBORModeAWS11 into Go struct with time.Time.
		var out sampleCBORRecord
		if err := UnmarshalCBOR(CBORModeAWS11, raw, &out); err != nil {
			t.Fatalf("UnmarshalCBOR(AWS11) err: %v", err)
		}
		if !bytes.Equal(out.Data, in.Data) {
			t.Errorf("Data mismatch")
		}
		if out.ApproximateArrivalTimestamp.UnixMilli() != ts.UnixMilli() {
			t.Errorf("decoded millis = %d, want %d", out.ApproximateArrivalTimestamp.UnixMilli(), ts.UnixMilli())
		}
	})

	t.Run("aws_cbor_1_1_accepts_float64_seconds_too", func(t *testing.T) {
		// Encode using Smithy float64 seconds and decode using AWS CBOR 1.1 mode.
		rawSec, err := MarshalCBOR(CBORModeSmithyRPCv2, in)
		if err != nil {
			t.Fatalf("MarshalCBOR err: %v", err)
		}
		var out sampleCBORRecord
		if err := UnmarshalCBOR(CBORModeAWS11, rawSec, &out); err != nil {
			t.Fatalf("UnmarshalCBOR(AWS11) on float64 seconds err: %v", err)
		}
		if out.ApproximateArrivalTimestamp.Sub(ts).Abs() > time.Millisecond {
			t.Errorf("decoded ts = %v, want %v", out.ApproximateArrivalTimestamp, ts)
		}
	})
}

func TestWriteCBORResponseAndError(t *testing.T) {
	rec := httptest.NewRecorder()
	if err := WriteCBORResponse(rec, CBORModeSmithyRPCv2, http.StatusOK, map[string]any{"Item": map[string]any{"pk": "v1"}}, true); err != nil {
		t.Fatalf("WriteCBORResponse err: %v", err)
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != ContentTypeCBOR {
		t.Errorf("Content-Type = %q, want %q", ct, ContentTypeCBOR)
	}
	if sp := rec.Header().Get("Smithy-Protocol"); sp != SmithyProtocolRPCv2CBOR {
		t.Errorf("Smithy-Protocol = %q, want %q", sp, SmithyProtocolRPCv2CBOR)
	}
	if rec.Header().Get("X-Amzn-RequestId") == "" {
		t.Errorf("missing X-Amzn-RequestId")
	}
	wantCRC := FormatAWSCrc32Header(CRC32IEEE(rec.Body.Bytes()))
	if gotCRC := rec.Header().Get("X-Amz-Crc32"); gotCRC != wantCRC {
		t.Errorf("X-Amz-Crc32 = %q, want %q", gotCRC, wantCRC)
	}

	// AWS CBOR 1.1 error
	errRec := httptest.NewRecorder()
	if err := WriteCBORError(errRec, CBORModeAWS11, http.StatusBadRequest, "ProvisionedThroughputExceededException", "slow down", CBORResponseOptions{}); err != nil {
		t.Fatalf("WriteCBORError err: %v", err)
	}
	if errRec.Header().Get("Content-Type") != ContentTypeAWSCBOR11 {
		t.Errorf("error Content-Type = %q", errRec.Header().Get("Content-Type"))
	}
	if errRec.Header().Get("Smithy-Protocol") != "" {
		t.Errorf("AWS CBOR 1.1 must not set Smithy-Protocol")
	}
	var decoded map[string]string
	if err := UnmarshalCBOR(CBORModeAWS11, errRec.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("decode error CBOR: %v", err)
	}
	if decoded["__type"] != "ProvisionedThroughputExceededException" || decoded["message"] != "slow down" {
		t.Errorf("decoded error = %+v", decoded)
	}
}

func TestCBORTag1DepthGuard(t *testing.T) {
	for _, n := range []int{200, 10_000} {
		payload := make([]byte, n+1)
		for i := 0; i < n; i++ {
			payload[i] = 0xc1 // CBOR Tag 1
		}
		payload[n] = 0x00 // uint 0

		var dst any
		err := UnmarshalCBOR(CBORModeAWS11, payload, &dst)
		if err == nil {
			t.Fatalf("UnmarshalCBOR(AWS11, %d nested 0xC1) succeeded, want nesting depth error", n)
		}
	}
}

func TestCBORAWS11NearEpochAndPre1970RoundTrip(t *testing.T) {
	cases := []struct {
		name string
		ts   time.Time
	}{
		{"epoch_zero", time.Unix(0, 0).UTC()},
		{"pre_1970_minus_1s", time.Date(1969, 12, 31, 23, 59, 59, 0, time.UTC)},
		{"pre_1970_minus_500ms", time.Date(1969, 12, 31, 23, 59, 59, 500_000_000, time.UTC)},
		{"near_epoch_plus_1d", time.Date(1970, 1, 2, 0, 0, 0, 0, time.UTC)},
		{"near_epoch_plus_123ms", time.Date(1970, 1, 1, 0, 0, 0, 123_000_000, time.UTC)},
		{"modern_2026_250ms", time.Date(2026, 11, 27, 21, 0, 0, 250_000_000, time.UTC)},
		{"modern_2026_123ms", time.Date(2026, 11, 27, 21, 0, 0, 123_000_000, time.UTC)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := sampleCBORRecord{
				Data:                        []byte("payload"),
				ApproximateArrivalTimestamp: tc.ts,
				PartitionKey:                tc.name,
			}
			raw, err := MarshalCBOR(CBORModeAWS11, in)
			if err != nil {
				t.Fatalf("MarshalCBOR(AWS11) err: %v", err)
			}
			var out sampleCBORRecord
			if err := UnmarshalCBOR(CBORModeAWS11, raw, &out); err != nil {
				t.Fatalf("UnmarshalCBOR(AWS11) err: %v", err)
			}
			if !out.ApproximateArrivalTimestamp.Equal(tc.ts) {
				t.Errorf("round-trip mismatch: got %v (%d ms), want %v (%d ms)",
					out.ApproximateArrivalTimestamp.UTC(), out.ApproximateArrivalTimestamp.UnixMilli(),
					tc.ts.UTC(), tc.ts.UnixMilli())
			}
			var generic map[string]any
			if err := UnmarshalCBOR(CBORModeAWS11, raw, &generic); err != nil {
				t.Fatalf("UnmarshalCBOR(AWS11) into map[string]any err: %v", err)
			}
			gotAnyTS, ok := generic["ApproximateArrivalTimestamp"].(time.Time)
			if !ok || !gotAnyTS.Equal(tc.ts) {
				t.Errorf("generic time.Time = (%T, %v), want %v", generic["ApproximateArrivalTimestamp"], gotAnyTS, tc.ts)
			}
		})
	}

	// Verify Tag 1 float64 seconds still decode accurately in CBORModeAWS11 (including pre-1970).
	t.Run("float64_seconds_pre_1970", func(t *testing.T) {
		want := time.Date(1969, 12, 31, 23, 59, 59, 500_000_000, time.UTC)
		rawSec, err := MarshalCBOR(CBORModeSmithyRPCv2, sampleCBORRecord{
			Data:                        []byte("x"),
			ApproximateArrivalTimestamp: want,
			PartitionKey:                "f64",
		})
		if err != nil {
			t.Fatalf("MarshalCBOR(Smithy) err: %v", err)
		}
		var out sampleCBORRecord
		if err := UnmarshalCBOR(CBORModeAWS11, rawSec, &out); err != nil {
			t.Fatalf("UnmarshalCBOR(AWS11) on float64 err: %v", err)
		}
		if out.ApproximateArrivalTimestamp.UnixMilli() != want.UnixMilli() {
			t.Errorf("float64 decode mismatch: got %v, want %v", out.ApproximateArrivalTimestamp.UTC(), want)
		}
	})
}

func FuzzUnmarshalCBOR(f *testing.F) {
	sample := sampleCBORRecord{
		Data:                        []byte{0xde, 0xad, 0xbe, 0xef},
		ApproximateArrivalTimestamp: time.Date(2026, 11, 27, 21, 0, 0, 250_000_000, time.UTC),
		PartitionKey:                "pk",
	}
	if b, err := MarshalCBOR(CBORModeSmithyRPCv2, sample); err == nil {
		f.Add(b)
	}
	if b, err := MarshalCBOR(CBORModeAWS11, sample); err == nil {
		f.Add(b)
	}
	f.Add(bytes.Repeat([]byte{0xc1}, 128))
	f.Add([]byte{0xc1, 0x00})
	f.Add([]byte{0xc1, 0x20})

	f.Fuzz(func(t *testing.T, data []byte) {
		var dst1 any
		_ = UnmarshalCBOR(CBORModeAWS11, data, &dst1)
		var dst2 any
		_ = UnmarshalCBOR(CBORModeSmithyRPCv2, data, &dst2)
	})
}
