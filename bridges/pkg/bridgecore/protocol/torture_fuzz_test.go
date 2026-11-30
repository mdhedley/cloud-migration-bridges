package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/fxamacker/cbor/v2"
)

// chunkSplittingReader yields deterministic small read sizes (e.g. 1, 2, 3, 5, 7
// bytes per Read) to split framing boundaries across Read() calls.
type chunkSplittingReader struct {
	data    []byte
	pos     int
	pattern []int
	idx     int
}

func newChunkSplittingReader(data []byte) *chunkSplittingReader {
	return &chunkSplittingReader{
		data:    data,
		pattern: []int{1, 2, 3, 5, 7},
	}
}

func (r *chunkSplittingReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	step := r.pattern[r.idx%len(r.pattern)]
	r.idx++
	if step > len(p) {
		step = len(p)
	}
	if rem := len(r.data) - r.pos; step > rem {
		step = rem
	}
	n := copy(p[:step], r.data[r.pos:r.pos+step])
	r.pos += n
	return n, nil
}

func buildCBORArrayBomb(n uint64) []byte {
	var b [9]byte
	b[0] = (4 << 5) | 27
	binary.BigEndian.PutUint64(b[1:], n)
	return b[:]
}

func buildCBORMapBomb(n uint64) []byte {
	var b [9]byte
	b[0] = (5 << 5) | 27
	binary.BigEndian.PutUint64(b[1:], n)
	return b[:]
}

func buildCBORNestedArray(depth int) []byte {
	out := make([]byte, depth+1)
	for i := 0; i < depth; i++ {
		out[i] = 0x81 // 1-element array
	}
	out[depth] = 0x00 // uint 0
	return out
}

func buildCBORNestedMap(depth int) []byte {
	out := make([]byte, 0, depth*3+1)
	for i := 0; i < depth; i++ {
		out = append(out, 0xa1, 0x61, 'k') // 1-pair map {"k": ...}
	}
	out = append(out, 0x00)
	return out
}

func cborAnyEqual(a, b any) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	switch va := a.(type) {
	case float32:
		vb, ok := b.(float32)
		if !ok {
			return false
		}
		if math.IsNaN(float64(va)) && math.IsNaN(float64(vb)) {
			return true
		}
		return va == vb
	case float64:
		vb, ok := b.(float64)
		if !ok {
			return false
		}
		if math.IsNaN(va) && math.IsNaN(vb) {
			return true
		}
		return va == vb
	case time.Time:
		vb, ok := b.(time.Time)
		if !ok {
			return false
		}
		return va.Equal(vb)
	case []any:
		vb, ok := b.([]any)
		if !ok || len(va) != len(vb) {
			return false
		}
		for i := range va {
			if !cborAnyEqual(va[i], vb[i]) {
				return false
			}
		}
		return true
	case map[any]any:
		vb, ok := b.(map[any]any)
		if !ok || len(va) != len(vb) {
			return false
		}
		for k, valA := range va {
			valB, exists := vb[k]
			if !exists {
				// Float NaN keys or non-identical key values.
				matched := false
				for kb, v2 := range vb {
					if cborAnyEqual(k, kb) && cborAnyEqual(valA, v2) {
						matched = true
						break
					}
				}
				if !matched {
					return false
				}
				continue
			}
			if !cborAnyEqual(valA, valB) {
				return false
			}
		}
		return true
	case cbor.Tag:
		vb, ok := b.(cbor.Tag)
		if !ok || va.Number != vb.Number {
			return false
		}
		return cborAnyEqual(va.Content, vb.Content)
	default:
		return reflect.DeepEqual(a, b)
	}
}

func assertCBORRejectedBounded(t *testing.T, mode CBORMode, label string, payload []byte) {
	t.Helper()
	var dst any
	if err := UnmarshalCBOR(mode, payload, &dst); err == nil {
		t.Fatalf("%s (mode=%d): expected error, got nil", label, mode)
	}

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	start := time.Now()
	err := UnmarshalCBOR(mode, payload, &dst)
	elapsed := time.Since(start)
	runtime.ReadMemStats(&after)

	if err == nil {
		t.Fatalf("%s (mode=%d): expected error on measured run", label, mode)
	}
	allocDelta := after.TotalAlloc - before.TotalAlloc
	if allocDelta >= 8<<20 {
		t.Fatalf("%s (mode=%d): allocated %d bytes (>= 8 MiB limit)", label, mode, allocDelta)
	}
	if elapsed >= 5*time.Millisecond {
		// Retry once in case an unrelated GC cycle occurred during the single call.
		start2 := time.Now()
		_ = UnmarshalCBOR(mode, payload, &dst)
		elapsed2 := time.Since(start2)
		if elapsed2 >= 5*time.Millisecond {
			t.Fatalf("%s (mode=%d): rejection took %v (>= 5ms limit)", label, mode, elapsed2)
		}
	}
}

func TestCBORDualModeBoundsAndRoundTrip(t *testing.T) {
	// 1. Allocation-bomb & depth-bomb guards in BOTH CBOR modes (< 5ms, < 8 MiB).
	bombCases := []struct {
		name    string
		payload []byte
	}{
		{"array_1shl20_plus_1_9byte", buildCBORArrayBomb((1 << 20) + 1)},
		{"array_max_uint64_9byte", buildCBORArrayBomb(math.MaxUint64)},
		{"map_1shl20_plus_1_9byte", buildCBORMapBomb((1 << 20) + 1)},
		{"map_max_uint64_9byte", buildCBORMapBomb(math.MaxUint64)},
		{"nested_array_65", buildCBORNestedArray(65)},
		{"nested_map_65", buildCBORNestedMap(65)},
		{"nested_tag1_65", append(bytes.Repeat([]byte{0xc1}, 65), 0x00)},
		{
			"array_over_1shl20_with_backing_bytes",
			func() []byte {
				// 5-byte array header declaring (1<<20)+1 followed by (1<<20)+1 zero items.
				b := make([]byte, 5+(1<<20)+1)
				b[0] = (4 << 5) | 26
				binary.BigEndian.PutUint32(b[1:5], (1<<20)+1)
				return b
			}(),
		},
	}

	for _, mode := range []CBORMode{CBORModeSmithyRPCv2, CBORModeAWS11} {
		for _, tc := range bombCases {
			t.Run(fmt.Sprintf("mode%d/%s", mode, tc.name), func(t *testing.T) {
				assertCBORRejectedBounded(t, mode, tc.name, tc.payload)
			})
		}
	}

	// 2. Idempotent MarshalCBOR / UnmarshalCBOR round-trip in both modes.
	ts := time.Date(2026, 11, 30, 10, 0, 0, 123_000_000, time.UTC)
	sample := map[string]any{
		"str":   "hello-cbor",
		"bytes": []byte{0xde, 0xad, 0xbe, 0xef},
		"int":   int64(-42),
		"uint":  uint64(1 << 40),
		"arr":   []any{"a", uint64(1), true, nil},
		"ts":    ts,
	}
	for _, mode := range []CBORMode{CBORModeSmithyRPCv2, CBORModeAWS11} {
		raw, err := MarshalCBOR(mode, sample)
		if err != nil {
			t.Fatalf("MarshalCBOR(mode=%d): %v", mode, err)
		}
		var dst1, dst2 any
		if err := UnmarshalCBOR(mode, raw, &dst1); err != nil {
			t.Fatalf("UnmarshalCBOR 1 (mode=%d): %v", mode, err)
		}
		re, err := MarshalCBOR(mode, dst1)
		if err != nil {
			t.Fatalf("MarshalCBOR re-encode (mode=%d): %v", mode, err)
		}
		if err := UnmarshalCBOR(mode, re, &dst2); err != nil {
			t.Fatalf("UnmarshalCBOR 2 (mode=%d): %v", mode, err)
		}
		if !cborAnyEqual(dst1, dst2) {
			t.Fatalf("mode=%d round-trip mismatch: %#v vs %#v", mode, dst1, dst2)
		}
	}
}

func FuzzCBORDualMode(f *testing.F) {
	sample := sampleCBORRecord{
		Data:                        []byte{0xde, 0xad, 0xbe, 0xef},
		ApproximateArrivalTimestamp: time.Date(2026, 11, 27, 21, 0, 0, 250_000_000, time.UTC),
		PartitionKey:                "pk",
	}
	for _, mode := range []CBORMode{CBORModeSmithyRPCv2, CBORModeAWS11} {
		if b, err := MarshalCBOR(mode, sample); err == nil {
			f.Add(b)
		}
	}
	f.Add(buildCBORArrayBomb((1 << 20) + 1))
	f.Add(buildCBORArrayBomb(math.MaxUint64))
	f.Add(buildCBORMapBomb((1 << 20) + 1))
	f.Add(buildCBORNestedArray(65))
	f.Add(buildCBORNestedMap(65))
	f.Add(append(bytes.Repeat([]byte{0xc1}, 65), 0x00))
	f.Add([]byte{0xc1, 0x00})
	f.Add([]byte{0xc1, 0x20})

	f.Fuzz(func(t *testing.T, data []byte) {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("panic in CBOR dual-mode fuzz: %v", r)
			}
		}()

		for _, mode := range []CBORMode{CBORModeSmithyRPCv2, CBORModeAWS11} {
			var dst any
			start := time.Now()
			err := UnmarshalCBOR(mode, data, &dst)
			elapsed := time.Since(start)

			// Any small bomb input (< 64 KiB) must finish well under 5ms.
			if len(data) <= 64*1024 && elapsed >= 5*time.Millisecond {
				start2 := time.Now()
				_ = UnmarshalCBOR(mode, data, &dst)
				if elapsed2 := time.Since(start2); elapsed2 >= 5*time.Millisecond {
					t.Fatalf("mode=%d UnmarshalCBOR took %v (>= 5ms) on %d-byte input", mode, elapsed2, len(data))
				}
			}

			if err == nil {
				re1, merr := MarshalCBOR(mode, dst)
				if merr == nil {
					var dst2 any
					if err2 := UnmarshalCBOR(mode, re1, &dst2); err2 != nil {
						t.Fatalf("mode=%d round-trip UnmarshalCBOR failed after MarshalCBOR: %v", mode, err2)
					}
					re2, merr2 := MarshalCBOR(mode, dst2)
					if merr2 != nil {
						t.Fatalf("mode=%d second MarshalCBOR failed: %v", mode, merr2)
					}
					var dst3 any
					if err3 := UnmarshalCBOR(mode, re2, &dst3); err3 != nil {
						t.Fatalf("mode=%d third UnmarshalCBOR failed: %v", mode, err3)
					}
					if !cborAnyEqual(dst2, dst3) {
						t.Fatalf("mode=%d MarshalCBOR not idempotent: %#v vs %#v", mode, dst2, dst3)
					}
				}
			}
		}

		// Explicit bomb mutation on fuzzed data: > 1<<20 element header and > 64 depth.
		if len(data) > 0 {
			var bomb []byte
			if data[0]&1 == 0 {
				bomb = buildCBORArrayBomb(uint64(1<<20) + 1 + uint64(data[0]))
			} else {
				bomb = buildCBORMapBomb(uint64(1<<20) + 1 + uint64(data[0]))
			}
			for _, mode := range []CBORMode{CBORModeSmithyRPCv2, CBORModeAWS11} {
				var dst any
				if err := UnmarshalCBOR(mode, bomb, &dst); err == nil {
					t.Fatalf("mode=%d accepted > 1<<20 element CBOR bomb", mode)
				}
			}
		}
	})
}

func makeEventStreamPrelude(totalLen, headersLen uint32) []byte {
	var p [12]byte
	binary.BigEndian.PutUint32(p[0:4], totalLen)
	binary.BigEndian.PutUint32(p[4:8], headersLen)
	binary.BigEndian.PutUint32(p[8:12], crc32.ChecksumIEEE(p[0:8]))
	return p[:]
}

func TestEventStreamFramingBoundsAndCRC(t *testing.T) {
	if EventStreamDefaultMaxFrameSize != 16*1024*1024 {
		t.Fatalf("EventStreamDefaultMaxFrameSize = %d, want %d (16 MiB)", EventStreamDefaultMaxFrameSize, 16*1024*1024)
	}

	// 1. Default max frame size strictly rejects > 16 MiB before large allocation.
	oversized := makeEventStreamPrelude((16<<20)+1, 0)
	if _, err := DecodeEventStreamMessage(bytes.NewReader(oversized), 0); !errors.Is(err, ErrEventStreamFrameTooLarge) {
		t.Fatalf("total_length=(16MiB+1) err = %v, want ErrEventStreamFrameTooLarge", err)
	}

	// 2. Header length > 128 KiB rejected.
	badHdrs := makeEventStreamPrelude(200*1024, EventStreamMaxHeadersSize+1)
	if _, err := DecodeEventStreamMessage(bytes.NewReader(badHdrs), 0); !errors.Is(err, ErrEventStreamInvalid) {
		t.Fatalf("headers_length > 128KiB err = %v, want ErrEventStreamInvalid", err)
	}

	// 3. Header length > total_length - 16 rejected.
	hdrExceedsTotal := makeEventStreamPrelude(32, 17)
	if _, err := DecodeEventStreamMessage(bytes.NewReader(hdrExceedsTotal), 0); !errors.Is(err, ErrEventStreamInvalid) {
		t.Fatalf("headers_length > total_length-16 err = %v, want ErrEventStreamInvalid", err)
	}

	// 4. Total length < 16 rejected.
	tooSmall := makeEventStreamPrelude(15, 0)
	if _, err := DecodeEventStreamMessage(bytes.NewReader(tooSmall), 0); !errors.Is(err, ErrEventStreamInvalid) {
		t.Fatalf("total_length=15 err = %v, want ErrEventStreamInvalid", err)
	}

	// 5. Truncated 16 MiB frame with valid prelude CRC must NOT allocate 16 MiB.
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	trunc16M := append(makeEventStreamPrelude(16<<20, 0), []byte("short")...)
	_, err := DecodeEventStreamMessage(bytes.NewReader(trunc16M), 0)
	runtime.ReadMemStats(&after)
	if !errors.Is(err, ErrEventStreamInvalid) {
		t.Fatalf("truncated 16MiB err = %v, want ErrEventStreamInvalid", err)
	}
	if delta := after.TotalAlloc - before.TotalAlloc; delta >= 1<<20 {
		t.Fatalf("truncated 16MiB frame allocated %d bytes (>= 1 MiB)", delta)
	}

	// 6. Strict prelude CRC & message CRC rejection.
	var valid bytes.Buffer
	if err := EncodeEventStreamMessage(&valid, NewEventMessage("Tick", "application/json", []byte(`{"n":1}`))); err != nil {
		t.Fatal(err)
	}
	raw := valid.Bytes()
	for i := 0; i < 12; i++ {
		mut := append([]byte(nil), raw...)
		mut[i] ^= 0x01
		if _, err := DecodeEventStreamMessage(bytes.NewReader(mut), 16<<20); !errors.Is(err, ErrEventStreamPreludeCRC) {
			t.Fatalf("prelude byte %d flip err = %v, want ErrEventStreamPreludeCRC", i, err)
		}
	}
	for i := 12; i < len(raw); i++ {
		mut := append([]byte(nil), raw...)
		mut[i] ^= 0x01
		if _, err := DecodeEventStreamMessage(bytes.NewReader(mut), 16<<20); !errors.Is(err, ErrEventStreamMessageCRC) {
			t.Fatalf("body/trailer byte %d flip err = %v, want ErrEventStreamMessageCRC", i, err)
		}
	}
}

func FuzzEventStreamFraming(f *testing.F) {
	var b1, b2, b3 bytes.Buffer
	_ = EncodeEventStreamMessage(&b1, NewEventMessage("SubscribeToShardEvent", "application/json", []byte(`{"ok":true}`)))
	_ = EncodeEventStreamMessage(&b2, NewExceptionMessage("InternalFailure", "application/json", []byte(`{}`)))
	_ = EncodeEventStreamMessage(&b3, NewErrorMessage("ThrottlingException", "slow down"))
	f.Add(b1.Bytes())
	f.Add(b2.Bytes())
	f.Add(b3.Bytes())
	f.Add(makeEventStreamPrelude(16, 0))
	f.Add(makeEventStreamPrelude((16<<20)+1, 0))
	f.Add(makeEventStreamPrelude(200*1024, EventStreamMaxHeadersSize+1))

	f.Fuzz(func(t *testing.T, data []byte) {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("panic in EventStream fuzz: %v", r)
			}
		}()

		msg, err := DecodeEventStreamMessage(bytes.NewReader(data), 16<<20)
		if err == nil {
			var re bytes.Buffer
			if eerr := EncodeEventStreamMessage(&re, msg); eerr != nil {
				t.Fatalf("re-encode valid decoded EventStreamMessage failed: %v", eerr)
			}
			msg2, derr := DecodeEventStreamMessage(bytes.NewReader(re.Bytes()), 16<<20)
			if derr != nil {
				t.Fatalf("re-decode EventStreamMessage failed: %v", derr)
			}
			if !bytes.Equal(msg.Payload, msg2.Payload) || len(msg.Headers) != len(msg2.Headers) {
				t.Fatalf("EventStream round-trip mismatch")
			}

			// Mutate prelude -> MUST fail with ErrEventStreamPreludeCRC.
			mutP := append([]byte(nil), re.Bytes()...)
			mutP[0] ^= 0x80
			if _, perr := DecodeEventStreamMessage(bytes.NewReader(mutP), 16<<20); !errors.Is(perr, ErrEventStreamPreludeCRC) {
				t.Fatalf("prelude tamper err = %v, want ErrEventStreamPreludeCRC", perr)
			}

			// Mutate message CRC -> MUST fail with ErrEventStreamMessageCRC.
			mutM := append([]byte(nil), re.Bytes()...)
			mutM[len(mutM)-1] ^= 0x01
			if _, merr := DecodeEventStreamMessage(bytes.NewReader(mutM), 16<<20); !errors.Is(merr, ErrEventStreamMessageCRC) {
				t.Fatalf("message CRC tamper err = %v, want ErrEventStreamMessageCRC", merr)
			}
		}

		// Verify 12+ byte mutated prelude with wrong CRC always returns ErrEventStreamPreludeCRC.
		if len(data) >= 12 {
			totalLen := binary.BigEndian.Uint32(data[0:4])
			headersLen := binary.BigEndian.Uint32(data[4:8])
			gotCRC := binary.BigEndian.Uint32(data[8:12])
			wantCRC := crc32.ChecksumIEEE(data[0:8])
			if gotCRC != wantCRC && !errors.Is(err, ErrEventStreamPreludeCRC) {
				t.Fatalf("mismatched prelude CRC returned %v, want ErrEventStreamPreludeCRC", err)
			}
			if gotCRC == wantCRC && totalLen > 16<<20 && !errors.Is(err, ErrEventStreamFrameTooLarge) && totalLen >= EventStreamMinFrameSize {
				t.Fatalf("totalLen=%d > 16MiB returned %v, want ErrEventStreamFrameTooLarge", totalLen, err)
			}
			if gotCRC == wantCRC && totalLen >= EventStreamMinFrameSize && totalLen <= 16<<20 &&
				(headersLen > EventStreamMaxHeadersSize || headersLen > totalLen-EventStreamMinFrameSize) &&
				!errors.Is(err, ErrEventStreamInvalid) {
				t.Fatalf("invalid headersLen=%d (total=%d) returned %v, want ErrEventStreamInvalid", headersLen, totalLen, err)
			}
		}
	})
}

func TestAWSChunkedSplitReadsDeterministic(t *testing.T) {
	payload := bytes.Repeat([]byte("chunk-boundary-0123456789abcdef-"), 128) // 4096 bytes
	chunks := [][]byte{
		payload[:17],
		payload[17:513],
		payload[513:2049],
		payload[2049:],
	}
	trailers := map[string]string{
		"x-amz-checksum-crc32":    ChecksumCRC32Base64(payload),
		"x-amz-checksum-crc32c":   ChecksumCRC32CBase64(payload),
		"x-amz-checksum-sha256":   ChecksumSHA256Base64(payload),
		"x-amz-trailer-signature": strings.Repeat("c", 64),
	}

	// 1. Valid signed stream read through 1, 2, 3, 5, 7 byte splitting reader & small dst buffer.
	wire := buildChunkedStream(chunks, true, trailers)
	dec := NewAWSChunkedDecoder(newChunkSplittingReader(wire), AWSChunkedOptions{
		ExpectedDecodedLength:  int64(len(payload)),
		RequireChunkSignatures: true,
		ExpectedTrailers: []string{
			"x-amz-checksum-crc32",
			"x-amz-checksum-crc32c",
			"x-amz-checksum-sha256",
		},
		VerifyTrailerChecksum: true,
	})
	var out bytes.Buffer
	smallBuf := make([]byte, 3)
	for {
		n, err := dec.Read(smallBuf)
		if n > 0 {
			out.Write(smallBuf[:n])
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("split read failed: %v", err)
		}
	}
	if !bytes.Equal(out.Bytes(), payload) {
		t.Fatalf("reassembled len=%d, want %d", out.Len(), len(payload))
	}

	// 2. Typed errors through split reader.
	t.Run("typed_errors_split_reads", func(t *testing.T) {
		// ErrInvalidAWSChunked (bare LF)
		badSyntax := []byte("5\nhello\r\n0\r\n\r\n")
		d1 := NewAWSChunkedDecoder(newChunkSplittingReader(badSyntax), AWSChunkedOptions{ExpectedDecodedLength: -1})
		if _, err := io.ReadAll(d1); !errors.Is(err, ErrInvalidAWSChunked) {
			t.Fatalf("err = %v, want ErrInvalidAWSChunked", err)
		}

		// ErrDecodedLengthMismatch
		validShort := buildChunkedStream([][]byte{[]byte("abcde")}, false, nil)
		d2 := NewAWSChunkedDecoder(newChunkSplittingReader(validShort), AWSChunkedOptions{ExpectedDecodedLength: 6})
		if _, err := io.ReadAll(d2); !errors.Is(err, ErrDecodedLengthMismatch) {
			t.Fatalf("err = %v, want ErrDecodedLengthMismatch", err)
		}

		// ErrChecksumMismatch
		badCRC := buildChunkedStream([][]byte{[]byte("abcde")}, false, map[string]string{
			"x-amz-checksum-crc32": "AAAAAA==",
		})
		d3 := NewAWSChunkedDecoder(newChunkSplittingReader(badCRC), AWSChunkedOptions{
			ExpectedDecodedLength: 5,
			ExpectedTrailers:      []string{"x-amz-checksum-crc32"},
			VerifyTrailerChecksum: true,
		})
		if _, err := io.ReadAll(d3); !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("err = %v, want ErrChecksumMismatch", err)
		}

		// ErrMissingExpectedTrailer
		noTrailer := buildChunkedStream([][]byte{[]byte("abcde")}, false, nil)
		d4 := NewAWSChunkedDecoder(newChunkSplittingReader(noTrailer), AWSChunkedOptions{
			ExpectedDecodedLength: 5,
			ExpectedTrailers:      []string{"x-amz-checksum-sha256"},
			VerifyTrailerChecksum: true,
		})
		if _, err := io.ReadAll(d4); !errors.Is(err, ErrMissingExpectedTrailer) {
			t.Fatalf("err = %v, want ErrMissingExpectedTrailer", err)
		}
	})
}

func FuzzAWSChunkedSplitReads(f *testing.F) {
	p1 := []byte("hello-split-aws-chunked")
	f.Add(p1)
	f.Add([]byte{})
	f.Add(bytes.Repeat([]byte("X"), 513))
	f.Add([]byte("5\r\nhello\r\n0\r\n\r\n"))

	f.Fuzz(func(t *testing.T, data []byte) {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("panic in AWSChunked split-read fuzz: %v", r)
			}
		}()

		// 1. Feed raw fuzzed bytes through 1,2,3,5,7 split reader: never panic, errors must be typed.
		rawDec := NewAWSChunkedDecoder(newChunkSplittingReader(data), AWSChunkedOptions{
			ExpectedDecodedLength: -1,
			VerifyTrailerChecksum: true,
			MaxChunkSize:          1 << 20,
		})
		if _, err := io.Copy(io.Discard, io.LimitReader(rawDec, 2<<20)); err != nil {
			if !errors.Is(err, ErrInvalidAWSChunked) &&
				!errors.Is(err, ErrDecodedLengthMismatch) &&
				!errors.Is(err, ErrChecksumMismatch) &&
				!errors.Is(err, ErrMissingExpectedTrailer) &&
				!errors.Is(err, ErrChunkSignatureRequired) {
				t.Fatalf("unexpected untyped error from raw split read: %v", err)
			}
		}

		// 2. Construct valid multi-chunk signed & unsigned streams from data, split-read, assert byte-identical.
		var chunks [][]byte
		if len(data) == 0 {
			chunks = nil
		} else {
			mid := len(data) / 2
			if mid > 0 {
				chunks = append(chunks, data[:mid])
			}
			if mid < len(data) {
				chunks = append(chunks, data[mid:])
			}
		}

		signedWire := buildChunkedStream(chunks, true, map[string]string{
			"x-amz-checksum-crc32":  ChecksumCRC32Base64(data),
			"x-amz-checksum-sha256": ChecksumSHA256Base64(data),
		})
		decValid := NewAWSChunkedDecoder(newChunkSplittingReader(signedWire), AWSChunkedOptions{
			ExpectedDecodedLength:  int64(len(data)),
			RequireChunkSignatures: true,
			ExpectedTrailers:       []string{"x-amz-checksum-crc32", "x-amz-checksum-sha256"},
			VerifyTrailerChecksum:  true,
		})
		got, err := io.ReadAll(decValid)
		if err != nil {
			t.Fatalf("valid split-read stream failed: %v", err)
		}
		if !bytes.Equal(got, data) {
			t.Fatalf("split-read decoded %d bytes, want %d", len(got), len(data))
		}

		// 3. Corrupted variants must return exact typed errors under split reads.
		// 3a. Wrong decoded length -> ErrDecodedLengthMismatch
		decBadLen := NewAWSChunkedDecoder(newChunkSplittingReader(signedWire), AWSChunkedOptions{
			ExpectedDecodedLength:  int64(len(data)) + 1,
			RequireChunkSignatures: true,
			ExpectedTrailers:       []string{"x-amz-checksum-crc32"},
			VerifyTrailerChecksum:  true,
		})
		if _, err := io.ReadAll(decBadLen); !errors.Is(err, ErrDecodedLengthMismatch) {
			t.Fatalf("wrong decoded length err = %v, want ErrDecodedLengthMismatch", err)
		}

		// 3b. Missing declared trailer -> ErrMissingExpectedTrailer
		decMissingTrailer := NewAWSChunkedDecoder(newChunkSplittingReader(signedWire), AWSChunkedOptions{
			ExpectedDecodedLength:  int64(len(data)),
			RequireChunkSignatures: true,
			ExpectedTrailers:       []string{"x-amz-checksum-crc32c"},
			VerifyTrailerChecksum:  true,
		})
		if _, err := io.ReadAll(decMissingTrailer); !errors.Is(err, ErrMissingExpectedTrailer) {
			t.Fatalf("missing expected trailer err = %v, want ErrMissingExpectedTrailer", err)
		}

		// 3c. Corrupted checksum trailer -> ErrChecksumMismatch
		badCRCWire := buildChunkedStream(chunks, false, map[string]string{
			"x-amz-checksum-crc32": "INVALIDCRC==",
		})
		decBadCRC := NewAWSChunkedDecoder(newChunkSplittingReader(badCRCWire), AWSChunkedOptions{
			ExpectedDecodedLength: int64(len(data)),
			ExpectedTrailers:      []string{"x-amz-checksum-crc32"},
			VerifyTrailerChecksum: true,
		})
		if _, err := io.ReadAll(decBadCRC); !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("bad checksum trailer err = %v, want ErrChecksumMismatch", err)
		}

		// 3d. Bare LF framing -> ErrInvalidAWSChunked
		badLFWire := bytes.ReplaceAll(badCRCWire, []byte("\r\n"), []byte("\n"))
		decBadLF := NewAWSChunkedDecoder(newChunkSplittingReader(badLFWire), AWSChunkedOptions{
			ExpectedDecodedLength: -1,
		})
		if _, err := io.ReadAll(decBadLF); !errors.Is(err, ErrInvalidAWSChunked) {
			t.Fatalf("bare LF err = %v, want ErrInvalidAWSChunked", err)
		}
	})
}
