package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/google/uuid"
)

const (
	// SmithyProtocolRPCv2CBOR is the mandatory header value for Smithy rpc-v2-cbor.
	SmithyProtocolRPCv2CBOR = "rpc-v2-cbor"
	// ContentTypeCBOR is the media type for Smithy rpc-v2-cbor.
	ContentTypeCBOR = "application/cbor"
	// ContentTypeAWSCBOR11 is the media type for legacy AWS CBOR 1.1 (Kinesis KPL/KCL).
	ContentTypeAWSCBOR11 = "application/x-amz-cbor-1.1"
)

// CBORMode selects between Smithy rpc-v2-cbor (Tag 1 epoch seconds) and legacy
// AWS CBOR 1.1 (Tag 1 epoch milliseconds / float64 seconds).
type CBORMode uint8

const (
	CBORModeSmithyRPCv2 CBORMode = iota
	CBORModeAWS11
)

// ContentType returns the wire Content-Type header value for mode.
func (m CBORMode) ContentType() string {
	if m == CBORModeAWS11 {
		return ContentTypeAWSCBOR11
	}
	return ContentTypeCBOR
}

var (
	cborEncMode cbor.EncMode
	cborDecMode cbor.DecMode
)

func init() {
	var err error
	cborEncMode, err = cbor.EncOptions{
		Time:    cbor.TimeUnixDynamic,
		TimeTag: cbor.EncTagRequired,
	}.EncMode()
	if err != nil {
		panic("protocol: failed to initialize cbor EncMode: " + err.Error())
	}

	cborDecMode, err = cbor.DecOptions{
		MaxNestedLevels:  64,
		MaxArrayElements: 1 << 20,
		MaxMapPairs:      1 << 20,
	}.DecMode()
	if err != nil {
		panic("protocol: failed to initialize cbor DecMode: " + err.Error())
	}
}

// MarshalCBOR encodes v into RFC 8949 CBOR using the timestamp conventions of mode:
//   - CBORModeSmithyRPCv2: Tag 1 epoch seconds (int64 or float64), raw bstr for []byte.
//   - CBORModeAWS11: Tag 1 epoch milliseconds (int64) for KPL/KCL compatibility, raw bstr for []byte.
func MarshalCBOR(mode CBORMode, v any) ([]byte, error) {
	raw, err := cborEncMode.Marshal(v)
	if err != nil {
		return nil, err
	}
	if mode == CBORModeAWS11 {
		return rewriteCBORTag1(raw, true)
	}
	return raw, nil
}

// UnmarshalCBOR decodes RFC 8949 CBOR data into dst using the timestamp conventions of mode:
//   - CBORModeSmithyRPCv2: Tag 1 integer/float is always Unix seconds.
//   - CBORModeAWS11: Tag 1 integers (major 0 and major 1) are always decoded as Unix milliseconds
//     (matching MarshalCBOR(CBORModeAWS11) and AWS Java SDK CBOR 1.1); Tag 1 floats remain Unix seconds.
func UnmarshalCBOR(mode CBORMode, data []byte, dst any) error {
	if mode == CBORModeAWS11 {
		normalized, err := rewriteCBORTag1(data, false)
		if err != nil {
			return err
		}
		data = normalized
	}
	return cborDecMode.Unmarshal(data, dst)
}

// CBORResponseOptions configures optional headers for WriteCBORResponse / WriteCBORError.
type CBORResponseOptions struct {
	IncludeCRC32 bool
	RequestID    string
	ExtraHeaders map[string]string
}

// WriteCBORResponse encodes v in the requested CBORMode and writes it with
// protocol-accurate Content-Type, optional smithy-protocol, x-amzn-RequestId,
// Content-Length, and optional x-amz-crc32 headers.
func WriteCBORResponse(w http.ResponseWriter, mode CBORMode, status int, v any, includeCRC32 bool) error {
	return WriteCBORResponseWithOptions(w, mode, status, v, CBORResponseOptions{IncludeCRC32: includeCRC32})
}

// WriteCBORResponseWithOptions encodes v in CBOR with full header controls.
func WriteCBORResponseWithOptions(w http.ResponseWriter, mode CBORMode, status int, v any, opts CBORResponseOptions) error {
	body, err := MarshalCBOR(mode, v)
	if err != nil {
		return err
	}
	reqID := opts.RequestID
	if reqID == "" {
		reqID = uuid.NewString()
	}
	h := w.Header()
	h.Set("Content-Type", mode.ContentType())
	if mode == CBORModeSmithyRPCv2 {
		h.Set("Smithy-Protocol", SmithyProtocolRPCv2CBOR)
	}
	h.Set("X-Amzn-RequestId", reqID)
	if opts.IncludeCRC32 {
		h.Set("X-Amz-Crc32", FormatAWSCrc32Header(CRC32IEEE(body)))
	}
	for k, val := range opts.ExtraHeaders {
		h.Set(k, val)
	}
	h.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	_, err = w.Write(body)
	return err
}

// WriteCBORError writes a CBOR-encoded AWS error envelope {"__type":..., "message":...}.
func WriteCBORError(w http.ResponseWriter, mode CBORMode, status int, errType, message string, opts CBORResponseOptions) error {
	payload := map[string]string{
		"__type":  errType,
		"message": message,
	}
	return WriteCBORResponseWithOptions(w, mode, status, payload, opts)
}

// rewriteCBORTag1 walks a valid RFC 8949 CBOR byte stream and converts CBOR Tag 1
// (epoch-based date/time) values:
//   - when toMillis == true: Tag 1 seconds (uint/nint/float64) -> Tag 1 int64 milliseconds.
//   - when toMillis == false: Tag 1 integers (millis) -> Tag 1 seconds (exact int64 when
//     divisible by 1000, float64 otherwise); Tag 1 floats remain Unix seconds.
func rewriteCBORTag1(src []byte, toMillis bool) ([]byte, error) {
	if len(src) == 0 {
		return src, nil
	}
	var dst bytes.Buffer
	initCap := len(src) + 16
	if initCap > 4096 {
		initCap = 4096
	}
	dst.Grow(initCap)
	pos := 0
	if err := walkCBORItem(src, &pos, &dst, toMillis, 0); err != nil {
		return nil, err
	}
	if pos < len(src) {
		dst.Write(src[pos:])
	}
	return dst.Bytes(), nil
}

func walkCBORItem(src []byte, pos *int, dst *bytes.Buffer, toMillis bool, depth int) error {
	if depth > 64 {
		return errors.New("protocol: cbor nesting depth exceeded")
	}
	if *pos >= len(src) {
		return errors.New("protocol: unexpected EOF in cbor stream")
	}

	start := *pos
	ib := src[*pos]
	major := ib >> 5
	ai := ib & 0x1f

	switch major {
	case 0, 1: // unsigned / negative int
		_, err := readCBORArg(src, pos)
		if err != nil {
			return err
		}
		dst.Write(src[start:*pos])
		return nil

	case 2, 3: // byte string / text string
		if ai == 31 {
			dst.WriteByte(ib)
			*pos++
			for {
				if *pos >= len(src) {
					return errors.New("protocol: unterminated indefinite cbor string")
				}
				if src[*pos] == 0xff {
					dst.WriteByte(0xff)
					*pos++
					return nil
				}
				if err := walkCBORItem(src, pos, dst, toMillis, depth+1); err != nil {
					return err
				}
			}
		}
		n, err := readCBORArg(src, pos)
		if err != nil {
			return err
		}
		if n > uint64(len(src)-*pos) {
			return errors.New("protocol: truncated cbor string")
		}
		*pos += int(n)
		dst.Write(src[start:*pos])
		return nil

	case 4: // array
		if ai == 31 {
			dst.WriteByte(ib)
			*pos++
			count := 0
			for {
				if *pos >= len(src) {
					return errors.New("protocol: unterminated indefinite cbor array")
				}
				if src[*pos] == 0xff {
					dst.WriteByte(0xff)
					*pos++
					return nil
				}
				count++
				if count > 1<<20 {
					return errors.New("protocol: cbor array element count exceeded")
				}
				if err := walkCBORItem(src, pos, dst, toMillis, depth+1); err != nil {
					return err
				}
			}
		}
		n, err := readCBORArg(src, pos)
		if err != nil {
			return err
		}
		if n > 1<<20 {
			return errors.New("protocol: cbor array element count exceeded")
		}
		dst.Write(src[start:*pos])
		for i := uint64(0); i < n; i++ {
			if err := walkCBORItem(src, pos, dst, toMillis, depth+1); err != nil {
				return err
			}
		}
		return nil

	case 5: // map
		if ai == 31 {
			dst.WriteByte(ib)
			*pos++
			count := 0
			for {
				if *pos >= len(src) {
					return errors.New("protocol: unterminated indefinite cbor map")
				}
				if src[*pos] == 0xff {
					dst.WriteByte(0xff)
					*pos++
					return nil
				}
				count++
				if count > 1<<20 {
					return errors.New("protocol: cbor map pair count exceeded")
				}
				if err := walkCBORItem(src, pos, dst, toMillis, depth+1); err != nil {
					return err
				}
				if err := walkCBORItem(src, pos, dst, toMillis, depth+1); err != nil {
					return err
				}
			}
		}
		n, err := readCBORArg(src, pos)
		if err != nil {
			return err
		}
		if n > 1<<20 {
			return errors.New("protocol: cbor map pair count exceeded")
		}
		dst.Write(src[start:*pos])
		for i := uint64(0); i < n; i++ {
			if err := walkCBORItem(src, pos, dst, toMillis, depth+1); err != nil {
				return err
			}
			if err := walkCBORItem(src, pos, dst, toMillis, depth+1); err != nil {
				return err
			}
		}
		return nil

	case 6: // semantic tag
		tagNum, err := readCBORArg(src, pos)
		if err != nil {
			return err
		}
		if tagNum != 1 {
			dst.Write(src[start:*pos])
			return walkCBORItem(src, pos, dst, toMillis, depth+1)
		}
		return rewriteSingleTag1(src, pos, dst, toMillis, depth+1)

	case 7: // simple / float
		_, err := readCBORSimpleOrFloat(src, pos)
		if err != nil {
			return err
		}
		dst.Write(src[start:*pos])
		return nil
	}
	return nil
}

func rewriteSingleTag1(src []byte, pos *int, dst *bytes.Buffer, toMillis bool, depth int) error {
	if depth > 64 {
		return errors.New("protocol: cbor nesting depth exceeded")
	}
	if *pos >= len(src) {
		return errors.New("protocol: truncated cbor tag 1 payload")
	}
	valStart := *pos
	ib := src[*pos]
	major := ib >> 5
	ai := ib & 0x1f

	switch major {
	case 0: // positive integer
		u, err := readCBORArg(src, pos)
		if err != nil {
			return err
		}
		if toMillis {
			dst.WriteByte(0xc1)
			if u <= uint64(math.MaxInt64/1000) {
				writeCBORSignedInt(dst, int64(u)*1000)
			} else {
				// Preserve positive sign and magnitude as Tag 1 float64 seconds
				// instead of overflowing int64 milliseconds.
				writeCBORFloat64(dst, float64(u))
			}
			return nil
		}
		if u%1000 == 0 {
			dst.WriteByte(0xc1)
			writeCBORSignedInt(dst, int64(u/1000))
			return nil
		}
		if u <= maxRFC3339Millis {
			writeCBORTag0Millis(dst, int64(u))
			return nil
		}
		dst.WriteByte(0xc1)
		writeCBORFloat64(dst, float64(u)/1000.0)
		return nil

	case 1: // negative integer: value = -1 - u
		u, err := readCBORArg(src, pos)
		if err != nil {
			return err
		}
		if toMillis {
			dst.WriteByte(0xc1)
			if u <= uint64(math.MaxInt64) {
				v := -1 - int64(u)
				if v >= math.MinInt64/1000 {
					writeCBORSignedInt(dst, v*1000)
					return nil
				}
			}
			// Preserve negative sign and magnitude as Tag 1 float64 seconds
			// instead of overflowing int64 milliseconds.
			writeCBORFloat64(dst, -(float64(u) + 1.0))
			return nil
		}
		if u > math.MaxInt64 {
			return errors.New("protocol: cbor tag 1 timestamp overflow")
		}
		v := -1 - int64(u)
		if v%1000 == 0 {
			dst.WriteByte(0xc1)
			writeCBORSignedInt(dst, v/1000)
			return nil
		}
		if v >= minRFC3339Millis {
			writeCBORTag0Millis(dst, v)
			return nil
		}
		dst.WriteByte(0xc1)
		writeCBORFloat64(dst, float64(v)/1000.0)
		return nil

	case 7: // float32 / float64
		dst.WriteByte(0xc1)
		if ai == 26 || ai == 27 {
			f, err := readCBORFloat(src, pos)
			if err != nil {
				return err
			}
			if toMillis {
				ms := math.Round(f * 1000.0)
				if !math.IsNaN(f) && !math.IsInf(f, 0) &&
					!math.IsNaN(ms) && !math.IsInf(ms, 0) &&
					ms >= -9223372036854775808.0 && ms < 9223372036854775808.0 {
					writeCBORSignedInt(dst, int64(ms))
					return nil
				}
				// Preserve original Tag 1 float seconds without int64 wraparound.
				dst.Write(src[valStart:*pos])
				return nil
			}
			// Decoding AWS CBOR 1.1: float64 Tag 1 is already Unix seconds.
			dst.Write(src[valStart:*pos])
			return nil
		}
		_, err := readCBORSimpleOrFloat(src, pos)
		if err != nil {
			return err
		}
		dst.Write(src[valStart:*pos])
		return nil

	default:
		dst.WriteByte(0xc1)
		return walkCBORItem(src, pos, dst, toMillis, depth+1)
	}
}

const (
	minRFC3339Millis = -62135596800000 // 0001-01-01T00:00:00.000Z
	maxRFC3339Millis = 253402300799999 // 9999-12-31T23:59:59.999Z
)

func writeCBORTag0Millis(dst *bytes.Buffer, ms int64) {
	s := time.UnixMilli(ms).UTC().Format(time.RFC3339Nano)
	dst.WriteByte(0xc0) // CBOR Tag 0 (RFC 3339 date/time string)
	n := len(s)
	switch {
	case n < 24:
		dst.WriteByte((3 << 5) | byte(n))
	case n <= math.MaxUint8:
		dst.WriteByte((3 << 5) | 24)
		dst.WriteByte(byte(n))
	default:
		dst.WriteByte((3 << 5) | 25)
		var b [2]byte
		binary.BigEndian.PutUint16(b[:], uint16(n))
		dst.Write(b[:])
	}
	dst.WriteString(s)
}

func readCBORArg(src []byte, pos *int) (uint64, error) {
	if *pos >= len(src) {
		return 0, errors.New("protocol: cbor unexpected EOF")
	}
	ai := src[*pos] & 0x1f
	*pos++
	switch {
	case ai < 24:
		return uint64(ai), nil
	case ai == 24:
		if *pos+1 > len(src) {
			return 0, errors.New("protocol: cbor truncated uint8")
		}
		v := uint64(src[*pos])
		*pos++
		return v, nil
	case ai == 25:
		if *pos+2 > len(src) {
			return 0, errors.New("protocol: cbor truncated uint16")
		}
		v := uint64(binary.BigEndian.Uint16(src[*pos : *pos+2]))
		*pos += 2
		return v, nil
	case ai == 26:
		if *pos+4 > len(src) {
			return 0, errors.New("protocol: cbor truncated uint32")
		}
		v := uint64(binary.BigEndian.Uint32(src[*pos : *pos+4]))
		*pos += 4
		return v, nil
	case ai == 27:
		if *pos+8 > len(src) {
			return 0, errors.New("protocol: cbor truncated uint64")
		}
		v := binary.BigEndian.Uint64(src[*pos : *pos+8])
		*pos += 8
		return v, nil
	default:
		return 0, fmt.Errorf("protocol: invalid cbor additional info %d", ai)
	}
}

func readCBORSimpleOrFloat(src []byte, pos *int) (byte, error) {
	if *pos >= len(src) {
		return 0, errors.New("protocol: cbor unexpected EOF")
	}
	ai := src[*pos] & 0x1f
	*pos++
	switch {
	case ai < 24:
		return ai, nil
	case ai == 24:
		if *pos+1 > len(src) {
			return 0, errors.New("protocol: cbor truncated simple value")
		}
		*pos++
		return ai, nil
	case ai == 25:
		if *pos+2 > len(src) {
			return 0, errors.New("protocol: cbor truncated float16")
		}
		*pos += 2
		return ai, nil
	case ai == 26:
		if *pos+4 > len(src) {
			return 0, errors.New("protocol: cbor truncated float32")
		}
		*pos += 4
		return ai, nil
	case ai == 27:
		if *pos+8 > len(src) {
			return 0, errors.New("protocol: cbor truncated float64")
		}
		*pos += 8
		return ai, nil
	default:
		return 0, fmt.Errorf("protocol: invalid cbor major 7 info %d", ai)
	}
}

func readCBORFloat(src []byte, pos *int) (float64, error) {
	ai := src[*pos] & 0x1f
	*pos++
	switch ai {
	case 26:
		if *pos+4 > len(src) {
			return 0, errors.New("protocol: cbor truncated float32")
		}
		f := math.Float32frombits(binary.BigEndian.Uint32(src[*pos : *pos+4]))
		*pos += 4
		return float64(f), nil
	case 27:
		if *pos+8 > len(src) {
			return 0, errors.New("protocol: cbor truncated float64")
		}
		f := math.Float64frombits(binary.BigEndian.Uint64(src[*pos : *pos+8]))
		*pos += 8
		return f, nil
	default:
		return 0, fmt.Errorf("protocol: expected cbor float, got ai=%d", ai)
	}
}

func writeCBORSignedInt(dst *bytes.Buffer, v int64) {
	var major byte
	var u uint64
	if v >= 0 {
		major = 0 << 5
		u = uint64(v)
	} else {
		major = 1 << 5
		u = uint64(-1 - v)
	}
	switch {
	case u < 24:
		dst.WriteByte(major | byte(u))
	case u <= math.MaxUint8:
		dst.WriteByte(major | 24)
		dst.WriteByte(byte(u))
	case u <= math.MaxUint16:
		dst.WriteByte(major | 25)
		var b [2]byte
		binary.BigEndian.PutUint16(b[:], uint16(u))
		dst.Write(b[:])
	case u <= math.MaxUint32:
		dst.WriteByte(major | 26)
		var b [4]byte
		binary.BigEndian.PutUint32(b[:], uint32(u))
		dst.Write(b[:])
	default:
		dst.WriteByte(major | 27)
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], u)
		dst.Write(b[:])
	}
}

func writeCBORFloat64(dst *bytes.Buffer, f float64) {
	dst.WriteByte((7 << 5) | 27)
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], math.Float64bits(f))
	dst.Write(b[:])
}
