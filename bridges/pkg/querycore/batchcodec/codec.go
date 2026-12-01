package batchcodec

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
)

const (
	// MaxNestingDepth bounds recursive container decoding to guard against stack overflow.
	MaxNestingDepth = 128

	wireVersion uint8 = 0x01
)

var (
	magicBatch          = [2]byte{'Q', 'B'}
	magicMatchedIndices = [2]byte{'Q', 'I'}
	magicCompileResult  = [2]byte{'Q', 'C'}

	ErrCorruptPayload = errors.New("batchcodec: corrupt or truncated payload")
	ErrMaxDepth       = errors.New("batchcodec: maximum nesting depth exceeded")
	ErrUnsupportedVal = errors.New("batchcodec: unsupported Go value type")
)

// ValueKind identifies the concrete wire tag of a compact binary Value.
type ValueKind uint8

const (
	KindNull    ValueKind = 0x00
	KindBool    ValueKind = 0x01
	KindInt64   ValueKind = 0x02
	KindUint64  ValueKind = 0x03
	KindFloat64 ValueKind = 0x04
	KindString  ValueKind = 0x05
	KindBytes   ValueKind = 0x06
	KindRawJSON ValueKind = 0x07
	KindArray   ValueKind = 0x08
	KindObject  ValueKind = 0x09
)

// String returns a human-readable label for k.
func (k ValueKind) String() string {
	switch k {
	case KindNull:
		return "null"
	case KindBool:
		return "bool"
	case KindInt64:
		return "int64"
	case KindUint64:
		return "uint64"
	case KindFloat64:
		return "float64"
	case KindString:
		return "string"
	case KindBytes:
		return "bytes"
	case KindRawJSON:
		return "raw_json"
	case KindArray:
		return "array"
	case KindObject:
		return "object"
	default:
		return fmt.Sprintf("ValueKind(0x%02x)", uint8(k))
	}
}

// Field is an ordered key-value entry inside a KindObject Value.
type Field struct {
	Key   string
	Value Value
}

// Value is a zero-reflection tagged union for compact binary batch framing.
type Value struct {
	Kind    ValueKind
	Bool    bool
	Int64   int64
	Uint64  uint64
	Float64 float64
	Str     string
	Bytes   []byte
	Array   []Value
	Object  []Field
}

func NullValue() Value                 { return Value{Kind: KindNull} }
func BoolValue(b bool) Value           { return Value{Kind: KindBool, Bool: b} }
func Int64Value(n int64) Value         { return Value{Kind: KindInt64, Int64: n} }
func Uint64Value(n uint64) Value       { return Value{Kind: KindUint64, Uint64: n} }
func Float64Value(f float64) Value     { return Value{Kind: KindFloat64, Float64: f} }
func StringValue(s string) Value       { return Value{Kind: KindString, Str: s} }
func BytesValue(b []byte) Value        { return Value{Kind: KindBytes, Bytes: b} }
func RawJSONValue(b []byte) Value      { return Value{Kind: KindRawJSON, Bytes: b} }
func ArrayValue(a []Value) Value       { return Value{Kind: KindArray, Array: a} }
func ObjectValue(fields []Field) Value { return Value{Kind: KindObject, Object: fields} }

// Get looks up key on a KindObject Value.
func (v Value) Get(key string) (Value, bool) {
	if v.Kind != KindObject {
		return Value{}, false
	}
	for i := range v.Object {
		if v.Object[i].Key == key {
			return v.Object[i].Value, true
		}
	}
	return Value{}, false
}

// ToAny converts v to standard Go native values without reflection.
// KindRawJSON is returned as json.RawMessage so exact numeric precision (>2^53)
// is preserved.
func (v Value) ToAny() any {
	switch v.Kind {
	case KindNull:
		return nil
	case KindBool:
		return v.Bool
	case KindInt64:
		return v.Int64
	case KindUint64:
		return v.Uint64
	case KindFloat64:
		return v.Float64
	case KindString:
		return v.Str
	case KindBytes:
		cp := make([]byte, len(v.Bytes))
		copy(cp, v.Bytes)
		return cp
	case KindRawJSON:
		cp := make([]byte, len(v.Bytes))
		copy(cp, v.Bytes)
		return json.RawMessage(cp)
	case KindArray:
		out := make([]any, len(v.Array))
		for i := range v.Array {
			out[i] = v.Array[i].ToAny()
		}
		return out
	case KindObject:
		out := make(map[string]any, len(v.Object))
		for i := range v.Object {
			out[v.Object[i].Key] = v.Object[i].Value.ToAny()
		}
		return out
	default:
		return nil
	}
}

// ValueFromAny converts common Go runtime values into a Value without using reflect.
// Object keys from map[string]any / map[string]Value are sorted deterministically.
func ValueFromAny(v any) (Value, error) {
	return valueFromAnyDepth(v, 0)
}

func valueFromAnyDepth(v any, depth int) (Value, error) {
	if depth > MaxNestingDepth {
		return Value{}, ErrMaxDepth
	}
	switch tv := v.(type) {
	case nil:
		return NullValue(), nil
	case Value:
		return tv, nil
	case *Value:
		if tv == nil {
			return NullValue(), nil
		}
		return *tv, nil
	case bool:
		return BoolValue(tv), nil
	case int:
		return Int64Value(int64(tv)), nil
	case int8:
		return Int64Value(int64(tv)), nil
	case int16:
		return Int64Value(int64(tv)), nil
	case int32:
		return Int64Value(int64(tv)), nil
	case int64:
		return Int64Value(tv), nil
	case uint:
		if uint64(tv) <= math.MaxInt64 {
			return Int64Value(int64(tv)), nil
		}
		return Uint64Value(uint64(tv)), nil
	case uint8:
		return Int64Value(int64(tv)), nil
	case uint16:
		return Int64Value(int64(tv)), nil
	case uint32:
		return Int64Value(int64(tv)), nil
	case uint64:
		if tv <= math.MaxInt64 {
			return Int64Value(int64(tv)), nil
		}
		return Uint64Value(tv), nil
	case float32:
		return Float64Value(float64(tv)), nil
	case float64:
		return Float64Value(tv), nil
	case json.Number:
		return parseJSONNumberString(tv.String())
	case string:
		return StringValue(tv), nil
	case []byte:
		return BytesValue(tv), nil
	case json.RawMessage:
		return RawJSONValue(tv), nil
	case []Value:
		cp := make([]Value, len(tv))
		copy(cp, tv)
		return ArrayValue(cp), nil
	case []string:
		arr := make([]Value, len(tv))
		for i, s := range tv {
			arr[i] = StringValue(s)
		}
		return ArrayValue(arr), nil
	case []int:
		arr := make([]Value, len(tv))
		for i, n := range tv {
			arr[i] = Int64Value(int64(n))
		}
		return ArrayValue(arr), nil
	case []int32:
		arr := make([]Value, len(tv))
		for i, n := range tv {
			arr[i] = Int64Value(int64(n))
		}
		return ArrayValue(arr), nil
	case []int64:
		arr := make([]Value, len(tv))
		for i, n := range tv {
			arr[i] = Int64Value(n)
		}
		return ArrayValue(arr), nil
	case []float64:
		arr := make([]Value, len(tv))
		for i, f := range tv {
			arr[i] = Float64Value(f)
		}
		return ArrayValue(arr), nil
	case []bool:
		arr := make([]Value, len(tv))
		for i, b := range tv {
			arr[i] = BoolValue(b)
		}
		return ArrayValue(arr), nil
	case []any:
		arr := make([]Value, len(tv))
		for i, item := range tv {
			ev, err := valueFromAnyDepth(item, depth+1)
			if err != nil {
				return Value{}, err
			}
			arr[i] = ev
		}
		return ArrayValue(arr), nil
	case map[string]Value:
		keys := make([]string, 0, len(tv))
		for k := range tv {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		fields := make([]Field, len(keys))
		for i, k := range keys {
			fields[i] = Field{Key: k, Value: tv[k]}
		}
		return ObjectValue(fields), nil
	case map[string]any:
		keys := make([]string, 0, len(tv))
		for k := range tv {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		fields := make([]Field, len(keys))
		for i, k := range keys {
			ev, err := valueFromAnyDepth(tv[k], depth+1)
			if err != nil {
				return Value{}, err
			}
			fields[i] = Field{Key: k, Value: ev}
		}
		return ObjectValue(fields), nil
	default:
		return Value{}, fmt.Errorf("%w: %T", ErrUnsupportedVal, v)
	}
}

// EncodeValue encodes a single Value into compact binary TLV format.
func EncodeValue(v Value) ([]byte, error) {
	return AppendValue(nil, v)
}

// AppendValue appends the compact binary TLV encoding of v to dst.
func AppendValue(dst []byte, v Value) ([]byte, error) {
	return appendValueDepth(dst, v, 0)
}

func appendValueDepth(dst []byte, v Value, depth int) ([]byte, error) {
	if depth > MaxNestingDepth {
		return nil, ErrMaxDepth
	}
	switch v.Kind {
	case KindNull:
		return append(dst, byte(KindNull)), nil
	case KindBool:
		b := byte(0)
		if v.Bool {
			b = 1
		}
		return append(dst, byte(KindBool), b), nil
	case KindInt64:
		dst = append(dst, byte(KindInt64))
		return binary.LittleEndian.AppendUint64(dst, uint64(v.Int64)), nil
	case KindUint64:
		dst = append(dst, byte(KindUint64))
		return binary.LittleEndian.AppendUint64(dst, v.Uint64), nil
	case KindFloat64:
		dst = append(dst, byte(KindFloat64))
		return binary.LittleEndian.AppendUint64(dst, math.Float64bits(v.Float64)), nil
	case KindString:
		dst = append(dst, byte(KindString))
		dst = binary.AppendUvarint(dst, uint64(len(v.Str)))
		return append(dst, v.Str...), nil
	case KindBytes:
		dst = append(dst, byte(KindBytes))
		dst = binary.AppendUvarint(dst, uint64(len(v.Bytes)))
		return append(dst, v.Bytes...), nil
	case KindRawJSON:
		dst = append(dst, byte(KindRawJSON))
		dst = binary.AppendUvarint(dst, uint64(len(v.Bytes)))
		return append(dst, v.Bytes...), nil
	case KindArray:
		dst = append(dst, byte(KindArray))
		dst = binary.AppendUvarint(dst, uint64(len(v.Array)))
		var err error
		for i := range v.Array {
			dst, err = appendValueDepth(dst, v.Array[i], depth+1)
			if err != nil {
				return nil, err
			}
		}
		return dst, nil
	case KindObject:
		dst = append(dst, byte(KindObject))
		dst = binary.AppendUvarint(dst, uint64(len(v.Object)))
		var err error
		for i := range v.Object {
			dst = binary.AppendUvarint(dst, uint64(len(v.Object[i].Key)))
			dst = append(dst, v.Object[i].Key...)
			dst, err = appendValueDepth(dst, v.Object[i].Value, depth+1)
			if err != nil {
				return nil, err
			}
		}
		return dst, nil
	default:
		return nil, fmt.Errorf("%w: unknown ValueKind %d", ErrUnsupportedVal, v.Kind)
	}
}

// DecodeValue decodes a single Value and requires all bytes of src to be consumed.
func DecodeValue(src []byte) (Value, error) {
	v, n, err := ReadValue(src)
	if err != nil {
		return Value{}, err
	}
	if n != len(src) {
		return Value{}, fmt.Errorf("%w: %d trailing bytes", ErrCorruptPayload, len(src)-n)
	}
	return v, nil
}

// ReadValue decodes one Value from the start of src and returns the number of bytes consumed.
func ReadValue(src []byte) (Value, int, error) {
	pos := 0
	v, err := readValueAt(src, &pos, 0)
	if err != nil {
		return Value{}, 0, err
	}
	return v, pos, nil
}

func readValueAt(src []byte, pos *int, depth int) (Value, error) {
	if depth > MaxNestingDepth {
		return Value{}, ErrMaxDepth
	}
	if *pos >= len(src) {
		return Value{}, ErrCorruptPayload
	}
	kind := ValueKind(src[*pos])
	*pos++

	switch kind {
	case KindNull:
		return NullValue(), nil
	case KindBool:
		if *pos >= len(src) {
			return Value{}, ErrCorruptPayload
		}
		b := src[*pos]
		*pos++
		return BoolValue(b != 0), nil
	case KindInt64:
		if len(src)-*pos < 8 {
			return Value{}, ErrCorruptPayload
		}
		u := binary.LittleEndian.Uint64(src[*pos : *pos+8])
		*pos += 8
		return Int64Value(int64(u)), nil
	case KindUint64:
		if len(src)-*pos < 8 {
			return Value{}, ErrCorruptPayload
		}
		u := binary.LittleEndian.Uint64(src[*pos : *pos+8])
		*pos += 8
		return Uint64Value(u), nil
	case KindFloat64:
		if len(src)-*pos < 8 {
			return Value{}, ErrCorruptPayload
		}
		u := binary.LittleEndian.Uint64(src[*pos : *pos+8])
		*pos += 8
		return Float64Value(math.Float64frombits(u)), nil
	case KindString:
		s, err := readStringAt(src, pos)
		if err != nil {
			return Value{}, err
		}
		return StringValue(s), nil
	case KindBytes:
		b, err := readBytesAt(src, pos)
		if err != nil {
			return Value{}, err
		}
		return BytesValue(b), nil
	case KindRawJSON:
		b, err := readBytesAt(src, pos)
		if err != nil {
			return Value{}, err
		}
		return RawJSONValue(b), nil
	case KindArray:
		cnt, err := readUvarintLen(src, pos)
		if err != nil {
			return Value{}, err
		}
		// At least 1 byte per element in wire stream.
		if cnt > len(src)-*pos {
			return Value{}, ErrCorruptPayload
		}
		arr := make([]Value, cnt)
		for i := 0; i < cnt; i++ {
			arr[i], err = readValueAt(src, pos, depth+1)
			if err != nil {
				return Value{}, err
			}
		}
		return ArrayValue(arr), nil
	case KindObject:
		cnt, err := readUvarintLen(src, pos)
		if err != nil {
			return Value{}, err
		}
		// At least 2 bytes per field (key len varint + 1-byte value tag).
		if cnt*2 > len(src)-*pos {
			return Value{}, ErrCorruptPayload
		}
		fields := make([]Field, cnt)
		for i := 0; i < cnt; i++ {
			k, err := readStringAt(src, pos)
			if err != nil {
				return Value{}, err
			}
			val, err := readValueAt(src, pos, depth+1)
			if err != nil {
				return Value{}, err
			}
			fields[i] = Field{Key: k, Value: val}
		}
		return ObjectValue(fields), nil
	default:
		return Value{}, fmt.Errorf("%w: invalid tag 0x%02x", ErrCorruptPayload, uint8(kind))
	}
}

func readUvarintLen(src []byte, pos *int) (int, error) {
	u, n := binary.Uvarint(src[*pos:])
	if n <= 0 {
		return 0, ErrCorruptPayload
	}
	*pos += n
	if u > uint64(len(src)-*pos) {
		return 0, ErrCorruptPayload
	}
	return int(u), nil
}

func readStringAt(src []byte, pos *int) (string, error) {
	n, err := readUvarintLen(src, pos)
	if err != nil {
		return "", err
	}
	s := string(src[*pos : *pos+n])
	*pos += n
	return s, nil
}

func readBytesAt(src []byte, pos *int) ([]byte, error) {
	n, err := readUvarintLen(src, pos)
	if err != nil {
		return nil, err
	}
	cp := make([]byte, n)
	copy(cp, src[*pos:*pos+n])
	*pos += n
	return cp, nil
}

func appendString(dst []byte, s string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(s)))
	return append(dst, s...)
}

// EncodeBatch encodes a slice of Values into a framed binary batch.
func EncodeBatch(docs []Value) ([]byte, error) {
	return AppendBatch(nil, docs)
}

// AppendBatch appends a framed binary batch of docs to dst.
func AppendBatch(dst []byte, docs []Value) ([]byte, error) {
	dst = append(dst, magicBatch[0], magicBatch[1], wireVersion, 0x00)
	dst = binary.AppendUvarint(dst, uint64(len(docs)))
	var err error
	for i := range docs {
		dst, err = appendValueDepth(dst, docs[i], 0)
		if err != nil {
			return nil, err
		}
	}
	return dst, nil
}

// DecodeBatch decodes a framed binary batch produced by EncodeBatch.
func DecodeBatch(src []byte) ([]Value, error) {
	if len(src) < 5 || src[0] != magicBatch[0] || src[1] != magicBatch[1] || src[2] != wireVersion {
		return nil, ErrCorruptPayload
	}
	pos := 4
	cnt, err := readUvarintLen(src, &pos)
	if err != nil {
		return nil, err
	}
	docs := make([]Value, cnt)
	for i := 0; i < cnt; i++ {
		docs[i], err = readValueAt(src, &pos, 0)
		if err != nil {
			return nil, err
		}
	}
	if pos != len(src) {
		return nil, fmt.Errorf("%w: %d trailing bytes in batch", ErrCorruptPayload, len(src)-pos)
	}
	return docs, nil
}

// EncodeMatchedIndices encodes Speedup #1 matched document indices as a compact
// header + uint32 count + little-endian int32[] array.
func EncodeMatchedIndices(indices []int32) ([]byte, error) {
	return AppendMatchedIndices(nil, indices)
}

// AppendMatchedIndices appends encoded matched int32[] indices to dst.
func AppendMatchedIndices(dst []byte, indices []int32) ([]byte, error) {
	dst = append(dst, magicMatchedIndices[0], magicMatchedIndices[1], wireVersion, 0x00)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(indices)))
	for _, idx := range indices {
		dst = binary.LittleEndian.AppendUint32(dst, uint32(idx))
	}
	return dst, nil
}

// DecodeMatchedIndices decodes an int32[] matched-index payload produced by EncodeMatchedIndices.
func DecodeMatchedIndices(src []byte) ([]int32, error) {
	if len(src) < 8 || src[0] != magicMatchedIndices[0] || src[1] != magicMatchedIndices[1] || src[2] != wireVersion {
		return nil, ErrCorruptPayload
	}
	cnt := binary.LittleEndian.Uint32(src[4:8])
	expected := uint64(8) + uint64(cnt)*4
	if expected != uint64(len(src)) {
		return nil, ErrCorruptPayload
	}
	out := make([]int32, cnt)
	pos := 8
	for i := uint32(0); i < cnt; i++ {
		out[i] = int32(binary.LittleEndian.Uint32(src[pos : pos+4]))
		pos += 4
	}
	return out, nil
}

// EncodeCompileResult encodes a coretypes.CompileResult into compact binary format.
func EncodeCompileResult(res coretypes.CompileResult) ([]byte, error) {
	return AppendCompileResult(nil, res)
}

// AppendCompileResult appends a compact binary coretypes.CompileResult to dst.
func AppendCompileResult(dst []byte, res coretypes.CompileResult) ([]byte, error) {
	dst = append(dst, magicCompileResult[0], magicCompileResult[1], wireVersion, 0x00)
	var flags uint8
	if res.HasResidual {
		flags |= 1 << 0
	}
	if res.PushdownPlan.HasResidual {
		flags |= 1 << 1
	}
	if res.PushdownPlan.CanPushLimit {
		flags |= 1 << 2
	}
	if res.PushdownPlan.SupplementalXRange != nil {
		flags |= 1 << 3
	}
	if res.Error != nil {
		flags |= 1 << 4
	}
	dst = append(dst, flags, uint8(res.SelectKind))
	dst = appendString(dst, res.ASTKey)

	dst = binary.AppendUvarint(dst, uint64(len(res.ReferencedFields)))
	for _, f := range res.ReferencedFields {
		dst = appendString(dst, f)
	}
	dst = binary.AppendUvarint(dst, uint64(len(res.Diagnostics)))
	for _, d := range res.Diagnostics {
		dst = appendString(dst, d)
	}

	dst = appendString(dst, res.PushdownPlan.FallbackReason)
	var err error
	dst, err = appendStructuredQuery(dst, res.PushdownPlan.Query)
	if err != nil {
		return nil, err
	}
	if res.PushdownPlan.SupplementalXRange != nil {
		dst = appendKeyRange(dst, *res.PushdownPlan.SupplementalXRange)
	}
	if res.Error != nil {
		dst = binary.LittleEndian.AppendUint32(dst, uint32(res.Error.HTTPStatus))
		dst = binary.LittleEndian.AppendUint32(dst, uint32(res.Error.SubStatus))
		var errFlags uint8
		if res.Error.HasSubStatus {
			errFlags |= 1 << 0
		}
		if res.Error.OriginStrict {
			errFlags |= 1 << 1
		}
		dst = append(dst, errFlags)
		dst = appendString(dst, res.Error.Code)
		dst = appendString(dst, res.Error.Kind)
		dst = appendString(dst, res.Error.Message)
	}
	return dst, nil
}

// DecodeCompileResult decodes a coretypes.CompileResult payload.
func DecodeCompileResult(src []byte) (coretypes.CompileResult, error) {
	var res coretypes.CompileResult
	if len(src) < 7 || src[0] != magicCompileResult[0] || src[1] != magicCompileResult[1] || src[2] != wireVersion {
		return res, ErrCorruptPayload
	}
	flags := src[4]
	res.HasResidual = (flags & (1 << 0)) != 0
	res.PushdownPlan.HasResidual = (flags & (1 << 1)) != 0
	res.PushdownPlan.CanPushLimit = (flags & (1 << 2)) != 0
	hasSupRange := (flags & (1 << 3)) != 0
	hasErr := (flags & (1 << 4)) != 0
	res.SelectKind = coretypes.SelectKind(src[5])

	pos := 6
	var err error
	res.ASTKey, err = readStringAt(src, &pos)
	if err != nil {
		return res, err
	}

	refCnt, err := readUvarintLen(src, &pos)
	if err != nil {
		return res, err
	}
	if refCnt > 0 {
		res.ReferencedFields = make([]string, refCnt)
		for i := 0; i < refCnt; i++ {
			res.ReferencedFields[i], err = readStringAt(src, &pos)
			if err != nil {
				return res, err
			}
		}
	}

	diagCnt, err := readUvarintLen(src, &pos)
	if err != nil {
		return res, err
	}
	if diagCnt > 0 {
		res.Diagnostics = make([]string, diagCnt)
		for i := 0; i < diagCnt; i++ {
			res.Diagnostics[i], err = readStringAt(src, &pos)
			if err != nil {
				return res, err
			}
		}
	}

	res.PushdownPlan.FallbackReason, err = readStringAt(src, &pos)
	if err != nil {
		return res, err
	}
	res.PushdownPlan.Query, err = readStructuredQueryAt(src, &pos)
	if err != nil {
		return res, err
	}
	if hasSupRange {
		kr, err := readKeyRangeAt(src, &pos)
		if err != nil {
			return res, err
		}
		res.PushdownPlan.SupplementalXRange = &kr
	}
	if hasErr {
		if len(src)-pos < 9 {
			return res, ErrCorruptPayload
		}
		httpStatus := int(int32(binary.LittleEndian.Uint32(src[pos : pos+4])))
		subStatus := int(int32(binary.LittleEndian.Uint32(src[pos+4 : pos+8])))
		errFlags := src[pos+8]
		pos += 9
		code, err := readStringAt(src, &pos)
		if err != nil {
			return res, err
		}
		kind, err := readStringAt(src, &pos)
		if err != nil {
			return res, err
		}
		msg, err := readStringAt(src, &pos)
		if err != nil {
			return res, err
		}
		res.Error = &coretypes.QueryError{
			HTTPStatus:   httpStatus,
			SubStatus:    subStatus,
			HasSubStatus: (errFlags & (1 << 0)) != 0,
			OriginStrict: (errFlags & (1 << 1)) != 0,
			Code:         code,
			Kind:         kind,
			Message:      msg,
		}
	}
	if pos != len(src) {
		return res, fmt.Errorf("%w: %d trailing bytes in CompileResult", ErrCorruptPayload, len(src)-pos)
	}
	return res, nil
}

func appendKeyRange(dst []byte, kr coretypes.KeyRange) []byte {
	dst = appendString(dst, kr.Collection)
	dst = appendString(dst, kr.PrefixID)
	dst = appendString(dst, kr.StartAt)
	dst = appendString(dst, kr.AfterID)
	dst = appendString(dst, kr.StartAfter)
	dst = appendString(dst, kr.EndAt)
	dst = appendString(dst, kr.EndBefore)
	dst = binary.LittleEndian.AppendUint64(dst, uint64(int64(kr.Limit)))
	if kr.Descending {
		dst = append(dst, 1)
	} else {
		dst = append(dst, 0)
	}
	return dst
}

func readKeyRangeAt(src []byte, pos *int) (coretypes.KeyRange, error) {
	var kr coretypes.KeyRange
	var err error
	if kr.Collection, err = readStringAt(src, pos); err != nil {
		return kr, err
	}
	if kr.PrefixID, err = readStringAt(src, pos); err != nil {
		return kr, err
	}
	if kr.StartAt, err = readStringAt(src, pos); err != nil {
		return kr, err
	}
	if kr.AfterID, err = readStringAt(src, pos); err != nil {
		return kr, err
	}
	if kr.StartAfter, err = readStringAt(src, pos); err != nil {
		return kr, err
	}
	if kr.EndAt, err = readStringAt(src, pos); err != nil {
		return kr, err
	}
	if kr.EndBefore, err = readStringAt(src, pos); err != nil {
		return kr, err
	}
	if len(src)-*pos < 9 {
		return kr, ErrCorruptPayload
	}
	kr.Limit = int(int64(binary.LittleEndian.Uint64(src[*pos : *pos+8])))
	kr.Descending = src[*pos+8] != 0
	*pos += 9
	return kr, nil
}

func appendStructuredQuery(dst []byte, q coretypes.StructuredQuery) ([]byte, error) {
	dst = appendString(dst, q.Collection)
	dst = appendKeyRange(dst, q.KeyRange)
	dst = binary.AppendUvarint(dst, uint64(len(q.Filters)))
	for _, f := range q.Filters {
		dst = appendString(dst, f.Path)
		dst = appendString(dst, string(f.Op))
		val, err := ValueFromAny(f.Value)
		if err != nil {
			return nil, err
		}
		dst, err = appendValueDepth(dst, val, 0)
		if err != nil {
			return nil, err
		}
	}
	dst = binary.AppendUvarint(dst, uint64(len(q.OrderBy)))
	for _, ob := range q.OrderBy {
		dst = appendString(dst, ob.Path)
		if ob.Descending {
			dst = append(dst, 1)
		} else {
			dst = append(dst, 0)
		}
	}
	dst = binary.LittleEndian.AppendUint64(dst, uint64(int64(q.Limit)))
	dst = binary.LittleEndian.AppendUint64(dst, uint64(int64(q.MaxScanDocs)))
	return dst, nil
}

func readStructuredQueryAt(src []byte, pos *int) (coretypes.StructuredQuery, error) {
	var q coretypes.StructuredQuery
	var err error
	if q.Collection, err = readStringAt(src, pos); err != nil {
		return q, err
	}
	if q.KeyRange, err = readKeyRangeAt(src, pos); err != nil {
		return q, err
	}
	filterCnt, err := readUvarintLen(src, pos)
	if err != nil {
		return q, err
	}
	if filterCnt > 0 {
		q.Filters = make([]coretypes.FieldFilter, filterCnt)
		for i := 0; i < filterCnt; i++ {
			path, err := readStringAt(src, pos)
			if err != nil {
				return q, err
			}
			op, err := readStringAt(src, pos)
			if err != nil {
				return q, err
			}
			val, err := readValueAt(src, pos, 0)
			if err != nil {
				return q, err
			}
			q.Filters[i] = coretypes.FieldFilter{
				Path:  path,
				Op:    coretypes.FilterOp(op),
				Value: val.ToAny(),
			}
		}
	}
	sortCnt, err := readUvarintLen(src, pos)
	if err != nil {
		return q, err
	}
	if sortCnt > 0 {
		q.OrderBy = make([]coretypes.SortClause, sortCnt)
		for i := 0; i < sortCnt; i++ {
			path, err := readStringAt(src, pos)
			if err != nil {
				return q, err
			}
			if *pos >= len(src) {
				return q, ErrCorruptPayload
			}
			desc := src[*pos] != 0
			*pos++
			q.OrderBy[i] = coretypes.SortClause{
				Path:       path,
				Descending: desc,
			}
		}
	}
	if len(src)-*pos < 16 {
		return q, ErrCorruptPayload
	}
	q.Limit = int(int64(binary.LittleEndian.Uint64(src[*pos : *pos+8])))
	q.MaxScanDocs = int(int64(binary.LittleEndian.Uint64(src[*pos+8 : *pos+16])))
	*pos += 16
	return q, nil
}
