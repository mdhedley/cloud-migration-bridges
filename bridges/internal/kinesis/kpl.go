package kinesis

import (
	"bytes"
	"crypto/md5"
	"errors"
	"fmt"

	"google.golang.org/protobuf/encoding/protowire"
)

var kplMagic = []byte{0xF3, 0x89, 0x9A, 0xC2}

// ErrInvalidKPL indicates a malformed KPL aggregated frame (magic matched,
// but length, MD5 trailer, or protobuf wire payload is invalid).
var ErrInvalidKPL = errors.New("kinesis: invalid KPL aggregated record")

// KPLInnerRecord represents a single de-aggregated logical Kinesis record.
type KPLInnerRecord struct {
	PartitionKey    string
	ExplicitHashKey string
	Data            []byte
}

// IsKPLAggregated reports whether raw starts with the 4-byte KPL magic 0xF3899AC2.
func IsKPLAggregated(raw []byte) bool {
	return len(raw) >= len(kplMagic) && bytes.Equal(raw[:4], kplMagic)
}

// DeaggregateKPL validates and unpacks a KPL aggregated record frame:
// [0xF3 0x89 0x9A 0xC2][protobuf kpl.AggregatedRecord][MD5(protobuf) 16B].
func DeaggregateKPL(raw []byte) ([]KPLInnerRecord, error) {
	if !IsKPLAggregated(raw) {
		return nil, fmt.Errorf("%w: missing magic prefix", ErrInvalidKPL)
	}
	if len(raw) <= 20 {
		return nil, fmt.Errorf("%w: frame length %d <= 20", ErrInvalidKPL, len(raw))
	}

	protoBytes := raw[4 : len(raw)-16]
	trailer := raw[len(raw)-16:]
	sum := md5.Sum(protoBytes)
	if !bytes.Equal(sum[:], trailer) {
		return nil, fmt.Errorf("%w: MD5 checksum mismatch", ErrInvalidKPL)
	}

	var (
		pkTable  []string
		ehkTable []string
		rawRecs  [][]byte
	)

	b := protoBytes
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return nil, fmt.Errorf("%w: malformed outer protobuf tag", ErrInvalidKPL)
		}
		b = b[n:]

		switch num {
		case 1: // repeated string partition_key_table
			if typ != protowire.BytesType {
				return nil, fmt.Errorf("%w: field 1 unexpected wire type %d", ErrInvalidKPL, typ)
			}
			v, m := protowire.ConsumeString(b)
			if m < 0 {
				return nil, fmt.Errorf("%w: truncated partition_key_table entry", ErrInvalidKPL)
			}
			pkTable = append(pkTable, v)
			b = b[m:]

		case 2: // repeated string explicit_hash_key_table
			if typ != protowire.BytesType {
				return nil, fmt.Errorf("%w: field 2 unexpected wire type %d", ErrInvalidKPL, typ)
			}
			v, m := protowire.ConsumeString(b)
			if m < 0 {
				return nil, fmt.Errorf("%w: truncated explicit_hash_key_table entry", ErrInvalidKPL)
			}
			ehkTable = append(ehkTable, v)
			b = b[m:]

		case 3: // repeated Record records
			if typ != protowire.BytesType {
				return nil, fmt.Errorf("%w: field 3 unexpected wire type %d", ErrInvalidKPL, typ)
			}
			v, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return nil, fmt.Errorf("%w: truncated inner record message", ErrInvalidKPL)
			}
			cp := make([]byte, len(v))
			copy(cp, v)
			rawRecs = append(rawRecs, cp)
			b = b[m:]

		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return nil, fmt.Errorf("%w: truncated unknown field %d", ErrInvalidKPL, num)
			}
			b = b[m:]
		}
	}

	if len(rawRecs) == 0 {
		return nil, fmt.Errorf("%w: AggregatedRecord contains zero records", ErrInvalidKPL)
	}

	out := make([]KPLInnerRecord, 0, len(rawRecs))
	for _, recBytes := range rawRecs {
		var (
			pkIdx  uint64
			hasPK  bool
			ehkIdx uint64
			hasEHK bool
			data   []byte
		)
		rb := recBytes
		for len(rb) > 0 {
			num, typ, n := protowire.ConsumeTag(rb)
			if n < 0 {
				return nil, fmt.Errorf("%w: malformed inner record tag", ErrInvalidKPL)
			}
			rb = rb[n:]
			switch num {
			case 1: // uint64 partition_key_index
				if typ != protowire.VarintType {
					return nil, fmt.Errorf("%w: inner field 1 unexpected wire type %d", ErrInvalidKPL, typ)
				}
				v, m := protowire.ConsumeVarint(rb)
				if m < 0 {
					return nil, fmt.Errorf("%w: truncated partition_key_index", ErrInvalidKPL)
				}
				pkIdx = v
				hasPK = true
				rb = rb[m:]

			case 2: // uint64 explicit_hash_key_index
				if typ != protowire.VarintType {
					return nil, fmt.Errorf("%w: inner field 2 unexpected wire type %d", ErrInvalidKPL, typ)
				}
				v, m := protowire.ConsumeVarint(rb)
				if m < 0 {
					return nil, fmt.Errorf("%w: truncated explicit_hash_key_index", ErrInvalidKPL)
				}
				ehkIdx = v
				hasEHK = true
				rb = rb[m:]

			case 3: // bytes data
				if typ != protowire.BytesType {
					return nil, fmt.Errorf("%w: inner field 3 unexpected wire type %d", ErrInvalidKPL, typ)
				}
				v, m := protowire.ConsumeBytes(rb)
				if m < 0 {
					return nil, fmt.Errorf("%w: truncated inner record data", ErrInvalidKPL)
				}
				data = make([]byte, len(v))
				copy(data, v)
				rb = rb[m:]

			default:
				m := protowire.ConsumeFieldValue(num, typ, rb)
				if m < 0 {
					return nil, fmt.Errorf("%w: truncated inner field %d", ErrInvalidKPL, num)
				}
				rb = rb[m:]
			}
		}

		if !hasPK || pkIdx >= uint64(len(pkTable)) {
			return nil, fmt.Errorf("%w: partition_key_index out of range", ErrInvalidKPL)
		}
		pk := pkTable[pkIdx]
		if pk == "" {
			return nil, fmt.Errorf("%w: empty inner partition key", ErrInvalidKPL)
		}
		var ehk string
		if hasEHK {
			if ehkIdx >= uint64(len(ehkTable)) {
				return nil, fmt.Errorf("%w: explicit_hash_key_index out of range", ErrInvalidKPL)
			}
			ehk = ehkTable[ehkIdx]
		}
		out = append(out, KPLInnerRecord{
			PartitionKey:    pk,
			ExplicitHashKey: ehk,
			Data:            data,
		})
	}

	return out, nil
}
