package awskinesis

import (
	"bytes"
	"crypto/md5"

	"google.golang.org/protobuf/encoding/protowire"
)

var kplMagic = []byte{0xF3, 0x89, 0x9A, 0xC2}

type KPLInnerRecord struct {
	PartitionKey    string
	ExplicitHashKey string
	Data            []byte
}

func IsKPLAggregated(raw []byte) bool {
	return len(raw) >= len(kplMagic) && bytes.Equal(raw[:4], kplMagic)
}

func EncodeKPLAggregated(records []KPLInnerRecord) []byte {
	var pkTable []string
	pkIdx := make(map[string]int)
	var proto []byte
	for _, r := range records {
		if _, ok := pkIdx[r.PartitionKey]; !ok {
			pkIdx[r.PartitionKey] = len(pkTable)
			pkTable = append(pkTable, r.PartitionKey)
			proto = protowire.AppendTag(proto, 1, protowire.BytesType)
			proto = protowire.AppendString(proto, r.PartitionKey)
		}
	}
	for _, r := range records {
		var inner []byte
		inner = protowire.AppendTag(inner, 1, protowire.VarintType)
		inner = protowire.AppendVarint(inner, uint64(pkIdx[r.PartitionKey]))
		inner = protowire.AppendTag(inner, 3, protowire.BytesType)
		inner = protowire.AppendBytes(inner, r.Data)
		proto = protowire.AppendTag(proto, 3, protowire.BytesType)
		proto = protowire.AppendBytes(proto, inner)
	}
	sum := md5.Sum(proto)
	out := make([]byte, 0, 4+len(proto)+16)
	out = append(out, kplMagic...)
	out = append(out, proto...)
	out = append(out, sum[:]...)
	return out
}

func DeaggregateKPL(raw []byte) ([]KPLInnerRecord, error) {
	if !IsKPLAggregated(raw) || len(raw) <= 20 {
		return nil, &BridgeError{Code: "InvalidArgumentException", Message: "invalid or truncated KPL frame", StatusCode: 400}
	}
	proto := raw[4 : len(raw)-16]
	trailer := raw[len(raw)-16:]
	sum := md5.Sum(proto)
	if !bytes.Equal(sum[:], trailer) {
		return nil, &BridgeError{Code: "InvalidArgumentException", Message: "KPL MD5 checksum mismatch", StatusCode: 400}
	}

	var (
		pkTable  []string
		ehkTable []string
		rawRecs  [][]byte
	)
	b := proto
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return nil, &BridgeError{Code: "InvalidArgumentException", Message: "malformed KPL protobuf tag", StatusCode: 400}
		}
		b = b[n:]
		switch num {
		case 1:
			if typ != protowire.BytesType {
				return nil, &BridgeError{Code: "InvalidArgumentException", Message: "invalid KPL field 1 type", StatusCode: 400}
			}
			v, m := protowire.ConsumeString(b)
			if m < 0 {
				return nil, &BridgeError{Code: "InvalidArgumentException", Message: "truncated KPL partition_key_table", StatusCode: 400}
			}
			pkTable = append(pkTable, v)
			b = b[m:]
		case 2:
			if typ != protowire.BytesType {
				return nil, &BridgeError{Code: "InvalidArgumentException", Message: "invalid KPL field 2 type", StatusCode: 400}
			}
			v, m := protowire.ConsumeString(b)
			if m < 0 {
				return nil, &BridgeError{Code: "InvalidArgumentException", Message: "truncated KPL explicit_hash_key_table", StatusCode: 400}
			}
			ehkTable = append(ehkTable, v)
			b = b[m:]
		case 3:
			if typ != protowire.BytesType {
				return nil, &BridgeError{Code: "InvalidArgumentException", Message: "invalid KPL field 3 type", StatusCode: 400}
			}
			v, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return nil, &BridgeError{Code: "InvalidArgumentException", Message: "truncated KPL record", StatusCode: 400}
			}
			cp := make([]byte, len(v))
			copy(cp, v)
			rawRecs = append(rawRecs, cp)
			b = b[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return nil, &BridgeError{Code: "InvalidArgumentException", Message: "truncated KPL unknown field", StatusCode: 400}
			}
			b = b[m:]
		}
	}
	if len(rawRecs) == 0 {
		return nil, &BridgeError{Code: "InvalidArgumentException", Message: "KPL AggregatedRecord contains zero records", StatusCode: 400}
	}

	out := make([]KPLInnerRecord, 0, len(rawRecs))
	for _, rec := range rawRecs {
		var (
			pkIdx  uint64
			hasPK  bool
			ehkIdx uint64
			hasEHK bool
			data   []byte
		)
		rb := rec
		for len(rb) > 0 {
			num, typ, n := protowire.ConsumeTag(rb)
			if n < 0 {
				return nil, &BridgeError{Code: "InvalidArgumentException", Message: "malformed KPL inner tag", StatusCode: 400}
			}
			rb = rb[n:]
			switch num {
			case 1:
				if typ != protowire.VarintType {
					return nil, &BridgeError{Code: "InvalidArgumentException", Message: "invalid KPL inner pk_index", StatusCode: 400}
				}
				v, m := protowire.ConsumeVarint(rb)
				if m < 0 {
					return nil, &BridgeError{Code: "InvalidArgumentException", Message: "truncated KPL inner pk_index", StatusCode: 400}
				}
				pkIdx = v
				hasPK = true
				rb = rb[m:]
			case 2:
				if typ != protowire.VarintType {
					return nil, &BridgeError{Code: "InvalidArgumentException", Message: "invalid KPL inner ehk_index", StatusCode: 400}
				}
				v, m := protowire.ConsumeVarint(rb)
				if m < 0 {
					return nil, &BridgeError{Code: "InvalidArgumentException", Message: "truncated KPL inner ehk_index", StatusCode: 400}
				}
				ehkIdx = v
				hasEHK = true
				rb = rb[m:]
			case 3:
				if typ != protowire.BytesType {
					return nil, &BridgeError{Code: "InvalidArgumentException", Message: "invalid KPL inner data", StatusCode: 400}
				}
				v, m := protowire.ConsumeBytes(rb)
				if m < 0 {
					return nil, &BridgeError{Code: "InvalidArgumentException", Message: "truncated KPL inner data", StatusCode: 400}
				}
				data = make([]byte, len(v))
				copy(data, v)
				rb = rb[m:]
			default:
				m := protowire.ConsumeFieldValue(num, typ, rb)
				if m < 0 {
					return nil, &BridgeError{Code: "InvalidArgumentException", Message: "truncated KPL inner field", StatusCode: 400}
				}
				rb = rb[m:]
			}
		}
		if !hasPK || pkIdx >= uint64(len(pkTable)) || pkTable[pkIdx] == "" {
			return nil, &BridgeError{Code: "InvalidArgumentException", Message: "KPL partition_key_index invalid", StatusCode: 400}
		}
		ehk := ""
		if hasEHK {
			if ehkIdx >= uint64(len(ehkTable)) {
				return nil, &BridgeError{Code: "InvalidArgumentException", Message: "KPL explicit_hash_key_index out of range", StatusCode: 400}
			}
			ehk = ehkTable[ehkIdx]
		}
		out = append(out, KPLInnerRecord{PartitionKey: pkTable[pkIdx], ExplicitHashKey: ehk, Data: data})
	}
	return out, nil
}
