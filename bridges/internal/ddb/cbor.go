package ddb

import (
	"errors"

	"github.com/fxamacker/cbor/v2"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/ddbcore"
)

// WireAttributeValue wraps ddbcore.AttributeValue with Smithy rpc-v2-cbor
// MarshalCBOR / UnmarshalCBOR support while keeping ddbcore free of cbor/v2.
type WireAttributeValue struct {
	ddbcore.AttributeValue
}

// WireItem is a CBOR-aware DynamoDB item map.
type WireItem map[string]WireAttributeValue

func wireAVFromCore(av ddbcore.AttributeValue) WireAttributeValue {
	return WireAttributeValue{AttributeValue: av}
}

func wireItemFromCore(item Item) WireItem {
	if item == nil {
		return nil
	}
	out := make(WireItem, len(item))
	for k, v := range item {
		out[k] = WireAttributeValue{AttributeValue: v}
	}
	return out
}

func wireItemToCore(w WireItem) Item {
	if w == nil {
		return nil
	}
	out := make(Item, len(w))
	for k, v := range w {
		out[k] = v.AttributeValue
	}
	return out
}

func wireItemsToCore(ws []WireItem) []Item {
	if ws == nil {
		return nil
	}
	out := make([]Item, len(ws))
	for i, w := range ws {
		out[i] = wireItemToCore(w)
	}
	return out
}

func wireAVSliceToCore(ws []WireAttributeValue) []AttributeValue {
	if ws == nil {
		return nil
	}
	out := make([]AttributeValue, len(ws))
	for i, w := range ws {
		out[i] = w.AttributeValue
	}
	return out
}

// MarshalJSON delegates JSON 1.0 serialization to ddbcore.AttributeValue.
func (a WireAttributeValue) MarshalJSON() ([]byte, error) {
	return a.AttributeValue.MarshalJSON()
}

// UnmarshalJSON delegates JSON 1.0 deserialization to ddbcore.AttributeValue.
func (a *WireAttributeValue) UnmarshalJSON(data []byte) error {
	return a.AttributeValue.UnmarshalJSON(data)
}

// MarshalCBOR encodes AttributeValue using Smithy rpc-v2-cbor (raw bstr for B/BS).
func (a WireAttributeValue) MarshalCBOR() ([]byte, error) {
	av := a.AttributeValue
	m := make(map[string]any, 1)
	switch {
	case av.S != nil:
		m["S"] = *av.S
	case av.N != nil:
		m["N"] = *av.N
	case av.HasB():
		if av.B == nil {
			m["B"] = []byte{}
		} else {
			m["B"] = av.B
		}
	case av.BOOL != nil:
		m["BOOL"] = *av.BOOL
	case av.NULL != nil:
		m["NULL"] = *av.NULL
	case av.HasL():
		l := make([]WireAttributeValue, len(av.L))
		for i, el := range av.L {
			l[i] = WireAttributeValue{AttributeValue: el}
		}
		m["L"] = l
	case av.HasM():
		mm := make(map[string]WireAttributeValue, len(av.M))
		for k, val := range av.M {
			mm[k] = WireAttributeValue{AttributeValue: val}
		}
		m["M"] = mm
	case av.HasSS():
		if av.SS == nil {
			m["SS"] = []string{}
		} else {
			m["SS"] = av.SS
		}
	case av.HasNS():
		if av.NS == nil {
			m["NS"] = []string{}
		} else {
			m["NS"] = av.NS
		}
	case av.HasBS():
		if av.BS == nil {
			m["BS"] = [][]byte{}
		} else {
			m["BS"] = av.BS
		}
	}
	return cbor.Marshal(m)
}

// UnmarshalCBOR decodes AttributeValue from Smithy rpc-v2-cbor (raw bstr for B/BS).
func (a *WireAttributeValue) UnmarshalCBOR(data []byte) error {
	var raw map[string]cbor.RawMessage
	if err := cbor.Unmarshal(data, &raw); err != nil {
		return err
	}
	var av AttributeValue
	for k, v := range raw {
		switch k {
		case "S":
			var s string
			if err := cbor.Unmarshal(v, &s); err != nil {
				return err
			}
			av = StringAV(s)
		case "N":
			var n string
			if err := cbor.Unmarshal(v, &n); err != nil {
				return err
			}
			av = NumAV(n)
		case "B":
			var b []byte
			if err := cbor.Unmarshal(v, &b); err != nil {
				return err
			}
			if b == nil {
				b = []byte{}
			}
			av = BytesAV(b)
		case "BOOL":
			var b bool
			if err := cbor.Unmarshal(v, &b); err != nil {
				return err
			}
			av = BoolAV(b)
		case "NULL":
			var b bool
			if err := cbor.Unmarshal(v, &b); err != nil {
				return err
			}
			av = ddbcore.NullAVWithValue(b)
		case "L":
			var l []WireAttributeValue
			if err := cbor.Unmarshal(v, &l); err != nil {
				return err
			}
			av = ListAV(wireAVSliceToCore(l))
		case "M":
			var m map[string]WireAttributeValue
			if err := cbor.Unmarshal(v, &m); err != nil {
				return err
			}
			coreM := make(map[string]AttributeValue, len(m))
			for mk, mv := range m {
				coreM[mk] = mv.AttributeValue
			}
			av = MapAV(coreM)
		case "SS":
			var ss []string
			if err := cbor.Unmarshal(v, &ss); err != nil {
				return err
			}
			if ss == nil {
				ss = []string{}
			}
			av = SSAV(ss)
		case "NS":
			var ns []string
			if err := cbor.Unmarshal(v, &ns); err != nil {
				return err
			}
			if ns == nil {
				ns = []string{}
			}
			av = NSAV(ns)
		case "BS":
			var bs [][]byte
			if err := cbor.Unmarshal(v, &bs); err != nil {
				return err
			}
			if bs == nil {
				bs = [][]byte{}
			}
			av = BSAV(bs)
		default:
			return errors.New("unknown AttributeValue CBOR key: " + k)
		}
	}
	a.AttributeValue = av
	return nil
}

// toCBORWire converts response payloads containing ddbcore.Item / AttributeValue
// into WireItem / WireAttributeValue for Smithy rpc-v2-cbor serialization.
func toCBORWire(v any) any {
	switch tv := v.(type) {
	case AttributeValue:
		return wireAVFromCore(tv)
	case Item:
		return wireItemFromCore(tv)
	case []AttributeValue:
		out := make([]WireAttributeValue, len(tv))
		for i, av := range tv {
			out[i] = wireAVFromCore(av)
		}
		return out
	case []Item:
		out := make([]WireItem, len(tv))
		for i, it := range tv {
			out[i] = wireItemFromCore(it)
		}
		return out
	case map[string][]Item:
		out := make(map[string][]WireItem, len(tv))
		for k, items := range tv {
			out[k] = toCBORWire(items).([]WireItem)
		}
		return out
	case []map[string]any:
		out := make([]map[string]any, len(tv))
		for i, m := range tv {
			out[i] = toCBORWireMap(m)
		}
		return out
	case map[string]any:
		return toCBORWireMap(tv)
	default:
		return v
	}
}

func toCBORWireMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = toCBORWire(v)
	}
	return out
}
