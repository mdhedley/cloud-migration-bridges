package snscore

import (
	"encoding/base64"
	"net/url"
	"sort"
	"strconv"
	"strings"
)

// ParseIndexedNames extracts values from 1-based AWS Query form list parameters
// such as AttributeName.1, AttributeName.2, sorted by numeric index.
func ParseIndexedNames(vals url.Values, prefixes ...string) []string {
	type item struct {
		idx int
		val string
	}
	var items []item
	for k, vs := range vals {
		for _, pfx := range prefixes {
			if strings.HasPrefix(k, pfx) && len(vs) > 0 {
				numStr := strings.TrimPrefix(k, pfx)
				if n, err := strconv.Atoi(numStr); err == nil {
					items = append(items, item{idx: n, val: vs[0]})
				}
			}
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].idx < items[j].idx })
	out := make([]string, 0, len(items))
	for _, it := range items {
		out = append(out, it.val)
	}
	return out
}

// ParseIndexedKV extracts key/value pairs from indexed AWS Query parameters
// such as Attribute.1.Name / Attribute.1.Value or Tag.1.Key / Tag.1.Value.
func ParseIndexedKV(vals url.Values, prefix, keyField, valField string) map[string]string {
	out := make(map[string]string)
	indices := CollectSortedIndices(vals, prefix)
	for _, idx := range indices {
		base := prefix + idx + "."
		k := vals.Get(base + keyField)
		if k != "" {
			out[k] = vals.Get(base + valField)
		}
	}
	return out
}

// ParseQueryMessageAttributes extracts AWS Query encoded MessageAttributes from
// prefixes such as "MessageAttribute." or "MessageAttributes.entry.".
func ParseQueryMessageAttributes(vals url.Values, prefixes ...string) map[string]MessageAttribute {
	out := make(map[string]MessageAttribute)
	for _, pfx := range prefixes {
		for _, idx := range CollectSortedIndices(vals, pfx) {
			base := pfx + idx + "."
			name := vals.Get(base + "Name")
			if name == "" {
				continue
			}
			dt := vals.Get(base + "Value.DataType")
			sv := vals.Get(base + "Value.StringValue")
			bvRaw := vals.Get(base + "Value.BinaryValue")
			var bv []byte
			if bvRaw != "" {
				if decoded, err := base64.StdEncoding.DecodeString(bvRaw); err == nil {
					bv = decoded
				}
			}
			out[name] = MessageAttribute{
				DataType:    dt,
				StringValue: sv,
				BinaryValue: bv,
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// CollectSortedIndices collects distinct index segments following prefix in vals
// keys (before the next '.'), sorted numerically when possible and lexicographically
// otherwise.
func CollectSortedIndices(vals url.Values, prefix string) []string {
	seen := make(map[string]bool)
	for k := range vals {
		if strings.HasPrefix(k, prefix) {
			rest := strings.TrimPrefix(k, prefix)
			if dot := strings.IndexByte(rest, '.'); dot > 0 {
				seen[rest[:dot]] = true
			}
		}
	}
	indices := make([]string, 0, len(seen))
	for k := range seen {
		indices = append(indices, k)
	}
	sort.Slice(indices, func(i, j int) bool {
		ni, ei := strconv.Atoi(indices[i])
		nj, ej := strconv.Atoi(indices[j])
		if ei == nil && ej == nil {
			return ni < nj
		}
		return indices[i] < indices[j]
	})
	return indices
}
