package ddbcore

import (
	"bytes"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
)

// GetPath navigates item along path and returns (val, exists).
func GetPath(item Item, path DocPath) (AttributeValue, bool) {
	if len(path) == 0 || item == nil {
		return AttributeValue{}, false
	}
	first := path[0]
	if first.IsIndex {
		return AttributeValue{}, false
	}
	cur, ok := item[first.Attr]
	if !ok {
		return AttributeValue{}, false
	}
	for _, seg := range path[1:] {
		if seg.IsIndex {
			if !cur.HasL() || seg.Index < 0 || seg.Index >= len(cur.L) {
				return AttributeValue{}, false
			}
			cur = cur.L[seg.Index]
		} else {
			if !cur.HasM() {
				return AttributeValue{}, false
			}
			next, exists := cur.M[seg.Attr]
			if !exists {
				return AttributeValue{}, false
			}
			cur = next
		}
	}
	return cur, true
}

// SetPathValue sets the attribute at path within item to val.
func SetPathValue(item Item, path DocPath, val AttributeValue) error {
	if len(path) == 0 || path[0].IsIndex {
		return validationErr("Invalid path target")
	}
	if len(path) == 1 {
		item[path[0].Attr] = CloneAV(val)
		return nil
	}
	cur, ok := item[path[0].Attr]
	if !ok {
		return validationErr(fmt.Sprintf("Document path %q does not exist", path[0].Attr))
	}
	updated, err := setNestedValue(cur, path[1:], val)
	if err != nil {
		return err
	}
	item[path[0].Attr] = updated
	return nil
}

func setNestedValue(cur AttributeValue, rem DocPath, val AttributeValue) (AttributeValue, error) {
	seg := rem[0]
	if len(rem) == 1 {
		if seg.IsIndex {
			if !cur.HasL() {
				return AttributeValue{}, validationErr("Path element is not a list")
			}
			l := append([]AttributeValue(nil), cur.L...)
			if seg.Index >= len(l) {
				l = append(l, CloneAV(val))
			} else {
				l[seg.Index] = CloneAV(val)
			}
			return ListAV(l), nil
		}
		if !cur.HasM() {
			return AttributeValue{}, validationErr("Path element is not a map")
		}
		m := CloneAV(cur).M
		m[seg.Attr] = CloneAV(val)
		return MapAV(m), nil
	}

	if seg.IsIndex {
		if !cur.HasL() || seg.Index < 0 || seg.Index >= len(cur.L) {
			return AttributeValue{}, validationErr("List index out of bounds")
		}
		l := append([]AttributeValue(nil), cur.L...)
		next, err := setNestedValue(l[seg.Index], rem[1:], val)
		if err != nil {
			return AttributeValue{}, err
		}
		l[seg.Index] = next
		return ListAV(l), nil
	}
	if !cur.HasM() {
		return AttributeValue{}, validationErr("Path element is not a map")
	}
	m := CloneAV(cur).M
	child, ok := m[seg.Attr]
	if !ok {
		return AttributeValue{}, validationErr("Document path missing intermediate map key")
	}
	next, err := setNestedValue(child, rem[1:], val)
	if err != nil {
		return AttributeValue{}, err
	}
	m[seg.Attr] = next
	return MapAV(m), nil
}

// RemovePathValue deletes the attribute or list element at path from item.
func RemovePathValue(item Item, path DocPath) {
	if len(path) == 0 || path[0].IsIndex {
		return
	}
	if len(path) == 1 {
		delete(item, path[0].Attr)
		return
	}
	cur, ok := item[path[0].Attr]
	if !ok {
		return
	}
	updated, changed := removeNestedValue(cur, path[1:])
	if changed {
		item[path[0].Attr] = updated
	}
}

func removeNestedValue(cur AttributeValue, rem DocPath) (AttributeValue, bool) {
	seg := rem[0]
	if len(rem) == 1 {
		if seg.IsIndex {
			if !cur.HasL() || seg.Index < 0 || seg.Index >= len(cur.L) {
				return cur, false
			}
			l := make([]AttributeValue, 0, len(cur.L)-1)
			l = append(l, cur.L[:seg.Index]...)
			l = append(l, cur.L[seg.Index+1:]...)
			return ListAV(l), true
		}
		if !cur.HasM() {
			return cur, false
		}
		m := CloneAV(cur).M
		delete(m, seg.Attr)
		return MapAV(m), true
	}
	if seg.IsIndex {
		if !cur.HasL() || seg.Index < 0 || seg.Index >= len(cur.L) {
			return cur, false
		}
		next, ok := removeNestedValue(cur.L[seg.Index], rem[1:])
		if !ok {
			return cur, false
		}
		l := append([]AttributeValue(nil), cur.L...)
		l[seg.Index] = next
		return ListAV(l), true
	}
	if !cur.HasM() {
		return cur, false
	}
	child, ok := cur.M[seg.Attr]
	if !ok {
		return cur, false
	}
	next, ok := removeNestedValue(child, rem[1:])
	if !ok {
		return cur, false
	}
	m := CloneAV(cur).M
	m[seg.Attr] = next
	return MapAV(m), true
}

// --- Condition / Filter Evaluation ---

func (c *condOr) Eval(item Item) (bool, error) {
	l, err := c.left.Eval(item)
	if err != nil {
		return false, err
	}
	if l {
		return true, nil
	}
	return c.right.Eval(item)
}

func (c *condAnd) Eval(item Item) (bool, error) {
	l, err := c.left.Eval(item)
	if err != nil {
		return false, err
	}
	if !l {
		return false, nil
	}
	return c.right.Eval(item)
}

func (c *condNot) Eval(item Item) (bool, error) {
	v, err := c.inner.Eval(item)
	if err != nil {
		return false, err
	}
	return !v, nil
}

func (c *condAttrExists) Eval(item Item) (bool, error) {
	_, ok := GetPath(item, c.path)
	return ok, nil
}

func (c *condAttrNotExists) Eval(item Item) (bool, error) {
	_, ok := GetPath(item, c.path)
	return !ok, nil
}

func (c *condAttrType) Eval(item Item) (bool, error) {
	av, ok := GetPath(item, c.path)
	if !ok {
		return false, nil
	}
	tv, tok, err := c.wantType.EvalOp(item)
	if err != nil || !tok || tv.S == nil {
		return false, err
	}
	return av.TypeCode() == *tv.S, nil
}

func (c *condBeginsWith) Eval(item Item) (bool, error) {
	av, ok := GetPath(item, c.path)
	if !ok {
		return false, nil
	}
	pv, pok, err := c.prefix.EvalOp(item)
	if err != nil || !pok {
		return false, err
	}
	if av.S != nil && pv.S != nil {
		return strings.HasPrefix(*av.S, *pv.S), nil
	}
	if av.HasB() && pv.HasB() {
		return bytes.HasPrefix(av.B, pv.B), nil
	}
	return false, nil
}

func (c *condContains) Eval(item Item) (bool, error) {
	av, ok := GetPath(item, c.path)
	if !ok {
		return false, nil
	}
	ov, ook, err := c.operand.EvalOp(item)
	if err != nil || !ook {
		return false, err
	}
	switch {
	case av.S != nil && ov.S != nil:
		return strings.Contains(*av.S, *ov.S), nil
	case av.HasSS() && ov.S != nil:
		for _, s := range av.SS {
			if s == *ov.S {
				return true, nil
			}
		}
		return false, nil
	case av.HasNS() && ov.N != nil:
		for _, n := range av.NS {
			if cmp, err := coretypes.CompareDecimal(n, *ov.N); err == nil && cmp == 0 {
				return true, nil
			}
		}
		return false, nil
	case av.HasBS() && ov.HasB():
		for _, b := range av.BS {
			if bytes.Equal(b, ov.B) {
				return true, nil
			}
		}
		return false, nil
	case av.HasL():
		for _, elem := range av.L {
			if AttributeValuesEqual(elem, ov) {
				return true, nil
			}
		}
		return false, nil
	default:
		return false, nil
	}
}

func (c *condCmp) Eval(item Item) (bool, error) {
	lv, lok, err := c.left.EvalOp(item)
	if err != nil {
		return false, err
	}
	rv, rok, err := c.right.EvalOp(item)
	if err != nil {
		return false, err
	}
	if !lok || !rok {
		if c.op == "<>" && lok != rok {
			return true, nil
		}
		return false, nil
	}
	if c.op == "=" {
		return AttributeValuesEqual(lv, rv), nil
	}
	if c.op == "<>" {
		return !AttributeValuesEqual(lv, rv), nil
	}
	cmp, ok := CompareScalarAV(lv, rv)
	if !ok {
		return false, nil
	}
	switch c.op {
	case "<":
		return cmp < 0, nil
	case "<=":
		return cmp <= 0, nil
	case ">":
		return cmp > 0, nil
	case ">=":
		return cmp >= 0, nil
	default:
		return false, nil
	}
}

func (c *condBetween) Eval(item Item) (bool, error) {
	v, vok, err := c.val.EvalOp(item)
	if err != nil || !vok {
		return false, err
	}
	lo, lok, err := c.lo.EvalOp(item)
	if err != nil || !lok {
		return false, err
	}
	hi, hok, err := c.hi.EvalOp(item)
	if err != nil || !hok {
		return false, err
	}
	c1, ok1 := CompareScalarAV(v, lo)
	c2, ok2 := CompareScalarAV(v, hi)
	return ok1 && ok2 && c1 >= 0 && c2 <= 0, nil
}

func (c *condIn) Eval(item Item) (bool, error) {
	v, vok, err := c.val.EvalOp(item)
	if err != nil || !vok {
		return false, err
	}
	for _, cand := range c.list {
		cv, cok, err := cand.EvalOp(item)
		if err != nil {
			return false, err
		}
		if cok && AttributeValuesEqual(v, cv) {
			return true, nil
		}
	}
	return false, nil
}

func (o *opPath) EvalOp(item Item) (AttributeValue, bool, error) {
	v, ok := GetPath(item, o.path)
	return v, ok, nil
}

func (o *opVal) EvalOp(_ Item) (AttributeValue, bool, error) {
	return o.val, true, nil
}

func (o *opSize) EvalOp(item Item) (AttributeValue, bool, error) {
	av, ok := GetPath(item, o.path)
	if !ok {
		return AttributeValue{}, false, nil
	}
	var sz int
	switch {
	case av.S != nil:
		sz = utf8.RuneCountInString(*av.S)
	case av.HasB():
		sz = len(av.B)
	case av.HasL():
		sz = len(av.L)
	case av.HasM():
		sz = len(av.M)
	case av.HasSS():
		sz = len(av.SS)
	case av.HasNS():
		sz = len(av.NS)
	case av.HasBS():
		sz = len(av.BS)
	default:
		return AttributeValue{}, false, nil
	}
	return NumAV(strconv.Itoa(sz)), true, nil
}

// CompareScalarAV compares two scalar AttributeValues of the same type ("S", "N", "B").
func CompareScalarAV(a, b AttributeValue) (int, bool) {
	if a.TypeCode() != b.TypeCode() {
		return 0, false
	}
	switch a.TypeCode() {
	case "S":
		switch {
		case *a.S < *b.S:
			return -1, true
		case *a.S > *b.S:
			return 1, true
		default:
			return 0, true
		}
	case "N":
		cmp, err := coretypes.CompareDecimal(*a.N, *b.N)
		if err != nil {
			return 0, false
		}
		return cmp, true
	case "B":
		return bytes.Compare(a.B, b.B), true
	default:
		return 0, false
	}
}

// MatchesKeyCondition evaluates kc against item in memory.
func MatchesKeyCondition(it Item, kc *ParsedKeyCondition) bool {
	if kc == nil {
		return true
	}
	pkVal, ok := it[kc.PKName]
	if !ok || !AttributeValuesEqual(pkVal, kc.PKValue) {
		return false
	}
	if !kc.HasSK {
		return true
	}
	skVal, ok := it[kc.SKName]
	if !ok {
		return false
	}
	switch kc.SKOp {
	case "=":
		return AttributeValuesEqual(skVal, kc.SKVal1)
	case "<", "<=", ">", ">=":
		cmp, ok := CompareScalarAV(skVal, kc.SKVal1)
		if !ok {
			return false
		}
		switch kc.SKOp {
		case "<":
			return cmp < 0
		case "<=":
			return cmp <= 0
		case ">":
			return cmp > 0
		case ">=":
			return cmp >= 0
		}
	case "BETWEEN":
		c1, ok1 := CompareScalarAV(skVal, kc.SKVal1)
		c2, ok2 := CompareScalarAV(skVal, kc.SKVal2)
		return ok1 && ok2 && c1 >= 0 && c2 <= 0
	case "begins_with":
		if skVal.S != nil && kc.SKVal1.S != nil {
			return strings.HasPrefix(*skVal.S, *kc.SKVal1.S)
		}
		if skVal.HasB() && kc.SKVal1.HasB() {
			return bytes.HasPrefix(skVal.B, kc.SKVal1.B)
		}
	}
	return false
}

// --- UpdateExpression Evaluation ---

// ApplyUpdate executes plan against a cloned Item and returns (newItem, updatedKeys, error).
func ApplyUpdate(orig Item, plan *UpdatePlan) (Item, map[string]struct{}, error) {
	if plan == nil {
		return CloneItem(orig), nil, nil
	}
	item := CloneItem(orig)
	if item == nil {
		item = make(Item)
	}
	updatedTop := make(map[string]struct{})

	for _, sa := range plan.Sets {
		val, err := sa.Expr.EvalSet(item)
		if err != nil {
			return nil, nil, err
		}
		if err := SetPathValue(item, sa.Path, val); err != nil {
			return nil, nil, err
		}
		updatedTop[sa.Path[0].Attr] = struct{}{}
	}

	for _, rp := range plan.Removes {
		RemovePathValue(item, rp)
		if len(rp) > 0 {
			updatedTop[rp[0].Attr] = struct{}{}
		}
	}

	for _, aa := range plan.Adds {
		cur, exists := GetPath(item, aa.Path)
		switch {
		case aa.Val.N != nil:
			if !exists {
				if err := SetPathValue(item, aa.Path, aa.Val); err != nil {
					return nil, nil, err
				}
			} else {
				if cur.N == nil {
					return nil, nil, validationErr("ADD numeric operand requires existing numeric attribute")
				}
				sum, err := coretypes.AddDecimals(*cur.N, *aa.Val.N)
				if err != nil {
					return nil, nil, validationErr(err.Error())
				}
				if err := SetPathValue(item, aa.Path, NumAV(sum)); err != nil {
					return nil, nil, err
				}
			}
		case aa.Val.HasSS():
			if !exists {
				if err := SetPathValue(item, aa.Path, aa.Val); err != nil {
					return nil, nil, err
				}
			} else {
				if !cur.HasSS() {
					return nil, nil, validationErr("ADD SS operand requires existing SS attribute")
				}
				merged := append(append([]string(nil), cur.SS...), aa.Val.SS...)
				nv, err := ValidateAndNormalize(SSAV(merged))
				if err != nil {
					return nil, nil, err
				}
				if err := SetPathValue(item, aa.Path, nv); err != nil {
					return nil, nil, err
				}
			}
		case aa.Val.HasNS():
			if !exists {
				if err := SetPathValue(item, aa.Path, aa.Val); err != nil {
					return nil, nil, err
				}
			} else {
				if !cur.HasNS() {
					return nil, nil, validationErr("ADD NS operand requires existing NS attribute")
				}
				merged := append(append([]string(nil), cur.NS...), aa.Val.NS...)
				nv, err := ValidateAndNormalize(NSAV(merged))
				if err != nil {
					return nil, nil, err
				}
				if err := SetPathValue(item, aa.Path, nv); err != nil {
					return nil, nil, err
				}
			}
		case aa.Val.HasBS():
			if !exists {
				if err := SetPathValue(item, aa.Path, aa.Val); err != nil {
					return nil, nil, err
				}
			} else {
				if !cur.HasBS() {
					return nil, nil, validationErr("ADD BS operand requires existing BS attribute")
				}
				merged := append(append([][]byte(nil), cur.BS...), aa.Val.BS...)
				nv, err := ValidateAndNormalize(BSAV(merged))
				if err != nil {
					return nil, nil, err
				}
				if err := SetPathValue(item, aa.Path, nv); err != nil {
					return nil, nil, err
				}
			}
		default:
			return nil, nil, validationErr("ADD supports only Number or Set types")
		}
		updatedTop[aa.Path[0].Attr] = struct{}{}
	}

	for _, da := range plan.Deletes {
		cur, exists := GetPath(item, da.Path)
		if !exists {
			continue
		}
		switch {
		case da.Val.HasSS() && cur.HasSS():
			rm := make(map[string]struct{}, len(da.Val.SS))
			for _, s := range da.Val.SS {
				rm[s] = struct{}{}
			}
			var kept []string
			for _, s := range cur.SS {
				if _, drop := rm[s]; !drop {
					kept = append(kept, s)
				}
			}
			if len(kept) == 0 {
				RemovePathValue(item, da.Path)
			} else {
				sort.Strings(kept)
				if err := SetPathValue(item, da.Path, SSAV(kept)); err != nil {
					return nil, nil, err
				}
			}
		case da.Val.HasNS() && cur.HasNS():
			rmELEN := make(map[string]struct{}, len(da.Val.NS))
			for _, n := range da.Val.NS {
				e, _ := coretypes.EncodeELEN(n)
				rmELEN[e] = struct{}{}
			}
			var kept []string
			for _, n := range cur.NS {
				e, _ := coretypes.EncodeELEN(n)
				if _, drop := rmELEN[e]; !drop {
					kept = append(kept, n)
				}
			}
			if len(kept) == 0 {
				RemovePathValue(item, da.Path)
			} else {
				if err := SetPathValue(item, da.Path, NSAV(kept)); err != nil {
					return nil, nil, err
				}
			}
		case da.Val.HasBS() && cur.HasBS():
			var kept [][]byte
			for _, b := range cur.BS {
				drop := false
				for _, rb := range da.Val.BS {
					if bytes.Equal(b, rb) {
						drop = true
						break
					}
				}
				if !drop {
					kept = append(kept, b)
				}
			}
			if len(kept) == 0 {
				RemovePathValue(item, da.Path)
			} else {
				if err := SetPathValue(item, da.Path, BSAV(kept)); err != nil {
					return nil, nil, err
				}
			}
		default:
			return nil, nil, validationErr("DELETE requires matching Set types")
		}
		updatedTop[da.Path[0].Attr] = struct{}{}
	}

	return item, updatedTop, nil
}

func (s *setVal) EvalSet(_ Item) (AttributeValue, error) {
	return s.val, nil
}

func (s *setPath) EvalSet(item Item) (AttributeValue, error) {
	v, ok := GetPath(item, s.path)
	if !ok {
		return AttributeValue{}, validationErr("Path referenced in SET RHS does not exist")
	}
	return v, nil
}

func (s *setArith) EvalSet(item Item) (AttributeValue, error) {
	l, err := s.left.EvalSet(item)
	if err != nil {
		return AttributeValue{}, err
	}
	r, err := s.right.EvalSet(item)
	if err != nil {
		return AttributeValue{}, err
	}
	if l.N == nil || r.N == nil {
		return AttributeValue{}, validationErr("Arithmetic '+'/'-' requires Number operands")
	}
	var out string
	if s.op == "+" {
		out, err = coretypes.AddDecimals(*l.N, *r.N)
	} else {
		out, err = coretypes.SubDecimals(*l.N, *r.N)
	}
	if err != nil {
		return AttributeValue{}, validationErr(err.Error())
	}
	return NumAV(out), nil
}

func (s *setIfNotExists) EvalSet(item Item) (AttributeValue, error) {
	if v, ok := GetPath(item, s.path); ok {
		return v, nil
	}
	return s.def.EvalSet(item)
}

func (s *setListAppend) EvalSet(item Item) (AttributeValue, error) {
	a, err := s.first.EvalSet(item)
	if err != nil {
		return AttributeValue{}, err
	}
	b, err := s.second.EvalSet(item)
	if err != nil {
		return AttributeValue{}, err
	}
	if !a.HasL() || !b.HasL() {
		return AttributeValue{}, validationErr("list_append requires List operands")
	}
	out := make([]AttributeValue, 0, len(a.L)+len(b.L))
	out = append(out, a.L...)
	out = append(out, b.L...)
	return ListAV(out), nil
}

// ApplyProjection projects item onto the attributes specified in paths.
func ApplyProjection(item Item, paths []DocPath) Item {
	if len(paths) == 0 || item == nil {
		return item
	}
	out := make(Item)
	for _, p := range paths {
		if v, ok := GetPath(item, p); ok {
			_ = setProjectionPath(out, p, v)
		}
	}
	return out
}

func setProjectionPath(out Item, p DocPath, v AttributeValue) error {
	if len(p) == 1 && !p[0].IsIndex {
		out[p[0].Attr] = CloneAV(v)
		return nil
	}
	if !p[0].IsIndex {
		if _, exists := out[p[0].Attr]; !exists {
			if len(p) > 1 && !p[1].IsIndex {
				out[p[0].Attr] = MapAV(map[string]AttributeValue{})
			}
		}
	}
	return SetPathValue(out, p, v)
}
