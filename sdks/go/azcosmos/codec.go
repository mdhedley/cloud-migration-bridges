package azcosmos

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
)

const (
	MaxCosmosItemBytes        = 2 * 1024 * 1024
	FirestoreNativeLimitBytes = 1048576
	OverflowCollection        = "_cosmos_overflow"
	OverflowChunkSize         = 700 * 1024
	OverflowCountField        = "_cosmos_overflow_chunks"
	OverflowSizeField         = "_cosmos_overflow_bytes"
	MaxPatchOps               = 10
	StrictRawField            = "_cosmos_raw"
	StrictPKField             = "_cosmos_pk"
	StrictVerField            = "_cosmos_schema_v"
	ExpireAtField             = "_bridge_expire_at"
)

type OverflowMode string

const (
	OverflowAutoChunk OverflowMode = "AUTO_CHUNK"
	OverflowReject413 OverflowMode = "REJECT_413"
)

var (
	ErrBadRequest         = errors.New("cosmos: bad request")
	ErrNotFound           = errors.New("cosmos: not found")
	ErrConflict           = errors.New("cosmos: conflict")
	ErrPreconditionFailed = errors.New("cosmos: precondition failed")
	ErrPayloadTooLarge    = errors.New("cosmos: payload too large")
)

type BridgeError struct {
	Sentinel   error
	StatusCode int
	Substatus  int
	Message    string
}

func (e *BridgeError) Error() string { return e.Message }
func (e *BridgeError) Unwrap() error { return e.Sentinel }

type BatchResultEntry struct {
	StatusCode int
	ETag       string
}

type BatchFailedError struct {
	StatusCode int
	Message    string
	Results    []BatchResultEntry
}

func (e *BatchFailedError) Error() string { return e.Message }

type PatchOp struct {
	Op    string
	Path  string
	From  string
	Value any
}

type OverflowChunk struct {
	ID     string
	Fields map[string]any
}

type ChunkFetcher func(chunkID string) (map[string]any, error)

func IsPlainSafeKey(s string) bool {
	if len(s) == 0 || len(s) > 256 {
		return false
	}
	if s == "." || s == ".." || (strings.HasPrefix(s, "__") && strings.HasSuffix(s, "__")) {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlnum := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
		if isAlnum || c == '_' || c == '-' || c == '#' || c == ':' || c == '@' || c == '.' {
			continue
		}
		return false
	}
	return true
}

func EncodeDocKeyComponent(value string) string {
	if IsPlainSafeKey(value) {
		return value
	}
	return "~b64u~" + base64.RawURLEncoding.EncodeToString([]byte(value))
}

func EncodeOrderedStringKey(value string) string {
	if IsPlainSafeKey(value) {
		return value
	}
	return "~x~" + hex.EncodeToString([]byte(value))
}

func CosmosDocID(partitionKey any, itemID string) string {
	pk := "__undefined__"
	if partitionKey != nil {
		pk = fmt.Sprint(partitionKey)
	}
	return EncodeDocKeyComponent(pk) + "#~#" + EncodeDocKeyComponent(itemID)
}

func TableDocID(pk, rk string) string {
	return EncodeDocKeyComponent(pk) + "#~#" + EncodeOrderedStringKey(rk)
}

func OverflowChunkID(containerID, docID string, idx int) string {
	return fmt.Sprintf("%s__%s__%04d", containerID, docID, idx)
}

func deterministicRID(parts ...string) string {
	h := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return base64.RawURLEncoding.EncodeToString(h[:9])
}

func FormatCosmosETag(tsNs int64) string {
	return fmt.Sprintf(`"%020d"`, tsNs)
}

func ParseCosmosETag(etag string) (int64, error) {
	s := strings.TrimSpace(etag)
	s = strings.TrimPrefix(s, "W/")
	s = strings.Trim(strings.TrimSpace(s), `"`)
	ns, err := strconv.ParseInt(s, 10, 64)
	if err != nil || ns <= 0 {
		return 0, &BridgeError{Sentinel: ErrPreconditionFailed, StatusCode: 412, Message: fmt.Sprintf("invalid cosmos etag %q", etag)}
	}
	return ns, nil
}

func FormatAzureTableETag(gen int64) string {
	return fmt.Sprintf(`"0x%016X"`, gen)
}

func StripSystemFields(doc map[string]any) map[string]any {
	out := make(map[string]any, len(doc))
	for k, v := range doc {
		switch k {
		case "_rid", "_self", "_etag", "_ts", "_attachments":
			continue
		default:
			out[k] = cloneValue(v)
		}
	}
	return out
}

func IsDocExpired(fields map[string]any) bool {
	if fields == nil {
		return false
	}
	raw, ok := fields[ExpireAtField]
	if !ok || raw == nil {
		return false
	}
	if t, ok := raw.(time.Time); ok {
		return !t.After(time.Now().UTC())
	}
	return false
}

func cloneValue(v any) any {
	switch tv := v.(type) {
	case map[string]any:
		cp := make(map[string]any, len(tv))
		for k, val := range tv {
			cp[k] = cloneValue(val)
		}
		return cp
	case []any:
		cp := make([]any, len(tv))
		for i, val := range tv {
			cp[i] = cloneValue(val)
		}
		return cp
	default:
		return v
	}
}

func EncodeCosmosDocumentWithOverflow(
	item map[string]any,
	partitionKey any,
	containerID string,
	docID string,
	mode core.SchemaMode,
	overflow OverflowMode,
	strictLimit bool,
) (map[string]any, []OverflowChunk, error) {
	if item == nil {
		return nil, nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "Document cannot be nil"}
	}
	id, ok := item["id"].(string)
	if !ok || strings.TrimSpace(id) == "" {
		return nil, nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "Document must contain a non-empty string 'id'"}
	}

	clean := StripSystemFields(item)
	raw, err := json.Marshal(clean)
	if err != nil {
		return nil, nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "invalid document json"}
	}
	if strictLimit && len(raw) > MaxCosmosItemBytes {
		return nil, nil, &BridgeError{Sentinel: ErrPayloadTooLarge, StatusCode: 413, Message: "item exceeds 2 MiB limit"}
	}

	var expireAt *time.Time
	if ttlRaw, exists := clean["ttl"]; exists && ttlRaw != nil {
		ttlSec, ok := toInt64(ttlRaw)
		if !ok {
			return nil, nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "Document 'ttl' field must be an integer"}
		}
		if ttlSec == -1 {
			expireAt = nil
		} else if ttlSec <= 0 {
			return nil, nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "Document 'ttl' must be -1 or a positive integer"}
		} else {
			t := time.Now().UTC().Add(time.Duration(ttlSec) * time.Second)
			expireAt = &t
		}
	}

	pkStr := "__undefined__"
	if partitionKey != nil {
		pkStr = fmt.Sprint(partitionKey)
	}

	var fields map[string]any
	var overflowChunks []OverflowChunk

	if len(raw) > FirestoreNativeLimitBytes {
		if overflow == OverflowReject413 {
			return nil, nil, &BridgeError{Sentinel: ErrPayloadTooLarge, StatusCode: 413, Message: "item exceeds 1 MiB Firestore limit under REJECT_413"}
		}
		numChunks := (len(raw) + OverflowChunkSize - 1) / OverflowChunkSize
		fields = map[string]any{
			"id":               id,
			OverflowCountField: int64(numChunks),
			OverflowSizeField:  int64(len(raw)),
			StrictPKField:      pkStr,
		}
		if ttl, exists := clean["ttl"]; exists {
			fields["ttl"] = ttl
		}
		overflowChunks = make([]OverflowChunk, 0, numChunks)
		for i := 0; i < numChunks; i++ {
			start := i * OverflowChunkSize
			end := start + OverflowChunkSize
			if end > len(raw) {
				end = len(raw)
			}
			cfields := map[string]any{
				"chunk": base64.StdEncoding.EncodeToString(raw[start:end]),
			}
			if expireAt != nil {
				cfields[ExpireAtField] = *expireAt
			}
			overflowChunks = append(overflowChunks, OverflowChunk{
				ID:     OverflowChunkID(containerID, docID, i),
				Fields: cfields,
			})
		}
	} else if mode == core.StrictEnvelope {
		fields = map[string]any{
			"id":           id,
			StrictRawField: string(raw),
			StrictPKField:  pkStr,
			StrictVerField: int64(1),
		}
		if ttl, exists := clean["ttl"]; exists {
			fields["ttl"] = ttl
		}
	} else {
		fields = cloneValue(clean).(map[string]any)
	}

	if expireAt != nil {
		fields[ExpireAtField] = *expireAt
	} else {
		delete(fields, ExpireAtField)
	}
	return fields, overflowChunks, nil
}

func ItemToDocumentFields(item map[string]any, partitionKey any, mode core.SchemaMode, overflow OverflowMode, strictLimit bool) (map[string]any, error) {
	fields, _, err := EncodeCosmosDocumentWithOverflow(item, partitionKey, "", "", mode, overflow, strictLimit)
	return fields, err
}

func DocumentFieldsToCosmosItemWithFetcher(
	fields map[string]any,
	dbID, collID, docID string,
	updateNs int64,
	fetcher ChunkFetcher,
) (map[string]any, error) {
	var out map[string]any
	if nChunks, ok := toInt64(fields[OverflowCountField]); ok && nChunks > 0 {
		if fetcher == nil {
			return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "overflow document requires chunk fetcher"}
		}
		var rawBuf []byte
		for i := 0; i < int(nChunks); i++ {
			cid := OverflowChunkID(collID, docID, i)
			cdoc, err := fetcher(cid)
			if err != nil {
				return nil, err
			}
			if cdoc == nil {
				return nil, &BridgeError{Sentinel: ErrNotFound, StatusCode: 404, Message: "missing overflow chunk " + cid}
			}
			b64, _ := cdoc["chunk"].(string)
			part, err := base64.StdEncoding.DecodeString(b64)
			if err != nil {
				return nil, err
			}
			rawBuf = append(rawBuf, part...)
		}
		if err := json.Unmarshal(rawBuf, &out); err != nil {
			return nil, err
		}
	} else if rawStr, ok := fields[StrictRawField].(string); ok {
		if err := json.Unmarshal([]byte(rawStr), &out); err != nil {
			return nil, err
		}
	} else {
		out = make(map[string]any, len(fields))
		for k, v := range fields {
			if k == ExpireAtField {
				continue
			}
			out[k] = cloneValue(v)
		}
	}
	itemID := docID
	if idVal, ok := out["id"].(string); ok && idVal != "" {
		itemID = idVal
	} else if idVal, ok := fields["id"].(string); ok && idVal != "" {
		itemID = idVal
		out["id"] = idVal
	}
	out["_rid"] = deterministicRID("doc", dbID, collID, docID)
	out["_self"] = fmt.Sprintf("dbs/%s/colls/%s/docs/%s/", url.PathEscape(dbID), url.PathEscape(collID), url.PathEscape(itemID))
	out["_etag"] = FormatCosmosETag(updateNs)
	out["_attachments"] = "attachments/"
	out["_ts"] = updateNs / 1_000_000_000
	return out, nil
}

func DocumentFieldsToCosmosItem(fields map[string]any, dbID, collID, docID string, updateNs int64) (map[string]any, error) {
	return DocumentFieldsToCosmosItemWithFetcher(fields, dbID, collID, docID, updateNs, nil)
}

func toInt64(v any) (int64, bool) {
	switch tv := v.(type) {
	case int:
		return int64(tv), true
	case int32:
		return int64(tv), true
	case int64:
		return tv, true
	case float32:
		f := float64(tv)
		if math.IsNaN(f) || math.IsInf(f, 0) || math.Trunc(f) != f {
			return 0, false
		}
		return int64(f), true
	case float64:
		if math.IsNaN(tv) || math.IsInf(tv, 0) || math.Trunc(tv) != tv {
			return 0, false
		}
		return int64(tv), true
	case json.Number:
		i, err := tv.Int64()
		return i, err == nil
	default:
		return 0, false
	}
}

var (
	condPattern = regexp.MustCompile(`(?i)^\s*from\s+(\w+)\s+where\s+(.+)$`)
)

func ApplyPatch(existing map[string]any, ops []PatchOp, condition string) (map[string]any, error) {
	if len(ops) == 0 || len(ops) > MaxPatchOps {
		return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "patch requires 1..10 operations"}
	}
	doc := cloneValue(existing).(map[string]any)
	if strings.TrimSpace(condition) != "" {
		ok, err := evalPatchCondition(doc, condition)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, &BridgeError{Sentinel: ErrPreconditionFailed, StatusCode: 412, Message: "patch condition failed"}
		}
	}
	for _, op := range ops {
		kind := strings.ToLower(strings.TrimSpace(op.Op))
		segs, err := parsePatchSegments(op.Path)
		if err != nil {
			return nil, err
		}
		switch kind {
		case "add", "set", "replace":
			if err := applySet(doc, segs, cloneValue(op.Value), kind == "replace", kind == "add"); err != nil {
				return nil, err
			}
		case "remove":
			if _, err := removePath(doc, segs); err != nil {
				return nil, err
			}
		case "incr":
			if err := applyIncr(doc, segs, op.Value); err != nil {
				return nil, err
			}
		case "move":
			fromSegs, ferr := parsePatchSegments(op.From)
			if ferr != nil {
				return nil, ferr
			}
			val, err := removePath(doc, fromSegs)
			if err != nil {
				return nil, err
			}
			if err := applySet(doc, segs, val, false, true); err != nil {
				return nil, err
			}
		default:
			return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "unsupported patch op: " + op.Op}
		}
	}
	return doc, nil
}

func parsePatchSegments(path string) ([]string, error) {
	if !strings.HasPrefix(path, "/") || path == "/" {
		return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "invalid patch path: " + path}
	}
	raw := strings.Split(path[1:], "/")
	segs := make([]string, len(raw))
	for i, s := range raw {
		segs[i] = strings.ReplaceAll(strings.ReplaceAll(s, "~1", "/"), "~0", "~")
	}
	return segs, nil
}

func resolvePatchParent(doc map[string]any, segs []string, createMissing bool) (any, string, error) {
	var cur any = doc
	for i := 0; i < len(segs)-1; i++ {
		seg := segs[i]
		switch node := cur.(type) {
		case map[string]any:
			next, exists := node[seg]
			if !exists || next == nil {
				if !createMissing {
					return nil, "", &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "missing path segment " + seg}
				}
				child := map[string]any{}
				node[seg] = child
				next = child
			}
			cur = next
		case []any:
			idx, err := strconv.Atoi(seg)
			if err != nil || idx < 0 || idx >= len(node) {
				return nil, "", &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "invalid array index " + seg}
			}
			cur = node[idx]
		default:
			return nil, "", &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "invalid patch path"}
		}
	}
	return cur, segs[len(segs)-1], nil
}

func applySet(doc map[string]any, segs []string, val any, mustExist, allowAppend bool) error {
	if allowAppend && len(segs) >= 2 && segs[len(segs)-1] == "-" {
		grand, arrField, err := resolvePatchParent(doc, segs[:len(segs)-1], true)
		if err != nil {
			return err
		}
		gm, ok := grand.(map[string]any)
		if !ok {
			return &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "array parent must be an object"}
		}
		existing, exists := gm[arrField]
		if !exists || existing == nil {
			gm[arrField] = []any{val}
			return nil
		}
		arr, ok := existing.([]any)
		if !ok {
			return &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: fmt.Sprintf("field %q is not an array", arrField)}
		}
		gm[arrField] = append(arr, val)
		return nil
	}

	parent, leaf, err := resolvePatchParent(doc, segs, !mustExist)
	if err != nil {
		return err
	}
	switch c := parent.(type) {
	case map[string]any:
		if mustExist {
			if _, ok := c[leaf]; !ok {
				return &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "replace path missing"}
			}
		}
		c[leaf] = val
		return nil
	case []any:
		idx, err := strconv.Atoi(leaf)
		if err != nil || idx < 0 || (allowAppend && idx > len(c)) || (!allowAppend && idx >= len(c)) {
			return &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "invalid array index " + leaf}
		}
		if allowAppend {
			if len(segs) < 2 {
				return &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "invalid array parent"}
			}
			grand, arrField, gerr := resolvePatchParent(doc, segs[:len(segs)-1], false)
			if gerr != nil {
				return gerr
			}
			updated := make([]any, 0, len(c)+1)
			updated = append(updated, c[:idx]...)
			updated = append(updated, val)
			updated = append(updated, c[idx:]...)
			if gm, ok := grand.(map[string]any); ok {
				gm[arrField] = updated
			}
		} else {
			c[idx] = val
		}
		return nil
	default:
		return &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "unsupported patch target"}
	}
}

func removePath(doc map[string]any, segs []string) (any, error) {
	parent, leaf, err := resolvePatchParent(doc, segs, false)
	if err != nil {
		return nil, err
	}
	switch c := parent.(type) {
	case map[string]any:
		val, exists := c[leaf]
		if !exists {
			return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "missing remove target"}
		}
		delete(c, leaf)
		return val, nil
	case []any:
		idx, err := strconv.Atoi(leaf)
		if err != nil || idx < 0 || idx >= len(c) {
			return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "invalid array index for remove: " + leaf}
		}
		removed := c[idx]
		if len(segs) >= 2 {
			grand, arrField, gerr := resolvePatchParent(doc, segs[:len(segs)-1], false)
			if gerr != nil {
				return nil, gerr
			}
			updated := make([]any, 0, len(c)-1)
			updated = append(updated, c[:idx]...)
			updated = append(updated, c[idx+1:]...)
			if gm, ok := grand.(map[string]any); ok {
				gm[arrField] = updated
			}
		}
		return removed, nil
	default:
		return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "missing remove parent"}
	}
}

func applyIncr(doc map[string]any, segs []string, deltaRaw any) error {
	parent, leaf, err := resolvePatchParent(doc, segs, false)
	if err != nil {
		return err
	}
	m, ok := parent.(map[string]any)
	if !ok {
		return &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "invalid incr parent"}
	}
	curF, _ := toFloat64(m[leaf])
	deltaF, ok := toFloat64(deltaRaw)
	if !ok {
		return &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "invalid incr delta"}
	}
	sum := curF + deltaF
	if math.Abs(sum-math.Trunc(sum)) < 1e-12 {
		m[leaf] = int64(sum)
	} else {
		m[leaf] = sum
	}
	return nil
}

func toFloat64(v any) (float64, bool) {
	switch tv := v.(type) {
	case int:
		return float64(tv), true
	case int32:
		return float64(tv), true
	case int64:
		return float64(tv), true
	case float32:
		return float64(tv), true
	case float64:
		return tv, true
	default:
		return 0, false
	}
}

func evalPatchCondition(doc map[string]any, cond string) (bool, error) {
	alias := "c"
	expr := strings.TrimSpace(cond)
	if m := condPattern.FindStringSubmatch(cond); m != nil {
		alias, expr = m[1], strings.TrimSpace(m[2])
	}
	return evalSQLPredicate(expr, map[string]any{alias: doc}, nil)
}
