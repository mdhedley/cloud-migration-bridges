package cosmoscore

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
)

const (
	// MaxCosmosItemBytes is Cosmos DB's 2 MiB hard item limit.
	MaxCosmosItemBytes = 2 * 1024 * 1024
	// FirestoreNativeLimitBytes is Firestore's 1 MiB document limit.
	FirestoreNativeLimitBytes = 1048576
	// OverflowCollection is the sub-collection used by AUTO_CHUNK overflow storage.
	OverflowCollection = "_cosmos_overflow"
	// OverflowChunkSize is the per-chunk byte ceiling for AUTO_CHUNK overflow storage.
	OverflowChunkSize = 700 * 1024

	StrictRawField     = "_cosmos_raw"
	StrictPKField      = "_cosmos_pk"
	StrictVerField     = "_cosmos_schema_v"
	OverflowCountField = "_cosmos_overflow_chunks"
	OverflowSizeField  = "_cosmos_overflow_bytes"
)

// OverflowMode configures handling of (1 MiB, 2 MiB] items.
type OverflowMode string

const (
	OverflowAutoChunk OverflowMode = "AUTO_CHUNK"
	OverflowReject413 OverflowMode = "REJECT_413"
)

// OverflowChunk represents a single chunk document stored in OverflowCollection.
type OverflowChunk struct {
	ID       string
	Fields   map[string]any
	ExpireAt *time.Time
}

// DeterministicRID computes a Cosmos-compatible ResourceId string from parts.
func DeterministicRID(parts ...string) string {
	encodeRIDBytes := func(raw []byte) string {
		// Azure Cosmos ResourceId strings use standard padded Base64 with '/' replaced by '-'.
		return strings.ReplaceAll(base64.StdEncoding.EncodeToString(raw), "/", "-")
	}
	dbBytes := func(db string) [4]byte {
		h := sha256.Sum256([]byte("db\x00" + db))
		var b [4]byte
		copy(b[:], h[:4])
		b[0] |= 1    // non-zero database id
		b[3] &= 0x7f // positive int32 in little-endian
		return b
	}
	collBytes := func(db, coll string) [4]byte {
		h := sha256.Sum256([]byte("coll\x00" + db + "\x00" + coll))
		var b [4]byte
		copy(b[:], h[:4])
		b[0] |= 0x81 // non-zero with DocumentCollection flag bit (0x80 on byte 4 of 8-byte RID)
		return b
	}
	docBytes := func(db, coll, docID string) [8]byte {
		h := sha256.Sum256([]byte("doc\x00" + db + "\x00" + coll + "\x00" + docID))
		var b [8]byte
		copy(b[:], h[:8])
		b[0] |= 1
		b[7] &= 0x0f // top nibble 0x0 denotes Document in Cosmos ResourceId
		return b
	}

	if len(parts) >= 2 && parts[0] == "db" {
		b := dbBytes(parts[1])
		return encodeRIDBytes(b[:])
	}
	if len(parts) >= 3 && parts[0] == "coll" {
		var raw [8]byte
		db := dbBytes(parts[1])
		cl := collBytes(parts[1], parts[2])
		copy(raw[0:4], db[:])
		copy(raw[4:8], cl[:])
		return encodeRIDBytes(raw[:])
	}
	if len(parts) >= 4 && parts[0] == "doc" {
		var raw [16]byte
		db := dbBytes(parts[1])
		cl := collBytes(parts[1], parts[2])
		dc := docBytes(parts[1], parts[2], parts[3])
		copy(raw[0:4], db[:])
		copy(raw[4:8], cl[:])
		copy(raw[8:16], dc[:])
		return encodeRIDBytes(raw[:])
	}

	h := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	var raw [16]byte
	copy(raw[:], h[:16])
	raw[0] |= 1
	raw[3] &= 0x7f
	raw[4] |= 0x81
	raw[8] |= 1
	raw[15] &= 0x0f
	return encodeRIDBytes(raw[:])
}

// FormatCosmosETag formats updateTime into a quoted 20-digit nanosecond ETag.
func FormatCosmosETag(t time.Time) string {
	return fmt.Sprintf(`"%020d"`, t.UTC().UnixNano())
}

// ParseCosmosETag parses a Cosmos ETag header value back into a nanosecond UTC timestamp.
func ParseCosmosETag(etag string) (time.Time, *coretypes.QueryError) {
	s := strings.TrimSpace(etag)
	s = strings.TrimPrefix(s, "W/")
	s = strings.Trim(strings.TrimSpace(s), `"`)
	if s == "" {
		return time.Time{}, coretypes.NewPreconditionFailedError("PreconditionFailed", "empty etag")
	}
	ns, err := strconv.ParseInt(s, 10, 64)
	if err != nil || ns <= 0 {
		return time.Time{}, coretypes.NewPreconditionFailedError("PreconditionFailed", fmt.Sprintf("invalid cosmos etag %q", etag))
	}
	return time.Unix(0, ns).UTC(), nil
}

// FormatAzureTableETag formats a monotonic generation/nanosecond value as an Azure Table ETag.
func FormatAzureTableETag(gen int64) string {
	return fmt.Sprintf(`"0x%016X"`, gen)
}

// FormatCosmosSessionToken formats a monotonic GlobalLSN session token.
func FormatCosmosSessionToken(lsn int64) string {
	if lsn < 0 {
		lsn = 0
	}
	return fmt.Sprintf("0:0#%d", lsn)
}

// ComputeRequestCharge synthesizes RU charge per spec §2.2.
func ComputeRequestCharge(bytesLen int, isWrite bool, scannedDocs int) string {
	if bytesLen < 1 {
		bytesLen = 1
	}
	kb := math.Ceil(float64(bytesLen) / 1024.0)
	if kb < 1 {
		kb = 1
	}
	var ru float64
	if scannedDocs > 0 {
		ru = 1.0 + 0.5*float64(scannedDocs)
	} else if isWrite {
		ru = 5.0 * kb
	} else {
		ru = math.Max(1.0, kb)
	}
	return fmt.Sprintf("%.2f", ru)
}

// CosmosDocID returns the deterministic storage ID `<enc_pk>#~#<enc_id>`.
func CosmosDocID(pkKey, docID string) string {
	return coretypes.CompositeDocID(
		coretypes.EncodeDocKeyComponent(pkKey),
		coretypes.EncodeDocKeyComponent(docID),
	)
}

// OverflowChunkID returns the deterministic overflow chunk document ID.
func OverflowChunkID(containerID, docID string, idx int) string {
	return fmt.Sprintf("%s__%s__%04d", containerID, docID, idx)
}

// CanonicalPKElement converts a partition key value into its canonical string key representation.
func CanonicalPKElement(v any) string {
	switch tv := v.(type) {
	case nil:
		return "__null__"
	case string:
		return tv
	case bool:
		return strconv.FormatBool(tv)
	case float64:
		return strconv.FormatFloat(tv, 'f', -1, 64)
	case float32:
		return strconv.FormatFloat(float64(tv), 'f', -1, 32)
	case int:
		return strconv.Itoa(tv)
	case int32:
		return strconv.FormatInt(int64(tv), 10)
	case int64:
		return strconv.FormatInt(tv, 10)
	case uint64:
		return strconv.FormatUint(tv, 10)
	case json.Number:
		return tv.String()
	case map[string]any:
		if len(tv) == 0 {
			return "__undefined__"
		}
		b, _ := json.Marshal(tv)
		return string(b)
	default:
		b, _ := json.Marshal(tv)
		return string(b)
	}
}

// DerivePartitionKeyFromDoc extracts canonical PK from document fields using pkPaths.
func DerivePartitionKeyFromDoc(pkPaths []string, doc map[string]any) (string, bool) {
	if len(pkPaths) == 0 {
		return "", false
	}
	parts := make([]string, len(pkPaths))
	for i, path := range pkPaths {
		val, ok := GetJSONPointerValue(doc, path)
		if !ok {
			parts[i] = "__undefined__"
		} else {
			parts[i] = CanonicalPKElement(val)
		}
	}
	return strings.Join(parts, "|"), true
}

// GetJSONPointerValue resolves an RFC 6901 JSON Pointer against doc.
func GetJSONPointerValue(doc map[string]any, pointer string) (any, bool) {
	trimmed := strings.TrimPrefix(pointer, "/")
	if trimmed == "" {
		return nil, false
	}
	segs := strings.Split(trimmed, "/")
	var cur any = doc
	for _, seg := range segs {
		seg = strings.ReplaceAll(strings.ReplaceAll(seg, "~1", "/"), "~0", "~")
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		v, exists := m[seg]
		if !exists {
			return nil, false
		}
		cur = v
	}
	return cur, true
}

// JSONPointerToDotPath converts a JSON pointer like "/pk" or "/a/b" to "pk" or "a.b".
func JSONPointerToDotPath(pointer string) string {
	trimmed := strings.TrimPrefix(strings.TrimSpace(pointer), "/")
	if trimmed == "" {
		return ""
	}
	segs := strings.Split(trimmed, "/")
	for i, s := range segs {
		segs[i] = strings.ReplaceAll(strings.ReplaceAll(s, "~1", "/"), "~0", "~")
		if strings.Contains(segs[i], ".") {
			return ""
		}
	}
	return strings.Join(segs, ".")
}

// ComputeExpireAt computes expiration time from document ttl / container defaultTTL.
// When ttl == -1, expiration is explicitly disabled (returns nil) and ttl=-1 is preserved.
func ComputeExpireAt(doc map[string]any, defaultTTL int64, now time.Time) (*time.Time, *coretypes.QueryError) {
	if rawTTL, exists := doc["ttl"]; exists && rawTTL != nil {
		ttlSec, ok := ToInt64(rawTTL)
		if !ok {
			return nil, coretypes.NewBadRequestError("BadRequest", "Document 'ttl' field must be an integer")
		}
		if ttlSec == -1 {
			return nil, nil
		}
		if ttlSec <= 0 {
			return nil, coretypes.NewBadRequestError("BadRequest", "Document 'ttl' must be -1 or a positive integer")
		}
		exp := now.UTC().Add(time.Duration(ttlSec) * time.Second)
		return &exp, nil
	}
	if defaultTTL > 0 {
		exp := now.UTC().Add(time.Duration(defaultTTL) * time.Second)
		return &exp, nil
	}
	return nil, nil
}

// StripSystemFields removes Cosmos system properties before storing in BILINGUAL_NATIVE mode.
func StripSystemFields(doc map[string]any) map[string]any {
	out := make(map[string]any, len(doc))
	for k, v := range doc {
		switch k {
		case "_rid", "_self", "_etag", "_ts", "_attachments":
			continue
		default:
			out[k] = CloneValue(v)
		}
	}
	return out
}

// EncodeCosmosDocFields prepares storage fields, optional overflow chunks, and
// optional expiration timestamp according to SchemaMode, OverflowMode, and strictLimit.
func EncodeCosmosDocFields(
	containerID string,
	docID string,
	pkKey string,
	payload map[string]any,
	defaultTTL int64,
	mode coretypes.SchemaMode,
	overflow OverflowMode,
	strictLimit bool,
	now time.Time,
) (map[string]any, []OverflowChunk, *time.Time, *coretypes.QueryError) {
	if payload == nil {
		return nil, nil, nil, coretypes.NewBadRequestError("BadRequest", "Document cannot be nil")
	}
	id, _ := payload["id"].(string)
	if strings.TrimSpace(id) == "" {
		return nil, nil, nil, coretypes.NewBadRequestError("BadRequest", "Document must contain a non-empty string 'id'")
	}

	cleaned := StripSystemFields(payload)
	rawBytes, err := json.Marshal(cleaned)
	if err != nil {
		return nil, nil, nil, coretypes.NewBadRequestError("BadRequest", "Invalid document JSON")
	}

	if strictLimit && len(rawBytes) > MaxCosmosItemBytes {
		return nil, nil, nil, &coretypes.QueryError{
			HTTPStatus: 413,
			Code:       "RequestEntityTooLarge",
			Kind:       "payload_too_large",
			Message:    "Request size is too large (exceeds 2 MiB Cosmos item limit)",
		}
	}

	expireAt, qerr := ComputeExpireAt(cleaned, defaultTTL, now)
	if qerr != nil {
		return nil, nil, nil, qerr
	}

	var fields map[string]any
	var overflowChunks []OverflowChunk

	if len(rawBytes) > FirestoreNativeLimitBytes {
		if overflow == OverflowReject413 {
			return nil, nil, nil, &coretypes.QueryError{
				HTTPStatus: 413,
				Code:       "RequestEntityTooLarge",
				Kind:       "payload_too_large",
				Message:    "Request size is too large for Firestore 1 MiB limit under LARGE_ITEM_OVERFLOW_MODE=REJECT_413",
			}
		}
		const maxOverflowBytes = 64 << 20
		if len(rawBytes) > maxOverflowBytes {
			return nil, nil, nil, &coretypes.QueryError{
				HTTPStatus: 413,
				Code:       "RequestEntityTooLarge",
				Kind:       "payload_too_large",
				Message:    "Request size exceeds maximum overflow chunking limit",
			}
		}
		numChunks := (len(rawBytes) + OverflowChunkSize - 1) / OverflowChunkSize
		fields = map[string]any{
			"id":               id,
			OverflowCountField: int64(numChunks),
			OverflowSizeField:  int64(len(rawBytes)),
			StrictPKField:      pkKey,
		}
		if ttl, ok := cleaned["ttl"]; ok {
			fields["ttl"] = ttl
		}
		overflowChunks = make([]OverflowChunk, 0, numChunks)
		for i := 0; i < numChunks; i++ {
			start := i * OverflowChunkSize
			end := start + OverflowChunkSize
			if end > len(rawBytes) {
				end = len(rawBytes)
			}
			overflowChunks = append(overflowChunks, OverflowChunk{
				ID: OverflowChunkID(containerID, docID, i),
				Fields: map[string]any{
					"chunk": base64.StdEncoding.EncodeToString(rawBytes[start:end]),
				},
				ExpireAt: expireAt,
			})
		}
	} else if mode.IsStrictEnvelope() {
		fields = map[string]any{
			"id":           id,
			StrictRawField: string(rawBytes),
			StrictPKField:  pkKey,
			StrictVerField: int64(1),
		}
		if ttl, ok := cleaned["ttl"]; ok {
			fields["ttl"] = ttl
		}
	} else {
		fields = cleaned
	}

	return fields, overflowChunks, expireAt, nil
}

// DecodeCosmosEnvelopeFields reconstructs a clean Cosmos item from stored fields
// (and optional reassembled overflow chunk payloads), synthesizing _rid, _self, _etag, _ts, _attachments.
func DecodeCosmosEnvelopeFields(
	fields map[string]any,
	db string,
	containerID string,
	storedID string,
	updateTime time.Time,
	chunkPayloads [][]byte,
	stripFields ...string,
) (map[string]any, error) {
	var base map[string]any
	if len(chunkPayloads) > 0 {
		var rawBuf []byte
		for _, p := range chunkPayloads {
			rawBuf = append(rawBuf, p...)
		}
		decoded, err := decodeJSONObjectMapPreserveInts(rawBuf)
		if err != nil {
			return nil, err
		}
		base = decoded
	} else if rawStr, ok := fields[StrictRawField].(string); ok {
		decoded, err := decodeJSONObjectMapPreserveInts([]byte(rawStr))
		if err != nil {
			return nil, err
		}
		base = decoded
	} else {
		base = CloneMapAny(fields)
		for _, k := range stripFields {
			delete(base, k)
		}
	}

	id, _ := base["id"].(string)
	if id == "" {
		if sid, ok := fields["id"].(string); ok {
			id = sid
			base["id"] = id
		}
	}
	selfID := id
	if selfID == "" {
		selfID = storedID
	}
	base["_rid"] = DeterministicRID("doc", db, containerID, storedID)
	base["_self"] = fmt.Sprintf("dbs/%s/colls/%s/docs/%s/", url.PathEscape(db), url.PathEscape(containerID), url.PathEscape(selfID))
	base["_etag"] = FormatCosmosETag(updateTime)
	base["_ts"] = updateTime.UTC().Unix()
	base["_attachments"] = "attachments/"
	return base, nil
}

func decodeJSONObjectMapPreserveInts(raw []byte) (map[string]any, error) {
	var m map[string]any
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	if err := dec.Decode(&m); err != nil {
		return nil, err
	}
	if m == nil {
		return map[string]any{}, nil
	}
	norm, _ := NormalizeJSONNumbers(m).(map[string]any)
	return norm, nil
}

// NormalizeJSONNumbers converts json.Number values in decoded JSON trees into
// int64 (or uint64/float64) preserving >2^53 integer precision.
func NormalizeJSONNumbers(v any) any {
	switch tv := v.(type) {
	case json.Number:
		s := tv.String()
		if !strings.ContainsAny(s, ".eE") {
			if iv, err := strconv.ParseInt(s, 10, 64); err == nil {
				return iv
			}
			if len(s) > 0 && s[0] != '-' {
				if uv, err := strconv.ParseUint(s, 10, 64); err == nil {
					return uv
				}
			}
		}
		if fv, err := tv.Float64(); err == nil {
			return fv
		}
		return s
	case map[string]any:
		for k, val := range tv {
			tv[k] = NormalizeJSONNumbers(val)
		}
		return tv
	case []any:
		for i, val := range tv {
			tv[i] = NormalizeJSONNumbers(val)
		}
		return tv
	default:
		return v
	}
}

// CloneMapAny returns a deep copy of m.
func CloneMapAny(m map[string]any) map[string]any {
	if m == nil {
		return map[string]any{}
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = CloneValue(v)
	}
	return out
}

// CloneValue deep-copies nested maps, slices, and byte slices without reflection.
func CloneValue(v any) any {
	switch tv := v.(type) {
	case map[string]any:
		return CloneMapAny(tv)
	case []any:
		out := make([]any, len(tv))
		for i, item := range tv {
			out[i] = CloneValue(item)
		}
		return out
	case []byte:
		cp := make([]byte, len(tv))
		copy(cp, tv)
		return cp
	default:
		return v
	}
}

// ToInt64 converts an integral value into int64.
func ToInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int8:
		return int64(n), true
	case int16:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case uint:
		if uint64(n) <= math.MaxInt64 {
			return int64(n), true
		}
		return 0, false
	case uint8:
		return int64(n), true
	case uint16:
		return int64(n), true
	case uint32:
		return int64(n), true
	case uint64:
		if n <= math.MaxInt64 {
			return int64(n), true
		}
		return 0, false
	case float32:
		f := float64(n)
		if math.IsNaN(f) || math.IsInf(f, 0) || math.Trunc(f) != f || f < math.MinInt64 || f >= float64(math.MaxInt64) {
			return 0, false
		}
		return int64(f), true
	case float64:
		if math.IsNaN(n) || math.IsInf(n, 0) || math.Trunc(n) != n || n < math.MinInt64 || n >= float64(math.MaxInt64) {
			return 0, false
		}
		return int64(n), true
	case json.Number:
		i, err := n.Int64()
		return i, err == nil
	default:
		return 0, false
	}
}

// ToExactInt64 returns an exact int64 only when v is already an integer type (not float64).
func ToExactInt64(v any) (int64, bool) {
	switch tv := v.(type) {
	case int:
		return int64(tv), true
	case int8:
		return int64(tv), true
	case int16:
		return int64(tv), true
	case int32:
		return int64(tv), true
	case int64:
		return tv, true
	case uint:
		if uint64(tv) <= math.MaxInt64 {
			return int64(tv), true
		}
		return 0, false
	case uint8:
		return int64(tv), true
	case uint16:
		return int64(tv), true
	case uint32:
		return int64(tv), true
	case uint64:
		if tv <= math.MaxInt64 {
			return int64(tv), true
		}
		return 0, false
	default:
		return 0, false
	}
}

// ToFloat64 converts any supported numeric type to float64.
func ToFloat64(v any) (float64, bool) {
	switch tv := v.(type) {
	case int:
		return float64(tv), true
	case int8:
		return float64(tv), true
	case int16:
		return float64(tv), true
	case int32:
		return float64(tv), true
	case int64:
		return float64(tv), true
	case uint:
		return float64(tv), true
	case uint8:
		return float64(tv), true
	case uint16:
		return float64(tv), true
	case uint32:
		return float64(tv), true
	case uint64:
		return float64(tv), true
	case float32:
		return float64(tv), true
	case float64:
		return tv, true
	case json.Number:
		f, err := tv.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}
