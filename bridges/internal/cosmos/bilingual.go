package cosmos

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

const (
	// MaxCosmosItemBytes is Cosmos DB's 2 MiB hard item limit.
	MaxCosmosItemBytes = 2 * 1024 * 1024
	// FirestoreNativeLimitBytes is Firestore's 1 MiB document limit.
	FirestoreNativeLimitBytes = 1048576
	// OverflowCollection is the sub-collection used by AUTO_CHUNK overflow storage.
	OverflowCollection = "_cosmos_overflow"

	strictRawField     = "_cosmos_raw"
	strictPKField      = "_cosmos_pk"
	strictSchemaVField = "_cosmos_schema_v"
	overflowCountField = "_cosmos_overflow_chunks"
	overflowSizeField  = "_cosmos_overflow_bytes"
)

// OverflowMode configures handling of (1 MiB, 2 MiB] items.
type OverflowMode string

const (
	OverflowAutoChunk OverflowMode = "AUTO_CHUNK"
	OverflowReject413 OverflowMode = "REJECT_413"
)

// OverflowModeFromEnv reads LARGE_ITEM_OVERFLOW_MODE (default AUTO_CHUNK).
func OverflowModeFromEnv() OverflowMode {
	raw := strings.ToUpper(strings.TrimSpace(os.Getenv("LARGE_ITEM_OVERFLOW_MODE")))
	if raw == string(OverflowReject413) {
		return OverflowReject413
	}
	return OverflowAutoChunk
}

// StrictCosmosLimitFromEnv reads STRICT_COSMOS_ITEM_LIMIT (default true).
func StrictCosmosLimitFromEnv() bool {
	raw := strings.TrimSpace(os.Getenv("STRICT_COSMOS_ITEM_LIMIT"))
	if raw == "" {
		return true
	}
	b, err := strconv.ParseBool(raw)
	if err != nil {
		return true
	}
	return b
}

func deterministicRID(parts ...string) string {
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

// FormatCosmosETag formats doc.UpdateTime into a quoted 20-digit nanosecond ETag.
func FormatCosmosETag(t time.Time) string {
	return fmt.Sprintf(`"%020d"`, t.UTC().UnixNano())
}

// ParseCosmosETag parses a Cosmos ETag header value back into a nanosecond UTC timestamp.
func ParseCosmosETag(etag string) (time.Time, error) {
	s := strings.TrimSpace(etag)
	s = strings.TrimPrefix(s, "W/")
	s = strings.Trim(s, `"`)
	if s == "" {
		return time.Time{}, fmt.Errorf("empty etag")
	}
	ns, err := strconv.ParseInt(s, 10, 64)
	if err != nil || ns <= 0 {
		return time.Time{}, fmt.Errorf("invalid cosmos etag %q", etag)
	}
	return time.Unix(0, ns).UTC(), nil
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

// CosmosDocID returns the deterministic nosqlstore ID `<enc_pk>#~#<enc_id>`.
func CosmosDocID(pkKey, docID string) string {
	return nosqlstore.CompositeDocID(
		nosqlstore.EncodeDocKeyComponent(pkKey),
		nosqlstore.EncodeDocKeyComponent(docID),
	)
}

// ExtractPartitionKey parses `x-ms-documentdb-partitionkey` JSON array header.
// Returns (canonicalPKString, present, error).
func ExtractPartitionKey(r *http.Request) (string, bool, error) {
	raw := strings.TrimSpace(r.Header.Get("x-ms-documentdb-partitionkey"))
	if raw == "" {
		return "", false, nil
	}
	var arr []any
	if err := json.Unmarshal([]byte(raw), &arr); err != nil {
		return "", true, badRequestErr("Invalid x-ms-documentdb-partitionkey header: must be a JSON array")
	}
	if len(arr) == 0 {
		return "", true, badRequestErr("x-ms-documentdb-partitionkey array cannot be empty")
	}
	parts := make([]string, len(arr))
	for i, elem := range arr {
		parts[i] = canonicalPKElement(elem)
	}
	return strings.Join(parts, "|"), true, nil
}

func canonicalPKElement(v any) string {
	switch tv := v.(type) {
	case nil:
		return "__null__"
	case string:
		return tv
	case bool:
		return strconv.FormatBool(tv)
	case float64:
		return strconv.FormatFloat(tv, 'f', -1, 64)
	case int64:
		return strconv.FormatInt(tv, 10)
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

// DerivePartitionKeyFromDoc extracts canonical PK from document fields using schema.PartitionKey.Paths.
func DerivePartitionKeyFromDoc(schema ContainerSchema, doc map[string]any) (string, bool) {
	if len(schema.PartitionKey.Paths) == 0 {
		return "", false
	}
	parts := make([]string, len(schema.PartitionKey.Paths))
	for i, path := range schema.PartitionKey.Paths {
		val, ok := getJSONPointerValue(doc, path)
		if !ok {
			parts[i] = "__undefined__"
		} else {
			parts[i] = canonicalPKElement(val)
		}
	}
	return strings.Join(parts, "|"), true
}

func getJSONPointerValue(doc map[string]any, pointer string) (any, bool) {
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

// ComputeExpireAt computes _bridge_expire_at from document ttl / container defaultTtl.
// When ttl == -1, expiration is explicitly disabled (returns nil) and ttl=-1 is preserved.
func ComputeExpireAt(doc map[string]any, schema ContainerSchema, now time.Time) (*time.Time, error) {
	if rawTTL, exists := doc["ttl"]; exists && rawTTL != nil {
		ttlSec, ok := toInt64(rawTTL)
		if !ok {
			return nil, badRequestErr("Document 'ttl' field must be an integer")
		}
		if ttlSec == -1 {
			return nil, nil
		}
		if ttlSec <= 0 {
			return nil, badRequestErr("Document 'ttl' must be -1 or a positive integer")
		}
		exp := now.UTC().Add(time.Duration(ttlSec) * time.Second)
		return &exp, nil
	}
	if schema.DefaultTTL > 0 {
		exp := now.UTC().Add(time.Duration(schema.DefaultTTL) * time.Second)
		return &exp, nil
	}
	return nil, nil
}

func toInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int64:
		return n, true
	case float64:
		if math.Trunc(n) != n {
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

// StripSystemFields removes Cosmos system properties before storing in BILINGUAL_NATIVE mode.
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

// EncodeCosmosDocument prepares a nosqlstore.Document (and optional overflow chunks)
// according to SchemaMode, OverflowMode, and StrictItemLimit.
func EncodeCosmosDocument(
	schema ContainerSchema,
	pkKey string,
	payload map[string]any,
	mode codec.SchemaMode,
	overflow OverflowMode,
	strictLimit bool,
	now time.Time,
) (*nosqlstore.Document, []*nosqlstore.Document, error) {
	id, _ := payload["id"].(string)
	if strings.TrimSpace(id) == "" {
		return nil, nil, badRequestErr("Document must contain a non-empty string 'id'")
	}

	cleaned := StripSystemFields(payload)
	rawBytes, err := json.Marshal(cleaned)
	if err != nil {
		return nil, nil, badRequestErr("Invalid document JSON")
	}

	if strictLimit && len(rawBytes) > MaxCosmosItemBytes {
		return nil, nil, payloadTooLargeErr("Request size is too large (exceeds 2 MiB Cosmos item limit)")
	}

	expireAt, err := ComputeExpireAt(cleaned, schema, now)
	if err != nil {
		return nil, nil, err
	}

	docID := CosmosDocID(pkKey, id)
	var fields map[string]any
	var overflowDocs []*nosqlstore.Document

	if len(rawBytes) > FirestoreNativeLimitBytes {
		if overflow == OverflowReject413 {
			return nil, nil, payloadTooLargeErr("Request size is too large for Firestore 1 MiB limit under LARGE_ITEM_OVERFLOW_MODE=REJECT_413")
		}
		const chunkSize = 700 * 1024
		numChunks := (len(rawBytes) + chunkSize - 1) / chunkSize
		fields = map[string]any{
			"id":               id,
			overflowCountField: int64(numChunks),
			overflowSizeField:  int64(len(rawBytes)),
			strictPKField:      pkKey,
		}
		if ttl, ok := cleaned["ttl"]; ok {
			fields["ttl"] = ttl
		}
		overflowDocs = make([]*nosqlstore.Document, 0, numChunks)
		for i := 0; i < numChunks; i++ {
			start := i * chunkSize
			end := start + chunkSize
			if end > len(rawBytes) {
				end = len(rawBytes)
			}
			overflowDocs = append(overflowDocs, &nosqlstore.Document{
				Collection: OverflowCollection,
				ID:         fmt.Sprintf("%s__%s__%04d", schema.ID, docID, i),
				Fields: map[string]any{
					"chunk": base64.StdEncoding.EncodeToString(rawBytes[start:end]),
				},
				ExpireAt: expireAt,
			})
		}
	} else if mode == codec.SchemaModeStrictEnvelope {
		fields = map[string]any{
			"id":               id,
			strictRawField:     string(rawBytes),
			strictPKField:      pkKey,
			strictSchemaVField: int64(1),
		}
		if ttl, ok := cleaned["ttl"]; ok {
			fields["ttl"] = ttl
		}
	} else {
		fields = cleaned
	}

	return &nosqlstore.Document{
		Collection: schema.ID,
		ID:         docID,
		Fields:     fields,
		ExpireAt:   expireAt,
	}, overflowDocs, nil
}

// SaveCosmosDocWithOverflow writes a Cosmos document and any overflow chunks inside tx.
func SaveCosmosDocWithOverflow(ctx context.Context, tx nosqlstore.Tx, doc *nosqlstore.Document, overflow []*nosqlstore.Document, precond nosqlstore.Precondition) error {
	if err := tx.Set(ctx, doc, precond); err != nil {
		return err
	}
	for _, chunk := range overflow {
		if err := tx.Set(ctx, chunk, nosqlstore.Precondition{}); err != nil {
			return err
		}
	}
	return nil
}

// DecodeCosmosDocument reconstructs the clean business JSON document from a stored nosqlstore.Document
// (reassembling overflow chunks or STRICT_ENVELOPE if needed) and synthesizes Cosmos system fields.
func DecodeCosmosDocument(ctx context.Context, store nosqlstore.Store, tx nosqlstore.Tx, db string, schema ContainerSchema, stored *nosqlstore.Document) (map[string]any, error) {
	if stored == nil {
		return nil, nosqlstore.ErrNotFound
	}
	var base map[string]any
	if nChunks, ok := toInt64(stored.Fields[overflowCountField]); ok && nChunks > 0 {
		var rawBuf []byte
		for i := 0; i < int(nChunks); i++ {
			chunkID := fmt.Sprintf("%s__%s__%04d", schema.ID, stored.ID, i)
			var cdoc *nosqlstore.Document
			var err error
			if tx != nil {
				cdoc, err = tx.Get(ctx, OverflowCollection, chunkID)
			} else if store != nil {
				cdoc, err = store.Get(ctx, OverflowCollection, chunkID)
			}
			if err != nil {
				return nil, err
			}
			b64, _ := cdoc.Fields["chunk"].(string)
			part, err := base64.StdEncoding.DecodeString(b64)
			if err != nil {
				return nil, err
			}
			rawBuf = append(rawBuf, part...)
		}
		if err := json.Unmarshal(rawBuf, &base); err != nil {
			return nil, err
		}
	} else if rawStr, ok := stored.Fields[strictRawField].(string); ok {
		if err := json.Unmarshal([]byte(rawStr), &base); err != nil {
			return nil, err
		}
	} else {
		base = cloneMapAny(stored.Fields)
	}

	id, _ := base["id"].(string)
	if id == "" {
		if sid, ok := stored.Fields["id"].(string); ok {
			id = sid
			base["id"] = id
		}
	}
	base["_rid"] = deterministicRID("doc", db, schema.ID, stored.ID)
	base["_self"] = fmt.Sprintf("dbs/%s/colls/%s/docs/%s/", url.PathEscape(db), url.PathEscape(schema.ID), url.PathEscape(id))
	base["_etag"] = FormatCosmosETag(stored.UpdateTime)
	base["_ts"] = stored.UpdateTime.UTC().Unix()
	base["_attachments"] = "attachments/"
	return base, nil
}

func cloneMapAny(m map[string]any) map[string]any {
	if m == nil {
		return map[string]any{}
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = cloneValue(v)
	}
	return out
}

func cloneValue(v any) any {
	switch tv := v.(type) {
	case map[string]any:
		return cloneMapAny(tv)
	case []any:
		out := make([]any, len(tv))
		for i, item := range tv {
			out[i] = cloneValue(item)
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

func badRequestErr(msg string) error {
	return &errmap.DomainError{
		Kind:       errmap.KindInvalidArgument,
		Code:       "BadRequest",
		HTTPStatus: http.StatusBadRequest,
		Message:    msg,
	}
}

func payloadTooLargeErr(msg string) error {
	return &errmap.DomainError{
		Kind:       errmap.KindPayloadTooLarge,
		Code:       "RequestEntityTooLarge",
		HTTPStatus: http.StatusRequestEntityTooLarge,
		Message:    msg,
	}
}

func containerNotFoundErr(db, coll string) error {
	msg := fmt.Sprintf("Resource not found: database=%q", db)
	if coll != "" {
		msg = fmt.Sprintf("Resource not found: container=%q in database=%q", coll, db)
	}
	return &errmap.DomainError{
		Kind:         errmap.KindContainerNotFound,
		Code:         "NotFound",
		HTTPStatus:   http.StatusNotFound,
		SubStatus:    1003,
		HasSubStatus: true,
		Message:      msg,
	}
}

func docNotFoundErr(id string) error {
	return &errmap.DomainError{
		Kind:         errmap.KindNotFound,
		Code:         "NotFound",
		HTTPStatus:   http.StatusNotFound,
		SubStatus:    0,
		HasSubStatus: true,
		Message:      fmt.Sprintf("Entity with the specified id does not exist in the system: %q", id),
	}
}

func conflictErr(msg string) error {
	return &errmap.DomainError{
		Kind:         errmap.KindAlreadyExists,
		Code:         "Conflict",
		HTTPStatus:   http.StatusConflict,
		SubStatus:    0,
		HasSubStatus: true,
		Message:      msg,
	}
}

func preconditionFailedErr(msg string) error {
	return &errmap.DomainError{
		Kind:         errmap.KindConditionalCheckFailed,
		Code:         "PreconditionFailed",
		HTTPStatus:   http.StatusPreconditionFailed,
		SubStatus:    0,
		HasSubStatus: true,
		Message:      msg,
	}
}
