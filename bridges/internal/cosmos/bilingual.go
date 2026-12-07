package cosmos

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/cosmoscore"
)

const (
	// MaxCosmosItemBytes is Cosmos DB's 2 MiB hard item limit.
	MaxCosmosItemBytes = cosmoscore.MaxCosmosItemBytes
	// FirestoreNativeLimitBytes is Firestore's 1 MiB document limit.
	FirestoreNativeLimitBytes = cosmoscore.FirestoreNativeLimitBytes
	// OverflowCollection is the sub-collection used by AUTO_CHUNK overflow storage.
	OverflowCollection = cosmoscore.OverflowCollection

	strictRawField     = cosmoscore.StrictRawField
	strictPKField      = cosmoscore.StrictPKField
	strictSchemaVField = cosmoscore.StrictVerField
	overflowCountField = cosmoscore.OverflowCountField
	overflowSizeField  = cosmoscore.OverflowSizeField
)

// OverflowMode configures handling of (1 MiB, 2 MiB] items.
type OverflowMode = cosmoscore.OverflowMode

const (
	OverflowAutoChunk = cosmoscore.OverflowAutoChunk
	OverflowReject413 = cosmoscore.OverflowReject413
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
	return cosmoscore.DeterministicRID(parts...)
}

// FormatCosmosETag formats doc.UpdateTime into a quoted 20-digit nanosecond ETag.
func FormatCosmosETag(t time.Time) string {
	return cosmoscore.FormatCosmosETag(t)
}

// ParseCosmosETag parses a Cosmos ETag header value back into a nanosecond UTC timestamp.
func ParseCosmosETag(etag string) (time.Time, error) {
	t, qerr := cosmoscore.ParseCosmosETag(etag)
	if qerr != nil {
		return time.Time{}, queryErrorToDomainErr(qerr)
	}
	return t, nil
}

// FormatCosmosSessionToken formats a monotonic GlobalLSN session token.
func FormatCosmosSessionToken(lsn int64) string {
	return cosmoscore.FormatCosmosSessionToken(lsn)
}

// ComputeRequestCharge synthesizes RU charge per spec §2.2.
func ComputeRequestCharge(bytesLen int, isWrite bool, scannedDocs int) string {
	return cosmoscore.ComputeRequestCharge(bytesLen, isWrite, scannedDocs)
}

// CosmosDocID returns the deterministic nosqlstore ID `<enc_pk>#~#<enc_id>`.
func CosmosDocID(pkKey, docID string) string {
	return cosmoscore.CosmosDocID(pkKey, docID)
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
	return cosmoscore.CanonicalPKElement(v)
}

// DerivePartitionKeyFromDoc extracts canonical PK from document fields using schema.PartitionKey.Paths.
func DerivePartitionKeyFromDoc(schema ContainerSchema, doc map[string]any) (string, bool) {
	return cosmoscore.DerivePartitionKeyFromDoc(schema.PartitionKey.Paths, doc)
}

// ComputeExpireAt computes _bridge_expire_at from document ttl / container defaultTtl.
// When ttl == -1, expiration is explicitly disabled (returns nil) and ttl=-1 is preserved.
func ComputeExpireAt(doc map[string]any, schema ContainerSchema, now time.Time) (*time.Time, error) {
	exp, qerr := cosmoscore.ComputeExpireAt(doc, schema.DefaultTTL, now)
	if qerr != nil {
		return nil, queryErrorToDomainErr(qerr)
	}
	return exp, nil
}

func toInt64(v any) (int64, bool) {
	return cosmoscore.ToInt64(v)
}

func toFloat64(v any) (float64, bool) {
	return cosmoscore.ToFloat64(v)
}

// StripSystemFields removes Cosmos system properties before storing in BILINGUAL_NATIVE mode.
func StripSystemFields(doc map[string]any) map[string]any {
	return cosmoscore.StripSystemFields(doc)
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
	docID := CosmosDocID(pkKey, id)
	fields, chunks, expireAt, qerr := cosmoscore.EncodeCosmosDocFields(
		schema.ID,
		docID,
		pkKey,
		payload,
		schema.DefaultTTL,
		coretypes.SchemaMode(mode),
		overflow,
		strictLimit,
		now,
	)
	if qerr != nil {
		return nil, nil, queryErrorToDomainErr(qerr)
	}
	var overflowDocs []*nosqlstore.Document
	if len(chunks) > 0 {
		overflowDocs = make([]*nosqlstore.Document, len(chunks))
		for i, ch := range chunks {
			overflowDocs[i] = &nosqlstore.Document{
				Collection: OverflowCollection,
				ID:         ch.ID,
				Fields:     ch.Fields,
				ExpireAt:   ch.ExpireAt,
			}
		}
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
	var chunkPayloads [][]byte
	if nChunks, ok := toInt64(stored.Fields[overflowCountField]); ok && nChunks > 0 {
		const maxOverflowChunks = 1024
		if nChunks > maxOverflowChunks {
			return nil, fmt.Errorf("cosmos overflow chunk count %d exceeds limit %d", nChunks, maxOverflowChunks)
		}
		count := int(nChunks)
		chunkPayloads = make([][]byte, 0, count)
		for i := 0; i < count; i++ {
			chunkID := cosmoscore.OverflowChunkID(schema.ID, stored.ID, i)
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
			chunkPayloads = append(chunkPayloads, part)
		}
	}
	return cosmoscore.DecodeCosmosEnvelopeFields(stored.Fields, db, schema.ID, stored.ID, stored.UpdateTime, chunkPayloads)
}

func cloneMapAny(m map[string]any) map[string]any {
	return cosmoscore.CloneMapAny(m)
}

func cloneValue(v any) any {
	return cosmoscore.CloneValue(v)
}

func queryErrorToDomainErr(qerr *coretypes.QueryError) error {
	if qerr == nil {
		return nil
	}
	var kind errmap.ErrorKind
	switch qerr.HTTPStatus {
	case http.StatusBadRequest:
		kind = errmap.KindInvalidArgument
	case http.StatusPreconditionFailed:
		kind = errmap.KindConditionalCheckFailed
	case http.StatusRequestEntityTooLarge:
		kind = errmap.KindPayloadTooLarge
	case http.StatusNotFound:
		kind = errmap.KindNotFound
	case http.StatusConflict:
		kind = errmap.KindAlreadyExists
	default:
		kind = errmap.KindInternal
	}
	de := &errmap.DomainError{
		Kind:         kind,
		Code:         qerr.Code,
		HTTPStatus:   qerr.HTTPStatus,
		SubStatus:    qerr.SubStatus,
		HasSubStatus: qerr.HasSubStatus,
		Message:      qerr.Message,
		Cause:        qerr.Err,
	}
	if qerr.OriginStrict {
		de.Origin = errmap.OriginBridgeSemanticStrict
		de.ExtraHeaders = map[string]string{
			errmap.HeaderBridgeErrorOrigin: string(errmap.OriginBridgeSemanticStrict),
		}
	}
	return de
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
