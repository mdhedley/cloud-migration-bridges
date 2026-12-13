package azcosmos

import (
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/cosmoscore"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
)

const (
	MaxCosmosItemBytes        = cosmoscore.MaxCosmosItemBytes
	FirestoreNativeLimitBytes = cosmoscore.FirestoreNativeLimitBytes
	OverflowCollection        = cosmoscore.OverflowCollection
	OverflowChunkSize         = cosmoscore.OverflowChunkSize
	OverflowCountField        = cosmoscore.OverflowCountField
	OverflowSizeField         = cosmoscore.OverflowSizeField
	MaxPatchOps               = cosmoscore.MaxPatchOperations
	StrictRawField            = cosmoscore.StrictRawField
	StrictPKField             = cosmoscore.StrictPKField
	StrictVerField            = cosmoscore.StrictVerField
	ExpireAtField             = "_bridge_expire_at"
)

type OverflowMode = cosmoscore.OverflowMode

const (
	OverflowAutoChunk = cosmoscore.OverflowAutoChunk
	OverflowReject413 = cosmoscore.OverflowReject413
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
	return coretypes.IsPlainSafeKey(s)
}

func EncodeDocKeyComponent(value string) string {
	return coretypes.EncodeDocKeyComponent(value)
}

func EncodeOrderedStringKey(value string) string {
	return coretypes.EncodeOrderedStringKey(value)
}

func CosmosDocID(partitionKey any, itemID string) string {
	pk := "__undefined__"
	if partitionKey != nil {
		pk = fmt.Sprint(partitionKey)
	}
	return cosmoscore.CosmosDocID(pk, itemID)
}

func TableDocID(pk, rk string) string {
	return cosmoscore.TableEntityDocID(pk, rk)
}

func OverflowChunkID(containerID, docID string, idx int) string {
	return cosmoscore.OverflowChunkID(containerID, docID, idx)
}

func FormatCosmosETag(tsNs int64) string {
	return cosmoscore.FormatCosmosETag(time.Unix(0, tsNs).UTC())
}

func ParseCosmosETag(etag string) (int64, error) {
	t, qerr := cosmoscore.ParseCosmosETag(etag)
	if qerr != nil {
		return 0, &BridgeError{Sentinel: ErrPreconditionFailed, StatusCode: 412, Message: qerr.Message}
	}
	return t.UnixNano(), nil
}

func FormatAzureTableETag(gen int64) string {
	return cosmoscore.FormatAzureTableETag(gen)
}

func DeterministicRID(parts ...string) string {
	return cosmoscore.DeterministicRID(parts...)
}

func StripSystemFields(doc map[string]any) map[string]any {
	return cosmoscore.StripSystemFields(doc)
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
	return cosmoscore.CloneValue(v)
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
	pkStr := "__undefined__"
	if partitionKey != nil {
		pkStr = fmt.Sprint(partitionKey)
	}
	fields, chunks, expireAt, qerr := cosmoscore.EncodeCosmosDocFields(
		containerID,
		docID,
		pkStr,
		item,
		0,
		coretypes.SchemaMode(mode),
		overflow,
		strictLimit,
		time.Now().UTC(),
	)
	if qerr != nil {
		return nil, nil, queryErrorToBridgeError(qerr)
	}

	var overflowChunks []OverflowChunk
	if len(chunks) > 0 {
		overflowChunks = make([]OverflowChunk, len(chunks))
		for i, ch := range chunks {
			cfields := cosmoscore.CloneMapAny(ch.Fields)
			if expireAt != nil {
				cfields[ExpireAtField] = *expireAt
			}
			overflowChunks[i] = OverflowChunk{
				ID:     ch.ID,
				Fields: cfields,
			}
		}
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
	var chunkPayloads [][]byte
	if nChunks, ok := cosmoscore.ToInt64(fields[OverflowCountField]); ok && nChunks > 0 {
		const maxOverflowChunks = 1024
		if nChunks > maxOverflowChunks {
			return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: fmt.Sprintf("overflow chunk count %d exceeds limit %d", nChunks, maxOverflowChunks)}
		}
		if fetcher == nil {
			return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "overflow document requires chunk fetcher"}
		}
		count := int(nChunks)
		chunkPayloads = make([][]byte, 0, count)
		for i := 0; i < count; i++ {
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
			chunkPayloads = append(chunkPayloads, part)
		}
	}
	return cosmoscore.DecodeCosmosEnvelopeFields(
		fields,
		dbID,
		collID,
		docID,
		time.Unix(0, updateNs).UTC(),
		chunkPayloads,
		ExpireAtField,
	)
}

func DocumentFieldsToCosmosItem(fields map[string]any, dbID, collID, docID string, updateNs int64) (map[string]any, error) {
	return DocumentFieldsToCosmosItemWithFetcher(fields, dbID, collID, docID, updateNs, nil)
}

func ApplyPatch(existing map[string]any, ops []PatchOp, condition string) (map[string]any, error) {
	coreOps := make([]cosmoscore.PatchOperation, len(ops))
	for i, op := range ops {
		coreOps[i] = cosmoscore.PatchOperation{
			Op:    op.Op,
			Path:  op.Path,
			From:  op.From,
			Value: op.Value,
		}
	}
	patched, qerr := cosmoscore.ApplyPatch(existing, cosmoscore.PatchRequest{
		Condition:  condition,
		Operations: coreOps,
	})
	if qerr != nil {
		return nil, queryErrorToBridgeError(qerr)
	}
	return patched, nil
}

// ExecuteCosmosSQL evaluates a Cosmos SQL query via cosmoscore.
func ExecuteCosmosSQL(query string, docs []map[string]any, params map[string]any) ([]any, error) {
	res, _, qerr := cosmoscore.ExecuteCosmosSQLWithParams(query, docs, params, 0, "")
	if qerr != nil {
		return nil, queryErrorToBridgeError(qerr)
	}
	return res, nil
}

func queryErrorToBridgeError(qerr *coretypes.QueryError) error {
	if qerr == nil {
		return nil
	}
	sentinel := ErrBadRequest
	status := qerr.HTTPStatus
	switch status {
	case 404:
		sentinel = ErrNotFound
	case 409:
		sentinel = ErrConflict
	case 412:
		sentinel = ErrPreconditionFailed
	case 413:
		sentinel = ErrPayloadTooLarge
	default:
		if status == 0 {
			status = 400
		}
		sentinel = ErrBadRequest
	}
	msg := qerr.Message
	if strings.TrimSpace(msg) == "" {
		msg = qerr.Error()
	}
	return &BridgeError{
		Sentinel:   sentinel,
		StatusCode: status,
		Substatus:  qerr.SubStatus,
		Message:    msg,
	}
}
