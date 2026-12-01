package ddb

import (
	"context"
	"errors"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/ddbcore"
)

const indexDocDelim = ddbcore.IndexDocDelim

// IndexCollectionName returns the backing nosqlstore collection name for a
// DynamoDB GSI/LSI shadow index: "__idx__<table>__<index>".
func IndexCollectionName(tableName, indexName string) string {
	return ddbcore.IndexCollectionName(tableName, indexName)
}

func avMatchesKeyType(av AttributeValue, keyType string) bool {
	return ddbcore.AVMatchesKeyType(av, keyType)
}

// IndexDocID computes the deterministic, sort-preserving shadow index document ID
// for item under idx.
func IndexDocID(ts TableSchema, idx IndexSchema, item Item, baseDocID string) (string, bool, error) {
	id, ok, err := ddbcore.IndexDocID(ts, idx, item, baseDocID)
	return id, ok, toDomainError(err)
}

// PrefixForIndexPK returns the shadow index DocID prefix "<enc_idx_pk>!~!" for
// scanning a single index partition key.
func PrefixForIndexPK(idx IndexSchema, pkVal AttributeValue) (string, error) {
	out, err := ddbcore.PrefixForIndexPK(idx, pkVal)
	return out, toDomainError(err)
}

// ProjectIndexItem projects item according to idx.ProjectionType
// ("KEYS_ONLY", "INCLUDE", or "ALL").
func ProjectIndexItem(ts TableSchema, idx IndexSchema, item Item) Item {
	return ddbcore.ProjectIndexItem(ts, idx, item)
}

func lookupTableIndex(ts TableSchema, indexName string) (IndexSchema, bool) {
	return ddbcore.LookupTableIndex(ts, indexName)
}

func allTableIndexes(ts TableSchema) []IndexSchema {
	return ddbcore.AllTableIndexes(ts)
}

// syncIndexesInTx atomically updates all GSI/LSI shadow index entries for a single
// item mutation inside an active nosqlstore.Tx.
func syncIndexesInTx(
	ctx context.Context,
	tx nosqlstore.Tx,
	ts TableSchema,
	baseDocID string,
	oldItem, newItem Item,
	schemaMode codec.SchemaMode,
	expireAt *time.Time,
) error {
	indexes := allTableIndexes(ts)
	if len(indexes) == 0 {
		return nil
	}
	for _, idx := range indexes {
		coll := IndexCollectionName(ts.Name, idx.Name)
		oldID, hasOld, err := IndexDocID(ts, idx, oldItem, baseDocID)
		if err != nil {
			return err
		}
		newID, hasNew, err := IndexDocID(ts, idx, newItem, baseDocID)
		if err != nil {
			return err
		}
		if hasOld && (!hasNew || oldID != newID) {
			if derr := tx.Delete(ctx, coll, oldID, nosqlstore.Precondition{}); derr != nil && !errors.Is(derr, nosqlstore.ErrNotFound) {
				return derr
			}
		}
		if hasNew {
			projItem := ProjectIndexItem(ts, idx, newItem)
			fields, ferr := ItemToDocumentFields(projItem, schemaMode)
			if ferr != nil {
				return ferr
			}
			if serr := tx.Set(ctx, &nosqlstore.Document{
				Collection: coll,
				ID:         newID,
				Fields:     fields,
				ExpireAt:   expireAt,
			}, nosqlstore.Precondition{}); serr != nil {
				return serr
			}
		}
	}
	return nil
}

// syncIndexesBestEffort applies shadow index updates asynchronously/best-effort
// after a primary single-row write on non-transactional backends (BigtableStore).
func (h *Handler) syncIndexesBestEffort(
	ctx context.Context,
	ts TableSchema,
	baseDocID string,
	oldItem, newItem Item,
	expireAt *time.Time,
) {
	indexes := allTableIndexes(ts)
	if len(indexes) == 0 {
		return
	}
	for _, idx := range indexes {
		coll := IndexCollectionName(ts.Name, idx.Name)
		oldID, hasOld, err := IndexDocID(ts, idx, oldItem, baseDocID)
		if err != nil {
			continue
		}
		newID, hasNew, err := IndexDocID(ts, idx, newItem, baseDocID)
		if err != nil {
			continue
		}
		if hasOld && (!hasNew || oldID != newID) {
			_, _ = h.store.Delete(ctx, coll, oldID, nosqlstore.Precondition{})
		}
		if hasNew {
			projItem := ProjectIndexItem(ts, idx, newItem)
			fields, ferr := ItemToDocumentFields(projItem, h.schemaMode)
			if ferr != nil {
				continue
			}
			_, _ = h.store.Put(ctx, &nosqlstore.Document{
				Collection: coll,
				ID:         newID,
				Fields:     fields,
				ExpireAt:   expireAt,
			}, nosqlstore.Precondition{})
		}
	}
}

// backfillIndex populates __idx__<table>__<index> from existing items in ts.Name.
func (h *Handler) backfillIndex(ctx context.Context, ts TableSchema, idx IndexSchema) error {
	idxColl := IndexCollectionName(ts.Name, idx.Name)
	if err := h.store.EnsureCollection(ctx, idxColl); err != nil {
		return err
	}
	var startAfter string
	for {
		docs, hasMore, err := h.store.ScanRange(ctx, nosqlstore.KeyRange{
			Collection: ts.Name,
			StartAfter: startAfter,
			Limit:      250,
		})
		if err != nil {
			return err
		}
		if len(docs) == 0 {
			break
		}
		for _, d := range docs {
			item, derr := DocumentFieldsToItem(d.Fields, h.schemaMode)
			if derr != nil {
				return derr
			}
			idxID, ok, ierr := IndexDocID(ts, idx, item, d.ID)
			if ierr != nil {
				return ierr
			}
			if !ok {
				continue
			}
			projItem := ProjectIndexItem(ts, idx, item)
			fields, ferr := ItemToDocumentFields(projItem, h.schemaMode)
			if ferr != nil {
				return ferr
			}
			if _, perr := h.store.Put(ctx, &nosqlstore.Document{
				Collection: idxColl,
				ID:         idxID,
				Fields:     fields,
				ExpireAt:   d.ExpireAt,
			}, nosqlstore.Precondition{}); perr != nil {
				return perr
			}
		}
		if !hasMore {
			break
		}
		startAfter = docs[len(docs)-1].ID
	}
	return nil
}
