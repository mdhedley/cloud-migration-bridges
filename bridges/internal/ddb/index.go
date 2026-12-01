package ddb

import (
	"context"
	"errors"
	"sort"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
)

const indexDocDelim = "!~!"

// IndexCollectionName returns the backing nosqlstore collection name for a
// DynamoDB GSI/LSI shadow index: "__idx__<table>__<index>".
func IndexCollectionName(tableName, indexName string) string {
	return "__idx__" + tableName + "__" + indexName
}

func avMatchesKeyType(av AttributeValue, keyType string) bool {
	switch keyType {
	case "S":
		return av.S != nil
	case "N":
		return av.N != nil
	case "B":
		return av.HasB()
	default:
		return false
	}
}

// IndexDocID computes the deterministic, sort-preserving shadow index document ID
// for item under idx. Following DynamoDB sparse index semantics, if idx.PK or
// idx.SK (when defined) is missing or has a mismatched AttributeValue type,
// IndexDocID returns ("", false, nil) so the item is omitted from the index.
func IndexDocID(ts TableSchema, idx IndexSchema, item Item, baseDocID string) (string, bool, error) {
	if item == nil {
		return "", false, nil
	}
	pkAV, ok := item[idx.PK.Name]
	if !ok || !avMatchesKeyType(pkAV, idx.PK.Type) {
		return "", false, nil
	}
	encIdxPK, err := encodeKeyPart(idx.PK.Type, pkAV, false)
	if err != nil {
		return "", false, err
	}

	if baseDocID == "" {
		baseDocID, err = DocIDForKey(ts, item)
		if err != nil {
			return "", false, err
		}
	}

	if idx.SK != nil {
		skAV, ok := item[idx.SK.Name]
		if !ok || !avMatchesKeyType(skAV, idx.SK.Type) {
			return "", false, nil
		}
		encIdxSK, err := encodeKeyPart(idx.SK.Type, skAV, true)
		if err != nil {
			return "", false, err
		}
		return encIdxPK + indexDocDelim + encIdxSK + indexDocDelim + baseDocID, true, nil
	}

	return encIdxPK + indexDocDelim + baseDocID, true, nil
}

// PrefixForIndexPK returns the shadow index DocID prefix "<enc_idx_pk>!~!" for
// scanning a single index partition key.
func PrefixForIndexPK(idx IndexSchema, pkVal AttributeValue) (string, error) {
	encPK, err := encodeKeyPart(idx.PK.Type, pkVal, false)
	if err != nil {
		return "", err
	}
	return encPK + indexDocDelim, nil
}

// ProjectIndexItem projects item according to idx.ProjectionType
// ("KEYS_ONLY", "INCLUDE", or "ALL").
func ProjectIndexItem(ts TableSchema, idx IndexSchema, item Item) Item {
	if item == nil {
		return nil
	}
	projType := strings.ToUpper(strings.TrimSpace(idx.ProjectionType))
	if projType == "" || projType == "ALL" {
		return CloneItem(item)
	}

	out := make(Item, 4+len(idx.NonKeyAttributes))
	copyKey := func(name string) {
		if name == "" {
			return
		}
		if v, ok := item[name]; ok {
			out[name] = CloneAV(v)
		}
	}

	copyKey(ts.PK.Name)
	if ts.SK != nil {
		copyKey(ts.SK.Name)
	}
	copyKey(idx.PK.Name)
	if idx.SK != nil {
		copyKey(idx.SK.Name)
	}

	if projType == "INCLUDE" {
		for _, attr := range idx.NonKeyAttributes {
			copyKey(attr)
		}
	}
	return out
}

func lookupTableIndex(ts TableSchema, indexName string) (IndexSchema, bool) {
	if indexName == "" {
		return IndexSchema{}, false
	}
	if gsi, ok := ts.GSIs[indexName]; ok {
		return gsi, true
	}
	if lsi, ok := ts.LSIs[indexName]; ok {
		return lsi, true
	}
	return IndexSchema{}, false
}

func allTableIndexes(ts TableSchema) []IndexSchema {
	total := len(ts.GSIs) + len(ts.LSIs)
	if total == 0 {
		return nil
	}
	out := make([]IndexSchema, 0, total)
	for _, gsi := range ts.GSIs {
		out = append(out, gsi)
	}
	for _, lsi := range ts.LSIs {
		out = append(out, lsi)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Name < out[j].Name
	})
	return out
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
