package ddb

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

const (
	txTokenCollection = "_ddb_tx_tokens"
	txTokenTTL        = 10 * time.Minute
)

// --- Batch & Transactions ---

func (h *Handler) handleBatchGetItem(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		RequestItems map[string]struct {
			Keys                     []WireItem        `json:"Keys"`
			ProjectionExpression     string            `json:"ProjectionExpression"`
			ExpressionAttributeNames map[string]string `json:"ExpressionAttributeNames"`
		} `json:"RequestItems"`
		ReturnConsumedCapacity string `json:"ReturnConsumedCapacity"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	h.reportConsumedCapacityIfUnmapped(ctx, req.ReturnConsumedCapacity)

	totalKeys := 0
	for _, tblReq := range req.RequestItems {
		totalKeys += len(tblReq.Keys)
	}
	if totalKeys > 100 || totalKeys == 0 {
		return validationErr("BatchGetItem requires between 1 and 100 keys")
	}

	responses := make(map[string][]Item, len(req.RequestItems))
	for tblName, tblReq := range req.RequestItems {
		ts, err := h.requireTable(tblName)
		if err != nil {
			return err
		}
		projPaths, err := ParseProjectionPaths(tblReq.ProjectionExpression, tblReq.ExpressionAttributeNames)
		if err != nil {
			return err
		}
		reqKeys := wireItemsToCore(tblReq.Keys)
		docIDs := make([]string, len(reqKeys))
		for i, k := range reqKeys {
			id, err := DocIDForKey(ts, k)
			if err != nil {
				return err
			}
			docIDs[i] = id
		}
		docs, err := h.timedBatchGet(ctx, "BatchGetItem", ts.Name, docIDs)
		if err != nil {
			return err
		}
		items := make([]Item, 0, len(docs))
		for _, id := range docIDs {
			if d, ok := docs[id]; ok {
				it, err := DocumentFieldsToItem(d.Fields, h.schemaMode)
				if err != nil {
					return err
				}
				if len(projPaths) > 0 {
					it = ApplyProjection(it, projPaths)
				}
				items = append(items, it)
			}
		}
		responses[tblName] = items
	}

	return writeResponse(w, cls, http.StatusOK, map[string]any{
		"Responses":       responses,
		"UnprocessedKeys": map[string]any{},
	})
}

func (h *Handler) handleBatchWriteItem(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		RequestItems map[string][]struct {
			PutRequest *struct {
				Item WireItem `json:"Item"`
			} `json:"PutRequest"`
			DeleteRequest *struct {
				Key WireItem `json:"Key"`
			} `json:"DeleteRequest"`
		} `json:"RequestItems"`
		ReturnConsumedCapacity string `json:"ReturnConsumedCapacity"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	h.reportConsumedCapacityIfUnmapped(ctx, req.ReturnConsumedCapacity)

	totalOps := 0
	for _, ops := range req.RequestItems {
		totalOps += len(ops)
	}
	if totalOps == 0 || totalOps > 25 {
		return validationErr("BatchWriteItem requires between 1 and 25 requests")
	}

	for tblName, ops := range req.RequestItems {
		ts, err := h.requireTable(tblName)
		if err != nil {
			return err
		}
		hasIndexes := len(ts.GSIs) > 0 || len(ts.LSIs) > 0
		for _, op := range ops {
			switch {
			case op.PutRequest != nil:
				item, err := ValidateAndNormalizeItem(wireItemToCore(op.PutRequest.Item))
				if err != nil {
					return err
				}
				if h.strictItemLimit && CalculateItemSizeBytes(item) > MaxDynamoDBItemBytes {
					return validationErr("Item size exceeds 409600 bytes")
				}
				docID, err := DocIDForKey(ts, item)
				if err != nil {
					return err
				}
				fields, err := ItemToDocumentFields(item, h.schemaMode)
				if err != nil {
					return err
				}
				expireAt := extractTTL(ts, item)
				if !hasIndexes {
					if _, err := h.timedPut(ctx, "BatchWriteItem", &nosqlstore.Document{
						Collection: ts.Name,
						ID:         docID,
						Fields:     fields,
						ExpireAt:   expireAt,
					}); err != nil {
						return err
					}
				} else if !h.isNonTransactionalBackend() {
					if err := h.timedRunTx(ctx, "BatchWriteItem", func(tctx context.Context, tx nosqlstore.Tx) error {
						var oldItem Item
						if existingDoc, gerr := tx.Get(tctx, ts.Name, docID); gerr == nil && existingDoc != nil {
							var derr error
							oldItem, derr = DocumentFieldsToItem(existingDoc.Fields, h.schemaMode)
							if derr != nil {
								return derr
							}
						} else if gerr != nil && !errors.Is(gerr, nosqlstore.ErrNotFound) {
							return gerr
						}
						if err := tx.Set(tctx, &nosqlstore.Document{
							Collection: ts.Name,
							ID:         docID,
							Fields:     fields,
							ExpireAt:   expireAt,
						}, nosqlstore.Precondition{}); err != nil {
							return err
						}
						return syncIndexesInTx(tctx, tx, ts, docID, oldItem, item, h.schemaMode, expireAt)
					}); err != nil {
						return err
					}
				} else {
					var oldItem Item
					if existingDoc, gerr := h.store.Get(ctx, ts.Name, docID); gerr == nil && existingDoc != nil {
						var derr error
						oldItem, derr = DocumentFieldsToItem(existingDoc.Fields, h.schemaMode)
						if derr != nil {
							return derr
						}
					}
					if _, err := h.timedPut(ctx, "BatchWriteItem", &nosqlstore.Document{
						Collection: ts.Name,
						ID:         docID,
						Fields:     fields,
						ExpireAt:   expireAt,
					}); err != nil {
						return err
					}
					h.syncIndexesBestEffort(ctx, ts, docID, oldItem, item, expireAt)
				}
			case op.DeleteRequest != nil:
				docID, err := DocIDForKey(ts, wireItemToCore(op.DeleteRequest.Key))
				if err != nil {
					return err
				}
				if !hasIndexes {
					_, err = h.timedDelete(ctx, "BatchWriteItem", ts.Name, docID)
					if err != nil && !errors.Is(err, nosqlstore.ErrNotFound) {
						return err
					}
				} else if !h.isNonTransactionalBackend() {
					if err := h.timedRunTx(ctx, "BatchWriteItem", func(tctx context.Context, tx nosqlstore.Tx) error {
						existingDoc, gerr := tx.Get(tctx, ts.Name, docID)
						if gerr != nil {
							if errors.Is(gerr, nosqlstore.ErrNotFound) {
								return nil
							}
							return gerr
						}
						oldItem, derr := DocumentFieldsToItem(existingDoc.Fields, h.schemaMode)
						if derr != nil {
							return derr
						}
						if err := tx.Delete(tctx, ts.Name, docID, nosqlstore.Precondition{}); err != nil && !errors.Is(err, nosqlstore.ErrNotFound) {
							return err
						}
						return syncIndexesInTx(tctx, tx, ts, docID, oldItem, nil, h.schemaMode, nil)
					}); err != nil {
						return err
					}
				} else {
					var oldItem Item
					if existingDoc, gerr := h.store.Get(ctx, ts.Name, docID); gerr == nil && existingDoc != nil {
						var derr error
						oldItem, derr = DocumentFieldsToItem(existingDoc.Fields, h.schemaMode)
						if derr != nil {
							return derr
						}
					}
					_, err = h.timedDelete(ctx, "BatchWriteItem", ts.Name, docID)
					if err != nil && !errors.Is(err, nosqlstore.ErrNotFound) {
						return err
					}
					if oldItem != nil {
						h.syncIndexesBestEffort(ctx, ts, docID, oldItem, nil, nil)
					}
				}
			default:
				return validationErr("WriteRequest must contain PutRequest or DeleteRequest")
			}
		}
	}

	return writeResponse(w, cls, http.StatusOK, map[string]any{
		"UnprocessedItems": map[string]any{},
	})
}

type transactWriteEntry struct {
	ConditionCheck *struct {
		TableName                           string            `json:"TableName"`
		Key                                 WireItem          `json:"Key"`
		ConditionExpression                 string            `json:"ConditionExpression"`
		ExpressionAttributeNames            map[string]string `json:"ExpressionAttributeNames"`
		ExpressionAttributeValues           WireItem          `json:"ExpressionAttributeValues"`
		ReturnValuesOnConditionCheckFailure string            `json:"ReturnValuesOnConditionCheckFailure"`
	} `json:"ConditionCheck"`
	Put *struct {
		TableName                           string            `json:"TableName"`
		Item                                WireItem          `json:"Item"`
		ConditionExpression                 string            `json:"ConditionExpression"`
		ExpressionAttributeNames            map[string]string `json:"ExpressionAttributeNames"`
		ExpressionAttributeValues           WireItem          `json:"ExpressionAttributeValues"`
		ReturnValuesOnConditionCheckFailure string            `json:"ReturnValuesOnConditionCheckFailure"`
	} `json:"Put"`
	Delete *struct {
		TableName                           string            `json:"TableName"`
		Key                                 WireItem          `json:"Key"`
		ConditionExpression                 string            `json:"ConditionExpression"`
		ExpressionAttributeNames            map[string]string `json:"ExpressionAttributeNames"`
		ExpressionAttributeValues           WireItem          `json:"ExpressionAttributeValues"`
		ReturnValuesOnConditionCheckFailure string            `json:"ReturnValuesOnConditionCheckFailure"`
	} `json:"Delete"`
	Update *struct {
		TableName                           string            `json:"TableName"`
		Key                                 WireItem          `json:"Key"`
		UpdateExpression                    string            `json:"UpdateExpression"`
		ConditionExpression                 string            `json:"ConditionExpression"`
		ExpressionAttributeNames            map[string]string `json:"ExpressionAttributeNames"`
		ExpressionAttributeValues           WireItem          `json:"ExpressionAttributeValues"`
		ReturnValuesOnConditionCheckFailure string            `json:"ReturnValuesOnConditionCheckFailure"`
	} `json:"Update"`
}

func (h *Handler) handleTransactWriteItems(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		ClientRequestToken     string               `json:"ClientRequestToken"`
		TransactItems          []transactWriteEntry `json:"TransactItems"`
		ReturnConsumedCapacity string               `json:"ReturnConsumedCapacity"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	h.reportConsumedCapacityIfUnmapped(ctx, req.ReturnConsumedCapacity)
	if len(req.TransactItems) == 0 {
		return validationErr("TransactItems must contain between 1 and 100 items")
	}
	if err := h.checkTransactLimit(ctx, "TransactWriteItems", len(req.TransactItems)); err != nil {
		return err
	}

	// Pre-parse all entries and check duplicate (table, docID).
	type preparedWrite struct {
		table   TableSchema
		docID   string
		kind    string // "check", "put", "delete", "update"
		cond    CondNode
		putItem Item
		keyItem Item
		updPlan *UpdatePlan
		retFail string
	}
	seenKeys := make(map[string]struct{}, len(req.TransactItems))
	prepared := make([]preparedWrite, len(req.TransactItems))

	for i, entry := range req.TransactItems {
		switch {
		case entry.ConditionCheck != nil:
			cc := entry.ConditionCheck
			ts, err := h.requireTable(cc.TableName)
			if err != nil {
				return err
			}
			docID, err := DocIDForKey(ts, wireItemToCore(cc.Key))
			if err != nil {
				return err
			}
			cond, err := ParseConditionExpression(cc.ConditionExpression, cc.ExpressionAttributeNames, wireItemToCore(cc.ExpressionAttributeValues))
			if err != nil {
				return err
			}
			uniq := ts.Name + "\x00" + docID
			if _, dup := seenKeys[uniq]; dup {
				return validationErr("Transaction request cannot include multiple operations on one item")
			}
			seenKeys[uniq] = struct{}{}
			prepared[i] = preparedWrite{table: ts, docID: docID, kind: "check", cond: cond, retFail: cc.ReturnValuesOnConditionCheckFailure}

		case entry.Put != nil:
			p := entry.Put
			ts, err := h.requireTable(p.TableName)
			if err != nil {
				return err
			}
			item, err := ValidateAndNormalizeItem(wireItemToCore(p.Item))
			if err != nil {
				return err
			}
			if h.strictItemLimit && CalculateItemSizeBytes(item) > MaxDynamoDBItemBytes {
				return validationErr("Item size exceeds 409600 bytes")
			}
			docID, err := DocIDForKey(ts, item)
			if err != nil {
				return err
			}
			cond, err := ParseConditionExpression(p.ConditionExpression, p.ExpressionAttributeNames, wireItemToCore(p.ExpressionAttributeValues))
			if err != nil {
				return err
			}
			uniq := ts.Name + "\x00" + docID
			if _, dup := seenKeys[uniq]; dup {
				return validationErr("Transaction request cannot include multiple operations on one item")
			}
			seenKeys[uniq] = struct{}{}
			prepared[i] = preparedWrite{table: ts, docID: docID, kind: "put", cond: cond, putItem: item, retFail: p.ReturnValuesOnConditionCheckFailure}

		case entry.Delete != nil:
			d := entry.Delete
			ts, err := h.requireTable(d.TableName)
			if err != nil {
				return err
			}
			docID, err := DocIDForKey(ts, wireItemToCore(d.Key))
			if err != nil {
				return err
			}
			cond, err := ParseConditionExpression(d.ConditionExpression, d.ExpressionAttributeNames, wireItemToCore(d.ExpressionAttributeValues))
			if err != nil {
				return err
			}
			uniq := ts.Name + "\x00" + docID
			if _, dup := seenKeys[uniq]; dup {
				return validationErr("Transaction request cannot include multiple operations on one item")
			}
			seenKeys[uniq] = struct{}{}
			prepared[i] = preparedWrite{table: ts, docID: docID, kind: "delete", cond: cond, retFail: d.ReturnValuesOnConditionCheckFailure}

		case entry.Update != nil:
			u := entry.Update
			ts, err := h.requireTable(u.TableName)
			if err != nil {
				return err
			}
			uKey := wireItemToCore(u.Key)
			uVals := wireItemToCore(u.ExpressionAttributeValues)
			docID, err := DocIDForKey(ts, uKey)
			if err != nil {
				return err
			}
			cond, err := ParseConditionExpression(u.ConditionExpression, u.ExpressionAttributeNames, uVals)
			if err != nil {
				return err
			}
			upd, err := ParseUpdateExpression(u.UpdateExpression, u.ExpressionAttributeNames, uVals)
			if err != nil {
				return err
			}
			uniq := ts.Name + "\x00" + docID
			if _, dup := seenKeys[uniq]; dup {
				return validationErr("Transaction request cannot include multiple operations on one item")
			}
			seenKeys[uniq] = struct{}{}
			prepared[i] = preparedWrite{table: ts, docID: docID, kind: "update", cond: cond, keyItem: uKey, updPlan: upd, retFail: u.ReturnValuesOnConditionCheckFailure}

		default:
			return validationErr("TransactItem must specify ConditionCheck, Put, Update, or Delete")
		}
	}

	canonicalItems, _ := json.Marshal(req.TransactItems)
	sum := sha256.Sum256(canonicalItems)
	payloadHash := hex.EncodeToString(sum[:])

	type postTxIndexSync struct {
		table    TableSchema
		docID    string
		oldItem  Item
		newItem  Item
		expireAt *time.Time
	}
	var postSyncs []postTxIndexSync

	err := h.timedRunTx(ctx, "TransactWriteItems", func(tctx context.Context, tx nosqlstore.Tx) error {
		postSyncs = nil
		if tok := strings.TrimSpace(req.ClientRequestToken); tok != "" {
			tokDoc, terr := tx.Get(tctx, txTokenCollection, tok)
			if terr != nil && !errors.Is(terr, nosqlstore.ErrNotFound) {
				return terr
			}
			if tokDoc != nil {
				existingHash, _ := tokDoc.Fields["hash"].(string)
				if existingHash == payloadHash {
					return nil
				}
				return &errmap.DomainError{
					Kind:       errmap.KindInvalidArgument,
					Code:       "IdempotentParameterMismatchException",
					HTTPStatus: http.StatusBadRequest,
					Message:    "ClientRequestToken was already used with different TransactItems",
				}
			}
		}

		// Phase 1: Read all target items in canonical sorted (table, docID) order
		// to prevent ABBA pessimistic lock deadlocks on backends like Firestore,
		// then evaluate condition checks in caller index order.
		existingDocs := make([]*nosqlstore.Document, len(prepared))
		oldItems := make([]Item, len(prepared))
		reasons := make([]errmap.CancellationReason, len(prepared))
		anyFailed := false

		readOrder := make([]int, len(prepared))
		for i := range readOrder {
			readOrder[i] = i
		}
		sort.Slice(readOrder, func(a, b int) bool {
			pa, pb := prepared[readOrder[a]], prepared[readOrder[b]]
			if pa.table.Name != pb.table.Name {
				return pa.table.Name < pb.table.Name
			}
			return pa.docID < pb.docID
		})
		tableGroups := make(map[string][]string)
		var tableNames []string
		for _, idx := range readOrder {
			tn := prepared[idx].table.Name
			if _, seen := tableGroups[tn]; !seen {
				tableNames = append(tableNames, tn)
			}
			tableGroups[tn] = append(tableGroups[tn], prepared[idx].docID)
		}
		for _, tn := range tableNames {
			if _, berr := nosqlstore.TxBatchGet(tctx, tx, tn, tableGroups[tn]); berr != nil {
				return berr
			}
		}
		for _, idx := range readOrder {
			pw := prepared[idx]
			existingDoc, gerr := tx.Get(tctx, pw.table.Name, pw.docID)
			if gerr != nil && !errors.Is(gerr, nosqlstore.ErrNotFound) {
				return gerr
			}
			existingDocs[idx] = existingDoc
		}

		for i, pw := range prepared {
			reasons[i] = errmap.CancellationReason{Code: "None"}
			existingDoc := existingDocs[i]
			if existingDoc != nil {
				var derr error
				oldItems[i], derr = DocumentFieldsToItem(existingDoc.Fields, h.schemaMode)
				if derr != nil {
					return derr
				}
			}
			if pw.cond != nil {
				ok, cerr := pw.cond.Eval(oldItems[i])
				if cerr != nil {
					return cerr
				}
				if !ok {
					anyFailed = true
					r := errmap.CancellationReason{
						Code:    "ConditionalCheckFailed",
						Message: "The conditional request failed",
					}
					if strings.EqualFold(pw.retFail, "ALL_OLD") && oldItems[i] != nil {
						r.Item = ItemToWireMap(oldItems[i])
					}
					reasons[i] = r
				}
			}
		}

		if anyFailed {
			return &errmap.DomainError{
				Kind:                errmap.KindTransactionCanceled,
				Code:                "TransactionCanceledException",
				HTTPStatus:          http.StatusBadRequest,
				Message:             "Transaction cancelled, please refer cancellation reasons for specific reasons",
				CancellationReasons: reasons,
			}
		}

		// Phase 2: Apply all mutations atomically.
		for i, pw := range prepared {
			switch pw.kind {
			case "check":
				continue
			case "put":
				fields, err := ItemToDocumentFields(pw.putItem, h.schemaMode)
				if err != nil {
					return err
				}
				expireAt := extractTTL(pw.table, pw.putItem)
				if err := tx.Set(tctx, &nosqlstore.Document{
					Collection: pw.table.Name,
					ID:         pw.docID,
					Fields:     fields,
					ExpireAt:   expireAt,
				}, nosqlstore.Precondition{}); err != nil {
					return err
				}
				if !h.isNonTransactionalBackend() {
					if err := syncIndexesInTx(tctx, tx, pw.table, pw.docID, oldItems[i], pw.putItem, h.schemaMode, expireAt); err != nil {
						return err
					}
				} else {
					postSyncs = append(postSyncs, postTxIndexSync{table: pw.table, docID: pw.docID, oldItem: oldItems[i], newItem: pw.putItem, expireAt: expireAt})
				}
			case "delete":
				if oldItems[i] != nil {
					if err := tx.Delete(tctx, pw.table.Name, pw.docID, nosqlstore.Precondition{}); err != nil {
						return err
					}
					if !h.isNonTransactionalBackend() {
						if err := syncIndexesInTx(tctx, tx, pw.table, pw.docID, oldItems[i], nil, h.schemaMode, nil); err != nil {
							return err
						}
					} else {
						postSyncs = append(postSyncs, postTxIndexSync{table: pw.table, docID: pw.docID, oldItem: oldItems[i]})
					}
				}
			case "update":
				base := CloneItem(oldItems[i])
				if base == nil {
					base = CloneItem(pw.keyItem)
				}
				newItem, _, err := ApplyUpdate(base, pw.updPlan)
				if err != nil {
					return err
				}
				if h.strictItemLimit && CalculateItemSizeBytes(newItem) > MaxDynamoDBItemBytes {
					return validationErr("Item size exceeds 409600 bytes")
				}
				fields, err := ItemToDocumentFields(newItem, h.schemaMode)
				if err != nil {
					return err
				}
				if existingDocs[i] != nil && h.schemaMode == codec.SchemaModeBilingualNative {
					PreserveNativeTimeFields(existingDocs[i].Fields, fields)
				}
				expireAt := extractTTL(pw.table, newItem)
				if err := tx.Set(tctx, &nosqlstore.Document{
					Collection: pw.table.Name,
					ID:         pw.docID,
					Fields:     fields,
					ExpireAt:   expireAt,
				}, nosqlstore.Precondition{}); err != nil {
					return err
				}
				if !h.isNonTransactionalBackend() {
					if err := syncIndexesInTx(tctx, tx, pw.table, pw.docID, oldItems[i], newItem, h.schemaMode, expireAt); err != nil {
						return err
					}
				} else {
					postSyncs = append(postSyncs, postTxIndexSync{table: pw.table, docID: pw.docID, oldItem: oldItems[i], newItem: newItem, expireAt: expireAt})
				}
			}
		}

		if tok := strings.TrimSpace(req.ClientRequestToken); tok != "" {
			exp := time.Now().UTC().Add(txTokenTTL)
			if err := tx.Set(tctx, &nosqlstore.Document{
				Collection: txTokenCollection,
				ID:         tok,
				Fields:     map[string]any{"hash": payloadHash},
				ExpireAt:   &exp,
			}, nosqlstore.Precondition{}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if h.isNonTransactionalBackend() {
		for _, ps := range postSyncs {
			h.syncIndexesBestEffort(ctx, ps.table, ps.docID, ps.oldItem, ps.newItem, ps.expireAt)
		}
	}
	return writeResponse(w, cls, http.StatusOK, map[string]any{})
}

func (h *Handler) handleTransactGetItems(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TransactItems []struct {
			Get struct {
				TableName                string            `json:"TableName"`
				Key                      WireItem          `json:"Key"`
				ProjectionExpression     string            `json:"ProjectionExpression"`
				ExpressionAttributeNames map[string]string `json:"ExpressionAttributeNames"`
			} `json:"Get"`
		} `json:"TransactItems"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	if len(req.TransactItems) == 0 {
		return validationErr("TransactItems must contain between 1 and 100 items")
	}
	if err := h.checkTransactLimit(ctx, "TransactGetItems", len(req.TransactItems)); err != nil {
		return err
	}

	type preparedGet struct {
		table     TableSchema
		docID     string
		projPaths []DocPath
	}
	prepared := make([]preparedGet, len(req.TransactItems))
	for i, entry := range req.TransactItems {
		ts, err := h.requireTable(entry.Get.TableName)
		if err != nil {
			return err
		}
		docID, err := DocIDForKey(ts, wireItemToCore(entry.Get.Key))
		if err != nil {
			return err
		}
		projPaths, err := ParseProjectionPaths(entry.Get.ProjectionExpression, entry.Get.ExpressionAttributeNames)
		if err != nil {
			return err
		}
		prepared[i] = preparedGet{table: ts, docID: docID, projPaths: projPaths}
	}

	readOrder := make([]int, len(prepared))
	for i := range readOrder {
		readOrder[i] = i
	}
	sort.Slice(readOrder, func(a, b int) bool {
		pa, pb := prepared[readOrder[a]], prepared[readOrder[b]]
		if pa.table.Name != pb.table.Name {
			return pa.table.Name < pb.table.Name
		}
		return pa.docID < pb.docID
	})

	responses := make([]map[string]any, len(req.TransactItems))
	err := h.timedRunReadOnlyTx(ctx, "TransactGetItems", func(tctx context.Context, tx nosqlstore.Tx) error {
		tableGroups := make(map[string][]string)
		var tableNames []string
		for _, i := range readOrder {
			tn := prepared[i].table.Name
			if _, seen := tableGroups[tn]; !seen {
				tableNames = append(tableNames, tn)
			}
			tableGroups[tn] = append(tableGroups[tn], prepared[i].docID)
		}
		for _, tn := range tableNames {
			if _, berr := nosqlstore.TxBatchGet(tctx, tx, tn, tableGroups[tn]); berr != nil {
				return berr
			}
		}
		for _, i := range readOrder {
			pg := prepared[i]
			doc, err := tx.Get(tctx, pg.table.Name, pg.docID)
			if err != nil {
				if errors.Is(err, nosqlstore.ErrNotFound) {
					responses[i] = map[string]any{}
					continue
				}
				return err
			}
			it, err := DocumentFieldsToItem(doc.Fields, h.schemaMode)
			if err != nil {
				return err
			}
			if len(pg.projPaths) > 0 {
				it = ApplyProjection(it, pg.projPaths)
			}
			responses[i] = map[string]any{"Item": it}
		}
		return nil
	})
	if err != nil {
		return err
	}
	return writeResponse(w, cls, http.StatusOK, map[string]any{"Responses": responses})
}
