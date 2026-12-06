package ddb

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

// --- PartiQL ---

type partiqlCursor struct {
	StartAfter string `json:"s,omitempty"`
	Offset     int    `json:"o,omitempty"`
}

func encodePartiQLToken(cur partiqlCursor) string {
	raw, _ := json.Marshal(cur)
	return base64.RawURLEncoding.EncodeToString(raw)
}

func decodePartiQLToken(tok string) (partiqlCursor, error) {
	if strings.TrimSpace(tok) == "" {
		return partiqlCursor{}, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimSpace(tok))
	if err != nil {
		return partiqlCursor{}, validationErr("Invalid NextToken in ExecuteStatement")
	}
	var cur partiqlCursor
	if err := json.Unmarshal(raw, &cur); err != nil || cur.Offset < 0 {
		return partiqlCursor{}, validationErr("Invalid NextToken payload in ExecuteStatement")
	}
	return cur, nil
}

func (h *Handler) handleExecuteStatement(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		Statement  string               `json:"Statement"`
		Parameters []WireAttributeValue `json:"Parameters"`
		NextToken  string               `json:"NextToken"`
		Limit      int                  `json:"Limit"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	if req.Limit < 0 {
		return validationErr("Limit must be greater than or equal to 1")
	}
	items, nextToken, err := h.execPartiQL(ctx, nil, req.Statement, wireAVSliceToCore(req.Parameters), req.NextToken, req.Limit)
	if err != nil {
		return err
	}
	if items == nil {
		items = []Item{}
	}
	resp := map[string]any{"Items": items}
	if nextToken != "" {
		resp["NextToken"] = nextToken
	}
	return writeResponse(w, cls, http.StatusOK, resp)
}

func (h *Handler) handleBatchExecuteStatement(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		Statements []struct {
			Statement  string               `json:"Statement"`
			Parameters []WireAttributeValue `json:"Parameters"`
		} `json:"Statements"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	if len(req.Statements) == 0 || len(req.Statements) > 25 {
		return validationErr("BatchExecuteStatement requires between 1 and 25 statements")
	}
	resps := make([]map[string]any, len(req.Statements))
	for i, st := range req.Statements {
		items, _, err := h.execPartiQL(ctx, nil, st.Statement, wireAVSliceToCore(st.Parameters), "", 0)
		if err != nil {
			de := errmap.NormalizeDomainError(err)
			code := de.Code
			if code == "" {
				code = errmap.DynamoDBErrorCode(de.Kind)
			}
			msg := de.Message
			if msg == "" {
				msg = code
			}
			resps[i] = map[string]any{
				"Error": map[string]any{
					"Code":    code,
					"Message": msg,
				},
			}
			continue
		}
		entry := map[string]any{}
		if len(items) > 0 {
			entry["Item"] = items[0]
		}
		resps[i] = entry
	}
	return writeResponse(w, cls, http.StatusOK, map[string]any{"Responses": resps})
}

func (h *Handler) handleExecuteTransaction(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TransactStatements []struct {
			Statement  string               `json:"Statement"`
			Parameters []WireAttributeValue `json:"Parameters"`
		} `json:"TransactStatements"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	if len(req.TransactStatements) == 0 {
		return validationErr("ExecuteTransaction requires between 1 and 100 statements")
	}
	if err := h.checkTransactLimit(ctx, "ExecuteTransaction", len(req.TransactStatements)); err != nil {
		return err
	}
	var allResps []map[string]any
	err := h.timedRunTx(ctx, "ExecuteTransaction", func(tctx context.Context, tx nosqlstore.Tx) error {
		allResps = nil
		for _, st := range req.TransactStatements {
			items, _, err := h.execPartiQL(tctx, tx, st.Statement, wireAVSliceToCore(st.Parameters), "", 0)
			if err != nil {
				return err
			}
			for _, it := range items {
				allResps = append(allResps, map[string]any{"Item": it})
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if allResps == nil {
		allResps = []map[string]any{}
	}
	return writeResponse(w, cls, http.StatusOK, map[string]any{"Responses": allResps})
}

func (h *Handler) execPartiQL(ctx context.Context, tx nosqlstore.Tx, stmt string, params []AttributeValue, nextToken string, limit int) ([]Item, string, error) {
	parsed, err := parsePartiQLStatement(stmt, params)
	if err != nil {
		return nil, "", err
	}
	if tx == nil && parsed.UsesExists {
		return nil, "", validationErr("EXISTS can only be used in ExecuteTransaction write requests.")
	}
	ts, err := h.requireTable(parsed.Table)
	if err != nil {
		return nil, "", err
	}

	var targetIdx IndexSchema
	var hasIndex bool
	if parsed.Index != "" {
		if parsed.Kind != pqlSelect {
			return nil, "", validationErr("Secondary index queries in PartiQL are only supported for SELECT")
		}
		var ok bool
		targetIdx, ok = lookupTableIndex(ts, parsed.Index)
		if !ok {
			return nil, "", validationErr("The table does not have the specified index: " + parsed.Index)
		}
		hasIndex = true
	}

	plan, err := extractPartiQLKeyPlan(ts, parsed.Index, parsed.Where)
	if err != nil {
		return nil, "", err
	}

	fetchTargetDocs := func(useTx nosqlstore.Tx, startAfter string) ([]*nosqlstore.Document, bool, error) {
		// Exact base-table PK+SK point lookup -> 1 row read via Get.
		if !hasIndex && plan.HasPK && ((ts.SK == nil) || (plan.HasSK && plan.SKOp == "=")) && startAfter == "" {
			keyItem := Item{ts.PK.Name: plan.PKVal}
			if ts.SK != nil {
				keyItem[ts.SK.Name] = plan.SKVal1
			}
			docID, derr := DocIDForKey(ts, keyItem)
			if derr != nil {
				return nil, false, derr
			}
			var doc *nosqlstore.Document
			var gerr error
			if useTx != nil {
				doc, gerr = useTx.Get(ctx, ts.Name, docID)
			} else {
				doc, gerr = h.timedGet(ctx, "ExecuteStatement", ts.Name, docID)
			}
			if gerr != nil {
				if errors.Is(gerr, nosqlstore.ErrNotFound) {
					if h.metrics != nil {
						h.metrics.RecordNoSQLScanDocs(h.bridgeName, h.store.BackendName(), "pushdown", 0)
					}
					return nil, false, nil
				}
				return nil, false, gerr
			}
			if h.metrics != nil {
				h.metrics.RecordNoSQLScanDocs(h.bridgeName, h.store.BackendName(), "pushdown", 1)
			}
			return []*nosqlstore.Document{doc}, false, nil
		}

		// PK= (+ optional SK bounds) on base table or "Table"."Index" -> KeyRange pushdown.
		if plan.HasPK {
			pkAttr := ts.PK
			skAttr := ts.SK
			if hasIndex {
				pkAttr = targetIdx.PK
				skAttr = targetIdx.SK
			}
			skName := ""
			if skAttr != nil {
				skName = skAttr.Name
			}
			kc := &ParsedKeyCondition{
				PKName:  pkAttr.Name,
				PKValue: plan.PKVal,
				HasSK:   plan.HasSK,
				SKName:  skName,
				SKOp:    plan.SKOp,
				SKVal1:  plan.SKVal1,
				SKVal2:  plan.SKVal2,
			}
			kr, _, skFallback, kerr := buildKeyRangeForKeyCondition(ts, parsed.Index, targetIdx, hasIndex, kc, true, nil, 0)
			if kerr != nil {
				return nil, false, kerr
			}
			if startAfter != "" {
				kr.StartAfter = startAfter
			}
			if skFallback {
				maxScan := h.effectiveMaxScanDocs()
				if useTx != nil {
					docs, more, serr := useTx.ScanRange(ctx, nosqlstore.KeyRange{
						Collection: kr.Collection,
						PrefixID:   kr.PrefixID,
						StartAfter: startAfter,
					})
					if serr == nil && maxScan > 0 && len(docs) > maxScan {
						return nil, false, h.checkResidualScanLimit(ctx, "ExecuteStatement", maxScan)
					}
					return docs, more, serr
				}
				docs, more, qerr := h.timedQuery(ctx, "ExecuteStatement", nosqlstore.StructuredQuery{
					Collection:  kr.Collection,
					KeyRange:    nosqlstore.KeyRange{Collection: kr.Collection, PrefixID: kr.PrefixID, StartAfter: startAfter},
					MaxScanDocs: maxScan,
				})
				if qerr == nil && h.metrics != nil {
					h.metrics.RecordNoSQLPushdownFallback(h.bridgeName, "unsupported_expr")
				}
				if qerr == nil && maxScan > 0 && len(docs) > maxScan {
					return nil, false, h.checkResidualScanLimit(ctx, "ExecuteStatement", maxScan)
				}
				return docs, more, qerr
			}
			if useTx != nil {
				docs, more, serr := useTx.ScanRange(ctx, kr)
				if serr != nil {
					return nil, false, serr
				}
				if skAttr != nil && skAttr.Type == "S" && (!kc.HasSK || kc.SKOp != "=") {
					var pkPrefix string
					if hasIndex {
						pkPrefix, _ = PrefixForIndexPK(targetIdx, kc.PKValue)
					} else {
						pkPrefix, _ = PrefixForPK(ts, kc.PKValue)
					}
					xPrefix := pkPrefix + "~x~"
					if pkPrefix != "" && !strings.HasPrefix(kr.PrefixID, xPrefix) {
						xDocs, _, xerr := useTx.ScanRange(ctx, nosqlstore.KeyRange{
							Collection: kr.Collection,
							PrefixID:   xPrefix,
						})
						if xerr != nil {
							return nil, false, xerr
						}
						seen := make(map[string]struct{}, len(docs))
						for _, d := range docs {
							seen[d.ID] = struct{}{}
						}
						for _, d := range xDocs {
							if _, dup := seen[d.ID]; !dup {
								docs = append(docs, d)
							}
						}
					}
				}
				return docs, more, nil
			}
			docs, more, serr := h.timedScanRange(ctx, "ExecuteStatement", kr)
			if serr == nil && skAttr != nil && skAttr.Type == "S" && (!kc.HasSK || kc.SKOp != "=") {
				var pkPrefix string
				if hasIndex {
					pkPrefix, _ = PrefixForIndexPK(targetIdx, kc.PKValue)
				} else {
					pkPrefix, _ = PrefixForPK(ts, kc.PKValue)
				}
				xPrefix := pkPrefix + "~x~"
				if pkPrefix != "" && !strings.HasPrefix(kr.PrefixID, xPrefix) {
					xDocs, _, xerr := h.timedScanRange(ctx, "ExecuteStatement", nosqlstore.KeyRange{
						Collection: kr.Collection,
						PrefixID:   xPrefix,
					})
					if xerr != nil {
						return nil, false, xerr
					}
					seen := make(map[string]struct{}, len(docs))
					for _, d := range docs {
						seen[d.ID] = struct{}{}
					}
					for _, d := range xDocs {
						if _, dup := seen[d.ID]; !dup {
							docs = append(docs, d)
						}
					}
					if h.metrics != nil && len(xDocs) > 0 {
						h.metrics.RecordNoSQLScanDocs(h.bridgeName, h.store.BackendName(), "pushdown", len(xDocs))
					}
				}
			}
			if serr == nil && h.metrics != nil {
				scanned := len(docs)
				if more {
					scanned++
				}
				h.metrics.RecordNoSQLScanDocs(h.bridgeName, h.store.BackendName(), "pushdown", scanned)
			}
			return docs, more, serr
		}

		// Unindexed scan -> bounded by BRIDGE_MAX_RESIDUAL_SCAN_DOCS.
		coll := ts.Name
		if hasIndex {
			coll = IndexCollectionName(ts.Name, parsed.Index)
		}
		maxScan := h.effectiveMaxScanDocs()
		if useTx != nil {
			docs, more, serr := useTx.ScanRange(ctx, nosqlstore.KeyRange{
				Collection: coll,
				StartAfter: startAfter,
			})
			if serr == nil && maxScan > 0 && len(docs) > maxScan {
				return nil, false, h.checkResidualScanLimit(ctx, "ExecuteStatement", maxScan)
			}
			return docs, more, serr
		}
		docs, more, qerr := h.timedQuery(ctx, "ExecuteStatement", nosqlstore.StructuredQuery{
			Collection:  coll,
			KeyRange:    nosqlstore.KeyRange{Collection: coll, StartAfter: startAfter},
			MaxScanDocs: maxScan,
		})
		if qerr != nil {
			return nil, false, qerr
		}
		if maxScan > 0 && len(docs) > maxScan {
			return nil, false, h.checkResidualScanLimit(ctx, "ExecuteStatement", maxScan)
		}
		return docs, more, nil
	}

	switch parsed.Kind {
	case pqlInsert:
		item, err := ValidateAndNormalizeItem(parsed.InsertItem)
		if err != nil {
			return nil, "", err
		}
		if h.strictItemLimit && CalculateItemSizeBytes(item) > MaxDynamoDBItemBytes {
			return nil, "", validationErr("Item size exceeds 409600 bytes")
		}
		docID, err := DocIDForKey(ts, item)
		if err != nil {
			return nil, "", err
		}
		fields, err := ItemToDocumentFields(item, h.schemaMode)
		if err != nil {
			return nil, "", err
		}
		expireAt := extractTTL(ts, item)
		doc := &nosqlstore.Document{
			Collection: ts.Name,
			ID:         docID,
			Fields:     fields,
			ExpireAt:   expireAt,
		}
		precond := nosqlstore.Precondition{MustNotExist: true}
		hasIndexes := len(ts.GSIs) > 0 || len(ts.LSIs) > 0

		if tx != nil {
			err = tx.Set(ctx, doc, precond)
			if err == nil && !h.isNonTransactionalBackend() && hasIndexes {
				err = syncIndexesInTx(ctx, tx, ts, docID, nil, item, h.schemaMode, expireAt)
			}
		} else if !h.isNonTransactionalBackend() && hasIndexes {
			err = h.timedRunTx(ctx, "ExecuteStatement", func(tctx context.Context, innerTx nosqlstore.Tx) error {
				if serr := innerTx.Set(tctx, doc, precond); serr != nil {
					return serr
				}
				return syncIndexesInTx(tctx, innerTx, ts, docID, nil, item, h.schemaMode, expireAt)
			})
		} else {
			_, err = h.store.Put(ctx, doc, precond)
			if err == nil && h.isNonTransactionalBackend() && hasIndexes {
				h.syncIndexesBestEffort(ctx, ts, docID, nil, item, expireAt)
			}
		}
		if err != nil {
			if errors.Is(err, nosqlstore.ErrAlreadyExists) {
				return nil, "", &errmap.DomainError{
					Kind:       errmap.KindConditionalCheckFailed,
					Code:       "DuplicateItemException",
					HTTPStatus: http.StatusBadRequest,
					Message:    "Item already exists",
				}
			}
			return nil, "", err
		}
		return nil, "", nil

	case pqlSelect:
		cur, err := decodePartiQLToken(nextToken)
		if err != nil {
			return nil, "", err
		}
		docs, _, err := fetchTargetDocs(tx, "")
		if err != nil {
			return nil, "", err
		}
		var rows []partiqlRow
		for _, d := range docs {
			it, err := DocumentFieldsToItem(d.Fields, h.schemaMode)
			if err != nil {
				return nil, "", err
			}
			ok, err := evalPartiQLWhere(parsed.Where, it)
			if err != nil {
				return nil, "", err
			}
			if !ok {
				continue
			}
			rows = append(rows, partiqlRow{DocID: d.ID, Item: it})
		}
		if len(parsed.OrderBy) > 0 {
			sortPartiQLResults(rows, parsed.OrderBy)
		}
		if cur.Offset > 0 {
			if cur.Offset >= len(rows) {
				rows = nil
			} else {
				rows = rows[cur.Offset:]
			}
		}
		var outNextToken string
		if limit > 0 && len(rows) > limit {
			rows = rows[:limit]
			outNextToken = encodePartiQLToken(partiqlCursor{Offset: cur.Offset + limit})
		}

		out := make([]Item, 0, len(rows))
		for _, row := range rows {
			if parsed.SelectAll || len(parsed.SelectCols) == 0 {
				out = append(out, row.Item)
			} else {
				proj := make(Item, len(parsed.SelectCols))
				for _, sel := range parsed.SelectCols {
					if v, ok := getPath(row.Item, sel.Path); ok {
						outKey := sel.Alias
						if outKey == "" && len(sel.Path) > 0 {
							lastSeg := sel.Path[len(sel.Path)-1]
							if !lastSeg.IsIndex {
								outKey = lastSeg.Attr
							} else {
								outKey = sel.Path[0].Attr
							}
						}
						if outKey != "" {
							proj[outKey] = v
						}
					}
				}
				out = append(out, proj)
			}
		}
		return out, outNextToken, nil

	case pqlUpdate:
		hasIndexes := len(ts.GSIs) > 0 || len(ts.LSIs) > 0
		applyUpdates := func(useTx nosqlstore.Tx) error {
			docs, _, err := fetchTargetDocs(useTx, "")
			if err != nil {
				return err
			}
			for _, d := range docs {
				oldItem, err := DocumentFieldsToItem(d.Fields, h.schemaMode)
				if err != nil {
					return err
				}
				ok, err := evalPartiQLWhere(parsed.Where, oldItem)
				if err != nil {
					return err
				}
				if !ok {
					continue
				}
				newItem := CloneItem(oldItem)
				for _, sa := range parsed.Sets {
					val, err := sa.RHS.EvalSet(newItem)
					if err != nil {
						return err
					}
					if err := setPathValue(newItem, sa.Path, val); err != nil {
						return err
					}
				}
				for _, rp := range parsed.Removes {
					removePathValue(newItem, rp)
				}
				newItem, err = ValidateAndNormalizeItem(newItem)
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
				if h.schemaMode == codec.SchemaModeBilingualNative {
					PreserveNativeTimeFields(d.Fields, fields)
				}
				expireAt := extractTTL(ts, newItem)
				doc := &nosqlstore.Document{
					Collection: ts.Name,
					ID:         d.ID,
					Fields:     fields,
					ExpireAt:   expireAt,
				}
				if useTx != nil {
					if err := useTx.Set(ctx, doc, nosqlstore.Precondition{}); err != nil {
						return err
					}
					if !h.isNonTransactionalBackend() && hasIndexes {
						if err := syncIndexesInTx(ctx, useTx, ts, d.ID, oldItem, newItem, h.schemaMode, expireAt); err != nil {
							return err
						}
					}
				} else {
					if _, err := h.store.Put(ctx, doc, nosqlstore.Precondition{}); err != nil {
						return err
					}
					if h.isNonTransactionalBackend() && hasIndexes {
						h.syncIndexesBestEffort(ctx, ts, d.ID, oldItem, newItem, expireAt)
					}
				}
			}
			return nil
		}

		if tx != nil {
			if err := applyUpdates(tx); err != nil {
				return nil, "", err
			}
		} else if !h.isNonTransactionalBackend() && hasIndexes {
			if err := h.timedRunTx(ctx, "ExecuteStatement", func(_ context.Context, innerTx nosqlstore.Tx) error {
				return applyUpdates(innerTx)
			}); err != nil {
				return nil, "", err
			}
		} else {
			if err := applyUpdates(nil); err != nil {
				return nil, "", err
			}
		}
		return nil, "", nil

	case pqlDelete:
		hasIndexes := len(ts.GSIs) > 0 || len(ts.LSIs) > 0
		applyDeletes := func(useTx nosqlstore.Tx) error {
			docs, _, err := fetchTargetDocs(useTx, "")
			if err != nil {
				return err
			}
			for _, d := range docs {
				oldItem, err := DocumentFieldsToItem(d.Fields, h.schemaMode)
				if err != nil {
					return err
				}
				ok, err := evalPartiQLWhere(parsed.Where, oldItem)
				if err != nil {
					return err
				}
				if !ok {
					continue
				}
				if useTx != nil {
					if err := useTx.Delete(ctx, ts.Name, d.ID, nosqlstore.Precondition{}); err != nil && !errors.Is(err, nosqlstore.ErrNotFound) {
						return err
					}
					if !h.isNonTransactionalBackend() && hasIndexes {
						if err := syncIndexesInTx(ctx, useTx, ts, d.ID, oldItem, nil, h.schemaMode, nil); err != nil {
							return err
						}
					}
				} else {
					if _, err := h.store.Delete(ctx, ts.Name, d.ID, nosqlstore.Precondition{}); err != nil && !errors.Is(err, nosqlstore.ErrNotFound) {
						return err
					}
					if h.isNonTransactionalBackend() && hasIndexes {
						h.syncIndexesBestEffort(ctx, ts, d.ID, oldItem, nil, nil)
					}
				}
			}
			return nil
		}

		if tx != nil {
			if err := applyDeletes(tx); err != nil {
				return nil, "", err
			}
		} else if !h.isNonTransactionalBackend() && hasIndexes {
			if err := h.timedRunTx(ctx, "ExecuteStatement", func(_ context.Context, innerTx nosqlstore.Tx) error {
				return applyDeletes(innerTx)
			}); err != nil {
				return nil, "", err
			}
		} else {
			if err := applyDeletes(nil); err != nil {
				return nil, "", err
			}
		}
		return nil, "", nil
	}
	return nil, "", nil
}
