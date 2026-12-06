package ddb

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/semantics"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/ddbcore"
)

// --- Query & Scan (with Pre-Filter Limit & LastEvaluatedKey) ---

func (h *Handler) effectiveMaxScanDocs() int {
	if h.unlimitedResidualScan {
		return 0
	}
	if h.maxResidualScanDocs > 0 {
		return h.maxResidualScanDocs
	}
	return 0
}

func (h *Handler) checkResidualScanLimit(ctx context.Context, op string, limit int) error {
	msg := fmt.Sprintf("%s residual scan exceeded BRIDGE_MAX_RESIDUAL_SCAN_DOCS=%d", op, limit)
	return h.semantics.Check(ctx, semantics.GuardNoSQLResidualScanLimitExceeded, op, msg, validationErr(msg).(*errmap.DomainError))
}

func (h *Handler) timedQuery(ctx context.Context, op string, sq nosqlstore.StructuredQuery) ([]*nosqlstore.Document, bool, error) {
	start := time.Now()
	defer h.observeBackend(op, start)
	obsCtx := nosqlstore.WithQueryObserver(ctx, func(st nosqlstore.QueryStats) {
		if h.metrics != nil {
			mode := st.Mode
			if mode == "" {
				mode = "pushdown"
			}
			h.metrics.RecordNoSQLScanDocs(h.bridgeName, h.store.BackendName(), mode, st.ScannedDocs)
			if st.FallbackReason != "" {
				h.metrics.RecordNoSQLPushdownFallback(h.bridgeName, st.FallbackReason)
			}
		}
	})
	docs, hasMore, err := nosqlstore.QueryFallback(obsCtx, h.store, sq)
	if err != nil {
		if errors.Is(err, nosqlstore.ErrScanLimitExceeded) {
			return nil, false, h.checkResidualScanLimit(ctx, op, sq.MaxScanDocs)
		}
		return nil, false, err
	}
	return docs, hasMore, nil
}

func buildKeyRangeForKeyCondition(
	ts TableSchema,
	indexName string,
	idx IndexSchema,
	hasIndex bool,
	kc *ParsedKeyCondition,
	scanForward bool,
	exclusiveStartKey Item,
	limit int,
) (kr nosqlstore.KeyRange, isExact bool, skFallback bool, err error) {
	kr, isExact, skFallback, err = ddbcore.BuildKeyRangeForKeyCondition(ts, indexName, idx, hasIndex, kc, scanForward, exclusiveStartKey, limit)
	return kr, isExact, skFallback, toDomainError(err)
}

func (h *Handler) handleQuery(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TableName                 string            `json:"TableName"`
		IndexName                 string            `json:"IndexName"`
		ConsistentRead            bool              `json:"ConsistentRead"`
		KeyConditionExpression    string            `json:"KeyConditionExpression"`
		FilterExpression          string            `json:"FilterExpression"`
		ProjectionExpression      string            `json:"ProjectionExpression"`
		ExpressionAttributeNames  map[string]string `json:"ExpressionAttributeNames"`
		ExpressionAttributeValues WireItem          `json:"ExpressionAttributeValues"`
		ExclusiveStartKey         WireItem          `json:"ExclusiveStartKey"`
		Limit                     int               `json:"Limit"`
		ScanIndexForward          *bool             `json:"ScanIndexForward"`
		Select                    string            `json:"Select"`
		ReturnConsumedCapacity    string            `json:"ReturnConsumedCapacity"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	reqValues := wireItemToCore(req.ExpressionAttributeValues)
	reqESK := wireItemToCore(req.ExclusiveStartKey)
	if req.Limit < 0 {
		return validationErr("Limit must be greater than or equal to 1")
	}
	h.reportConsumedCapacityIfUnmapped(ctx, req.ReturnConsumedCapacity)
	ts, err := h.requireTable(req.TableName)
	if err != nil {
		return err
	}

	pkAttr := ts.PK
	skAttr := ts.SK
	var isGSI bool
	var targetIdx IndexSchema
	var hasIndex bool
	if req.IndexName != "" {
		if gsi, ok := ts.GSIs[req.IndexName]; ok {
			if err := h.checkConsistentRead(ctx, "Query", true, req.ConsistentRead); err != nil {
				return err
			}
			isGSI = true
			hasIndex = true
			targetIdx = gsi
			pkAttr = gsi.PK
			skAttr = gsi.SK
		} else if lsi, ok := ts.LSIs[req.IndexName]; ok {
			hasIndex = true
			targetIdx = lsi
			pkAttr = lsi.PK
			skAttr = lsi.SK
		} else {
			return validationErr("The table does not have the specified index: " + req.IndexName)
		}
	}
	if !isGSI {
		if err := h.checkConsistentRead(ctx, "Query", false, req.ConsistentRead); err != nil {
			return err
		}
	}

	skName := ""
	if skAttr != nil {
		skName = skAttr.Name
	}
	kc, err := ParseKeyConditionExpression(req.KeyConditionExpression, pkAttr.Name, skName, req.ExpressionAttributeNames, reqValues)
	if err != nil {
		return err
	}
	filterNode, err := ParseConditionExpression(req.FilterExpression, req.ExpressionAttributeNames, reqValues)
	if err != nil {
		return err
	}
	if filterNode != nil {
		for _, attr := range CondNodeTopLevelAttrs(filterNode) {
			if attr == ts.PK.Name || (ts.SK != nil && attr == ts.SK.Name) ||
				(hasIndex && (attr == targetIdx.PK.Name || (targetIdx.SK != nil && attr == targetIdx.SK.Name))) {
				return validationErr("Filter Expression can only contain non-primary key attributes: Primary key attribute: " + attr)
			}
		}
	}
	projPaths, err := ParseProjectionPaths(req.ProjectionExpression, req.ExpressionAttributeNames)
	if err != nil {
		return err
	}
	if err := ValidateExpressionAliases(req.ExpressionAttributeNames, reqValues, req.KeyConditionExpression, req.FilterExpression, req.ProjectionExpression); err != nil {
		return err
	}

	scanForward := true
	if req.ScanIndexForward != nil {
		scanForward = *req.ScanIndexForward
	}

	type scoredItem struct {
		item   Item
		sortID string
	}
	var matched []scoredItem
	var scanHasMore bool

	// Exact base-table PK + SK point lookup (1 read) when ExclusiveStartKey is absent.
	if !hasIndex && len(reqESK) == 0 && (ts.SK == nil || (kc.HasSK && kc.SKOp == "=")) {
		keyItem := Item{kc.PKName: kc.PKValue}
		if ts.SK != nil {
			keyItem[kc.SKName] = kc.SKVal1
		}
		docID, derr := DocIDForKey(ts, keyItem)
		if derr != nil {
			return derr
		}
		doc, gerr := h.timedGet(ctx, "Query", ts.Name, docID)
		if gerr != nil {
			if !errors.Is(gerr, nosqlstore.ErrNotFound) {
				return gerr
			}
			if h.metrics != nil {
				h.metrics.RecordNoSQLScanDocs(h.bridgeName, h.store.BackendName(), "pushdown", 0)
			}
		} else {
			it, ferr := DocumentFieldsToItem(doc.Fields, h.schemaMode)
			if ferr != nil {
				return ferr
			}
			if matchesKeyCond(it, kc) {
				matched = append(matched, scoredItem{item: it, sortID: doc.ID})
			}
			if h.metrics != nil {
				h.metrics.RecordNoSQLScanDocs(h.bridgeName, h.store.BackendName(), "pushdown", 1)
			}
		}
	} else {
		kr, isExact, skFallback, kerr := buildKeyRangeForKeyCondition(ts, req.IndexName, targetIdx, hasIndex, kc, scanForward, reqESK, req.Limit)
		if kerr != nil {
			return kerr
		}
		if skFallback {
			maxScan := h.effectiveMaxScanDocs()
			docs, _, qerr := h.timedQuery(ctx, "Query", nosqlstore.StructuredQuery{
				Collection:  kr.Collection,
				KeyRange:    nosqlstore.KeyRange{Collection: kr.Collection, PrefixID: kr.PrefixID},
				MaxScanDocs: maxScan,
			})
			if qerr != nil {
				return qerr
			}
			if h.metrics != nil {
				h.metrics.RecordNoSQLPushdownFallback(h.bridgeName, "unsupported_expr")
			}
			if maxScan > 0 && len(docs) > maxScan {
				return h.checkResidualScanLimit(ctx, "Query", maxScan)
			}
			for _, d := range docs {
				it, ferr := DocumentFieldsToItem(d.Fields, h.schemaMode)
				if ferr != nil {
					return ferr
				}
				if !matchesKeyCond(it, kc) {
					continue
				}
				matched = append(matched, scoredItem{item: it, sortID: d.ID})
			}
			sort.SliceStable(matched, func(i, j int) bool {
				var cmp int
				if skAttr != nil {
					aVal, okA := matched[i].item[skAttr.Name]
					bVal, okB := matched[j].item[skAttr.Name]
					if okA && okB {
						if c, ok := compareScalarAV(aVal, bVal); ok {
							cmp = c
						}
					}
				}
				if cmp == 0 {
					if matched[i].sortID < matched[j].sortID {
						cmp = -1
					} else if matched[i].sortID > matched[j].sortID {
						cmp = 1
					}
				}
				if scanForward {
					return cmp < 0
				}
				return cmp > 0
			})
			if len(reqESK) > 0 {
				startIdx := -1
				for i, entry := range matched {
					if itemMatchesKey(entry.item, reqESK) {
						startIdx = i + 1
						break
					}
				}
				if startIdx >= 0 {
					matched = matched[startIdx:]
				}
			}
		} else {
			var cursorDocID string
			var isXCursor bool
			if len(reqESK) > 0 && skAttr != nil && skAttr.Type == "S" && (!kc.HasSK || kc.SKOp != "=") {
				if eskSK, ok := reqESK[skAttr.Name]; ok && eskSK.S != nil {
					if encCursorSK, eerr := encodeKeyPart("S", eskSK, true); eerr == nil && strings.HasPrefix(encCursorSK, "~x~") {
						isXCursor = true
						if baseID, berr := DocIDForKey(ts, reqESK); berr == nil {
							if !hasIndex {
								cursorDocID = baseID
							} else if idxID, okIdx, ierr := IndexDocID(ts, targetIdx, reqESK, baseID); ierr == nil && okIdx {
								cursorDocID = idxID
							}
						}
					}
				}
			}
			for {
				docs, more, serr := h.timedScanRange(ctx, "Query", kr)
				if serr != nil {
					return serr
				}
				scanHasMore = more
				if h.metrics != nil {
					scanned := len(docs)
					if more {
						scanned++
					}
					h.metrics.RecordNoSQLScanDocs(h.bridgeName, h.store.BackendName(), "pushdown", scanned)
				}
				for _, d := range docs {
					it, ferr := DocumentFieldsToItem(d.Fields, h.schemaMode)
					if ferr != nil {
						return ferr
					}
					if !matchesKeyCond(it, kc) {
						continue
					}
					if isXCursor {
						if eskSK, ok := reqESK[skAttr.Name]; ok {
							if itSK, ok2 := it[skAttr.Name]; ok2 {
								if c, ok3 := compareScalarAV(itSK, eskSK); ok3 {
									if (scanForward && (c < 0 || (c == 0 && cursorDocID != "" && d.ID <= cursorDocID))) ||
										(!scanForward && (c > 0 || (c == 0 && cursorDocID != "" && d.ID >= cursorDocID))) {
										continue
									}
								}
							}
						}
					}
					matched = append(matched, scoredItem{item: it, sortID: d.ID})
				}
				if isExact || req.Limit == 0 || len(matched) >= req.Limit || !more || len(docs) == 0 {
					break
				}
				kr.StartAfter = docs[len(docs)-1].ID
			}
			var xHasMore bool
			if skAttr != nil && skAttr.Type == "S" && (!kc.HasSK || kc.SKOp != "=") {
				var pkPrefix string
				var pErr error
				if hasIndex {
					pkPrefix, pErr = PrefixForIndexPK(targetIdx, kc.PKValue)
				} else {
					pkPrefix, pErr = PrefixForPK(ts, kc.PKValue)
				}
				if pErr != nil {
					return pErr
				}
				xPrefix := pkPrefix + "~x~"
				if !strings.HasPrefix(kr.PrefixID, xPrefix) {
					xKR := nosqlstore.KeyRange{
						Collection: kr.Collection,
						PrefixID:   xPrefix,
						Descending: kr.Descending,
						Limit:      req.Limit,
					}
					if kc.SKVal1.S != nil {
						hex1 := hex.EncodeToString([]byte(*kc.SKVal1.S))
						switch kc.SKOp {
						case "begins_with":
							xKR.PrefixID = xPrefix + hex1
						case "<":
							xKR.EndBefore = xPrefix + hex1
						case "<=":
							if hasIndex {
								xKR.EndAt = xPrefix + hex1 + indexDocDelim + "\uf8ff"
							} else {
								xKR.EndAt = xPrefix + hex1
							}
						case ">":
							if hasIndex {
								xKR.AfterID = xPrefix + hex1 + indexDocDelim + "\uf8ff"
							} else {
								xKR.AfterID = xPrefix + hex1
							}
						case ">=":
							xKR.StartAt = xPrefix + hex1
						case "BETWEEN":
							xKR.StartAt = xPrefix + hex1
							if kc.SKVal2.S != nil {
								hex2 := hex.EncodeToString([]byte(*kc.SKVal2.S))
								if hasIndex {
									xKR.EndAt = xPrefix + hex2 + indexDocDelim + "\uf8ff"
								} else {
									xKR.EndAt = xPrefix + hex2
								}
							}
						}
					}
					if isXCursor {
						xKR.StartAfter = cursorDocID
					} else if len(reqESK) > 0 {
						if eskSK, hasEskSK := reqESK[skAttr.Name]; hasEskSK && eskSK.S != nil {
							hexCursor := hex.EncodeToString([]byte(*eskSK.S))
							if scanForward {
								cursorBound := xPrefix + hexCursor
								if hasIndex {
									cursorBound += indexDocDelim + "\uf8ff"
								}
								if xKR.AfterID == "" || cursorBound > xKR.AfterID {
									xKR.AfterID = cursorBound
								}
							} else {
								cursorBound := xPrefix + hexCursor
								if xKR.EndBefore == "" || cursorBound < xKR.EndBefore {
									xKR.EndBefore = cursorBound
								}
							}
						}
					}
					xDocs, xMore, xErr := h.timedScanRange(ctx, "Query", xKR)
					if xErr != nil {
						return xErr
					}
					xHasMore = xMore
					if h.metrics != nil && len(xDocs) > 0 {
						scannedX := len(xDocs)
						if xMore {
							scannedX++
						}
						h.metrics.RecordNoSQLScanDocs(h.bridgeName, h.store.BackendName(), "pushdown", scannedX)
					}
					if len(xDocs) > 0 {
						seen := make(map[string]struct{}, len(matched))
						for _, m := range matched {
							seen[m.sortID] = struct{}{}
						}
						eskSK, hasEskSK := reqESK[skAttr.Name]
						addedX := false
						for _, d := range xDocs {
							if _, dup := seen[d.ID]; dup {
								continue
							}
							it, ferr := DocumentFieldsToItem(d.Fields, h.schemaMode)
							if ferr != nil {
								return ferr
							}
							if !matchesKeyCond(it, kc) {
								continue
							}
							if hasEskSK {
								if itSK, ok := it[skAttr.Name]; ok {
									if c, ok := compareScalarAV(itSK, eskSK); ok {
										if (scanForward && (c < 0 || (c == 0 && cursorDocID != "" && d.ID <= cursorDocID))) ||
											(!scanForward && (c > 0 || (c == 0 && cursorDocID != "" && d.ID >= cursorDocID))) {
											continue
										}
									}
								}
							}
							matched = append(matched, scoredItem{item: it, sortID: d.ID})
							addedX = true
						}
						if addedX {
							sort.SliceStable(matched, func(i, j int) bool {
								var cmp int
								aVal, okA := matched[i].item[skAttr.Name]
								bVal, okB := matched[j].item[skAttr.Name]
								if okA && okB {
									if c, ok := compareScalarAV(aVal, bVal); ok {
										cmp = c
									}
								}
								if cmp == 0 {
									if matched[i].sortID < matched[j].sortID {
										cmp = -1
									} else if matched[i].sortID > matched[j].sortID {
										cmp = 1
									}
								}
								if scanForward {
									return cmp < 0
								}
								return cmp > 0
							})
						}
					}
				}
			}
			scanHasMore = scanHasMore || xHasMore
		}
	}

	// Pre-filter Limit window (E2E-T2-F13-03).
	hasMore := false
	window := matched
	if req.Limit > 0 {
		if len(matched) > req.Limit {
			hasMore = true
			window = matched[:req.Limit]
		} else if len(matched) == req.Limit && scanHasMore {
			hasMore = true
		}
	}

	scannedCount := len(window)
	outItems := make([]Item, 0, scannedCount)
	for _, entry := range window {
		if filterNode != nil {
			ok, err := filterNode.Eval(entry.item)
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
		}
		projected := entry.item
		if len(projPaths) > 0 {
			projected = ApplyProjection(entry.item, projPaths)
		}
		outItems = append(outItems, projected)
	}

	resp := map[string]any{
		"Count":        len(outItems),
		"ScannedCount": scannedCount,
	}
	if !strings.EqualFold(req.Select, "COUNT") {
		resp["Items"] = outItems
	}
	if hasMore && len(window) > 0 {
		last := window[len(window)-1].item
		lek := ts.KeyItem(last)
		if isGSI || req.IndexName != "" {
			if v, ok := last[pkAttr.Name]; ok {
				lek[pkAttr.Name] = v
			}
			if skAttr != nil {
				if v, ok := last[skAttr.Name]; ok {
					lek[skAttr.Name] = v
				}
			}
		}
		resp["LastEvaluatedKey"] = lek
	}
	if cc := consumedCapacityMap(ts.Name, req.ReturnConsumedCapacity, 1.0); cc != nil {
		resp["ConsumedCapacity"] = cc
	}
	return writeResponse(w, cls, http.StatusOK, resp)
}

func matchesKeyCond(it Item, kc *ParsedKeyCondition) bool {
	return ddbcore.MatchesKeyCondition(it, kc)
}

func itemMatchesKey(it Item, key Item) bool {
	return ddbcore.ItemMatchesKey(it, key)
}

func (h *Handler) handleScan(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TableName                 string            `json:"TableName"`
		IndexName                 string            `json:"IndexName"`
		ConsistentRead            bool              `json:"ConsistentRead"`
		FilterExpression          string            `json:"FilterExpression"`
		ProjectionExpression      string            `json:"ProjectionExpression"`
		ExpressionAttributeNames  map[string]string `json:"ExpressionAttributeNames"`
		ExpressionAttributeValues WireItem          `json:"ExpressionAttributeValues"`
		ExclusiveStartKey         WireItem          `json:"ExclusiveStartKey"`
		Limit                     int               `json:"Limit"`
		Segment                   int               `json:"Segment"`
		TotalSegments             int               `json:"TotalSegments"`
		Select                    string            `json:"Select"`
		ReturnConsumedCapacity    string            `json:"ReturnConsumedCapacity"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	reqValues := wireItemToCore(req.ExpressionAttributeValues)
	reqESK := wireItemToCore(req.ExclusiveStartKey)
	if req.Limit < 0 {
		return validationErr("Limit must be greater than or equal to 1")
	}
	h.reportConsumedCapacityIfUnmapped(ctx, req.ReturnConsumedCapacity)
	ts, err := h.requireTable(req.TableName)
	if err != nil {
		return err
	}
	isGSI := false
	var targetIdx IndexSchema
	var hasIndex bool
	if req.IndexName != "" {
		if gsi, ok := ts.GSIs[req.IndexName]; ok {
			isGSI = true
			hasIndex = true
			targetIdx = gsi
		} else if lsi, ok := ts.LSIs[req.IndexName]; ok {
			hasIndex = true
			targetIdx = lsi
		} else {
			return validationErr("The table does not have the specified index: " + req.IndexName)
		}
	}
	if err := h.checkConsistentRead(ctx, "Scan", isGSI, req.ConsistentRead); err != nil {
		return err
	}
	if req.TotalSegments < 0 || (req.TotalSegments > 0 && (req.Segment < 0 || req.Segment >= req.TotalSegments)) {
		return validationErr("Invalid Segment / TotalSegments for Parallel Scan")
	}

	filterNode, err := ParseConditionExpression(req.FilterExpression, req.ExpressionAttributeNames, reqValues)
	if err != nil {
		return err
	}
	projPaths, err := ParseProjectionPaths(req.ProjectionExpression, req.ExpressionAttributeNames)
	if err != nil {
		return err
	}
	if err := ValidateExpressionAliases(req.ExpressionAttributeNames, reqValues, req.FilterExpression, req.ProjectionExpression); err != nil {
		return err
	}

	coll := ts.Name
	if hasIndex {
		coll = IndexCollectionName(ts.Name, req.IndexName)
	}

	var startAfter string
	if len(reqESK) > 0 {
		baseDocID, derr := DocIDForKey(ts, reqESK)
		if derr != nil {
			return derr
		}
		if hasIndex {
			idxID, ok, ierr := IndexDocID(ts, targetIdx, reqESK, baseDocID)
			if ierr != nil {
				return ierr
			}
			if !ok {
				return validationErr("Invalid ExclusiveStartKey for index " + req.IndexName)
			}
			startAfter = idxID
		} else {
			startAfter = baseDocID
		}
	}

	kr := nosqlstore.KeyRange{
		Collection: coll,
		StartAfter: startAfter,
	}
	if req.TotalSegments <= 1 && req.Limit > 0 {
		kr.Limit = req.Limit
	}
	maxScan := h.effectiveMaxScanDocs()
	docs, scanHasMore, err := h.timedQuery(ctx, "Scan", nosqlstore.StructuredQuery{
		Collection:  coll,
		KeyRange:    kr,
		Limit:       kr.Limit,
		MaxScanDocs: maxScan,
	})
	if err != nil {
		return err
	}
	if maxScan > 0 && len(docs) > maxScan {
		return h.checkResidualScanLimit(ctx, "Scan", maxScan)
	}

	type scanEntry struct {
		item Item
	}
	var segDocs []scanEntry
	for _, d := range docs {
		if req.TotalSegments > 1 {
			if shardHashForID(d.ID, req.TotalSegments) != req.Segment {
				continue
			}
		}
		it, err := DocumentFieldsToItem(d.Fields, h.schemaMode)
		if err != nil {
			return err
		}
		segDocs = append(segDocs, scanEntry{item: it})
	}

	hasMore := false
	window := segDocs
	if req.Limit > 0 {
		if len(segDocs) > req.Limit {
			hasMore = true
			window = segDocs[:req.Limit]
		} else if req.TotalSegments <= 1 && scanHasMore && len(segDocs) == req.Limit {
			hasMore = true
		}
	}

	scannedCount := len(window)
	outItems := make([]Item, 0, scannedCount)
	for _, e := range window {
		if filterNode != nil {
			ok, err := filterNode.Eval(e.item)
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
		}
		projected := e.item
		if len(projPaths) > 0 {
			projected = ApplyProjection(e.item, projPaths)
		}
		outItems = append(outItems, projected)
	}

	resp := map[string]any{
		"Count":        len(outItems),
		"ScannedCount": scannedCount,
	}
	if !strings.EqualFold(req.Select, "COUNT") {
		resp["Items"] = outItems
	}
	if hasMore && len(window) > 0 {
		last := window[len(window)-1].item
		lek := ts.KeyItem(last)
		if hasIndex {
			if v, ok := last[targetIdx.PK.Name]; ok {
				lek[targetIdx.PK.Name] = v
			}
			if targetIdx.SK != nil {
				if v, ok := last[targetIdx.SK.Name]; ok {
					lek[targetIdx.SK.Name] = v
				}
			}
		}
		resp["LastEvaluatedKey"] = lek
	}
	if cc := consumedCapacityMap(ts.Name, req.ReturnConsumedCapacity, 1.0); cc != nil {
		resp["ConsumedCapacity"] = cc
	}
	return writeResponse(w, cls, http.StatusOK, resp)
}

func shardHashForID(docID string, total int) int {
	pk := docID
	if idx := strings.Index(docID, indexDocDelim); idx >= 0 {
		pk = docID[:idx]
	} else if idx := strings.Index(docID, "#~#"); idx >= 0 {
		pk = docID[:idx]
	}
	var h uint32 = 2166136261
	for i := 0; i < len(pk); i++ {
		h ^= uint32(pk[i])
		h *= 16777619
	}
	return int(h % uint32(total))
}
