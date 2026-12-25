package awsdynamodb

import (
	"context"
	"encoding/hex"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/ddbcore"
)

const defaultMaxResidualScanDocs = 10000

type scoredItem struct {
	item   Item
	sortID string
}

type queryOrScanReq struct {
	IsScan                    bool
	TableName                 string
	IndexName                 string
	KeyConditionExpression    string
	FilterExpression          string
	ProjectionExpression      string
	ExpressionAttributeNames  map[string]string
	ExpressionAttributeValues map[string]AttributeValue
	ExclusiveStartKey         Item
	Limit                     *int
	ScanIndexForward          *bool
	Select                    string
	ConsistentRead            bool
	Segment                   int
	TotalSegments             int
	TableSchema               *ddbcore.TableSchema
}

func (c *Client) effectiveMaxScanDocs() int {
	if c.maxResidualScanDocs != nil {
		if *c.maxResidualScanDocs <= 0 {
			return 0
		}
		return *c.maxResidualScanDocs
	}
	raw := strings.TrimSpace(os.Getenv("BRIDGE_MAX_RESIDUAL_SCAN_DOCS"))
	if raw == "" {
		return defaultMaxResidualScanDocs
	}
	if raw == "0" {
		return 0
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return defaultMaxResidualScanDocs
	}
	if n <= 0 {
		return 0
	}
	return n
}

func computeFetchLimit(limit, maxScanDocs int) int {
	if limit > 0 {
		if maxScanDocs > 0 && limit+1 > maxScanDocs+1 {
			return maxScanDocs + 1
		}
		return limit + 1
	}
	if maxScanDocs > 0 {
		return maxScanDocs + 1
	}
	return 0
}

func avKeyType(av AttributeValue) string {
	if t := av.TypeCode(); t == "S" || t == "N" || t == "B" {
		return t
	}
	return "S"
}

func hasAttr(attrs []string, target string) bool {
	for _, a := range attrs {
		if a == target {
			return true
		}
	}
	return false
}

func (c *Client) resolveTableSchema(tableName string, explicit *ddbcore.TableSchema, sampleKey Item, attrs ...string) (ddbcore.TableSchema, bool) {
	if explicit != nil {
		ts := *explicit
		if ts.Name == "" {
			ts.Name = tableName
		}
		return ts, true
	}
	if ts, ok := c.lookupTableSchema(tableName); ok {
		return ts, true
	}

	ts := ddbcore.TableSchema{
		Name: tableName,
		PK:   ddbcore.KeyAttr{Name: "PK", Type: "S"},
		SK:   &ddbcore.KeyAttr{Name: "SK", Type: "S"},
	}
	if len(sampleKey) > 0 {
		if pkAV, ok := sampleKey["PK"]; ok {
			ts.PK = ddbcore.KeyAttr{Name: "PK", Type: avKeyType(pkAV)}
			if skAV, hasSK := sampleKey["SK"]; hasSK {
				ts.SK = &ddbcore.KeyAttr{Name: "SK", Type: avKeyType(skAV)}
			} else if !hasAttr(attrs, "SK") {
				ts.SK = nil
			}
			return ts, false
		}
		if pkAV, ok := sampleKey["pk"]; ok {
			ts.PK = ddbcore.KeyAttr{Name: "pk", Type: avKeyType(pkAV)}
			if skAV, hasSK := sampleKey["sk"]; hasSK {
				ts.SK = &ddbcore.KeyAttr{Name: "sk", Type: avKeyType(skAV)}
			} else if hasAttr(attrs, "sk") {
				ts.SK = &ddbcore.KeyAttr{Name: "sk", Type: "S"}
			} else {
				ts.SK = nil
			}
			return ts, false
		}
		keys := make([]string, 0, len(sampleKey))
		for k := range sampleKey {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		ts.PK = ddbcore.KeyAttr{Name: keys[0], Type: avKeyType(sampleKey[keys[0]])}
		if len(keys) > 1 {
			ts.SK = &ddbcore.KeyAttr{Name: keys[1], Type: avKeyType(sampleKey[keys[1]])}
		} else {
			ts.SK = nil
		}
		return ts, false
	}

	hasLower := hasAttr(attrs, "pk")
	hasUpper := hasAttr(attrs, "PK")
	if hasLower && !hasUpper {
		ts.PK = ddbcore.KeyAttr{Name: "pk", Type: "S"}
		ts.SK = &ddbcore.KeyAttr{Name: "sk", Type: "S"}
	}
	return ts, false
}

func sortScoredItems(entries []scoredItem, skAttr *ddbcore.KeyAttr, scanForward bool) {
	sort.SliceStable(entries, func(i, j int) bool {
		var cmp int
		if skAttr != nil {
			aVal, okA := entries[i].item[skAttr.Name]
			bVal, okB := entries[j].item[skAttr.Name]
			if okA && okB {
				if c, ok := ddbcore.CompareScalarAV(aVal, bVal); ok {
					cmp = c
				}
			}
		}
		if cmp == 0 {
			if entries[i].sortID < entries[j].sortID {
				cmp = -1
			} else if entries[i].sortID > entries[j].sortID {
				cmp = 1
			}
		}
		if scanForward {
			return cmp < 0
		}
		return cmp > 0
	})
}

func isBeforeXCursor(it Item, docID string, skAttr *ddbcore.KeyAttr, eskSK AttributeValue, cursorDocID string, scanForward bool) bool {
	if skAttr == nil {
		return false
	}
	itSK, ok := it[skAttr.Name]
	if !ok {
		return false
	}
	c, ok := ddbcore.CompareScalarAV(itSK, eskSK)
	if !ok {
		return false
	}
	if scanForward {
		return c < 0 || (c == 0 && cursorDocID != "" && docID <= cursorDocID)
	}
	return c > 0 || (c == 0 && cursorDocID != "" && docID >= cursorDocID)
}

func extractLastEvaluatedKey(item Item, ts ddbcore.TableSchema, hasExplicitSchema bool, targetIdx ddbcore.IndexSchema, hasIndex bool) Item {
	lek := ts.KeyItem(item)
	if !hasExplicitSchema && len(lek) == 0 {
		if pk, ok := item["pk"]; ok {
			lek["pk"] = ddbcore.CloneAV(pk)
			if sk, hasSK := item["sk"]; hasSK {
				lek["sk"] = ddbcore.CloneAV(sk)
			}
		} else {
			lek = extractKey(item)
		}
	}
	if hasIndex {
		if v, ok := item[targetIdx.PK.Name]; ok {
			lek[targetIdx.PK.Name] = ddbcore.CloneAV(v)
		}
		if targetIdx.SK != nil {
			if v, ok := item[targetIdx.SK.Name]; ok {
				lek[targetIdx.SK.Name] = ddbcore.CloneAV(v)
			}
		}
	}
	if len(lek) == 0 {
		return nil
	}
	return lek
}

func shardHashForID(docID string, total int) int {
	pk := docID
	if idx := strings.Index(docID, ddbcore.IndexDocDelim); idx >= 0 {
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

func (c *Client) getExactPKDoc(ctx context.Context, tx TxBackend, ts ddbcore.TableSchema, pkVal AttributeValue) (*StoredDoc, error) {
	pkOnlySchema := ts
	pkOnlySchema.SK = nil
	exactID, derr := ddbcore.DocIDForKey(pkOnlySchema, Item{ts.PK.Name: pkVal})
	if derr != nil {
		return nil, toBridgeValidationErr(derr)
	}
	var fields map[string]any
	var gerr error
	if tx != nil {
		fields, gerr = tx.Get(ctx, ts.Name, exactID)
	} else {
		fields, gerr = c.backend.Get(ctx, ts.Name, exactID)
	}
	if gerr != nil {
		return nil, gerr
	}
	if fields == nil {
		return nil, nil
	}
	return &StoredDoc{ID: exactID, Fields: fields}, nil
}

func scanBoundedRange(
	ctx context.Context,
	rb RangeScanBackend,
	collection string,
	kr coretypes.KeyRange,
	limit int,
	maxScanDocs int,
	opName string,
) ([]StoredDoc, bool, int, error) {
	fetchLimit := computeFetchLimit(limit, maxScanDocs)
	res, err := rb.ScanRange(ctx, collection, kr, fetchLimit)
	if err != nil {
		return nil, false, 0, err
	}
	rawRead := len(res.Docs)
	if maxScanDocs > 0 && (limit == 0 || limit > maxScanDocs) && rawRead > maxScanDocs {
		return nil, false, rawRead, residualScanLimitErr(opName, maxScanDocs)
	}
	hasMore := res.HasMore
	docs := res.Docs
	if limit > 0 && len(docs) > limit {
		hasMore = true
		docs = docs[:limit]
	}
	return docs, hasMore, rawRead, nil
}

func decodeDocsFiltered(docs []StoredDoc, kc *ddbcore.ParsedKeyCondition) ([]scoredItem, error) {
	entries := make([]scoredItem, 0, len(docs))
	for _, d := range docs {
		it, err := DocumentFieldsToItem(d.Fields)
		if err != nil {
			return nil, err
		}
		if kc != nil && !ddbcore.MatchesKeyCondition(it, kc) {
			continue
		}
		entries = append(entries, scoredItem{item: it, sortID: d.ID})
	}
	return entries, nil
}

func buildSupplementalXKeyRange(
	ts ddbcore.TableSchema,
	targetIdx ddbcore.IndexSchema,
	hasIndex bool,
	kc *ddbcore.ParsedKeyCondition,
	baseKr coretypes.KeyRange,
	reqESK Item,
	scanForward bool,
	isXCursor bool,
	cursorDocID string,
	skAttr *ddbcore.KeyAttr,
) (coretypes.KeyRange, bool, error) {
	var pkPrefix string
	var err error
	if hasIndex {
		pkPrefix, err = ddbcore.PrefixForIndexPK(targetIdx, kc.PKValue)
	} else {
		pkPrefix, err = ddbcore.PrefixForPK(ts, kc.PKValue)
	}
	if err != nil {
		return coretypes.KeyRange{}, false, toBridgeValidationErr(err)
	}
	xPrefix := pkPrefix + "~x~"
	if strings.HasPrefix(baseKr.PrefixID, xPrefix) {
		return coretypes.KeyRange{}, false, nil
	}
	xKR := coretypes.KeyRange{
		Collection: baseKr.Collection,
		PrefixID:   xPrefix,
		Descending: baseKr.Descending,
		Limit:      baseKr.Limit,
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
				xKR.EndAt = xPrefix + hex1 + ddbcore.IndexDocDelim + "\uf8ff"
			} else {
				xKR.EndAt = xPrefix + hex1
			}
		case ">":
			if hasIndex {
				xKR.AfterID = xPrefix + hex1 + ddbcore.IndexDocDelim + "\uf8ff"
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
					xKR.EndAt = xPrefix + hex2 + ddbcore.IndexDocDelim + "\uf8ff"
				} else {
					xKR.EndAt = xPrefix + hex2
				}
			}
		}
	}
	if isXCursor {
		xKR.StartAfter = cursorDocID
	} else if len(reqESK) > 0 && skAttr != nil {
		if eskSK, ok := reqESK[skAttr.Name]; ok && eskSK.S != nil {
			hexCursor := hex.EncodeToString([]byte(*eskSK.S))
			if scanForward {
				cursorBound := xPrefix + hexCursor
				if hasIndex {
					cursorBound += ddbcore.IndexDocDelim + "\uf8ff"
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
	return xKR, true, nil
}

func (c *Client) executeQueryRange(
	ctx context.Context,
	rb RangeScanBackend,
	ts ddbcore.TableSchema,
	targetIdx ddbcore.IndexSchema,
	hasIndex bool,
	kc *ddbcore.ParsedKeyCondition,
	baseKr coretypes.KeyRange,
	fallbackReason string,
	reqESK Item,
	scanForward bool,
	limitVal int,
	maxScanDocs int,
) ([]scoredItem, bool, error) {
	skAttr := ts.SK
	if hasIndex {
		skAttr = targetIdx.SK
	}
	if fallbackReason == "unsupported_sk_hex_range" {
		fbKR := coretypes.KeyRange{
			Collection: baseKr.Collection,
			PrefixID:   baseKr.PrefixID,
			Descending: !scanForward,
		}
		docs, _, _, err := scanBoundedRange(ctx, rb, fbKR.Collection, fbKR, 0, maxScanDocs, "Query")
		if err != nil {
			return nil, false, err
		}
		matched, err := decodeDocsFiltered(docs, kc)
		if err != nil {
			return nil, false, err
		}
		sortScoredItems(matched, skAttr, scanForward)
		if len(reqESK) > 0 {
			var fbCursorDocID string
			if baseID, berr := ddbcore.DocIDForKey(ts, reqESK); berr == nil {
				if !hasIndex {
					fbCursorDocID = baseID
				} else if idxID, okIdx, ierr := ddbcore.IndexDocID(ts, targetIdx, reqESK, baseID); ierr == nil && okIdx {
					fbCursorDocID = idxID
				}
			}
			var eskSK AttributeValue
			var hasEskSK bool
			if skAttr != nil {
				eskSK, hasEskSK = reqESK[skAttr.Name]
			}
			filtered := matched[:0]
			for _, entry := range matched {
				if ddbcore.ItemMatchesKey(entry.item, reqESK) {
					continue
				}
				if hasEskSK && isBeforeXCursor(entry.item, entry.sortID, skAttr, eskSK, fbCursorDocID, scanForward) {
					continue
				}
				filtered = append(filtered, entry)
			}
			matched = filtered
		}
		return matched, false, nil
	}

	var cursorDocID string
	var isXCursor bool
	if len(reqESK) > 0 && skAttr != nil && skAttr.Type == "S" && (!kc.HasSK || kc.SKOp != "=") {
		if eskSK, ok := reqESK[skAttr.Name]; ok && eskSK.S != nil {
			if encCursorSK, eerr := ddbcore.EncodeKeyPart("S", eskSK, true); eerr == nil && strings.HasPrefix(encCursorSK, "~x~") {
				isXCursor = true
				if baseID, berr := ddbcore.DocIDForKey(ts, reqESK); berr == nil {
					if !hasIndex {
						cursorDocID = baseID
					} else if idxID, okIdx, ierr := ddbcore.IndexDocID(ts, targetIdx, reqESK, baseID); ierr == nil && okIdx {
						cursorDocID = idxID
					}
				}
			}
		}
	}

	_, isExact, _, kerr := ddbcore.BuildKeyRangeForKeyCondition(ts, targetIdx.Name, targetIdx, hasIndex, kc, scanForward, reqESK, limitVal)
	if kerr != nil {
		return nil, false, toBridgeValidationErr(kerr)
	}

	var matched []scoredItem
	var scanHasMore bool
	curKr := baseKr
	iterCount := 0
	totalRawRead := 0
	for {
		iterCount++
		docs, more, rawRead, err := scanBoundedRange(ctx, rb, curKr.Collection, curKr, limitVal, maxScanDocs, "Query")
		if err != nil {
			return nil, false, err
		}
		totalRawRead += rawRead
		if maxScanDocs > 0 {
			allowed := maxScanDocs
			if iterCount == 1 && limitVal > 0 && limitVal <= maxScanDocs {
				allowed = maxScanDocs + 1
			}
			if totalRawRead > allowed {
				return nil, false, residualScanLimitErr("Query", maxScanDocs)
			}
		}
		scanHasMore = more
		decoded, err := decodeDocsFiltered(docs, kc)
		if err != nil {
			return nil, false, err
		}
		for _, entry := range decoded {
			if isXCursor {
				if eskSK, ok := reqESK[skAttr.Name]; ok {
					if isBeforeXCursor(entry.item, entry.sortID, skAttr, eskSK, cursorDocID, scanForward) {
						continue
					}
				}
			}
			matched = append(matched, entry)
		}
		if maxScanDocs > 0 && limitVal == 0 && len(matched) > maxScanDocs {
			return nil, false, residualScanLimitErr("Query", maxScanDocs)
		}
		if isExact || limitVal == 0 || len(matched) >= limitVal || !more || len(docs) == 0 {
			break
		}
		if maxScanDocs > 0 && totalRawRead >= maxScanDocs {
			return nil, false, residualScanLimitErr("Query", maxScanDocs)
		}
		curKr.StartAfter = docs[len(docs)-1].ID
	}

	if skAttr != nil && skAttr.Type == "S" && (!kc.HasSK || kc.SKOp != "=") {
		xKR, needX, err := buildSupplementalXKeyRange(ts, targetIdx, hasIndex, kc, baseKr, reqESK, scanForward, isXCursor, cursorDocID, skAttr)
		if err != nil {
			return nil, false, err
		}
		if needX {
			xDocs, xMore, xRawRead, err := scanBoundedRange(ctx, rb, xKR.Collection, xKR, limitVal, maxScanDocs, "Query")
			if err != nil {
				return nil, false, err
			}
			totalRawRead += xRawRead
			if maxScanDocs > 0 && xRawRead > 0 {
				allowed := maxScanDocs
				if iterCount == 1 && limitVal > 0 && limitVal <= maxScanDocs {
					allowed = maxScanDocs + 1
				}
				if totalRawRead > allowed {
					return nil, false, residualScanLimitErr("Query", maxScanDocs)
				}
			}
			scanHasMore = scanHasMore || xMore
			if len(xDocs) > 0 {
				seen := make(map[string]struct{}, len(matched))
				for _, m := range matched {
					seen[m.sortID] = struct{}{}
				}
				xDecoded, err := decodeDocsFiltered(xDocs, kc)
				if err != nil {
					return nil, false, err
				}
				eskSK, hasEskSK := reqESK[skAttr.Name]
				addedX := false
				for _, entry := range xDecoded {
					if _, dup := seen[entry.sortID]; dup {
						continue
					}
					if hasEskSK && isBeforeXCursor(entry.item, entry.sortID, skAttr, eskSK, cursorDocID, scanForward) {
						continue
					}
					matched = append(matched, entry)
					addedX = true
				}
				if maxScanDocs > 0 && limitVal == 0 && len(matched) > maxScanDocs {
					return nil, false, residualScanLimitErr("Query", maxScanDocs)
				}
				if addedX {
					sortScoredItems(matched, skAttr, scanForward)
				}
			}
		}
	}

	return matched, scanHasMore, nil
}

func (c *Client) executePagedQueryOrScan(ctx context.Context, req queryOrScanReq) (*QueryOutput, error) {
	if strings.TrimSpace(req.TableName) == "" {
		return nil, validationErr("TableName is required")
	}
	if req.Limit != nil && *req.Limit <= 0 {
		return nil, validationErr("Limit must be greater than or equal to 1")
	}
	if req.IsScan {
		if req.TotalSegments < 0 || (req.TotalSegments > 0 && (req.Segment < 0 || req.Segment >= req.TotalSegments)) {
			return nil, validationErr("Invalid Segment / TotalSegments for Parallel Scan")
		}
	} else if strings.TrimSpace(req.KeyConditionExpression) == "" {
		return nil, validationErr("KeyConditionExpression is required")
	}

	var kcAttrs []string
	if !req.IsScan && strings.TrimSpace(req.KeyConditionExpression) != "" {
		if kcCond, perr := ddbcore.ParseConditionExpression(req.KeyConditionExpression, req.ExpressionAttributeNames, req.ExpressionAttributeValues); perr == nil {
			kcAttrs = ddbcore.CondNodeTopLevelAttrs(kcCond)
		}
	}
	ts, hasExplicitSchema := c.resolveTableSchema(req.TableName, req.TableSchema, req.ExclusiveStartKey, kcAttrs...)
	var targetIdx ddbcore.IndexSchema
	var hasIndex bool
	if req.IndexName != "" {
		var ok bool
		targetIdx, ok = ddbcore.LookupTableIndex(ts, req.IndexName)
		if !ok {
			return nil, validationErr("The table does not have the specified index: " + req.IndexName)
		}
		hasIndex = true
		if req.ConsistentRead && targetIdx.IsGSI {
			return nil, validationErr("Consistent reads are not supported on global secondary indexes")
		}
	}
	if !req.IsScan && !hasExplicitSchema && !hasIndex && len(req.ExclusiveStartKey) == 0 {
		skName := ""
		if ts.SK != nil {
			skName = ts.SK.Name
		}
		if kcProbe, kerr := ddbcore.ParseKeyConditionExpression(req.KeyConditionExpression, ts.PK.Name, skName, req.ExpressionAttributeNames, req.ExpressionAttributeValues); kerr == nil {
			ts.PK.Type = avKeyType(kcProbe.PKValue)
			if kcProbe.HasSK && ts.SK != nil {
				ts.SK.Type = avKeyType(kcProbe.SKVal1)
			}
		}
	}

	limitVal := 0
	if req.Limit != nil {
		limitVal = *req.Limit
	}
	scanForward := true
	if req.ScanIndexForward != nil {
		scanForward = *req.ScanIndexForward
	}

	var baseKr coretypes.KeyRange
	var fallbackReason string
	var kc *ddbcore.ParsedKeyCondition
	if req.IsScan {
		if err := ddbcore.ValidateExpressionAliases(req.ExpressionAttributeNames, req.ExpressionAttributeValues, req.FilterExpression, req.ProjectionExpression); err != nil {
			return nil, toBridgeValidationErr(err)
		}
		coll := ts.Name
		if hasIndex {
			coll = ddbcore.IndexCollectionName(ts.Name, req.IndexName)
		}
		baseKr = coretypes.KeyRange{
			Collection: coll,
			Limit:      limitVal,
		}
	} else {
		compileRes := ddbcore.CompileQuery(ddbcore.CompileQueryRequest{
			Schema:                    &ts,
			TableName:                 req.TableName,
			IndexName:                 req.IndexName,
			KeyConditionExpression:    req.KeyConditionExpression,
			FilterExpression:          req.FilterExpression,
			ProjectionExpression:      req.ProjectionExpression,
			ExpressionAttributeNames:  req.ExpressionAttributeNames,
			ExpressionAttributeValues: req.ExpressionAttributeValues,
			ExclusiveStartKey:         req.ExclusiveStartKey,
			Limit:                     limitVal,
			ScanIndexForward:          &scanForward,
			Select:                    req.Select,
		})
		if compileRes.Error != nil {
			return nil, toBridgeValidationErr(compileRes.Error)
		}
		baseKr = compileRes.PushdownPlan.Query.KeyRange
		fallbackReason = compileRes.PushdownPlan.FallbackReason

		pkName := ts.PK.Name
		skName := ""
		if ts.SK != nil {
			skName = ts.SK.Name
		}
		if hasIndex {
			pkName = targetIdx.PK.Name
			skName = ""
			if targetIdx.SK != nil {
				skName = targetIdx.SK.Name
			}
		}
		var err error
		kc, err = ddbcore.ParseKeyConditionExpression(req.KeyConditionExpression, pkName, skName, req.ExpressionAttributeNames, req.ExpressionAttributeValues)
		if err != nil {
			return nil, toBridgeValidationErr(err)
		}
	}
	filterNode, err := ddbcore.ParseConditionExpression(req.FilterExpression, req.ExpressionAttributeNames, req.ExpressionAttributeValues)
	if err != nil {
		return nil, toBridgeValidationErr(err)
	}
	projPaths, err := ddbcore.ParseProjectionPaths(req.ProjectionExpression, req.ExpressionAttributeNames)
	if err != nil {
		return nil, toBridgeValidationErr(err)
	}

	opName := "Query"
	if req.IsScan {
		opName = "Scan"
	}
	ctx = c.withAuditOutgoingContext(ctx, opName, req.TableName)
	maxScanDocs := c.effectiveMaxScanDocs()

	var matched []scoredItem
	var scanHasMore bool

	if !req.IsScan && !hasIndex && len(req.ExclusiveStartKey) == 0 && (ts.SK == nil || (kc.HasSK && kc.SKOp == "=")) {
		keyItem := Item{kc.PKName: kc.PKValue}
		if ts.SK != nil {
			keyItem[kc.SKName] = kc.SKVal1
		}
		docID, derr := ddbcore.DocIDForKey(ts, keyItem)
		if derr != nil {
			return nil, toBridgeValidationErr(derr)
		}
		fields, gerr := c.backend.Get(ctx, ts.Name, docID)
		if gerr != nil {
			return nil, gerr
		}
		if fields != nil {
			it, ierr := DocumentFieldsToItem(fields)
			if ierr != nil {
				return nil, ierr
			}
			if ddbcore.MatchesKeyCondition(it, kc) {
				matched = append(matched, scoredItem{item: it, sortID: docID})
			}
		}
	} else if req.IsScan {
		rb, ok := c.backend.(RangeScanBackend)
		if !ok {
			return nil, validationErr("Backend does not implement RangeScanBackend for " + opName)
		}
		if len(req.ExclusiveStartKey) > 0 && baseKr.StartAfter == "" {
			baseID, derr := ddbcore.DocIDForKey(ts, req.ExclusiveStartKey)
			if derr != nil {
				return nil, toBridgeValidationErr(derr)
			}
			if hasIndex {
				idxID, okIdx, ierr := ddbcore.IndexDocID(ts, targetIdx, req.ExclusiveStartKey, baseID)
				if ierr != nil {
					return nil, toBridgeValidationErr(ierr)
				}
				if !okIdx {
					return nil, validationErr("Invalid ExclusiveStartKey for index " + req.IndexName)
				}
				baseKr.StartAfter = idxID
			} else {
				baseKr.StartAfter = baseID
			}
		}
		scanLimit := limitVal
		if req.TotalSegments > 1 {
			scanLimit = 0
		}
		docs, more, _, serr := scanBoundedRange(ctx, rb, baseKr.Collection, baseKr, scanLimit, maxScanDocs, "Scan")
		if serr != nil {
			return nil, serr
		}
		if req.TotalSegments <= 1 {
			scanHasMore = more
		}
		for _, d := range docs {
			if req.TotalSegments > 1 && shardHashForID(d.ID, req.TotalSegments) != req.Segment {
				continue
			}
			it, ierr := DocumentFieldsToItem(d.Fields)
			if ierr != nil {
				return nil, ierr
			}
			matched = append(matched, scoredItem{item: it, sortID: d.ID})
		}
	} else {
		var exactEntry *scoredItem
		probePKOnly := !hasExplicitSchema && !hasIndex && len(req.ExclusiveStartKey) == 0 && !kc.HasSK &&
			!hasAttr(kcAttrs, "SK") && !hasAttr(kcAttrs, "sk")
		if probePKOnly {
			exactDoc, gerr := c.getExactPKDoc(ctx, nil, ts, kc.PKValue)
			if gerr != nil {
				return nil, gerr
			}
			if exactDoc != nil {
				it, ierr := DocumentFieldsToItem(exactDoc.Fields)
				if ierr != nil {
					return nil, ierr
				}
				if ddbcore.MatchesKeyCondition(it, kc) {
					exactEntry = &scoredItem{item: it, sortID: exactDoc.ID}
				}
			}
		}
		if rb, ok := c.backend.(RangeScanBackend); ok {
			matched, scanHasMore, err = c.executeQueryRange(ctx, rb, ts, targetIdx, hasIndex, kc, baseKr, fallbackReason, req.ExclusiveStartKey, scanForward, limitVal, maxScanDocs)
			if err != nil {
				return nil, err
			}
		} else if exactEntry == nil {
			return nil, validationErr("Backend does not implement RangeScanBackend for " + opName)
		}
		if exactEntry != nil {
			dup := false
			for _, m := range matched {
				if m.sortID == exactEntry.sortID {
					dup = true
					break
				}
			}
			if !dup {
				matched = append([]scoredItem{*exactEntry}, matched...)
				if len(matched) > 1 {
					sortScoredItems(matched, ts.SK, scanForward)
				}
			}
		}
	}

	hasMore := false
	window := matched
	if limitVal > 0 {
		if len(matched) > limitVal {
			hasMore = true
			window = matched[:limitVal]
		} else if len(matched) == limitVal && scanHasMore && (!req.IsScan || req.TotalSegments <= 1) {
			hasMore = true
		}
	}

	scannedCount := len(window)
	outItems := make([]Item, 0, scannedCount)
	for _, entry := range window {
		if filterNode != nil {
			ok, ferr := filterNode.Eval(entry.item)
			if ferr != nil {
				return nil, toBridgeValidationErr(ferr)
			}
			if !ok {
				continue
			}
		}
		projected := entry.item
		if len(projPaths) > 0 {
			projected = ddbcore.ApplyProjection(entry.item, projPaths)
		}
		outItems = append(outItems, projected)
	}

	out := &QueryOutput{
		Count:        len(outItems),
		ScannedCount: scannedCount,
	}
	if !strings.EqualFold(strings.TrimSpace(req.Select), "COUNT") {
		out.Items = outItems
	}
	if hasMore && len(window) > 0 {
		out.LastEvaluatedKey = extractLastEvaluatedKey(window[len(window)-1].item, ts, hasExplicitSchema, targetIdx, hasIndex)
	}
	return out, nil
}
