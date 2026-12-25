package awsdynamodb

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/ddbcore"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
)

type partiqlCursor struct {
	StartAfter string `json:"s,omitempty"`
	Offset     int    `json:"o,omitempty"`
}

func encodePartiQLToken(cur partiqlCursor) string {
	raw, _ := json.Marshal(cur)
	return base64.RawURLEncoding.EncodeToString(raw)
}

func decodePartiQLToken(tok string) (partiqlCursor, error) {
	trimmed := strings.TrimSpace(tok)
	if trimmed == "" {
		return partiqlCursor{}, nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(trimmed)
	if err != nil {
		return partiqlCursor{}, validationErr("Invalid NextToken in ExecuteStatement")
	}
	var cur partiqlCursor
	if err := json.Unmarshal(raw, &cur); err != nil || cur.Offset < 0 {
		return partiqlCursor{}, validationErr("Invalid NextToken payload in ExecuteStatement")
	}
	return cur, nil
}

func (c *Client) fetchPartiQLTargetDocs(
	ctx context.Context,
	tx TxBackend,
	ts ddbcore.TableSchema,
	targetIdx ddbcore.IndexSchema,
	hasIndex bool,
	indexName string,
	plan ddbcore.PartiQLKeyPlan,
	probePKOnly bool,
	maxScanDocs int,
) ([]StoredDoc, error) {
	if !plan.HasPK {
		coll := ts.Name
		if hasIndex {
			coll = ddbcore.IndexCollectionName(ts.Name, indexName)
		}
		rb, ok := c.backend.(RangeScanBackend)
		if !ok {
			return nil, validationErr("Backend does not implement RangeScanBackend for ExecuteStatement scan")
		}
		docs, _, _, err := scanBoundedRange(ctx, rb, coll, coretypes.KeyRange{Collection: coll}, 0, maxScanDocs, "ExecuteStatement")
		return docs, err
	}

	if !hasIndex && (ts.SK == nil || (plan.HasSK && plan.SKOp == "=")) {
		keyItem := Item{ts.PK.Name: plan.PKVal}
		if ts.SK != nil {
			keyItem[ts.SK.Name] = plan.SKVal1
		}
		docID, err := ddbcore.DocIDForKey(ts, keyItem)
		if err != nil {
			return nil, toBridgeValidationErr(err)
		}
		var fields map[string]any
		if tx != nil {
			fields, err = tx.Get(ctx, ts.Name, docID)
		} else {
			fields, err = c.backend.Get(ctx, ts.Name, docID)
		}
		if err != nil {
			return nil, err
		}
		if fields == nil {
			return nil, nil
		}
		return []StoredDoc{{ID: docID, Fields: fields}}, nil
	}

	var exactDoc *StoredDoc
	if probePKOnly {
		var gerr error
		exactDoc, gerr = c.getExactPKDoc(ctx, tx, ts, plan.PKVal)
		if gerr != nil {
			return nil, gerr
		}
	}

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
	kc := &ddbcore.ParsedKeyCondition{
		PKName:  pkAttr.Name,
		PKValue: plan.PKVal,
		HasSK:   plan.HasSK,
		SKName:  skName,
		SKOp:    plan.SKOp,
		SKVal1:  plan.SKVal1,
		SKVal2:  plan.SKVal2,
	}
	kr, _, skFallback, err := ddbcore.BuildKeyRangeForKeyCondition(ts, indexName, targetIdx, hasIndex, kc, true, nil, 0)
	if err != nil {
		return nil, toBridgeValidationErr(err)
	}
	rb, ok := c.backend.(RangeScanBackend)
	if !ok {
		if exactDoc != nil {
			return []StoredDoc{*exactDoc}, nil
		}
		return nil, validationErr("Backend does not implement RangeScanBackend for ExecuteStatement range query")
	}
	var docs []StoredDoc
	if skFallback {
		var serr error
		docs, _, _, serr = scanBoundedRange(ctx, rb, kr.Collection, coretypes.KeyRange{Collection: kr.Collection, PrefixID: kr.PrefixID}, 0, maxScanDocs, "ExecuteStatement")
		if serr != nil {
			return nil, serr
		}
	} else {
		var raw1 int
		docs, _, raw1, err = scanBoundedRange(ctx, rb, kr.Collection, kr, 0, maxScanDocs, "ExecuteStatement")
		if err != nil {
			return nil, err
		}
		if skAttr != nil && skAttr.Type == "S" && (!kc.HasSK || kc.SKOp != "=") {
			xKR, needX, xerr := buildSupplementalXKeyRange(ts, targetIdx, hasIndex, kc, kr, nil, true, false, "", skAttr)
			if xerr != nil {
				return nil, xerr
			}
			if needX {
				xDocs, _, raw2, serr := scanBoundedRange(ctx, rb, xKR.Collection, xKR, 0, maxScanDocs, "ExecuteStatement")
				if serr != nil {
					return nil, serr
				}
				if maxScanDocs > 0 && raw1+raw2 > maxScanDocs {
					return nil, residualScanLimitErr("ExecuteStatement", maxScanDocs)
				}
				if len(xDocs) > 0 {
					seen := make(map[string]struct{}, len(docs))
					for _, d := range docs {
						seen[d.ID] = struct{}{}
					}
					for _, d := range xDocs {
						if _, dup := seen[d.ID]; !dup {
							docs = append(docs, d)
						}
					}
					if maxScanDocs > 0 && len(docs) > maxScanDocs {
						return nil, residualScanLimitErr("ExecuteStatement", maxScanDocs)
					}
				}
			}
		}
	}
	if exactDoc != nil {
		dup := false
		for _, d := range docs {
			if d.ID == exactDoc.ID {
				dup = true
				break
			}
		}
		if !dup {
			docs = append([]StoredDoc{*exactDoc}, docs...)
		}
	}
	return docs, nil
}

func projectPartiQLRow(parsed *ddbcore.ParsedPartiQL, item Item) Item {
	if parsed.SelectAll || len(parsed.SelectCols) == 0 {
		return item
	}
	proj := make(Item, len(parsed.SelectCols))
	for _, sel := range parsed.SelectCols {
		v, ok := ddbcore.GetPath(item, sel.Path)
		if !ok {
			continue
		}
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
	return proj
}

func partiqlTopLevelAttrs(parsed *ddbcore.ParsedPartiQL) []string {
	var attrs []string
	if parsed.Where != nil {
		attrs = append(attrs, ddbcore.PQLCondTopLevelAttrs(parsed.Where)...)
	}
	for _, oc := range parsed.OrderBy {
		if len(oc.Path) > 0 && !oc.Path[0].IsIndex {
			attrs = append(attrs, oc.Path[0].Attr)
		}
	}
	for _, sc := range parsed.SelectCols {
		if len(sc.Path) > 0 && !sc.Path[0].IsIndex {
			attrs = append(attrs, sc.Path[0].Attr)
		}
	}
	for _, sa := range parsed.Sets {
		if len(sa.Path) > 0 && !sa.Path[0].IsIndex {
			attrs = append(attrs, sa.Path[0].Attr)
		}
	}
	for _, rp := range parsed.Removes {
		if len(rp) > 0 && !rp[0].IsIndex {
			attrs = append(attrs, rp[0].Attr)
		}
	}
	return attrs
}

func validateNoPartiQLKeyMutation(parsed *ddbcore.ParsedPartiQL, ts ddbcore.TableSchema) error {
	isKey := func(attr string) bool {
		return attr == ts.PK.Name || (ts.SK != nil && attr == ts.SK.Name)
	}
	checkPath := func(path ddbcore.DocPath) error {
		if len(path) > 0 && !path[0].IsIndex && isKey(path[0].Attr) {
			return validationErr("Cannot update primary key attribute: " + path[0].Attr)
		}
		return nil
	}
	for _, sa := range parsed.Sets {
		if err := checkPath(sa.Path); err != nil {
			return err
		}
	}
	for _, rp := range parsed.Removes {
		if err := checkPath(rp); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) executePartiQL(ctx context.Context, in ExecuteStatementInput) (*ExecuteStatementOutput, error) {
	if strings.TrimSpace(in.Statement) == "" {
		return nil, validationErr("Statement is required")
	}
	if in.Limit != nil && *in.Limit <= 0 {
		return nil, validationErr("Limit must be greater than or equal to 1")
	}

	parsed, err := ddbcore.ParsePartiQLStatement(in.Statement, in.Parameters)
	if err != nil {
		return nil, toBridgeValidationErr(err)
	}
	if parsed.UsesExists {
		return nil, validationErr("EXISTS can only be used in ExecuteTransaction write requests.")
	}

	tableName := parsed.Table
	if tableName == "" {
		tableName = strings.TrimSpace(in.TableName)
	}
	if tableName == "" {
		return nil, validationErr("TableName could not be determined from PartiQL statement")
	}

	extraAttrs := partiqlTopLevelAttrs(parsed)
	var sampleItem Item
	if parsed.Kind == ddbcore.PQLInsert {
		sampleItem = extractKey(parsed.InsertItem)
	}
	ts, hasExplicitSchema := c.resolveTableSchema(tableName, in.TableSchema, sampleItem, extraAttrs...)

	var targetIdx ddbcore.IndexSchema
	var hasIndex bool
	if parsed.Index != "" {
		if parsed.Kind != ddbcore.PQLSelect {
			return nil, validationErr("Secondary index queries in PartiQL are only supported for SELECT")
		}
		var ok bool
		targetIdx, ok = ddbcore.LookupTableIndex(ts, parsed.Index)
		if !ok {
			return nil, validationErr("The table does not have the specified index: " + parsed.Index)
		}
		hasIndex = true
		if in.ConsistentRead && targetIdx.IsGSI {
			return nil, validationErr("Consistent reads are not supported on global secondary indexes")
		}
	}

	plan, err := ddbcore.ExtractPartiQLKeyPlan(ts, parsed.Index, parsed.Where)
	if err != nil {
		return nil, toBridgeValidationErr(err)
	}
	if !hasExplicitSchema && len(sampleItem) == 0 && !hasIndex {
		if !plan.HasPK {
			for _, kt := range []string{"N", "B"} {
				probeTS := ts
				probeTS.PK.Type = kt
				if p2, perr := ddbcore.ExtractPartiQLKeyPlan(probeTS, parsed.Index, parsed.Where); perr == nil && p2.HasPK {
					ts.PK.Type = kt
					plan = p2
					break
				}
			}
		}
		if plan.HasPK && !plan.HasSK && ts.SK != nil {
			for _, kt := range []string{"N", "B"} {
				probeTS := ts
				probeSK := *ts.SK
				probeSK.Type = kt
				probeTS.SK = &probeSK
				if p2, perr := ddbcore.ExtractPartiQLKeyPlan(probeTS, parsed.Index, parsed.Where); perr == nil && p2.HasSK {
					ts.SK = &probeSK
					plan = p2
					break
				}
			}
		}
	}

	probePKOnly := !hasExplicitSchema && len(sampleItem) == 0 && !hasIndex && plan.HasPK && !plan.HasSK &&
		!hasAttr(extraAttrs, "SK") && !hasAttr(extraAttrs, "sk")

	ctx = c.withAuditOutgoingContext(ctx, "ExecuteStatement", ts.Name)
	maxScanDocs := c.effectiveMaxScanDocs()

	switch parsed.Kind {
	case ddbcore.PQLInsert:
		return c.execPartiQLInsert(ctx, ts, parsed)
	case ddbcore.PQLSelect:
		return c.execPartiQLSelect(ctx, ts, targetIdx, hasIndex, parsed, plan, probePKOnly, in.NextToken, in.Limit, maxScanDocs)
	case ddbcore.PQLUpdate:
		return c.execPartiQLUpdateOrDelete(ctx, ts, targetIdx, hasIndex, parsed, plan, probePKOnly, maxScanDocs, false)
	case ddbcore.PQLDelete:
		return c.execPartiQLUpdateOrDelete(ctx, ts, targetIdx, hasIndex, parsed, plan, probePKOnly, maxScanDocs, true)
	default:
		return &ExecuteStatementOutput{Items: []Item{}}, nil
	}
}

func (c *Client) execPartiQLInsert(ctx context.Context, ts ddbcore.TableSchema, parsed *ddbcore.ParsedPartiQL) (*ExecuteStatementOutput, error) {
	item, err := ddbcore.ValidateAndNormalizeItem(parsed.InsertItem)
	if err != nil {
		return nil, toBridgeValidationErr(err)
	}
	docID, err := ddbcore.DocIDForKey(ts, item)
	if err != nil {
		return nil, toBridgeValidationErr(err)
	}
	fields, err := ItemToDocumentFields(item, c.SchemaMode(), c.strictItemLimit)
	if err != nil {
		return nil, err
	}
	hasIndexes := len(ts.GSIs) > 0 || len(ts.LSIs) > 0
	err = c.runTx(ctx, func(tctx context.Context, tx TxBackend) error {
		existing, gerr := tx.Get(tctx, ts.Name, docID)
		if gerr != nil {
			return gerr
		}
		if existing != nil {
			return &BridgeError{
				Code:        "DuplicateItemException",
				Message:     "Item already exists",
				HTTPStatus:  400,
				Sentinel:    ErrDuplicateItem,
				ErrorOrigin: coretypes.OriginBridgeValidation,
			}
		}
		if serr := tx.Set(tctx, ts.Name, docID, fields); serr != nil {
			return serr
		}
		if hasIndexes {
			return syncIndexesInTx(tctx, tx, ts, docID, nil, item, c.SchemaMode(), c.strictItemLimit)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &ExecuteStatementOutput{Items: []Item{}}, nil
}

func (c *Client) execPartiQLSelect(
	ctx context.Context,
	ts ddbcore.TableSchema,
	targetIdx ddbcore.IndexSchema,
	hasIndex bool,
	parsed *ddbcore.ParsedPartiQL,
	plan ddbcore.PartiQLKeyPlan,
	probePKOnly bool,
	nextToken string,
	limit *int,
	maxScanDocs int,
) (*ExecuteStatementOutput, error) {
	cur, err := decodePartiQLToken(nextToken)
	if err != nil {
		return nil, err
	}
	docs, err := c.fetchPartiQLTargetDocs(ctx, nil, ts, targetIdx, hasIndex, parsed.Index, plan, probePKOnly, maxScanDocs)
	if err != nil {
		return nil, err
	}
	var rows []ddbcore.PartiQLRow
	for _, d := range docs {
		it, derr := DocumentFieldsToItem(d.Fields)
		if derr != nil {
			return nil, derr
		}
		ok, werr := ddbcore.EvalPartiQLWhere(parsed.Where, it)
		if werr != nil {
			return nil, toBridgeValidationErr(werr)
		}
		if !ok {
			continue
		}
		rows = append(rows, ddbcore.PartiQLRow{DocID: d.ID, Item: it})
	}
	if len(parsed.OrderBy) > 0 {
		ddbcore.SortPartiQLResults(rows, parsed.OrderBy)
	}
	if cur.Offset > 0 {
		if cur.Offset >= len(rows) {
			rows = nil
		} else {
			rows = rows[cur.Offset:]
		}
	}
	var outNextToken string
	if limit != nil && *limit > 0 && len(rows) > *limit {
		rows = rows[:*limit]
		outNextToken = encodePartiQLToken(partiqlCursor{Offset: cur.Offset + *limit})
	}

	out := make([]Item, 0, len(rows))
	for _, row := range rows {
		out = append(out, projectPartiQLRow(parsed, row.Item))
	}
	return &ExecuteStatementOutput{
		Items:     out,
		NextToken: outNextToken,
	}, nil
}

func (c *Client) execPartiQLUpdateOrDelete(
	ctx context.Context,
	ts ddbcore.TableSchema,
	targetIdx ddbcore.IndexSchema,
	hasIndex bool,
	parsed *ddbcore.ParsedPartiQL,
	plan ddbcore.PartiQLKeyPlan,
	probePKOnly bool,
	maxScanDocs int,
	isDelete bool,
) (*ExecuteStatementOutput, error) {
	if !isDelete {
		if err := validateNoPartiQLKeyMutation(parsed, ts); err != nil {
			return nil, err
		}
	}
	hasIndexes := len(ts.GSIs) > 0 || len(ts.LSIs) > 0
	singleDocLookup := plan.HasPK && !hasIndex && (ts.SK == nil || (plan.HasSK && plan.SKOp == "="))
	var prefetchedDocs []StoredDoc
	if !singleDocLookup {
		var err error
		prefetchedDocs, err = c.fetchPartiQLTargetDocs(ctx, nil, ts, targetIdx, hasIndex, parsed.Index, plan, probePKOnly, maxScanDocs)
		if err != nil {
			return nil, err
		}
		if len(prefetchedDocs) == 0 {
			return &ExecuteStatementOutput{Items: []Item{}}, nil
		}
	}
	err := c.runTx(ctx, func(tctx context.Context, tx TxBackend) error {
		var docs []StoredDoc
		if singleDocLookup {
			var err error
			docs, err = c.fetchPartiQLTargetDocs(tctx, tx, ts, targetIdx, hasIndex, parsed.Index, plan, probePKOnly, maxScanDocs)
			if err != nil {
				return err
			}
		} else {
			docs = make([]StoredDoc, 0, len(prefetchedDocs))
			for _, d := range prefetchedDocs {
				freshFields, gerr := tx.Get(tctx, ts.Name, d.ID)
				if gerr != nil {
					return gerr
				}
				if freshFields != nil {
					docs = append(docs, StoredDoc{ID: d.ID, Fields: freshFields})
				}
			}
		}
		for _, d := range docs {
			oldItem, derr := DocumentFieldsToItem(d.Fields)
			if derr != nil {
				return derr
			}
			ok, werr := ddbcore.EvalPartiQLWhere(parsed.Where, oldItem)
			if werr != nil {
				return toBridgeValidationErr(werr)
			}
			if !ok {
				continue
			}
			if isDelete {
				if delErr := tx.Delete(tctx, ts.Name, d.ID); delErr != nil {
					return delErr
				}
				if hasIndexes {
					if idxErr := syncIndexesInTx(tctx, tx, ts, d.ID, oldItem, nil, c.SchemaMode(), c.strictItemLimit); idxErr != nil {
						return idxErr
					}
				}
				continue
			}

			newItem := ddbcore.CloneItem(oldItem)
			for _, sa := range parsed.Sets {
				val, serr := sa.RHS.EvalSet(newItem)
				if serr != nil {
					return toBridgeValidationErr(serr)
				}
				if perr := ddbcore.SetPathValue(newItem, sa.Path, val); perr != nil {
					return toBridgeValidationErr(perr)
				}
			}
			for _, rp := range parsed.Removes {
				ddbcore.RemovePathValue(newItem, rp)
			}
			normItem, nerr := ddbcore.ValidateAndNormalizeItem(newItem)
			if nerr != nil {
				return toBridgeValidationErr(nerr)
			}
			fields, ferr := ItemToDocumentFields(normItem, c.SchemaMode(), c.strictItemLimit)
			if ferr != nil {
				return ferr
			}
			if c.SchemaMode() == core.BilingualNative {
				ddbcore.PreserveNativeTimeFields(d.Fields, fields)
			}
			if serr := tx.Set(tctx, ts.Name, d.ID, fields); serr != nil {
				return serr
			}
			if hasIndexes {
				if idxErr := syncIndexesInTx(tctx, tx, ts, d.ID, oldItem, normItem, c.SchemaMode(), c.strictItemLimit); idxErr != nil {
					return idxErr
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &ExecuteStatementOutput{Items: []Item{}}, nil
}
