package ddbcore

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/batchcodec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
)

// CompileQueryRequest configures Speedup #1 compilation for DynamoDB Query/Scan.
type CompileQueryRequest struct {
	Schema                    *TableSchema
	TableName                 string
	IndexName                 string
	KeyConditionExpression    string
	FilterExpression          string
	ProjectionExpression      string
	ExpressionAttributeNames  map[string]string
	ExpressionAttributeValues map[string]AttributeValue
	ExclusiveStartKey         Item
	Limit                     int
	ScanIndexForward          *bool
	Select                    string
}

// ResidualKind selects the DynamoDB residual expression dialect in EvalResidualBatch.
type ResidualKind uint8

const (
	ResidualFilterExpr ResidualKind = 0
	ResidualPartiQL    ResidualKind = 1
)

// ResidualBatchRequest configures Speedup #1 batched residual evaluation over
// projected batchcodec.Value documents.
type ResidualBatchRequest struct {
	Kind       ResidualKind
	Expression string
	Names      map[string]string
	Values     map[string]AttributeValue
	Params     []AttributeValue
	SchemaMode coretypes.SchemaMode
	WireItems  bool
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func toQueryError(err error) *coretypes.QueryError {
	if err == nil {
		return nil
	}
	var qe *coretypes.QueryError
	if errors.As(err, &qe) {
		return qe
	}
	return coretypes.NewBadRequestError("ValidationException", err.Error())
}

// CompileFilterExpression compiles a DynamoDB FilterExpression or ConditionExpression
// and returns Speedup #1 metadata (HasResidual, ReferencedFields, SelectKind, ASTKey).
func CompileFilterExpression(expr string, names map[string]string, values map[string]AttributeValue) coretypes.CompileResult {
	return defaultCaches.CompileFilterExpression(expr, names, values)
}

// CompileFilterExpression compiles a DynamoDB FilterExpression using c's LRU cache.
func (c *ParserCaches) CompileFilterExpression(expr string, names map[string]string, values map[string]AttributeValue) coretypes.CompileResult {
	node, err := c.ParseConditionExpression(expr, names, values)
	if err != nil {
		return coretypes.CompileResult{Error: toQueryError(err)}
	}
	if err := ValidateExpressionAliases(names, values, expr); err != nil {
		return coretypes.CompileResult{Error: toQueryError(err)}
	}
	if node == nil {
		return coretypes.CompileResult{
			SelectKind: coretypes.SelectKindFullDoc,
			PushdownPlan: coretypes.PushdownPlan{
				CanPushLimit: true,
			},
		}
	}
	refs := SortedUniqueFields(CondNodeTopLevelAttrs(node))
	return coretypes.CompileResult{
		PushdownPlan: coretypes.PushdownPlan{
			HasResidual:    true,
			CanPushLimit:   false,
			FallbackReason: "ddb_filter_expression",
		},
		HasResidual:      true,
		ReferencedFields: refs,
		SelectKind:       coretypes.SelectKindFullDoc,
		ASTKey:           "ddb:filter:" + sha256Hex(expr),
	}
}

// CompileQuery compiles a DynamoDB Query or Scan request into a Speedup #1 CompileResult.
func CompileQuery(req CompileQueryRequest) coretypes.CompileResult {
	return defaultCaches.CompileQuery(req)
}

// CompileQuery compiles a DynamoDB Query or Scan request using c's LRU cache.
func (c *ParserCaches) CompileQuery(req CompileQueryRequest) coretypes.CompileResult {
	var res coretypes.CompileResult

	if req.Limit < 0 {
		res.Error = coretypes.NewBadRequestError("ValidationException", "Limit must be greater than or equal to 1")
		return res
	}

	var ts TableSchema
	hasSchema := req.Schema != nil
	if hasSchema {
		ts = *req.Schema
	} else if req.TableName != "" {
		ts.Name = req.TableName
	}

	var targetIdx IndexSchema
	var hasIndex bool
	pkName := ""
	skName := ""
	if hasSchema {
		pkName = ts.PK.Name
		if ts.SK != nil {
			skName = ts.SK.Name
		}
		if req.IndexName != "" {
			idx, ok := LookupTableIndex(ts, req.IndexName)
			if !ok {
				res.Error = coretypes.NewBadRequestError("ValidationException", "The table does not have the specified index: "+req.IndexName)
				return res
			}
			targetIdx = idx
			hasIndex = true
			pkName = idx.PK.Name
			if idx.SK != nil {
				skName = idx.SK.Name
			} else {
				skName = ""
			}
		}
	}

	var kc *ParsedKeyCondition
	if strings.TrimSpace(req.KeyConditionExpression) != "" {
		if !hasSchema {
			res.Error = coretypes.NewBadRequestError("ValidationException", "TableSchema is required to compile KeyConditionExpression")
			return res
		}
		var err error
		kc, err = c.ParseKeyConditionExpression(req.KeyConditionExpression, pkName, skName, req.ExpressionAttributeNames, req.ExpressionAttributeValues)
		if err != nil {
			res.Error = toQueryError(err)
			return res
		}
	}

	filterNode, err := c.ParseConditionExpression(req.FilterExpression, req.ExpressionAttributeNames, req.ExpressionAttributeValues)
	if err != nil {
		res.Error = toQueryError(err)
		return res
	}
	if filterNode != nil && hasSchema {
		for _, attr := range CondNodeTopLevelAttrs(filterNode) {
			if attr == ts.PK.Name || (ts.SK != nil && attr == ts.SK.Name) ||
				(hasIndex && (attr == targetIdx.PK.Name || (targetIdx.SK != nil && attr == targetIdx.SK.Name))) {
				res.Error = coretypes.NewBadRequestError("ValidationException", "Filter Expression can only contain non-primary key attributes: Primary key attribute: "+attr)
				return res
			}
		}
	}

	projPaths, err := c.ParseProjectionPaths(req.ProjectionExpression, req.ExpressionAttributeNames)
	if err != nil {
		res.Error = toQueryError(err)
		return res
	}

	if err := ValidateExpressionAliases(req.ExpressionAttributeNames, req.ExpressionAttributeValues, req.KeyConditionExpression, req.FilterExpression, req.ProjectionExpression); err != nil {
		res.Error = toQueryError(err)
		return res
	}

	// Determine SelectKind.
	if strings.EqualFold(strings.TrimSpace(req.Select), "COUNT") {
		res.SelectKind = coretypes.SelectKindAggregate
	} else if len(projPaths) > 0 {
		res.SelectKind = coretypes.SelectKindProjected
	} else {
		res.SelectKind = coretypes.SelectKindFullDoc
	}

	// Build PushdownPlan when schema is known.
	scanForward := true
	if req.ScanIndexForward != nil {
		scanForward = *req.ScanIndexForward
	}
	var skFallback bool
	if hasSchema {
		if kc != nil {
			kr, _, fb, kerr := BuildKeyRangeForKeyCondition(ts, req.IndexName, targetIdx, hasIndex, kc, scanForward, req.ExclusiveStartKey, req.Limit)
			if kerr != nil {
				res.Error = toQueryError(kerr)
				return res
			}
			skFallback = fb
			res.PushdownPlan.Query = coretypes.StructuredQuery{
				Collection: kr.Collection,
				KeyRange:   kr,
				Limit:      kr.Limit,
			}
			res.PushdownPlan.CanPushLimit = !fb
		} else {
			coll := ts.Name
			if hasIndex {
				coll = IndexCollectionName(ts.Name, req.IndexName)
			}
			res.PushdownPlan.Query = coretypes.StructuredQuery{
				Collection: coll,
				KeyRange: coretypes.KeyRange{
					Collection: coll,
					Limit:      req.Limit,
				},
				Limit: req.Limit,
			}
			res.PushdownPlan.CanPushLimit = filterNode == nil
		}
	}

	var refAttrs []string
	if filterNode != nil {
		refAttrs = append(refAttrs, CondNodeTopLevelAttrs(filterNode)...)
	}
	for _, pp := range projPaths {
		if len(pp) > 0 && !pp[0].IsIndex {
			refAttrs = append(refAttrs, pp[0].Attr)
		}
	}
	if skFallback {
		if pkName != "" {
			refAttrs = append(refAttrs, pkName)
		}
		if skName != "" {
			refAttrs = append(refAttrs, skName)
		}
		res.PushdownPlan.FallbackReason = "unsupported_sk_hex_range"
	} else if filterNode != nil {
		res.PushdownPlan.FallbackReason = "ddb_filter_expression"
	}

	res.HasResidual = filterNode != nil || skFallback
	res.PushdownPlan.HasResidual = res.HasResidual
	res.ReferencedFields = SortedUniqueFields(refAttrs)

	keySig := req.KeyConditionExpression + "\x00" + req.FilterExpression + "\x00" + req.ProjectionExpression + "\x00" + req.Select
	if strings.TrimSpace(keySig) != "\x00\x00\x00" {
		res.ASTKey = "ddb:query:" + sha256Hex(keySig)
	}
	return res
}

// CompilePartiQL compiles a DynamoDB PartiQL statement into a Speedup #1 CompileResult.
func CompilePartiQL(stmt string, params []AttributeValue, schema *TableSchema) coretypes.CompileResult {
	return defaultCaches.CompilePartiQL(stmt, params, schema)
}

// CompilePartiQL compiles a DynamoDB PartiQL statement using c's LRU cache.
func (c *ParserCaches) CompilePartiQL(stmt string, params []AttributeValue, schema *TableSchema) coretypes.CompileResult {
	parsed, err := c.ParsePartiQLStatement(stmt, params)
	if err != nil {
		return coretypes.CompileResult{Error: toQueryError(err)}
	}

	var res coretypes.CompileResult
	res.ASTKey = "ddb:partiql:" + sha256Hex(stmt)

	if parsed.Kind == PQLSelect && !parsed.SelectAll && len(parsed.SelectCols) > 0 {
		res.SelectKind = coretypes.SelectKindProjected
	} else {
		res.SelectKind = coretypes.SelectKindFullDoc
	}

	var refAttrs []string
	if parsed.Where != nil {
		refAttrs = append(refAttrs, PQLCondTopLevelAttrs(parsed.Where)...)
	}
	for _, sc := range parsed.SelectCols {
		if len(sc.Path) > 0 && !sc.Path[0].IsIndex {
			refAttrs = append(refAttrs, sc.Path[0].Attr)
		}
	}
	for _, oc := range parsed.OrderBy {
		if len(oc.Path) > 0 && !oc.Path[0].IsIndex {
			refAttrs = append(refAttrs, oc.Path[0].Attr)
		}
	}
	res.ReferencedFields = SortedUniqueFields(refAttrs)

	if schema != nil {
		ts := *schema
		var targetIdx IndexSchema
		var hasIndex bool
		if parsed.Index != "" {
			if parsed.Kind != PQLSelect {
				res.Error = coretypes.NewBadRequestError("ValidationException", "Secondary index queries in PartiQL are only supported for SELECT")
				return res
			}
			var ok bool
			targetIdx, ok = LookupTableIndex(ts, parsed.Index)
			if !ok {
				res.Error = coretypes.NewBadRequestError("ValidationException", "The table does not have the specified index: "+parsed.Index)
				return res
			}
			hasIndex = true
		}

		plan, perr := ExtractPartiQLKeyPlan(ts, parsed.Index, parsed.Where)
		if perr != nil {
			res.Error = toQueryError(perr)
			return res
		}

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
			kr, _, skFallback, kerr := BuildKeyRangeForKeyCondition(ts, parsed.Index, targetIdx, hasIndex, kc, true, nil, 0)
			if kerr != nil {
				res.Error = toQueryError(kerr)
				return res
			}
			res.PushdownPlan.Query = coretypes.StructuredQuery{
				Collection: kr.Collection,
				KeyRange:   kr,
			}
			totalClauses := CountPartiQLWhereAndClauses(parsed.Where)
			hasNonKeyWhere := totalClauses > plan.ConsumedClauses
			res.HasResidual = skFallback || hasNonKeyWhere || len(parsed.OrderBy) > 0
			res.PushdownPlan.HasResidual = res.HasResidual
			res.PushdownPlan.CanPushLimit = !res.HasResidual
			if skFallback {
				res.PushdownPlan.FallbackReason = "unsupported_sk_hex_range"
			} else if hasNonKeyWhere {
				res.PushdownPlan.FallbackReason = "partiql_residual_where"
			}
		} else {
			coll := ts.Name
			if hasIndex {
				coll = IndexCollectionName(ts.Name, parsed.Index)
			}
			res.PushdownPlan.Query = coretypes.StructuredQuery{
				Collection: coll,
				KeyRange:   coretypes.KeyRange{Collection: coll},
			}
			res.HasResidual = parsed.Where != nil || len(parsed.OrderBy) > 0
			res.PushdownPlan.HasResidual = res.HasResidual
			res.PushdownPlan.CanPushLimit = !res.HasResidual
			if parsed.Where != nil {
				res.PushdownPlan.FallbackReason = "partiql_unindexed_where"
			}
		}
	} else {
		res.HasResidual = parsed.Where != nil || len(parsed.OrderBy) > 0
		res.PushdownPlan.HasResidual = res.HasResidual
		if res.HasResidual {
			res.PushdownPlan.FallbackReason = "partiql_residual"
		}
	}

	return res
}

// EvalResidualBatch evaluates a DynamoDB FilterExpression or PartiQL WHERE
// predicate across a batch of projected batchcodec.Value documents and returns
// the 0-based int32 indices of matching documents (Speedup #1).
func EvalResidualBatch(req ResidualBatchRequest, docs []batchcodec.Value) ([]int32, error) {
	return defaultCaches.EvalResidualBatch(req, docs)
}

// EvalResidualBatch evaluates residual predicates using c's bounded LRU cache.
func (c *ParserCaches) EvalResidualBatch(req ResidualBatchRequest, docs []batchcodec.Value) ([]int32, error) {
	var filterNode CondNode
	var parsedPQL *ParsedPartiQL

	switch req.Kind {
	case ResidualFilterExpr:
		var err error
		filterNode, err = c.ParseConditionExpression(req.Expression, req.Names, req.Values)
		if err != nil {
			return nil, err
		}
		if err := ValidateExpressionAliases(req.Names, req.Values, req.Expression); err != nil {
			return nil, err
		}
	case ResidualPartiQL:
		if strings.TrimSpace(req.Expression) != "" {
			var err error
			parsedPQL, err = c.ParsePartiQLStatement(req.Expression, req.Params)
			if err != nil {
				return nil, err
			}
		}
	default:
		return nil, validationErr("unknown ResidualKind")
	}

	if len(docs) == 0 {
		return nil, nil
	}

	mode := req.SchemaMode
	if mode == "" {
		mode = coretypes.SchemaModeBilingualNative
	}

	var matched []int32
	for i, doc := range docs {
		var item Item
		var err error
		if req.WireItems {
			item, err = BatchValueToWireItem(doc)
		} else {
			item, err = BatchValueToItem(doc, mode)
		}
		if err != nil {
			return nil, err
		}

		var ok bool
		switch req.Kind {
		case ResidualFilterExpr:
			if filterNode == nil {
				ok = true
			} else {
				ok, err = filterNode.Eval(item)
			}
		case ResidualPartiQL:
			if parsedPQL == nil || parsedPQL.Where == nil {
				ok = true
			} else {
				ok, err = EvalPartiQLWhere(parsedPQL.Where, item)
			}
		}
		if err != nil {
			return nil, err
		}
		if ok {
			matched = append(matched, int32(i))
		}
	}
	return matched, nil
}

// EvalFilterBatch is a convenience wrapper for FilterExpression residual batch evaluation.
func EvalFilterBatch(expr string, names map[string]string, values map[string]AttributeValue, mode coretypes.SchemaMode, docs []batchcodec.Value) ([]int32, error) {
	return EvalResidualBatch(ResidualBatchRequest{
		Kind:       ResidualFilterExpr,
		Expression: expr,
		Names:      names,
		Values:     values,
		SchemaMode: mode,
	}, docs)
}

// EvalPartiQLBatch is a convenience wrapper for PartiQL WHERE residual batch evaluation.
func EvalPartiQLBatch(stmt string, params []AttributeValue, mode coretypes.SchemaMode, docs []batchcodec.Value) ([]int32, error) {
	return EvalResidualBatch(ResidualBatchRequest{
		Kind:       ResidualPartiQL,
		Expression: stmt,
		Params:     params,
		SchemaMode: mode,
	}, docs)
}

// EvalFilterBatchItems evaluates a FilterExpression directly over an in-memory
// slice of DynamoDB Items and returns matching 0-based int32 indices.
func EvalFilterBatchItems(expr string, names map[string]string, values map[string]AttributeValue, items []Item) ([]int32, error) {
	node, err := ParseConditionExpression(expr, names, values)
	if err != nil {
		return nil, err
	}
	if err := ValidateExpressionAliases(names, values, expr); err != nil {
		return nil, err
	}
	var matched []int32
	for i, it := range items {
		if node == nil {
			matched = append(matched, int32(i))
			continue
		}
		ok, err := node.Eval(it)
		if err != nil {
			return nil, err
		}
		if ok {
			matched = append(matched, int32(i))
		}
	}
	return matched, nil
}

// EvalPartiQLBatchItems evaluates a PartiQL statement's WHERE clause directly
// over an in-memory slice of DynamoDB Items and returns matching 0-based int32 indices.
func EvalPartiQLBatchItems(stmt string, params []AttributeValue, items []Item) ([]int32, error) {
	parsed, err := ParsePartiQLStatement(stmt, params)
	if err != nil {
		return nil, err
	}
	var matched []int32
	for i, it := range items {
		ok, err := EvalPartiQLWhere(parsed.Where, it)
		if err != nil {
			return nil, err
		}
		if ok {
			matched = append(matched, int32(i))
		}
	}
	return matched, nil
}
