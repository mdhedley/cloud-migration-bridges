package abi

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/batchcodec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/cosmoscore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/ddbcore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/sbcore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/snscore"
)

const (
	// StatusOK is the 1-byte response prefix indicating a valid payload follows.
	StatusOK byte = 0x00
	// StatusErr is the 1-byte response prefix indicating a batchcodec-encoded
	// structured error object follows.
	StatusErr byte = 0x01
)

// DispatchCompileQuery is the 1-crossing linear-memory ABI entrypoint for compile_query.
func DispatchCompileQuery(inPtr, inLen uint32) uint64 {
	in, err := ReadInput(inPtr, inLen)
	if err != nil {
		return WriteOutput(encodeError(coretypes.NewBadRequestError("BadRequest", err.Error())))
	}
	return WriteOutput(CompileQuery(in))
}

// DispatchEvalResidualBatch is the 1-crossing linear-memory ABI entrypoint for eval_residual_batch.
func DispatchEvalResidualBatch(inPtr, inLen uint32) uint64 {
	in, err := ReadInput(inPtr, inLen)
	if err != nil {
		return WriteOutput(encodeError(coretypes.NewBadRequestError("BadRequest", err.Error())))
	}
	return WriteOutput(EvalResidualBatch(in))
}

// DispatchEvalCosmosPatch is the 1-crossing linear-memory ABI entrypoint for eval_cosmos_patch.
func DispatchEvalCosmosPatch(inPtr, inLen uint32) uint64 {
	in, err := ReadInput(inPtr, inLen)
	if err != nil {
		return WriteOutput(encodeError(coretypes.NewBadRequestError("BadRequest", err.Error())))
	}
	return WriteOutput(EvalCosmosPatch(in))
}

// DispatchEvalSNSFilter is the 1-crossing linear-memory ABI entrypoint for eval_sns_filter.
func DispatchEvalSNSFilter(inPtr, inLen uint32) uint64 {
	in, err := ReadInput(inPtr, inLen)
	if err != nil {
		return WriteOutput(encodeError(coretypes.NewBadRequestError("BadRequest", err.Error())))
	}
	return WriteOutput(EvalSNSFilter(in))
}

// DispatchEvalSBSQLFilter is the 1-crossing linear-memory ABI entrypoint for eval_sb_sql_filter.
func DispatchEvalSBSQLFilter(inPtr, inLen uint32) uint64 {
	in, err := ReadInput(inPtr, inLen)
	if err != nil {
		return WriteOutput(encodeError(coretypes.NewBadRequestError("BadRequest", err.Error())))
	}
	return WriteOutput(EvalSBSQLFilter(in))
}

// CompileQuery compiles a query across dialects ("cosmos-sql", "table-odata",
// "ddb-expr", "ddb-partiql") and returns StatusOK + EncodeCompileResult or
// StatusErr + encoded error object.
func CompileQuery(in []byte) []byte {
	reqObj, qerr := decodeRequestObject(in)
	if qerr != nil {
		return encodeError(qerr)
	}

	dialect := strings.ToLower(strings.TrimSpace(getStringField(reqObj, "dialect")))
	query := getStringField(reqObj, "query", "filter", "filterExpression")
	schemaMode, qerr := parseOptionalSchemaMode(reqObj)
	if qerr != nil {
		return encodeError(qerr)
	}
	maxScanDocs := getIntField(reqObj, 0, "maxScanDocs")

	var res coretypes.CompileResult
	switch dialect {
	case "cosmos-sql", "cosmos":
		paramsMap, err := decodeCosmosParams(reqObj)
		if err != nil {
			return encodeError(toQueryError(err, "BadRequest"))
		}
		opts := cosmoscore.PlanOptions{
			ContainerID:       getStringField(reqObj, "containerId", "container", "collection"),
			PartitionKeyPaths: getStringSliceField(reqObj, "partitionKeyPaths"),
			PartitionKey:      getStringField(reqObj, "partitionKey"),
			HasPartitionKey:   getBoolField(reqObj, "hasPartitionKey"),
			SchemaMode:        schemaMode,
			MaxItemCount:      getIntField(reqObj, 0, "maxItemCount"),
			Continuation:      getStringField(reqObj, "continuation"),
			MaxScanDocs:       maxScanDocs,
		}
		if opts.PartitionKey != "" && !hasField(reqObj, "hasPartitionKey") {
			opts.HasPartitionKey = true
		}
		res = cosmoscore.CompileQueryWithPlanOptions(query, paramsMap, opts)

	case "table-odata", "odata":
		tableName := getStringField(reqObj, "table")
		selectFields := getStringSliceField(reqObj, "selectFields")
		nextPK := getStringField(reqObj, "nextPK")
		nextRK := getStringField(reqObj, "nextRK")
		res = cosmoscore.CompileODataFilterWithOptions(tableName, query, selectFields, nextPK, nextRK, maxScanDocs)

	case "ddb-expr", "ddb", "ddb-filter", "ddb-query":
		names, err := decodeStringMapField(reqObj, "names")
		if err != nil {
			return encodeError(toQueryError(err, "ValidationException"))
		}
		values, err := decodeDDBAttrMapField(reqObj, "values")
		if err != nil {
			return encodeError(toQueryError(err, "ValidationException"))
		}
		tableSchema, tableName, err := decodeDDBTableInfo(reqObj)
		if err != nil {
			return encodeError(toQueryError(err, "ValidationException"))
		}
		indexName := getStringField(reqObj, "indexName")
		keyCondition := getStringField(reqObj, "keyCondition")
		projection := getStringField(reqObj, "projection")
		exclusiveStartKey, err := decodeDDBAttrMapField(reqObj, "exclusiveStartKey")
		if err != nil {
			return encodeError(toQueryError(err, "ValidationException"))
		}
		limit := getIntField(reqObj, 0, "limit")
		scanForwardPtr := getOptionalBoolField(reqObj, "scanForward")
		selectStr := getStringField(reqObj, "select")

		if tableSchema == nil && tableName == "" && indexName == "" && keyCondition == "" &&
			projection == "" && len(exclusiveStartKey) == 0 && limit == 0 &&
			scanForwardPtr == nil && selectStr == "" {
			res = ddbcore.CompileFilterExpression(query, names, values)
		} else {
			res = ddbcore.CompileQuery(ddbcore.CompileQueryRequest{
				Schema:                    tableSchema,
				TableName:                 tableName,
				IndexName:                 indexName,
				KeyConditionExpression:    keyCondition,
				FilterExpression:          query,
				ProjectionExpression:      projection,
				ExpressionAttributeNames:  names,
				ExpressionAttributeValues: values,
				ExclusiveStartKey:         exclusiveStartKey,
				Limit:                     limit,
				ScanIndexForward:          scanForwardPtr,
				Select:                    selectStr,
			})
		}

	case "ddb-partiql", "partiql":
		partiqlParams, err := decodeDDBParamsList(reqObj)
		if err != nil {
			return encodeError(toQueryError(err, "ValidationException"))
		}
		tableSchema, _, err := decodeDDBTableInfo(reqObj)
		if err != nil {
			return encodeError(toQueryError(err, "ValidationException"))
		}
		res = ddbcore.CompilePartiQL(query, partiqlParams, tableSchema)

	default:
		return encodeError(coretypes.NewBadRequestError("BadRequest", fmt.Sprintf("unsupported query dialect %q", dialect)))
	}

	if res.Error != nil {
		return encodeError(res.Error)
	}
	payload, err := batchcodec.EncodeCompileResult(res)
	if err != nil {
		return encodeError(coretypes.NewInternalError("encode compile result", err))
	}
	return encodeOK(payload)
}

// EvalResidualBatch evaluates a residual filter/query over a batch of documents
// across dialects ("cosmos-sql", "table-odata", "ddb-expr", "ddb-partiql").
// Returns StatusOK + QI frame (EncodeMatchedIndices) when index-only, or
// StatusOK + QB frame (EncodeBatch) when returning projected/scalar/aggregate/continuation items.
func EvalResidualBatch(in []byte) []byte {
	reqObj, qerr := decodeRequestObject(in)
	if qerr != nil {
		return encodeError(qerr)
	}

	dialect := strings.ToLower(strings.TrimSpace(getStringField(reqObj, "dialect")))
	query := getStringField(reqObj, "query", "filter", "filterExpression")
	schemaMode, qerr := parseOptionalSchemaMode(reqObj)
	if qerr != nil {
		return encodeError(qerr)
	}
	docs, err := decodeDocsField(reqObj, "docs", "items")
	if err != nil {
		return encodeError(toQueryError(err, "BadRequest"))
	}

	switch dialect {
	case "cosmos-sql", "cosmos":
		paramsMap, err := decodeCosmosParams(reqObj)
		if err != nil {
			return encodeError(toQueryError(err, "BadRequest"))
		}
		maxItemCount := getIntField(reqObj, 0, "maxItemCount")
		continuation := getStringField(reqObj, "continuation")
		res, nextCont, qerr := cosmoscore.EvalResidualBatchWithPagination(query, docs, paramsMap, schemaMode, maxItemCount, continuation)
		if qerr != nil {
			return encodeError(qerr)
		}
		if res.HasIndices && nextCont == "" && continuation == "" {
			payload, err := batchcodec.EncodeMatchedIndices(res.MatchedIndices)
			if err != nil {
				return encodeError(coretypes.NewInternalError("encode matched indices", err))
			}
			return encodeOK(payload)
		}
		payload, err := batchcodec.EncodeBatch(res.Items)
		if err != nil {
			return encodeError(coretypes.NewInternalError("encode residual batch items", err))
		}
		return encodeOK(payload)

	case "table-odata", "odata":
		selectFields := getStringSliceField(reqObj, "selectFields")
		res, qerr := cosmoscore.EvalODataBatch(query, selectFields, docs)
		if qerr != nil {
			return encodeError(qerr)
		}
		if res.HasIndices {
			payload, err := batchcodec.EncodeMatchedIndices(res.MatchedIndices)
			if err != nil {
				return encodeError(coretypes.NewInternalError("encode OData matched indices", err))
			}
			return encodeOK(payload)
		}
		payload, err := batchcodec.EncodeBatch(res.Items)
		if err != nil {
			return encodeError(coretypes.NewInternalError("encode OData batch items", err))
		}
		return encodeOK(payload)

	case "ddb-expr", "ddb", "ddb-filter", "ddb-query":
		names, err := decodeStringMapField(reqObj, "names")
		if err != nil {
			return encodeError(toQueryError(err, "ValidationException"))
		}
		values, err := decodeDDBAttrMapField(reqObj, "values")
		if err != nil {
			return encodeError(toQueryError(err, "ValidationException"))
		}
		wireItems := getBoolField(reqObj, "wireItems")
		indices, err := ddbcore.EvalResidualBatch(ddbcore.ResidualBatchRequest{
			Kind:       ddbcore.ResidualFilterExpr,
			Expression: query,
			Names:      names,
			Values:     values,
			SchemaMode: schemaMode,
			WireItems:  wireItems,
		}, docs)
		if err != nil {
			return encodeError(toQueryError(err, "ValidationException"))
		}
		payload, err := batchcodec.EncodeMatchedIndices(indices)
		if err != nil {
			return encodeError(coretypes.NewInternalError("encode DDB matched indices", err))
		}
		return encodeOK(payload)

	case "ddb-partiql", "partiql":
		partiqlParams, err := decodeDDBParamsList(reqObj)
		if err != nil {
			return encodeError(toQueryError(err, "ValidationException"))
		}
		wireItems := getBoolField(reqObj, "wireItems")
		indices, err := ddbcore.EvalResidualBatch(ddbcore.ResidualBatchRequest{
			Kind:       ddbcore.ResidualPartiQL,
			Expression: query,
			Params:     partiqlParams,
			SchemaMode: schemaMode,
			WireItems:  wireItems,
		}, docs)
		if err != nil {
			return encodeError(toQueryError(err, "ValidationException"))
		}
		payload, err := batchcodec.EncodeMatchedIndices(indices)
		if err != nil {
			return encodeError(coretypes.NewInternalError("encode PartiQL matched indices", err))
		}
		return encodeOK(payload)

	default:
		return encodeError(coretypes.NewBadRequestError("BadRequest", fmt.Sprintf("unsupported query dialect %q", dialect)))
	}
}

// EvalCosmosPatch applies Cosmos DB patch operations to a document while
// preserving >2^53 integers.
func EvalCosmosPatch(in []byte) []byte {
	reqObj, qerr := decodeRequestObject(in)
	if qerr != nil {
		return encodeError(qerr)
	}

	docVal, hasDoc := getField(reqObj, "doc", "document")
	if !hasDoc {
		return encodeError(coretypes.NewBadRequestError("BadRequest", "patch request missing 'doc' field"))
	}

	patchSrc := reqObj
	if sub, ok := getField(reqObj, "patch", "request"); ok {
		matSub, err := materializeObject(sub)
		if err != nil {
			return encodeError(coretypes.NewBadRequestError("BadRequest", "invalid 'patch' field: "+err.Error()))
		}
		patchSrc = matSub
	}

	condition := getStringField(patchSrc, "condition")
	if condition == "" {
		condition = getStringField(reqObj, "condition")
	}

	opsVal, hasOps := getField(patchSrc, "operations")
	if !hasOps {
		opsVal, hasOps = getField(reqObj, "operations")
	}
	var ops []cosmoscore.PatchOperation
	if hasOps {
		matOps, err := batchcodec.MaterializeValue(opsVal)
		if err != nil {
			return encodeError(coretypes.NewBadRequestError("BadRequest", "invalid 'operations' field: "+err.Error()))
		}
		if matOps.Kind != batchcodec.KindArray {
			return encodeError(coretypes.NewBadRequestError("BadRequest", "'operations' must be an array"))
		}
		ops = make([]cosmoscore.PatchOperation, len(matOps.Array))
		for i, elem := range matOps.Array {
			if elem.Kind != batchcodec.KindObject {
				return encodeError(coretypes.NewBadRequestError("BadRequest", fmt.Sprintf("patch operation[%d] must be an object", i)))
			}
			op := cosmoscore.PatchOperation{
				Op:   getStringField(elem, "op"),
				Path: getStringField(elem, "path"),
				From: getStringField(elem, "from"),
			}
			if val, ok := elem.Get("value"); ok {
				op.Value = val
			}
			ops[i] = op
		}
	}

	patched, qerr := cosmoscore.ApplyPatchValue(docVal, cosmoscore.PatchRequest{
		Condition:  condition,
		Operations: ops,
	})
	if qerr != nil {
		return encodeError(qerr)
	}
	payload, err := batchcodec.EncodeValue(patched)
	if err != nil {
		return encodeError(coretypes.NewInternalError("encode patched document", err))
	}
	return encodeOK(payload)
}

// EvalSNSFilter evaluates or compiles an SNS FilterPolicy.
// Supported ops: "match" (default), "batch", "compile".
func EvalSNSFilter(in []byte) []byte {
	reqObj, qerr := decodeRequestObject(in)
	if qerr != nil {
		return encodeError(qerr)
	}

	op := strings.ToLower(strings.TrimSpace(getStringField(reqObj, "op")))
	if op == "" {
		if hasField(reqObj, "docs", "messages") {
			op = "batch"
		} else {
			op = "match"
		}
	}

	policyJSON, err := extractPolicyJSON(reqObj)
	if err != nil {
		return encodeError(coretypes.NewBadRequestError("InvalidParameterValue", err.Error()))
	}
	scope := getStringField(reqObj, "scope", "filterPolicyScope")

	switch op {
	case "match":
		body := extractBodyString(reqObj)
		attrs := extractSNSAttributes(reqObj)
		matched, err := snscore.EvalFilterPolicy(policyJSON, scope, body, attrs)
		if err != nil {
			return encodeError(toQueryError(err, "InvalidParameterValue"))
		}
		payload, err := batchcodec.EncodeValue(batchcodec.BoolValue(matched))
		if err != nil {
			return encodeError(coretypes.NewInternalError("encode SNS match result", err))
		}
		return encodeOK(payload)

	case "batch":
		docs, err := decodeDocsField(reqObj, "docs", "messages")
		if err != nil {
			return encodeError(coretypes.NewBadRequestError("InvalidParameterValue", err.Error()))
		}
		indices, err := snscore.EvalFilterPolicyBatchValues(policyJSON, scope, docs)
		if err != nil {
			return encodeError(toQueryError(err, "InvalidParameterValue"))
		}
		payload, err := batchcodec.EncodeMatchedIndices(indices)
		if err != nil {
			return encodeError(coretypes.NewInternalError("encode SNS batch indices", err))
		}
		return encodeOK(payload)

	case "compile":
		compiled, ok := snscore.CompilePubSubFilterWithScope(policyJSON, scope)
		out := batchcodec.ObjectValue([]batchcodec.Field{
			{Key: "compiled", Value: batchcodec.StringValue(compiled)},
			{Key: "ok", Value: batchcodec.BoolValue(ok)},
		})
		payload, err := batchcodec.EncodeValue(out)
		if err != nil {
			return encodeError(coretypes.NewInternalError("encode SNS compile result", err))
		}
		return encodeOK(payload)

	default:
		return encodeError(coretypes.NewBadRequestError("InvalidParameterValue", fmt.Sprintf("unsupported SNS filter op %q", op)))
	}
}

// EvalSBSQLFilter evaluates or compiles an Azure Service Bus SQL-92 filter /
// CorrelationFilter / SqlRuleAction.
// Supported ops: "match" (default), "batch", "action", "compile".
func EvalSBSQLFilter(in []byte) []byte {
	reqObj, qerr := decodeRequestObject(in)
	if qerr != nil {
		return encodeError(qerr)
	}

	op := strings.ToLower(strings.TrimSpace(getStringField(reqObj, "op")))
	if op == "" {
		switch {
		case hasField(reqObj, "action") && !hasField(reqObj, "expr", "sql", "sqlFilter", "rule"):
			op = "action"
		case hasField(reqObj, "messages", "msgs", "docs"):
			op = "batch"
		default:
			op = "match"
		}
	}

	expr := getStringField(reqObj, "expr", "sql", "sqlFilter", "sqlExpression")
	action := getStringField(reqObj, "action")

	rule, hasRule, err := extractSBRuleMeta(reqObj, expr, action)
	if err != nil {
		return encodeError(coretypes.NewBadRequestError("BadRequest", err.Error()))
	}

	switch op {
	case "match":
		msgVal, ok := getField(reqObj, "message", "msg", "doc")
		var msg sbcore.Message
		if ok {
			msg, err = sbcore.MessageFromBatchValue(msgVal)
			if err != nil {
				return encodeError(coretypes.NewBadRequestError("BadRequest", err.Error()))
			}
		}
		var matched bool
		if hasRule {
			matched = sbcore.MatchesRule(rule, msg)
		} else {
			matched = sbcore.EvalSQLFilter(expr, msg)
		}
		payload, err := batchcodec.EncodeValue(batchcodec.BoolValue(matched))
		if err != nil {
			return encodeError(coretypes.NewInternalError("encode SB match result", err))
		}
		return encodeOK(payload)

	case "batch":
		msgVals, err := decodeDocsField(reqObj, "messages", "msgs", "docs")
		if err != nil {
			return encodeError(coretypes.NewBadRequestError("BadRequest", err.Error()))
		}
		msgs := make([]sbcore.Message, len(msgVals))
		for i, mv := range msgVals {
			msgs[i], err = sbcore.MessageFromBatchValue(mv)
			if err != nil {
				return encodeError(coretypes.NewBadRequestError("BadRequest", fmt.Sprintf("message[%d]: %v", i, err)))
			}
		}
		var indices []int32
		if hasRule {
			indices = sbcore.EvalRuleBatch(rule, msgs)
		} else {
			indices = sbcore.EvalSQLFilterBatch(expr, msgs)
		}
		payload, err := batchcodec.EncodeMatchedIndices(indices)
		if err != nil {
			return encodeError(coretypes.NewInternalError("encode SB batch indices", err))
		}
		return encodeOK(payload)

	case "action":
		msgVal, ok := getField(reqObj, "message", "msg", "doc")
		var msg sbcore.Message
		if ok {
			msg, err = sbcore.MessageFromBatchValue(msgVal)
			if err != nil {
				return encodeError(coretypes.NewBadRequestError("BadRequest", err.Error()))
			}
		}
		act := action
		if act == "" && hasRule {
			act = rule.Action
		}
		updated, err := sbcore.ApplyRuleAction(act, msg)
		if err != nil {
			return encodeError(toQueryError(err, "BadRequest"))
		}
		outVal, err := sbcore.MessageToBatchValue(updated)
		if err != nil {
			return encodeError(coretypes.NewInternalError("encode SB updated message", err))
		}
		payload, err := batchcodec.EncodeValue(outVal)
		if err != nil {
			return encodeError(coretypes.NewInternalError("encode SB action result", err))
		}
		return encodeOK(payload)

	case "compile":
		var compiled string
		if hasRule && (rule.FilterType == sbcore.RuleFilterCorrelation || rule.Correlation != nil) {
			compiled = sbcore.CompileCorrelationFilter(rule.Correlation)
		} else {
			sqlExpr := expr
			if sqlExpr == "" && hasRule {
				sqlExpr = rule.SqlFilter
			}
			compiled = sbcore.CompileSQLFilterToPubSub(sqlExpr)
		}
		out := batchcodec.ObjectValue([]batchcodec.Field{
			{Key: "compiled", Value: batchcodec.StringValue(compiled)},
			{Key: "ok", Value: batchcodec.BoolValue(compiled != "")},
		})
		payload, err := batchcodec.EncodeValue(out)
		if err != nil {
			return encodeError(coretypes.NewInternalError("encode SB compile result", err))
		}
		return encodeOK(payload)

	default:
		return encodeError(coretypes.NewBadRequestError("BadRequest", fmt.Sprintf("unsupported Service Bus filter op %q", op)))
	}
}

// --- Response & Error Helpers ---

func encodeOK(payload []byte) []byte {
	const maxABIPayloadBytes = 64 << 20
	if len(payload) > maxABIPayloadBytes {
		return encodeError(coretypes.NewBadRequestError("BadRequest", fmt.Sprintf("ABI payload size %d exceeds limit %d", len(payload), maxABIPayloadBytes)))
	}
	out := make([]byte, 1+len(payload))
	out[0] = StatusOK
	copy(out[1:], payload)
	return out
}

func encodeError(qe *coretypes.QueryError) []byte {
	if qe == nil {
		qe = coretypes.NewInternalError("unknown error", nil)
	}
	errVal := batchcodec.ObjectValue([]batchcodec.Field{
		{Key: "httpStatus", Value: batchcodec.Int64Value(int64(qe.HTTPStatus))},
		{Key: "code", Value: batchcodec.StringValue(qe.Code)},
		{Key: "subStatus", Value: batchcodec.Int64Value(int64(qe.SubStatus))},
		{Key: "hasSubStatus", Value: batchcodec.BoolValue(qe.HasSubStatus)},
		{Key: "errorOrigin", Value: batchcodec.StringValue(qe.Origin())},
		{Key: "kind", Value: batchcodec.StringValue(qe.Kind)},
		{Key: "message", Value: batchcodec.StringValue(qe.Message)},
	})
	encoded, err := batchcodec.EncodeValue(errVal)
	if err != nil {
		return []byte{StatusErr}
	}
	out := make([]byte, 1+len(encoded))
	out[0] = StatusErr
	copy(out[1:], encoded)
	return out
}

func toQueryError(err error, defaultCode string) *coretypes.QueryError {
	if err == nil {
		return nil
	}
	var qe *coretypes.QueryError
	if errors.As(err, &qe) {
		return qe
	}
	return coretypes.NewBadRequestError(defaultCode, err.Error())
}

// --- Zero-Reflection Request Decoding Helpers ---

func decodeRequestObject(in []byte) (batchcodec.Value, *coretypes.QueryError) {
	if len(in) == 0 {
		return batchcodec.Value{}, coretypes.NewBadRequestError("BadRequest", "empty ABI request payload")
	}
	v, err := batchcodec.DecodeValue(in)
	if err != nil {
		return batchcodec.Value{}, coretypes.NewBadRequestError("BadRequest", "corrupt ABI request payload: "+err.Error())
	}
	if v.Kind == batchcodec.KindRawJSON {
		v, err = batchcodec.DecodeJSONValue(v.Bytes)
		if err != nil {
			return batchcodec.Value{}, coretypes.NewBadRequestError("BadRequest", "invalid JSON ABI request payload: "+err.Error())
		}
	}
	if v.Kind != batchcodec.KindObject {
		return batchcodec.Value{}, coretypes.NewBadRequestError("BadRequest", fmt.Sprintf("ABI request must be KindObject, got %s", v.Kind))
	}
	return v, nil
}

func materializeObject(v batchcodec.Value) (batchcodec.Value, error) {
	if v.Kind == batchcodec.KindRawJSON {
		var err error
		v, err = batchcodec.DecodeJSONValue(v.Bytes)
		if err != nil {
			return batchcodec.Value{}, err
		}
	}
	if v.Kind != batchcodec.KindObject {
		return batchcodec.Value{}, fmt.Errorf("expected object, got %s", v.Kind)
	}
	return v, nil
}

func getField(obj batchcodec.Value, keys ...string) (batchcodec.Value, bool) {
	if obj.Kind != batchcodec.KindObject {
		return batchcodec.Value{}, false
	}
	for _, k := range keys {
		if v, ok := obj.Get(k); ok {
			return v, true
		}
	}
	return batchcodec.Value{}, false
}

func hasField(obj batchcodec.Value, keys ...string) bool {
	_, ok := getField(obj, keys...)
	return ok
}

func getStringField(obj batchcodec.Value, keys ...string) string {
	v, ok := getField(obj, keys...)
	if !ok {
		return ""
	}
	if v.Kind == batchcodec.KindRawJSON {
		if dec, err := batchcodec.DecodeJSONValue(v.Bytes); err == nil {
			v = dec
		}
	}
	if v.Kind == batchcodec.KindString {
		return v.Str
	}
	return ""
}

func getBoolField(obj batchcodec.Value, keys ...string) bool {
	b := getOptionalBoolField(obj, keys...)
	return b != nil && *b
}

func getOptionalBoolField(obj batchcodec.Value, keys ...string) *bool {
	v, ok := getField(obj, keys...)
	if !ok {
		return nil
	}
	if v.Kind == batchcodec.KindRawJSON {
		if dec, err := batchcodec.DecodeJSONValue(v.Bytes); err == nil {
			v = dec
		}
	}
	if v.Kind == batchcodec.KindBool {
		b := v.Bool
		return &b
	}
	return nil
}

func getInt64Field(obj batchcodec.Value, def int64, keys ...string) int64 {
	v, ok := getField(obj, keys...)
	if !ok {
		return def
	}
	if v.Kind == batchcodec.KindRawJSON {
		if dec, err := batchcodec.DecodeJSONValue(v.Bytes); err == nil {
			v = dec
		}
	}
	switch v.Kind {
	case batchcodec.KindInt64:
		return v.Int64
	case batchcodec.KindUint64:
		if v.Uint64 <= math.MaxInt64 {
			return int64(v.Uint64)
		}
		return def
	case batchcodec.KindFloat64:
		if !math.IsNaN(v.Float64) && !math.IsInf(v.Float64, 0) && v.Float64 >= math.MinInt64 && v.Float64 < float64(math.MaxInt64) {
			return int64(v.Float64)
		}
		return def
	case batchcodec.KindString:
		if n, err := strconv.ParseInt(v.Str, 10, 64); err == nil {
			return n
		}
	}
	return def
}

func getIntField(obj batchcodec.Value, def int, keys ...string) int {
	n := getInt64Field(obj, int64(def), keys...)
	if n < math.MinInt32 {
		return math.MinInt32
	}
	if n > math.MaxInt32 {
		return math.MaxInt32
	}
	return int(n)
}

func getStringSliceField(obj batchcodec.Value, keys ...string) []string {
	v, ok := getField(obj, keys...)
	if !ok || v.Kind == batchcodec.KindNull {
		return nil
	}
	if v.Kind == batchcodec.KindRawJSON {
		if dec, err := batchcodec.DecodeJSONValue(v.Bytes); err == nil {
			v = dec
		}
	}
	switch v.Kind {
	case batchcodec.KindString:
		if strings.TrimSpace(v.Str) == "" {
			return nil
		}
		parts := strings.Split(v.Str, ",")
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			if t := strings.TrimSpace(p); t != "" {
				out = append(out, t)
			}
		}
		return out
	case batchcodec.KindArray:
		out := make([]string, 0, len(v.Array))
		for _, el := range v.Array {
			if el.Kind == batchcodec.KindRawJSON {
				if dec, err := batchcodec.DecodeJSONValue(el.Bytes); err == nil {
					el = dec
				}
			}
			if el.Kind == batchcodec.KindString {
				out = append(out, el.Str)
			}
		}
		return out
	default:
		return nil
	}
}

func parseOptionalSchemaMode(obj batchcodec.Value) (coretypes.SchemaMode, *coretypes.QueryError) {
	raw := getStringField(obj, "schemaMode")
	mode, err := coretypes.ParseSchemaMode(raw)
	if err != nil {
		return "", coretypes.NewBadRequestError("BadRequest", err.Error())
	}
	return mode, nil
}

func decodeDocsField(obj batchcodec.Value, keys ...string) ([]batchcodec.Value, error) {
	v, ok := getField(obj, keys...)
	if !ok || v.Kind == batchcodec.KindNull {
		return nil, nil
	}
	switch v.Kind {
	case batchcodec.KindArray:
		return v.Array, nil
	case batchcodec.KindBytes:
		return batchcodec.DecodeBatch(v.Bytes)
	case batchcodec.KindRawJSON:
		dec, err := batchcodec.DecodeJSONValue(v.Bytes)
		if err != nil {
			return nil, err
		}
		if dec.Kind == batchcodec.KindNull {
			return nil, nil
		}
		if dec.Kind != batchcodec.KindArray {
			return nil, fmt.Errorf("docs must be an array, got %s", dec.Kind)
		}
		return dec.Array, nil
	default:
		return nil, fmt.Errorf("docs must be array or QB bytes frame, got %s", v.Kind)
	}
}

func decodeCosmosParams(obj batchcodec.Value) (map[string]any, error) {
	v, ok := getField(obj, "params", "parameters")
	if !ok || v.Kind == batchcodec.KindNull {
		return nil, nil
	}
	mat, err := batchcodec.MaterializeValue(v)
	if err != nil {
		return nil, err
	}
	switch mat.Kind {
	case batchcodec.KindObject:
		m, ok := mat.ToAny().(map[string]any)
		if !ok {
			return nil, nil
		}
		return m, nil
	case batchcodec.KindArray:
		out := make(map[string]any, len(mat.Array))
		for _, el := range mat.Array {
			if el.Kind != batchcodec.KindObject {
				continue
			}
			name := getStringField(el, "name")
			if name == "" {
				continue
			}
			val, _ := el.Get("value")
			out[name] = val.ToAny()
		}
		return out, nil
	default:
		return nil, fmt.Errorf("cosmos params must be object or array, got %s", mat.Kind)
	}
}

func decodeStringMapField(obj batchcodec.Value, key string) (map[string]string, error) {
	v, ok := getField(obj, key)
	if !ok || v.Kind == batchcodec.KindNull {
		return nil, nil
	}
	mat, err := materializeObject(v)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", key, err)
	}
	out := make(map[string]string, len(mat.Object))
	for _, f := range mat.Object {
		fv := f.Value
		if fv.Kind == batchcodec.KindRawJSON {
			if dec, err := batchcodec.DecodeJSONValue(fv.Bytes); err == nil {
				fv = dec
			}
		}
		if fv.Kind != batchcodec.KindString {
			return nil, fmt.Errorf("%s[%q] must be string, got %s", key, f.Key, fv.Kind)
		}
		out[f.Key] = fv.Str
	}
	return out, nil
}

func decodeDDBAttrMapField(obj batchcodec.Value, key string) (map[string]ddbcore.AttributeValue, error) {
	v, ok := getField(obj, key)
	if !ok || v.Kind == batchcodec.KindNull {
		return nil, nil
	}
	item, err := ddbcore.BatchValueToWireItem(v)
	if err == nil {
		return item, nil
	}
	// Allow bilingual-native map values when caller does not wrap in {"S":...}.
	itemNative, nativeErr := ddbcore.BatchValueToItem(v, coretypes.SchemaModeBilingualNative)
	if nativeErr == nil {
		return itemNative, nil
	}
	return nil, err
}

func decodeDDBParamsList(obj batchcodec.Value) ([]ddbcore.AttributeValue, error) {
	v, ok := getField(obj, "params", "parameters")
	if !ok || v.Kind == batchcodec.KindNull {
		return nil, nil
	}
	if v.Kind == batchcodec.KindRawJSON {
		dec, err := batchcodec.DecodeJSONValue(v.Bytes)
		if err != nil {
			return nil, err
		}
		v = dec
	}
	if v.Kind != batchcodec.KindArray {
		return nil, fmt.Errorf("partiql params must be array, got %s", v.Kind)
	}
	out := make([]ddbcore.AttributeValue, len(v.Array))
	for i, el := range v.Array {
		wrapped := batchcodec.ObjectValue([]batchcodec.Field{{Key: "p", Value: el}})
		wireItem, err := ddbcore.BatchValueToWireItem(wrapped)
		if err == nil {
			out[i] = wireItem["p"]
			continue
		}
		nativeItem, nerr := ddbcore.BatchValueToItem(wrapped, coretypes.SchemaModeBilingualNative)
		if nerr != nil {
			return nil, err
		}
		out[i] = nativeItem["p"]
	}
	return out, nil
}

func decodeDDBTableInfo(obj batchcodec.Value) (*ddbcore.TableSchema, string, error) {
	var tableName string
	if tv, ok := getField(obj, "table"); ok {
		if tv.Kind == batchcodec.KindString {
			tableName = tv.Str
		} else if tv.Kind == batchcodec.KindObject || tv.Kind == batchcodec.KindRawJSON {
			ts, err := parseDDBTableSchema(tv)
			if err != nil {
				return nil, "", err
			}
			return ts, ts.Name, nil
		}
	}
	if sv, ok := getField(obj, "tableSchema", "schema"); ok && sv.Kind != batchcodec.KindNull {
		ts, err := parseDDBTableSchema(sv)
		if err != nil {
			return nil, "", err
		}
		if ts.Name == "" && tableName != "" {
			ts.Name = tableName
		}
		return ts, ts.Name, nil
	}
	return nil, tableName, nil
}

func parseDDBTableSchema(v batchcodec.Value) (*ddbcore.TableSchema, error) {
	obj, err := materializeObject(v)
	if err != nil {
		return nil, fmt.Errorf("tableSchema: %w", err)
	}
	ts := &ddbcore.TableSchema{
		Name: getStringField(obj, "name", "tableName"),
	}
	if pkVal, ok := getField(obj, "pk", "partitionKey"); ok {
		ka, err := parseKeyAttr(pkVal)
		if err != nil {
			return nil, fmt.Errorf("tableSchema.pk: %w", err)
		}
		ts.PK = ka
	}
	if skVal, ok := getField(obj, "sk", "sortKey"); ok && skVal.Kind != batchcodec.KindNull {
		ka, err := parseKeyAttr(skVal)
		if err != nil {
			return nil, fmt.Errorf("tableSchema.sk: %w", err)
		}
		ts.SK = &ka
	}
	if gsiVal, ok := getField(obj, "gsis"); ok && gsiVal.Kind != batchcodec.KindNull {
		m, err := parseIndexMap(gsiVal, true)
		if err != nil {
			return nil, fmt.Errorf("tableSchema.gsis: %w", err)
		}
		ts.GSIs = m
	}
	if lsiVal, ok := getField(obj, "lsis"); ok && lsiVal.Kind != batchcodec.KindNull {
		m, err := parseIndexMap(lsiVal, false)
		if err != nil {
			return nil, fmt.Errorf("tableSchema.lsis: %w", err)
		}
		ts.LSIs = m
	}
	return ts, nil
}

func parseKeyAttr(v batchcodec.Value) (ddbcore.KeyAttr, error) {
	obj, err := materializeObject(v)
	if err != nil {
		return ddbcore.KeyAttr{}, err
	}
	return ddbcore.KeyAttr{
		Name: getStringField(obj, "name"),
		Type: getStringField(obj, "type"),
	}, nil
}

func parseIndexMap(v batchcodec.Value, isGSI bool) (map[string]ddbcore.IndexSchema, error) {
	obj, err := materializeObject(v)
	if err != nil {
		return nil, err
	}
	out := make(map[string]ddbcore.IndexSchema, len(obj.Object))
	for _, f := range obj.Object {
		idxObj, err := materializeObject(f.Value)
		if err != nil {
			return nil, err
		}
		idx := ddbcore.IndexSchema{
			Name:             getStringField(idxObj, "name"),
			IsGSI:            isGSI,
			ProjectionType:   getStringField(idxObj, "projectionType"),
			NonKeyAttributes: getStringSliceField(idxObj, "nonKeyAttributes"),
		}
		if idx.Name == "" {
			idx.Name = f.Key
		}
		if pkVal, ok := getField(idxObj, "pk"); ok {
			idx.PK, err = parseKeyAttr(pkVal)
			if err != nil {
				return nil, err
			}
		}
		if skVal, ok := getField(idxObj, "sk"); ok && skVal.Kind != batchcodec.KindNull {
			ka, err := parseKeyAttr(skVal)
			if err != nil {
				return nil, err
			}
			idx.SK = &ka
		}
		out[f.Key] = idx
	}
	return out, nil
}

func extractPolicyJSON(obj batchcodec.Value) (string, error) {
	v, ok := getField(obj, "policy", "policyJSON", "filterPolicy")
	if !ok || v.Kind == batchcodec.KindNull {
		return "", nil
	}
	switch v.Kind {
	case batchcodec.KindString:
		return v.Str, nil
	case batchcodec.KindRawJSON:
		return string(v.Bytes), nil
	case batchcodec.KindObject:
		b, err := batchcodec.EncodeJSONValue(v)
		if err != nil {
			return "", err
		}
		return string(b), nil
	default:
		return "", fmt.Errorf("policy must be string, raw JSON, or object, got %s", v.Kind)
	}
}

func extractBodyString(obj batchcodec.Value) string {
	v, ok := getField(obj, "body", "messageBody")
	if !ok || v.Kind == batchcodec.KindNull {
		return ""
	}
	switch v.Kind {
	case batchcodec.KindString:
		return v.Str
	case batchcodec.KindRawJSON, batchcodec.KindBytes:
		return string(v.Bytes)
	case batchcodec.KindObject, batchcodec.KindArray:
		b, err := batchcodec.EncodeJSONValue(v)
		if err == nil {
			return string(b)
		}
	}
	return ""
}

func extractSNSAttributes(obj batchcodec.Value) map[string]snscore.MessageAttribute {
	v, ok := getField(obj, "attributes", "messageAttributes")
	if !ok || v.Kind == batchcodec.KindNull {
		return nil
	}
	mat, err := materializeObject(v)
	if err != nil {
		return nil
	}
	out := make(map[string]snscore.MessageAttribute, len(mat.Object))
	for _, f := range mat.Object {
		av := f.Value
		if av.Kind == batchcodec.KindRawJSON {
			if dec, err := batchcodec.DecodeJSONValue(av.Bytes); err == nil {
				av = dec
			}
		}
		switch av.Kind {
		case batchcodec.KindObject:
			var ma snscore.MessageAttribute
			ma.DataType = getStringField(av, "DataType", "dataType", "Type", "type")
			if sv, ok := getField(av, "StringValue", "stringValue", "Value", "value"); ok {
				switch sv.Kind {
				case batchcodec.KindString:
					ma.StringValue = sv.Str
				case batchcodec.KindInt64:
					ma.StringValue = strconv.FormatInt(sv.Int64, 10)
				case batchcodec.KindUint64:
					ma.StringValue = strconv.FormatUint(sv.Uint64, 10)
				case batchcodec.KindFloat64:
					ma.StringValue = strconv.FormatFloat(sv.Float64, 'g', -1, 64)
				case batchcodec.KindBool:
					ma.StringValue = strconv.FormatBool(sv.Bool)
				case batchcodec.KindRawJSON:
					ma.StringValue = string(sv.Bytes)
				}
			}
			if bv, ok := getField(av, "BinaryValue", "binaryValue"); ok && bv.Kind == batchcodec.KindBytes {
				ma.BinaryValue = bv.Bytes
			}
			if ma.DataType == "" {
				ma.DataType = "String"
			}
			out[f.Key] = ma
		case batchcodec.KindString:
			out[f.Key] = snscore.MessageAttribute{DataType: "String", StringValue: av.Str}
		case batchcodec.KindInt64:
			out[f.Key] = snscore.MessageAttribute{DataType: "Number", StringValue: strconv.FormatInt(av.Int64, 10)}
		case batchcodec.KindUint64:
			out[f.Key] = snscore.MessageAttribute{DataType: "Number", StringValue: strconv.FormatUint(av.Uint64, 10)}
		case batchcodec.KindFloat64:
			out[f.Key] = snscore.MessageAttribute{DataType: "Number", StringValue: strconv.FormatFloat(av.Float64, 'g', -1, 64)}
		case batchcodec.KindBool:
			out[f.Key] = snscore.MessageAttribute{DataType: "String", StringValue: strconv.FormatBool(av.Bool)}
		}
	}
	return out
}

func extractSBRuleMeta(obj batchcodec.Value, expr, action string) (sbcore.RuleMeta, bool, error) {
	var rule sbcore.RuleMeta
	hasRule := false

	if rv, ok := getField(obj, "rule"); ok && rv.Kind != batchcodec.KindNull {
		ruleObj, err := materializeObject(rv)
		if err != nil {
			return sbcore.RuleMeta{}, false, fmt.Errorf("rule: %w", err)
		}
		hasRule = true
		rule.Name = getStringField(ruleObj, "name")
		rule.FilterType = sbcore.RuleFilterType(getStringField(ruleObj, "filterType"))
		rule.SqlFilter = getStringField(ruleObj, "sqlExpression", "sqlFilter", "expr", "sql")
		rule.Action = getStringField(ruleObj, "action")
		if cfv, ok := getField(ruleObj, "correlationFilter", "correlation"); ok && cfv.Kind != batchcodec.KindNull {
			cf, err := sbcore.CorrelationFilterFromBatchValue(cfv)
			if err != nil {
				return sbcore.RuleMeta{}, false, err
			}
			rule.Correlation = cf
		}
	}

	if ft := getStringField(obj, "filterType"); ft != "" {
		hasRule = true
		rule.FilterType = sbcore.RuleFilterType(ft)
	}
	if cfv, ok := getField(obj, "correlationFilter", "correlation"); ok && cfv.Kind != batchcodec.KindNull {
		cf, err := sbcore.CorrelationFilterFromBatchValue(cfv)
		if err != nil {
			return sbcore.RuleMeta{}, false, err
		}
		hasRule = true
		rule.Correlation = cf
		if rule.FilterType == "" {
			rule.FilterType = sbcore.RuleFilterCorrelation
		}
	}
	if hasRule {
		if rule.SqlFilter == "" && expr != "" {
			rule.SqlFilter = expr
		}
		if rule.Action == "" && action != "" {
			rule.Action = action
		}
	}
	return rule, hasRule, nil
}
