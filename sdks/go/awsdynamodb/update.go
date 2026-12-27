package awsdynamodb

import (
	"context"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/ddbcore"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
)

func decodeExistingFields(fields map[string]any) (Item, error) {
	if fields == nil {
		return nil, nil
	}
	return DocumentFieldsToItem(fields)
}

func evalConditionCheck(condNode ddbcore.CondNode, oldIt Item, rvOnFail string) error {
	if condNode == nil {
		return nil
	}
	ok, err := condNode.Eval(oldIt)
	if err != nil {
		return toBridgeValidationErr(err)
	}
	if !ok {
		be := &BridgeError{
			Code:        "ConditionalCheckFailedException",
			Message:     "The conditional request failed",
			HTTPStatus:  400,
			Sentinel:    ErrConditionalCheckFailed,
			ErrorOrigin: coretypes.OriginBridgeValidation,
		}
		if rvOnFail == "ALL_OLD" && oldIt != nil {
			be.Item = oldIt
		}
		return be
	}
	return nil
}

func validateReturnValuesOnConditionCheckFailure(rv string) (string, error) {
	upper := strings.ToUpper(strings.TrimSpace(rv))
	switch upper {
	case "", "NONE", "ALL_OLD":
		return upper, nil
	default:
		return "", validationErr("Invalid ReturnValuesOnConditionCheckFailure: " + rv)
	}
}

func validateNoKeyMutation(updPlan *ddbcore.UpdatePlan, ts ddbcore.TableSchema, hasSchema bool, key Item) error {
	if updPlan == nil {
		return nil
	}
	isKey := func(attr string) bool {
		if hasSchema {
			return attr == ts.PK.Name || (ts.SK != nil && attr == ts.SK.Name)
		}
		_, ok := key[attr]
		return ok
	}
	checkPath := func(path ddbcore.DocPath) error {
		if len(path) > 0 && isKey(path[0].Attr) {
			return validationErr("Cannot update primary key attribute: " + path[0].Attr)
		}
		return nil
	}
	for _, sa := range updPlan.Sets {
		if err := checkPath(sa.Path); err != nil {
			return err
		}
	}
	for _, rp := range updPlan.Removes {
		if err := checkPath(rp); err != nil {
			return err
		}
	}
	for _, aa := range updPlan.Adds {
		if err := checkPath(aa.Path); err != nil {
			return err
		}
	}
	for _, da := range updPlan.Deletes {
		if err := checkPath(da.Path); err != nil {
			return err
		}
	}
	return nil
}

func validateReturnValues(rv string, allowUpdated bool) (string, error) {
	upper := strings.ToUpper(strings.TrimSpace(rv))
	switch upper {
	case "", "NONE", "ALL_OLD":
		return upper, nil
	case "ALL_NEW", "UPDATED_OLD", "UPDATED_NEW":
		if !allowUpdated {
			return "", validationErr("Unsupported ReturnValues for operation: " + rv)
		}
		return upper, nil
	default:
		return "", validationErr("Invalid ReturnValues: " + rv)
	}
}

func selectUpdateReturnAttributes(rv string, oldItem, newItem Item, updatedTop map[string]struct{}) Item {
	switch rv {
	case "ALL_OLD":
		if oldItem == nil {
			return nil
		}
		return ddbcore.CloneItem(oldItem)
	case "ALL_NEW":
		return ddbcore.CloneItem(newItem)
	case "UPDATED_OLD":
		return subsetUpdatedAttrs(oldItem, updatedTop)
	case "UPDATED_NEW":
		return subsetUpdatedAttrs(newItem, updatedTop)
	default:
		return nil
	}
}

func subsetUpdatedAttrs(src Item, updatedTop map[string]struct{}) Item {
	if len(src) == 0 || len(updatedTop) == 0 {
		return nil
	}
	sub := make(Item, len(updatedTop))
	for k := range updatedTop {
		if v, ok := src[k]; ok {
			sub[k] = ddbcore.CloneAV(v)
		}
	}
	if len(sub) == 0 {
		return nil
	}
	return sub
}

func syncIndexesInTx(
	ctx context.Context,
	tx TxBackend,
	ts ddbcore.TableSchema,
	baseDocID string,
	oldItem, newItem Item,
	mode core.SchemaMode,
	strictLimit bool,
) error {
	indexes := ddbcore.AllTableIndexes(ts)
	if len(indexes) == 0 {
		return nil
	}
	for _, idx := range indexes {
		coll := ddbcore.IndexCollectionName(ts.Name, idx.Name)
		oldID, hasOld, err := ddbcore.IndexDocID(ts, idx, oldItem, baseDocID)
		if err != nil {
			return toBridgeValidationErr(err)
		}
		newID, hasNew, err := ddbcore.IndexDocID(ts, idx, newItem, baseDocID)
		if err != nil {
			return toBridgeValidationErr(err)
		}
		if hasOld && (!hasNew || oldID != newID) {
			if err := tx.Delete(ctx, coll, oldID); err != nil {
				return err
			}
		}
		if hasNew {
			projItem := ddbcore.ProjectIndexItem(ts, idx, newItem)
			fields, err := ItemToDocumentFields(projItem, mode, strictLimit)
			if err != nil {
				return err
			}
			if err := tx.Set(ctx, coll, newID, fields); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *Client) resolveDocIDForItemOrKey(tableName string, explicit *ddbcore.TableSchema, itemOrKey Item, isFullItem bool) (ddbcore.TableSchema, bool, string, error) {
	if explicit != nil {
		ts := *explicit
		if ts.Name == "" {
			ts.Name = tableName
		}
		id, err := ddbcore.DocIDForKey(ts, itemOrKey)
		return ts, true, id, toBridgeValidationErr(err)
	}
	if ts, ok := c.lookupTableSchema(tableName); ok {
		id, err := ddbcore.DocIDForKey(ts, itemOrKey)
		return ts, true, id, toBridgeValidationErr(err)
	}
	key := itemOrKey
	if isFullItem {
		key = extractKey(itemOrKey)
	}
	id, err := docIDForKey(key)
	if err != nil {
		return ddbcore.TableSchema{}, false, "", err
	}
	return ddbcore.TableSchema{Name: tableName}, false, id, nil
}

func parseOptionalCondition(expr string, names map[string]string, vals map[string]AttributeValue) (ddbcore.CondNode, error) {
	if expr == "" && len(names) == 0 && len(vals) == 0 {
		return nil, nil
	}
	condNode, err := ddbcore.ParseConditionExpression(expr, names, vals)
	if err != nil {
		return nil, toBridgeValidationErr(err)
	}
	if err := ddbcore.ValidateExpressionAliases(names, vals, expr); err != nil {
		return nil, toBridgeValidationErr(err)
	}
	return condNode, nil
}

func (c *Client) runConditionalMutation(
	ctx context.Context,
	opName string,
	tableName string,
	explicitSchema *ddbcore.TableSchema,
	itemOrKey Item,
	isFullItem bool,
	condExpr string,
	names map[string]string,
	vals map[string]AttributeValue,
	returnValues string,
	returnValuesOnConditionCheckFailure string,
	fields map[string]any,
) (Item, error) {
	if strings.TrimSpace(tableName) == "" {
		return nil, validationErr("TableName is required")
	}
	rv, err := validateReturnValues(returnValues, false)
	if err != nil {
		return nil, err
	}
	rvOnFail, err := validateReturnValuesOnConditionCheckFailure(returnValuesOnConditionCheckFailure)
	if err != nil {
		return nil, err
	}
	condNode, err := parseOptionalCondition(condExpr, names, vals)
	if err != nil {
		return nil, err
	}
	ctx = c.withAuditOutgoingContext(ctx, opName, tableName)
	ts, hasSchema, id, err := c.resolveDocIDForItemOrKey(tableName, explicitSchema, itemOrKey, isFullItem)
	if err != nil {
		return nil, err
	}
	hasIndexes := hasSchema && (len(ts.GSIs) > 0 || len(ts.LSIs) > 0)
	if condNode == nil && rv == "" && !hasIndexes {
		if fields != nil {
			return nil, c.backend.Set(ctx, tableName, id, fields)
		}
		return nil, c.backend.Delete(ctx, tableName, id)
	}

	var oldIt Item
	err = c.runTx(ctx, func(tctx context.Context, tx TxBackend) error {
		existing, gerr := tx.Get(tctx, tableName, id)
		if gerr != nil {
			return gerr
		}
		var derr error
		oldIt, derr = decodeExistingFields(existing)
		if derr != nil {
			return derr
		}
		if cerr := evalConditionCheck(condNode, oldIt, rvOnFail); cerr != nil {
			return cerr
		}
		if fields != nil {
			if serr := tx.Set(tctx, tableName, id, fields); serr != nil {
				return serr
			}
			if hasIndexes {
				return syncIndexesInTx(tctx, tx, ts, id, oldIt, itemOrKey, c.SchemaMode(), c.strictItemLimit)
			}
			return nil
		}
		if existing == nil {
			return nil
		}
		if derr := tx.Delete(tctx, tableName, id); derr != nil {
			return derr
		}
		if hasIndexes {
			return syncIndexesInTx(tctx, tx, ts, id, oldIt, nil, c.SchemaMode(), c.strictItemLimit)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if rv == "ALL_OLD" && oldIt != nil {
		return oldIt, nil
	}
	return nil, nil
}

func (c *Client) putItemInternal(ctx context.Context, in PutItemInput) (*PutItemOutput, error) {
	if len(in.Item) == 0 {
		return nil, validationErr("Item cannot be empty")
	}
	fields, err := ItemToDocumentFields(in.Item, c.SchemaMode(), c.strictItemLimit)
	if err != nil {
		return nil, err
	}
	attrs, err := c.runConditionalMutation(
		ctx, "PutItem", in.TableName, in.TableSchema, in.Item, true,
		in.ConditionExpression, in.ExpressionAttributeNames, in.ExpressionAttributeValues,
		in.ReturnValues, in.ReturnValuesOnConditionCheckFailure, fields,
	)
	if err != nil {
		return nil, err
	}
	return &PutItemOutput{Attributes: attrs}, nil
}

func (c *Client) deleteItemInternal(ctx context.Context, in DeleteItemInput) (*DeleteItemOutput, error) {
	attrs, err := c.runConditionalMutation(
		ctx, "DeleteItem", in.TableName, in.TableSchema, in.Key, false,
		in.ConditionExpression, in.ExpressionAttributeNames, in.ExpressionAttributeValues,
		in.ReturnValues, in.ReturnValuesOnConditionCheckFailure, nil,
	)
	if err != nil {
		return nil, err
	}
	return &DeleteItemOutput{Attributes: attrs}, nil
}

func (c *Client) applyUpdateItem(ctx context.Context, in UpdateItemInput) (*UpdateItemOutput, error) {
	if strings.TrimSpace(in.TableName) == "" {
		return nil, validationErr("TableName is required")
	}
	if len(in.Key) == 0 {
		return nil, validationErr("Key cannot be empty")
	}
	rv, err := validateReturnValues(in.ReturnValues, true)
	if err != nil {
		return nil, err
	}
	rvOnFail, err := validateReturnValuesOnConditionCheckFailure(in.ReturnValuesOnConditionCheckFailure)
	if err != nil {
		return nil, err
	}

	condNode, err := ddbcore.ParseConditionExpression(in.ConditionExpression, in.ExpressionAttributeNames, in.ExpressionAttributeValues)
	if err != nil {
		return nil, toBridgeValidationErr(err)
	}
	updPlan, err := ddbcore.ParseUpdateExpression(in.UpdateExpression, in.ExpressionAttributeNames, in.ExpressionAttributeValues)
	if err != nil {
		return nil, toBridgeValidationErr(err)
	}
	if err := ddbcore.ValidateExpressionAliases(in.ExpressionAttributeNames, in.ExpressionAttributeValues, in.ConditionExpression, in.UpdateExpression); err != nil {
		return nil, toBridgeValidationErr(err)
	}

	ctx = c.withAuditOutgoingContext(ctx, "UpdateItem", in.TableName)
	ts, hasSchema, id, err := c.resolveDocIDForItemOrKey(in.TableName, in.TableSchema, in.Key, false)
	if err != nil {
		return nil, err
	}
	if err := validateNoKeyMutation(updPlan, ts, hasSchema, in.Key); err != nil {
		return nil, err
	}
	hasIndexes := hasSchema && (len(ts.GSIs) > 0 || len(ts.LSIs) > 0)

	var oldItem, newItem Item
	var updatedTop map[string]struct{}

	err = c.runTx(ctx, func(tctx context.Context, tx TxBackend) error {
		existing, gerr := tx.Get(tctx, in.TableName, id)
		if gerr != nil {
			return gerr
		}
		var derr error
		oldItem, derr = decodeExistingFields(existing)
		if derr != nil {
			return derr
		}
		if cerr := evalConditionCheck(condNode, oldItem, rvOnFail); cerr != nil {
			return cerr
		}

		base := ddbcore.CloneItem(oldItem)
		if base == nil {
			base = ddbcore.CloneItem(in.Key)
		}
		var aerr error
		newItem, updatedTop, aerr = ddbcore.ApplyUpdate(base, updPlan)
		if aerr != nil {
			return toBridgeValidationErr(aerr)
		}
		newItem, aerr = ddbcore.ValidateAndNormalizeItem(newItem)
		if aerr != nil {
			return toBridgeValidationErr(aerr)
		}
		fields, ferr := ItemToDocumentFields(newItem, c.SchemaMode(), c.strictItemLimit)
		if ferr != nil {
			return ferr
		}
		if existing != nil && c.SchemaMode() == core.BilingualNative {
			ddbcore.PreserveNativeTimeFields(existing, fields)
		}
		if serr := tx.Set(tctx, in.TableName, id, fields); serr != nil {
			return serr
		}
		if hasIndexes {
			return syncIndexesInTx(tctx, tx, ts, id, oldItem, newItem, c.SchemaMode(), c.strictItemLimit)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	return &UpdateItemOutput{
		Attributes: selectUpdateReturnAttributes(rv, oldItem, newItem, updatedTop),
	}, nil
}
