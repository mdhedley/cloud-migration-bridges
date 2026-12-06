package ddb

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

// --- CRUD Operations ---

func (h *Handler) handleGetItem(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TableName                string            `json:"TableName"`
		Key                      WireItem          `json:"Key"`
		ProjectionExpression     string            `json:"ProjectionExpression"`
		ExpressionAttributeNames map[string]string `json:"ExpressionAttributeNames"`
		ConsistentRead           bool              `json:"ConsistentRead"`
		ReturnConsumedCapacity   string            `json:"ReturnConsumedCapacity"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	reqKey := wireItemToCore(req.Key)
	h.reportConsumedCapacityIfUnmapped(ctx, req.ReturnConsumedCapacity)
	ts, err := h.requireTable(req.TableName)
	if err != nil {
		return err
	}
	if err := h.checkConsistentRead(ctx, "GetItem", false, req.ConsistentRead); err != nil {
		return err
	}
	docID, err := DocIDForKey(ts, reqKey)
	if err != nil {
		return err
	}
	projPaths, err := ParseProjectionPaths(req.ProjectionExpression, req.ExpressionAttributeNames)
	if err != nil {
		return err
	}

	doc, err := h.timedGet(ctx, "GetItem", ts.Name, docID)
	if err != nil {
		if errors.Is(err, nosqlstore.ErrNotFound) {
			resp := map[string]any{}
			if cc := consumedCapacityMap(ts.Name, req.ReturnConsumedCapacity, 0.5); cc != nil {
				resp["ConsumedCapacity"] = cc
			}
			return writeResponse(w, cls, http.StatusOK, resp)
		}
		return err
	}

	item, err := DocumentFieldsToItem(doc.Fields, h.schemaMode)
	if err != nil {
		return err
	}
	if len(projPaths) > 0 {
		item = ApplyProjection(item, projPaths)
	}
	resp := map[string]any{"Item": item}
	if cc := consumedCapacityMap(ts.Name, req.ReturnConsumedCapacity, 0.5); cc != nil {
		resp["ConsumedCapacity"] = cc
	}
	return writeResponse(w, cls, http.StatusOK, resp)
}

func (h *Handler) handlePutItem(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TableName                           string            `json:"TableName"`
		Item                                WireItem          `json:"Item"`
		ConditionExpression                 string            `json:"ConditionExpression"`
		ExpressionAttributeNames            map[string]string `json:"ExpressionAttributeNames"`
		ExpressionAttributeValues           WireItem          `json:"ExpressionAttributeValues"`
		ReturnValues                        string            `json:"ReturnValues"`
		ReturnValuesOnConditionCheckFailure string            `json:"ReturnValuesOnConditionCheckFailure"`
		ReturnConsumedCapacity              string            `json:"ReturnConsumedCapacity"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	reqItem := wireItemToCore(req.Item)
	reqValues := wireItemToCore(req.ExpressionAttributeValues)
	h.reportConsumedCapacityIfUnmapped(ctx, req.ReturnConsumedCapacity)
	ts, err := h.requireTable(req.TableName)
	if err != nil {
		return err
	}
	item, err := ValidateAndNormalizeItem(reqItem)
	if err != nil {
		return err
	}
	if h.strictItemLimit && CalculateItemSizeBytes(item) > MaxDynamoDBItemBytes {
		return validationErr("Item size has exceeded the maximum allowed size of 409600 bytes")
	}
	docID, err := DocIDForKey(ts, item)
	if err != nil {
		return err
	}
	condNode, err := ParseConditionExpression(req.ConditionExpression, req.ExpressionAttributeNames, reqValues)
	if err != nil {
		return err
	}
	if err := ValidateExpressionAliases(req.ExpressionAttributeNames, reqValues, req.ConditionExpression); err != nil {
		return err
	}
	fields, err := ItemToDocumentFields(item, h.schemaMode)
	if err != nil {
		return err
	}
	expireAt := extractTTL(ts, item)

	var oldItem Item
	err = h.timedRunTx(ctx, "PutItem", func(tctx context.Context, tx nosqlstore.Tx) error {
		existingDoc, gerr := tx.Get(tctx, ts.Name, docID)
		if gerr != nil && !errors.Is(gerr, nosqlstore.ErrNotFound) {
			return gerr
		}
		if existingDoc != nil {
			var derr error
			oldItem, derr = DocumentFieldsToItem(existingDoc.Fields, h.schemaMode)
			if derr != nil {
				return derr
			}
		}
		if condNode != nil {
			ok, cerr := condNode.Eval(oldItem)
			if cerr != nil {
				return cerr
			}
			if !ok {
				de := &errmap.DomainError{
					Kind:       errmap.KindConditionalCheckFailed,
					Code:       "ConditionalCheckFailedException",
					HTTPStatus: http.StatusBadRequest,
					Message:    "The conditional request failed",
				}
				if strings.EqualFold(req.ReturnValuesOnConditionCheckFailure, "ALL_OLD") && oldItem != nil {
					de.Item = ItemToWireMap(oldItem)
				}
				return de
			}
		}
		if err := tx.Set(tctx, &nosqlstore.Document{
			Collection: ts.Name,
			ID:         docID,
			Fields:     fields,
			ExpireAt:   expireAt,
		}, nosqlstore.Precondition{}); err != nil {
			return err
		}
		if !h.isNonTransactionalBackend() {
			return syncIndexesInTx(tctx, tx, ts, docID, oldItem, item, h.schemaMode, expireAt)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if h.isNonTransactionalBackend() {
		h.syncIndexesBestEffort(ctx, ts, docID, oldItem, item, expireAt)
	}

	resp := map[string]any{}
	if strings.EqualFold(req.ReturnValues, "ALL_OLD") && oldItem != nil {
		resp["Attributes"] = oldItem
	}
	if cc := consumedCapacityMap(ts.Name, req.ReturnConsumedCapacity, 1.0); cc != nil {
		resp["ConsumedCapacity"] = cc
	}
	return writeResponse(w, cls, http.StatusOK, resp)
}

type attributeValueUpdate struct {
	Value  *WireAttributeValue `json:"Value"`
	Action string              `json:"Action"`
}

func translateAttributeUpdatesToExpression(
	updates map[string]attributeValueUpdate,
	names map[string]string,
	values map[string]AttributeValue,
) (string, map[string]string, map[string]AttributeValue, error) {
	augNames := make(map[string]string, len(names)+len(updates))
	for k, v := range names {
		augNames[k] = v
	}
	augValues := make(map[string]AttributeValue, len(values)+len(updates))
	for k, v := range values {
		augValues[k] = v
	}

	keys := make([]string, 0, len(updates))
	for k := range updates {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var (
		setClauses    []string
		removeClauses []string
		addClauses    []string
		deleteClauses []string
	)
	aliasIdx := 0
	nextNameAlias := func() string {
		for {
			cand := fmt.Sprintf("#__au_%d", aliasIdx)
			aliasIdx++
			if _, exists := augNames[cand]; !exists {
				return cand
			}
		}
	}
	valIdx := 0
	nextValAlias := func() string {
		for {
			cand := fmt.Sprintf(":__au_%d", valIdx)
			valIdx++
			if _, exists := augValues[cand]; !exists {
				return cand
			}
		}
	}

	for _, attrName := range keys {
		if attrName == "" {
			return "", nil, nil, validationErr("AttributeUpdates attribute name cannot be empty")
		}
		u := updates[attrName]
		action := strings.ToUpper(strings.TrimSpace(u.Action))
		if action == "" {
			action = "PUT"
		}
		nameAlias := nextNameAlias()
		augNames[nameAlias] = attrName

		switch action {
		case "PUT":
			if u.Value == nil {
				return "", nil, nil, validationErr(fmt.Sprintf("AttributeUpdates PUT for %q requires Value", attrName))
			}
			normAV, err := ValidateAndNormalize(u.Value.AttributeValue)
			if err != nil {
				return "", nil, nil, err
			}
			valAlias := nextValAlias()
			augValues[valAlias] = normAV
			setClauses = append(setClauses, fmt.Sprintf("%s = %s", nameAlias, valAlias))
		case "ADD":
			if u.Value == nil {
				return "", nil, nil, validationErr(fmt.Sprintf("AttributeUpdates ADD for %q requires Value", attrName))
			}
			normAV, err := ValidateAndNormalize(u.Value.AttributeValue)
			if err != nil {
				return "", nil, nil, err
			}
			valAlias := nextValAlias()
			augValues[valAlias] = normAV
			addClauses = append(addClauses, fmt.Sprintf("%s %s", nameAlias, valAlias))
		case "DELETE":
			if u.Value == nil {
				removeClauses = append(removeClauses, nameAlias)
			} else {
				normAV, err := ValidateAndNormalize(u.Value.AttributeValue)
				if err != nil {
					return "", nil, nil, err
				}
				valAlias := nextValAlias()
				augValues[valAlias] = normAV
				deleteClauses = append(deleteClauses, fmt.Sprintf("%s %s", nameAlias, valAlias))
			}
		default:
			return "", nil, nil, validationErr(fmt.Sprintf("Invalid AttributeUpdates action %q for attribute %q", u.Action, attrName))
		}
	}

	var sections []string
	if len(setClauses) > 0 {
		sections = append(sections, "SET "+strings.Join(setClauses, ", "))
	}
	if len(removeClauses) > 0 {
		sections = append(sections, "REMOVE "+strings.Join(removeClauses, ", "))
	}
	if len(addClauses) > 0 {
		sections = append(sections, "ADD "+strings.Join(addClauses, ", "))
	}
	if len(deleteClauses) > 0 {
		sections = append(sections, "DELETE "+strings.Join(deleteClauses, ", "))
	}
	return strings.Join(sections, " "), augNames, augValues, nil
}

func (h *Handler) handleUpdateItem(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TableName                           string                          `json:"TableName"`
		Key                                 WireItem                        `json:"Key"`
		UpdateExpression                    string                          `json:"UpdateExpression"`
		AttributeUpdates                    map[string]attributeValueUpdate `json:"AttributeUpdates"`
		ConditionExpression                 string                          `json:"ConditionExpression"`
		ExpressionAttributeNames            map[string]string               `json:"ExpressionAttributeNames"`
		ExpressionAttributeValues           WireItem                        `json:"ExpressionAttributeValues"`
		ReturnValues                        string                          `json:"ReturnValues"`
		ReturnValuesOnConditionCheckFailure string                          `json:"ReturnValuesOnConditionCheckFailure"`
		ReturnConsumedCapacity              string                          `json:"ReturnConsumedCapacity"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	reqKey := wireItemToCore(req.Key)
	reqValues := wireItemToCore(req.ExpressionAttributeValues)
	h.reportConsumedCapacityIfUnmapped(ctx, req.ReturnConsumedCapacity)
	ts, err := h.requireTable(req.TableName)
	if err != nil {
		return err
	}
	docID, err := DocIDForKey(ts, reqKey)
	if err != nil {
		return err
	}
	condNode, err := ParseConditionExpression(req.ConditionExpression, req.ExpressionAttributeNames, reqValues)
	if err != nil {
		return err
	}
	var updPlan *UpdatePlan
	if len(req.AttributeUpdates) > 0 {
		if strings.TrimSpace(req.UpdateExpression) != "" {
			return validationErr("Cannot specify both UpdateExpression and AttributeUpdates")
		}
		if err := ValidateExpressionAliases(req.ExpressionAttributeNames, reqValues, req.ConditionExpression); err != nil {
			return err
		}
		updExpr, updNames, updValues, cerr := translateAttributeUpdatesToExpression(req.AttributeUpdates, req.ExpressionAttributeNames, reqValues)
		if cerr != nil {
			return cerr
		}
		updPlan, err = ParseUpdateExpression(updExpr, updNames, updValues)
		if err != nil {
			return err
		}
	} else {
		updPlan, err = ParseUpdateExpression(req.UpdateExpression, req.ExpressionAttributeNames, reqValues)
		if err != nil {
			return err
		}
		if err := ValidateExpressionAliases(req.ExpressionAttributeNames, reqValues, req.ConditionExpression, req.UpdateExpression); err != nil {
			return err
		}
	}

	var oldItem, newItem Item
	var updatedTop map[string]struct{}

	err = h.timedRunTx(ctx, "UpdateItem", func(tctx context.Context, tx nosqlstore.Tx) error {
		existingDoc, gerr := tx.Get(tctx, ts.Name, docID)
		if gerr != nil && !errors.Is(gerr, nosqlstore.ErrNotFound) {
			return gerr
		}
		if existingDoc != nil {
			var derr error
			oldItem, derr = DocumentFieldsToItem(existingDoc.Fields, h.schemaMode)
			if derr != nil {
				return derr
			}
		}
		if condNode != nil {
			ok, cerr := condNode.Eval(oldItem)
			if cerr != nil {
				return cerr
			}
			if !ok {
				de := &errmap.DomainError{
					Kind:       errmap.KindConditionalCheckFailed,
					Code:       "ConditionalCheckFailedException",
					HTTPStatus: http.StatusBadRequest,
					Message:    "The conditional request failed",
				}
				if strings.EqualFold(req.ReturnValuesOnConditionCheckFailure, "ALL_OLD") && oldItem != nil {
					de.Item = ItemToWireMap(oldItem)
				}
				return de
			}
		}

		base := CloneItem(oldItem)
		if base == nil {
			base = CloneItem(reqKey)
		}
		newItem, updatedTop, err = ApplyUpdate(base, updPlan)
		if err != nil {
			return err
		}
		if h.strictItemLimit && CalculateItemSizeBytes(newItem) > MaxDynamoDBItemBytes {
			return validationErr("Item size has exceeded the maximum allowed size of 409600 bytes")
		}
		fields, err := ItemToDocumentFields(newItem, h.schemaMode)
		if err != nil {
			return err
		}
		if existingDoc != nil && h.schemaMode == codec.SchemaModeBilingualNative {
			PreserveNativeTimeFields(existingDoc.Fields, fields)
		}
		expireAt := extractTTL(ts, newItem)
		if err := tx.Set(tctx, &nosqlstore.Document{
			Collection: ts.Name,
			ID:         docID,
			Fields:     fields,
			ExpireAt:   expireAt,
		}, nosqlstore.Precondition{}); err != nil {
			return err
		}
		if !h.isNonTransactionalBackend() {
			return syncIndexesInTx(tctx, tx, ts, docID, oldItem, newItem, h.schemaMode, expireAt)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if h.isNonTransactionalBackend() {
		h.syncIndexesBestEffort(ctx, ts, docID, oldItem, newItem, extractTTL(ts, newItem))
	}

	resp := map[string]any{}
	switch strings.ToUpper(req.ReturnValues) {
	case "ALL_OLD":
		if oldItem != nil {
			resp["Attributes"] = oldItem
		}
	case "ALL_NEW":
		resp["Attributes"] = newItem
	case "UPDATED_OLD":
		if oldItem != nil {
			sub := make(Item)
			for k := range updatedTop {
				if v, ok := oldItem[k]; ok {
					sub[k] = v
				}
			}
			if len(sub) > 0 {
				resp["Attributes"] = sub
			}
		}
	case "UPDATED_NEW":
		sub := make(Item)
		for k := range updatedTop {
			if v, ok := newItem[k]; ok {
				sub[k] = v
			}
		}
		if len(sub) > 0 {
			resp["Attributes"] = sub
		}
	}
	if cc := consumedCapacityMap(ts.Name, req.ReturnConsumedCapacity, 1.0); cc != nil {
		resp["ConsumedCapacity"] = cc
	}
	return writeResponse(w, cls, http.StatusOK, resp)
}

func (h *Handler) handleDeleteItem(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TableName                           string            `json:"TableName"`
		Key                                 WireItem          `json:"Key"`
		ConditionExpression                 string            `json:"ConditionExpression"`
		ExpressionAttributeNames            map[string]string `json:"ExpressionAttributeNames"`
		ExpressionAttributeValues           WireItem          `json:"ExpressionAttributeValues"`
		ReturnValues                        string            `json:"ReturnValues"`
		ReturnValuesOnConditionCheckFailure string            `json:"ReturnValuesOnConditionCheckFailure"`
		ReturnConsumedCapacity              string            `json:"ReturnConsumedCapacity"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	reqKey := wireItemToCore(req.Key)
	reqValues := wireItemToCore(req.ExpressionAttributeValues)
	h.reportConsumedCapacityIfUnmapped(ctx, req.ReturnConsumedCapacity)
	ts, err := h.requireTable(req.TableName)
	if err != nil {
		return err
	}
	docID, err := DocIDForKey(ts, reqKey)
	if err != nil {
		return err
	}
	condNode, err := ParseConditionExpression(req.ConditionExpression, req.ExpressionAttributeNames, reqValues)
	if err != nil {
		return err
	}
	if err := ValidateExpressionAliases(req.ExpressionAttributeNames, reqValues, req.ConditionExpression); err != nil {
		return err
	}

	var oldItem Item
	err = h.timedRunTx(ctx, "DeleteItem", func(tctx context.Context, tx nosqlstore.Tx) error {
		existingDoc, gerr := tx.Get(tctx, ts.Name, docID)
		if gerr != nil && !errors.Is(gerr, nosqlstore.ErrNotFound) {
			return gerr
		}
		if existingDoc != nil {
			var derr error
			oldItem, derr = DocumentFieldsToItem(existingDoc.Fields, h.schemaMode)
			if derr != nil {
				return derr
			}
		}
		if condNode != nil {
			ok, cerr := condNode.Eval(oldItem)
			if cerr != nil {
				return cerr
			}
			if !ok {
				de := &errmap.DomainError{
					Kind:       errmap.KindConditionalCheckFailed,
					Code:       "ConditionalCheckFailedException",
					HTTPStatus: http.StatusBadRequest,
					Message:    "The conditional request failed",
				}
				if strings.EqualFold(req.ReturnValuesOnConditionCheckFailure, "ALL_OLD") && oldItem != nil {
					de.Item = ItemToWireMap(oldItem)
				}
				return de
			}
		}
		if existingDoc == nil {
			return nil
		}
		if err := tx.Delete(tctx, ts.Name, docID, nosqlstore.Precondition{}); err != nil {
			return err
		}
		if !h.isNonTransactionalBackend() {
			return syncIndexesInTx(tctx, tx, ts, docID, oldItem, nil, h.schemaMode, nil)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if h.isNonTransactionalBackend() && oldItem != nil {
		h.syncIndexesBestEffort(ctx, ts, docID, oldItem, nil, nil)
	}

	resp := map[string]any{}
	if strings.EqualFold(req.ReturnValues, "ALL_OLD") && oldItem != nil {
		resp["Attributes"] = oldItem
	}
	if cc := consumedCapacityMap(ts.Name, req.ReturnConsumedCapacity, 1.0); cc != nil {
		resp["ConsumedCapacity"] = cc
	}
	return writeResponse(w, cls, http.StatusOK, resp)
}
