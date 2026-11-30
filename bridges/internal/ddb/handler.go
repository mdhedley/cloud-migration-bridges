package ddb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mdhedley/gcp-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/protocol"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/semantics"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

const (
	txTokenCollection = "_ddb_tx_tokens"
	txTokenTTL        = 10 * time.Minute
)

// Config configures the DynamoDB HTTP handler.
type Config struct {
	BridgeName         string
	TerraformModule    string
	SchemaMode         codec.SchemaMode
	BackendProfile     string
	StrictItemLimit    bool
	AdvertisedEndpoint string
	Metrics            *telemetry.Metrics
	Semantics          *semantics.Evaluator
}

// Handler translates DynamoDB JSON 1.0, Smithy rpc-v2-cbor, and DynamoDBStreams
// requests onto nosqlstore.Store.
type Handler struct {
	store           nosqlstore.Store
	catalog         *Catalog
	bridgeName      string
	terraformModule string
	schemaMode      codec.SchemaMode
	backendProfile  string
	strictItemLimit bool
	advertisedHost  string
	metrics         *telemetry.Metrics
	semantics       *semantics.Evaluator
}

// NewHandler constructs a DynamoDB Handler.
func NewHandler(store nosqlstore.Store, catalog *Catalog, cfg Config) *Handler {
	if catalog == nil {
		catalog = NewDefaultCatalog()
	}
	if cfg.BridgeName == "" {
		cfg.BridgeName = "aws-dynamodb"
	}
	if cfg.TerraformModule == "" {
		cfg.TerraformModule = "//terraform/modules/aws-dynamodb"
	}
	if cfg.SchemaMode == "" {
		cfg.SchemaMode = codec.SchemaModeBilingualNative
	}
	backendProfile := strings.TrimSpace(cfg.BackendProfile)
	if backendProfile == "" {
		backendProfile = strings.TrimSpace(os.Getenv("BACKEND_PROFILE"))
	}
	return &Handler{
		store:           store,
		catalog:         catalog,
		bridgeName:      cfg.BridgeName,
		terraformModule: cfg.TerraformModule,
		schemaMode:      cfg.SchemaMode,
		backendProfile:  backendProfile,
		strictItemLimit: cfg.StrictItemLimit,
		advertisedHost:  strings.TrimSpace(cfg.AdvertisedEndpoint),
		metrics:         cfg.Metrics,
		semantics:       cfg.Semantics,
	}
}

// StrictItemLimitFromEnv reads STRICT_DDB_ITEM_LIMIT (defaults to true per E2E-T3-26).
func StrictItemLimitFromEnv() bool {
	raw := strings.TrimSpace(os.Getenv("STRICT_DDB_ITEM_LIMIT"))
	if raw == "" {
		return true
	}
	b, err := strconv.ParseBool(raw)
	if err != nil {
		return true
	}
	return b
}

// Catalog returns the table schema catalog.
func (h *Handler) Catalog() *Catalog {
	return h.catalog
}

// OperationClassifier implements bridgecore.OperationClassifier for cpguard.
func (h *Handler) OperationClassifier(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
	if cls.Service != "dynamodb" && cls.Service != "dynamodbstreams" {
		return cpguard.EvalRequest{}, false
	}
	op := cls.Operation
	switch op {
	case "CreateTable", "UpdateTable", "UpdateTimeToLive", "TagResource":
		table := peekTableName(r, cls)
		return cpguard.EvalRequest{
			Class:     cpguard.ClassControlWrite,
			Operation: op,
			Resource:  table,
			Checker:   h.catalog.Exists,
		}, true
	case "DeleteTable", "UntagResource":
		table := peekTableName(r, cls)
		return cpguard.EvalRequest{
			Class:     cpguard.ClassControlDestructive,
			Operation: op,
			Resource:  table,
		}, true
	case "DescribeTable", "ListTables", "DescribeTimeToLive", "DescribeLimits", "DescribeEndpoints", "ListTagsOfResource",
		"ListStreams", "DescribeStream", "GetShardIterator":
		return cpguard.EvalRequest{
			Class:     cpguard.ClassControlRead,
			Operation: op,
		}, true
	default:
		return cpguard.EvalRequest{
			Class:     cpguard.ClassData,
			Operation: op,
		}, true
	}
}

// AuditTargetExtractor extracts resource, rawKey (for salted keyHash), category, and GCP target.
func (h *Handler) AuditTargetExtractor(r *http.Request, cls protocol.Classification) audit.TargetInfo {
	op := cls.Operation
	cat := audit.CategoryDataRead
	switch op {
	case "PutItem", "UpdateItem", "DeleteItem", "BatchWriteItem", "TransactWriteItems", "ExecuteTransaction":
		cat = audit.CategoryDataWrite
	case "CreateTable", "UpdateTable", "DeleteTable", "UpdateTimeToLive", "TagResource", "UntagResource":
		cat = audit.CategoryAdminWrite
	case "DescribeTable", "ListTables", "DescribeTimeToLive", "DescribeLimits", "DescribeEndpoints", "ListTagsOfResource",
		"ListStreams", "DescribeStream", "GetShardIterator":
		cat = audit.CategoryAdminRead
	}
	table, rawKey := peekTableAndRawKey(r, cls)
	if op == "ExecuteStatement" {
		if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(peekStatement(r, cls))), "SELECT") {
			cat = audit.CategoryDataRead
		} else {
			cat = audit.CategoryDataWrite
		}
	}
	return audit.TargetInfo{
		Resource:    table,
		RawKey:      rawKey,
		GCPService:  h.store.BackendName(),
		GCPResource: table,
		Category:    cat,
	}
}

// HandleError implements bridgecore.ErrorHandler.
func (h *Handler) HandleError(w http.ResponseWriter, r *http.Request) error {
	ctx := r.Context()
	cls, ok := protocol.ClassificationFromContext(ctx)
	if !ok {
		var err error
		cls, err = protocol.Classify(r)
		if err != nil {
			return err
		}
	}

	if cls.Protocol == protocol.ProtocolUnknown || (cls.Service != "dynamodb" && cls.Service != "dynamodbstreams") {
		return &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			Code:       "ValidationException",
			HTTPStatus: http.StatusBadRequest,
			Message:    "Unsupported protocol or Content-Type for aws-dynamodb bridge",
		}
	}

	if cls.Service == "dynamodbstreams" {
		return h.handleStreams(ctx, w, r, cls)
	}

	switch cls.Operation {
	case "GetItem":
		return h.handleGetItem(ctx, w, r, cls)
	case "PutItem":
		return h.handlePutItem(ctx, w, r, cls)
	case "UpdateItem":
		return h.handleUpdateItem(ctx, w, r, cls)
	case "DeleteItem":
		return h.handleDeleteItem(ctx, w, r, cls)
	case "Query":
		return h.handleQuery(ctx, w, r, cls)
	case "Scan":
		return h.handleScan(ctx, w, r, cls)
	case "BatchGetItem":
		return h.handleBatchGetItem(ctx, w, r, cls)
	case "BatchWriteItem":
		return h.handleBatchWriteItem(ctx, w, r, cls)
	case "TransactWriteItems":
		return h.handleTransactWriteItems(ctx, w, r, cls)
	case "TransactGetItems":
		return h.handleTransactGetItems(ctx, w, r, cls)
	case "ExecuteStatement":
		return h.handleExecuteStatement(ctx, w, r, cls)
	case "BatchExecuteStatement":
		return h.handleBatchExecuteStatement(ctx, w, r, cls)
	case "ExecuteTransaction":
		return h.handleExecuteTransaction(ctx, w, r, cls)
	case "ListTables":
		return h.handleListTables(ctx, w, r, cls)
	case "DescribeTable":
		return h.handleDescribeTable(ctx, w, r, cls)
	case "CreateTable":
		return h.handleCreateTable(ctx, w, r, cls)
	case "UpdateTable":
		return h.handleUpdateTable(ctx, w, r, cls)
	case "DeleteTable":
		return h.handleDeleteTable(ctx, w, r, cls)
	case "DescribeTimeToLive":
		return h.handleDescribeTTL(ctx, w, r, cls)
	case "UpdateTimeToLive":
		return h.handleUpdateTTL(ctx, w, r, cls)
	case "DescribeLimits":
		return h.handleDescribeLimits(ctx, w, r, cls)
	case "DescribeEndpoints":
		return h.handleDescribeEndpoints(ctx, w, r, cls)
	case "ListTagsOfResource", "TagResource", "UntagResource":
		return h.handleTags(ctx, w, r, cls)
	case "CreateGlobalTable", "ExportTableToPointInTime":
		return validationErr(fmt.Sprintf("%s is managed declaratively via Terraform (%s) and native GCP replication/export", cls.Operation, h.terraformModule))
	default:
		return &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			Code:       "UnknownOperationException",
			HTTPStatus: http.StatusBadRequest,
			Message:    "Unknown operation: " + cls.Operation,
		}
	}
}

func (h *Handler) requireTable(tableName string) (TableSchema, error) {
	if tableName == "" {
		return TableSchema{}, validationErr("TableName is required")
	}
	ts, ok := h.catalog.Get(tableName)
	if !ok {
		return TableSchema{}, &errmap.DomainError{
			Kind:       errmap.KindNotFound,
			Code:       "ResourceNotFoundException",
			HTTPStatus: http.StatusBadRequest,
			Message:    "Requested resource not found: Table: " + tableName + " not found",
		}
	}
	return ts, nil
}

func (h *Handler) reportConsumedCapacityIfUnmapped(ctx context.Context, rcc string) {
	if strings.EqualFold(strings.TrimSpace(rcc), "INDEXES") {
		rep := codec.UnmappedFeatureReporterFromContext(ctx)
		rep.ReportUnmappedFeature(ctx, h.bridgeName, "ReturnConsumedCapacity.INDEXES", "secondary index capacity metrics are synthesized")
	}
}

func consumedCapacityMap(table string, rcc string, units float64) map[string]any {
	switch strings.ToUpper(strings.TrimSpace(rcc)) {
	case "TOTAL", "INDEXES":
		return map[string]any{
			"TableName":     table,
			"CapacityUnits": units,
		}
	default:
		return nil
	}
}

func (h *Handler) effectiveBackendProfile() string {
	if h.store != nil {
		bn := strings.ToLower(strings.TrimSpace(h.store.BackendName()))
		if strings.Contains(bn, "bigtable") {
			return bn
		}
	}
	if bp := strings.ToLower(strings.TrimSpace(h.backendProfile)); bp != "" {
		return bp
	}
	if h.store != nil {
		return strings.ToLower(strings.TrimSpace(h.store.BackendName()))
	}
	return ""
}

func (h *Handler) isEventuallyConsistentBackend() bool {
	return strings.Contains(h.effectiveBackendProfile(), "bigtable")
}

func (h *Handler) isNonTransactionalBackend() bool {
	return strings.Contains(h.effectiveBackendProfile(), "bigtable")
}

func (h *Handler) checkConsistentRead(ctx context.Context, op string, isGSI bool, consistentRead bool) error {
	if !consistentRead {
		return nil
	}
	if isGSI {
		msg := "Consistent reads are not supported on global secondary indexes (backend_profile=spanner required for linearizable global index reads; firestore is eventually consistent on GSIs)"
		return h.semantics.Check(ctx, semantics.GuardDDBGSIConsistentRead, op, msg, validationErr(msg).(*errmap.DomainError))
	}
	if h.isEventuallyConsistentBackend() {
		msg := fmt.Sprintf("ConsistentRead=true is not supported on eventually consistent backend_profile=%s (use firestore or spanner for strong reads)", h.effectiveBackendProfile())
		return h.semantics.Check(ctx, semantics.GuardDDBGSIConsistentRead, op, msg, validationErr(msg).(*errmap.DomainError))
	}
	return nil
}

func (h *Handler) checkTransactLimit(ctx context.Context, op string, itemCount int) error {
	if itemCount > 100 {
		msg := fmt.Sprintf("%s item count %d exceeds DynamoDB atomic transaction limit of 100", op, itemCount)
		return h.semantics.Check(ctx, semantics.GuardDDBTransactLimitExceeded, op, msg, validationErr(msg).(*errmap.DomainError))
	}
	if itemCount > 1 && h.isNonTransactionalBackend() {
		msg := fmt.Sprintf("backend_profile=%s does not support multi-row ACID transactions; use firestore_enterprise or spanner", h.effectiveBackendProfile())
		return h.semantics.Check(ctx, semantics.GuardDDBTransactLimitExceeded, op, msg, validationErr(msg).(*errmap.DomainError))
	}
	return nil
}

// --- CRUD Operations ---

func (h *Handler) handleGetItem(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TableName                string            `json:"TableName"`
		Key                      Item              `json:"Key"`
		ProjectionExpression     string            `json:"ProjectionExpression"`
		ExpressionAttributeNames map[string]string `json:"ExpressionAttributeNames"`
		ConsistentRead           bool              `json:"ConsistentRead"`
		ReturnConsumedCapacity   string            `json:"ReturnConsumedCapacity"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	h.reportConsumedCapacityIfUnmapped(ctx, req.ReturnConsumedCapacity)
	ts, err := h.requireTable(req.TableName)
	if err != nil {
		return err
	}
	if err := h.checkConsistentRead(ctx, "GetItem", false, req.ConsistentRead); err != nil {
		return err
	}
	docID, err := DocIDForKey(ts, req.Key)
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
		Item                                Item              `json:"Item"`
		ConditionExpression                 string            `json:"ConditionExpression"`
		ExpressionAttributeNames            map[string]string `json:"ExpressionAttributeNames"`
		ExpressionAttributeValues           Item              `json:"ExpressionAttributeValues"`
		ReturnValues                        string            `json:"ReturnValues"`
		ReturnValuesOnConditionCheckFailure string            `json:"ReturnValuesOnConditionCheckFailure"`
		ReturnConsumedCapacity              string            `json:"ReturnConsumedCapacity"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	h.reportConsumedCapacityIfUnmapped(ctx, req.ReturnConsumedCapacity)
	ts, err := h.requireTable(req.TableName)
	if err != nil {
		return err
	}
	item, err := ValidateAndNormalizeItem(req.Item)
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
	condNode, err := ParseConditionExpression(req.ConditionExpression, req.ExpressionAttributeNames, req.ExpressionAttributeValues)
	if err != nil {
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
			oldItem, _ = DocumentFieldsToItem(existingDoc.Fields, h.schemaMode)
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
		return tx.Set(tctx, &nosqlstore.Document{
			Collection: ts.Name,
			ID:         docID,
			Fields:     fields,
			ExpireAt:   expireAt,
		}, nosqlstore.Precondition{})
	})
	if err != nil {
		return err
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

func (h *Handler) handleUpdateItem(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TableName                           string            `json:"TableName"`
		Key                                 Item              `json:"Key"`
		UpdateExpression                    string            `json:"UpdateExpression"`
		ConditionExpression                 string            `json:"ConditionExpression"`
		ExpressionAttributeNames            map[string]string `json:"ExpressionAttributeNames"`
		ExpressionAttributeValues           Item              `json:"ExpressionAttributeValues"`
		ReturnValues                        string            `json:"ReturnValues"`
		ReturnValuesOnConditionCheckFailure string            `json:"ReturnValuesOnConditionCheckFailure"`
		ReturnConsumedCapacity              string            `json:"ReturnConsumedCapacity"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	h.reportConsumedCapacityIfUnmapped(ctx, req.ReturnConsumedCapacity)
	ts, err := h.requireTable(req.TableName)
	if err != nil {
		return err
	}
	docID, err := DocIDForKey(ts, req.Key)
	if err != nil {
		return err
	}
	condNode, err := ParseConditionExpression(req.ConditionExpression, req.ExpressionAttributeNames, req.ExpressionAttributeValues)
	if err != nil {
		return err
	}
	updPlan, err := ParseUpdateExpression(req.UpdateExpression, req.ExpressionAttributeNames, req.ExpressionAttributeValues)
	if err != nil {
		return err
	}

	var oldItem, newItem Item
	var updatedTop map[string]struct{}

	err = h.timedRunTx(ctx, "UpdateItem", func(tctx context.Context, tx nosqlstore.Tx) error {
		existingDoc, gerr := tx.Get(tctx, ts.Name, docID)
		if gerr != nil && !errors.Is(gerr, nosqlstore.ErrNotFound) {
			return gerr
		}
		if existingDoc != nil {
			oldItem, _ = DocumentFieldsToItem(existingDoc.Fields, h.schemaMode)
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
			base = CloneItem(req.Key)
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
		return tx.Set(tctx, &nosqlstore.Document{
			Collection: ts.Name,
			ID:         docID,
			Fields:     fields,
			ExpireAt:   extractTTL(ts, newItem),
		}, nosqlstore.Precondition{})
	})
	if err != nil {
		return err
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
		Key                                 Item              `json:"Key"`
		ConditionExpression                 string            `json:"ConditionExpression"`
		ExpressionAttributeNames            map[string]string `json:"ExpressionAttributeNames"`
		ExpressionAttributeValues           Item              `json:"ExpressionAttributeValues"`
		ReturnValues                        string            `json:"ReturnValues"`
		ReturnValuesOnConditionCheckFailure string            `json:"ReturnValuesOnConditionCheckFailure"`
		ReturnConsumedCapacity              string            `json:"ReturnConsumedCapacity"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	h.reportConsumedCapacityIfUnmapped(ctx, req.ReturnConsumedCapacity)
	ts, err := h.requireTable(req.TableName)
	if err != nil {
		return err
	}
	docID, err := DocIDForKey(ts, req.Key)
	if err != nil {
		return err
	}
	condNode, err := ParseConditionExpression(req.ConditionExpression, req.ExpressionAttributeNames, req.ExpressionAttributeValues)
	if err != nil {
		return err
	}

	var oldItem Item
	err = h.timedRunTx(ctx, "DeleteItem", func(tctx context.Context, tx nosqlstore.Tx) error {
		existingDoc, gerr := tx.Get(tctx, ts.Name, docID)
		if gerr != nil && !errors.Is(gerr, nosqlstore.ErrNotFound) {
			return gerr
		}
		if existingDoc != nil {
			oldItem, _ = DocumentFieldsToItem(existingDoc.Fields, h.schemaMode)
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
		return tx.Delete(tctx, ts.Name, docID, nosqlstore.Precondition{})
	})
	if err != nil {
		return err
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

// --- Query & Scan (with Pre-Filter Limit & LastEvaluatedKey) ---

func (h *Handler) handleQuery(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TableName                 string            `json:"TableName"`
		IndexName                 string            `json:"IndexName"`
		ConsistentRead            bool              `json:"ConsistentRead"`
		KeyConditionExpression    string            `json:"KeyConditionExpression"`
		FilterExpression          string            `json:"FilterExpression"`
		ProjectionExpression      string            `json:"ProjectionExpression"`
		ExpressionAttributeNames  map[string]string `json:"ExpressionAttributeNames"`
		ExpressionAttributeValues Item              `json:"ExpressionAttributeValues"`
		ExclusiveStartKey         Item              `json:"ExclusiveStartKey"`
		Limit                     int               `json:"Limit"`
		ScanIndexForward          *bool             `json:"ScanIndexForward"`
		Select                    string            `json:"Select"`
		ReturnConsumedCapacity    string            `json:"ReturnConsumedCapacity"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	h.reportConsumedCapacityIfUnmapped(ctx, req.ReturnConsumedCapacity)
	ts, err := h.requireTable(req.TableName)
	if err != nil {
		return err
	}

	pkAttr := ts.PK
	skAttr := ts.SK
	var isGSI bool
	if req.IndexName != "" {
		if gsi, ok := ts.GSIs[req.IndexName]; ok {
			if err := h.checkConsistentRead(ctx, "Query", true, req.ConsistentRead); err != nil {
				return err
			}
			isGSI = true
			pkAttr = gsi.PK
			skAttr = gsi.SK
		} else if lsi, ok := ts.LSIs[req.IndexName]; ok {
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
	kc, err := ParseKeyConditionExpression(req.KeyConditionExpression, pkAttr.Name, skName, req.ExpressionAttributeNames, req.ExpressionAttributeValues)
	if err != nil {
		return err
	}
	filterNode, err := ParseConditionExpression(req.FilterExpression, req.ExpressionAttributeNames, req.ExpressionAttributeValues)
	if err != nil {
		return err
	}
	projPaths, err := ParseProjectionPaths(req.ProjectionExpression, req.ExpressionAttributeNames)
	if err != nil {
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

	if !isGSI && req.IndexName == "" {
		// Base table scan via prefix (exact ELEN / ordered string sort order).
		prefix, err := PrefixForPK(ts, kc.PKValue)
		if err != nil {
			return err
		}
		docs, _, err := h.timedScanRange(ctx, "Query", nosqlstore.KeyRange{
			Collection: ts.Name,
			PrefixID:   prefix,
			Descending: !scanForward,
		})
		if err != nil {
			return err
		}
		for _, d := range docs {
			it, err := DocumentFieldsToItem(d.Fields, h.schemaMode)
			if err != nil {
				return err
			}
			if !matchesKeyCond(it, kc) {
				continue
			}
			matched = append(matched, scoredItem{item: it, sortID: d.ID})
		}
	} else {
		// LSI or GSI scan over collection, sorted by index key order.
		docs, _, err := h.timedScanRange(ctx, "Query", nosqlstore.KeyRange{
			Collection: ts.Name,
		})
		if err != nil {
			return err
		}
		for _, d := range docs {
			it, err := DocumentFieldsToItem(d.Fields, h.schemaMode)
			if err != nil {
				return err
			}
			if !matchesKeyCond(it, kc) {
				continue
			}
			sKey := d.ID
			if skAttr != nil {
				if skVal, ok := it[skAttr.Name]; ok {
					enc, _ := encodeKeyPart(skAttr.Type, skVal, true)
					sKey = enc + "\x00" + d.ID
				}
			}
			matched = append(matched, scoredItem{item: it, sortID: sKey})
		}
		sort.Slice(matched, func(i, j int) bool {
			if scanForward {
				return matched[i].sortID < matched[j].sortID
			}
			return matched[i].sortID > matched[j].sortID
		})
	}

	// Apply ExclusiveStartKey cursor.
	if len(req.ExclusiveStartKey) > 0 {
		startIdx := 0
		foundCursor := false
		for i, entry := range matched {
			if itemMatchesKey(entry.item, req.ExclusiveStartKey) {
				startIdx = i + 1
				foundCursor = true
				break
			}
		}
		if foundCursor {
			matched = matched[startIdx:]
		} else if !isGSI {
			// Fallback lexicographical cursor comparison when item was deleted between pages.
			startDocID, err := DocIDForKey(ts, req.ExclusiveStartKey)
			if err != nil {
				return err
			}
			filtered := matched[:0]
			for _, entry := range matched {
				if (scanForward && entry.sortID > startDocID) || (!scanForward && entry.sortID < startDocID) {
					filtered = append(filtered, entry)
				}
			}
			matched = filtered
		}
	}

	// Pre-filter Limit window (E2E-T2-F13-03).
	hasMore := false
	window := matched
	if req.Limit > 0 && len(matched) > req.Limit {
		hasMore = true
		window = matched[:req.Limit]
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
	pkVal, ok := it[kc.PKName]
	if !ok || !AttributeValuesEqual(pkVal, kc.PKValue) {
		return false
	}
	if !kc.HasSK {
		return true
	}
	skVal, ok := it[kc.SKName]
	if !ok {
		return false
	}
	switch kc.SKOp {
	case "=":
		return AttributeValuesEqual(skVal, kc.SKVal1)
	case "<", "<=", ">", ">=":
		cmp, ok := compareScalarAV(skVal, kc.SKVal1)
		if !ok {
			return false
		}
		switch kc.SKOp {
		case "<":
			return cmp < 0
		case "<=":
			return cmp <= 0
		case ">":
			return cmp > 0
		case ">=":
			return cmp >= 0
		}
	case "BETWEEN":
		c1, ok1 := compareScalarAV(skVal, kc.SKVal1)
		c2, ok2 := compareScalarAV(skVal, kc.SKVal2)
		return ok1 && ok2 && c1 >= 0 && c2 <= 0
	case "begins_with":
		if skVal.S != nil && kc.SKVal1.S != nil {
			return strings.HasPrefix(*skVal.S, *kc.SKVal1.S)
		}
	}
	return false
}

func itemMatchesKey(it Item, key Item) bool {
	for k, v := range key {
		iv, ok := it[k]
		if !ok || !AttributeValuesEqual(iv, v) {
			return false
		}
	}
	return len(key) > 0
}

func (h *Handler) handleScan(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TableName                 string            `json:"TableName"`
		IndexName                 string            `json:"IndexName"`
		ConsistentRead            bool              `json:"ConsistentRead"`
		FilterExpression          string            `json:"FilterExpression"`
		ProjectionExpression      string            `json:"ProjectionExpression"`
		ExpressionAttributeNames  map[string]string `json:"ExpressionAttributeNames"`
		ExpressionAttributeValues Item              `json:"ExpressionAttributeValues"`
		ExclusiveStartKey         Item              `json:"ExclusiveStartKey"`
		Limit                     int               `json:"Limit"`
		Segment                   int               `json:"Segment"`
		TotalSegments             int               `json:"TotalSegments"`
		Select                    string            `json:"Select"`
		ReturnConsumedCapacity    string            `json:"ReturnConsumedCapacity"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	h.reportConsumedCapacityIfUnmapped(ctx, req.ReturnConsumedCapacity)
	ts, err := h.requireTable(req.TableName)
	if err != nil {
		return err
	}
	isGSI := false
	if req.IndexName != "" {
		if _, ok := ts.GSIs[req.IndexName]; ok {
			isGSI = true
		} else if _, ok := ts.LSIs[req.IndexName]; !ok {
			return validationErr("The table does not have the specified index: " + req.IndexName)
		}
	}
	if err := h.checkConsistentRead(ctx, "Scan", isGSI, req.ConsistentRead); err != nil {
		return err
	}
	if req.TotalSegments < 0 || (req.TotalSegments > 0 && (req.Segment < 0 || req.Segment >= req.TotalSegments)) {
		return validationErr("Invalid Segment / TotalSegments for Parallel Scan")
	}

	filterNode, err := ParseConditionExpression(req.FilterExpression, req.ExpressionAttributeNames, req.ExpressionAttributeValues)
	if err != nil {
		return err
	}
	projPaths, err := ParseProjectionPaths(req.ProjectionExpression, req.ExpressionAttributeNames)
	if err != nil {
		return err
	}

	var startAfter string
	if len(req.ExclusiveStartKey) > 0 {
		startAfter, err = DocIDForKey(ts, req.ExclusiveStartKey)
		if err != nil {
			return err
		}
	}

	docs, _, err := h.timedScanRange(ctx, "Scan", nosqlstore.KeyRange{
		Collection: ts.Name,
		StartAfter: startAfter,
	})
	if err != nil {
		return err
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
	if req.Limit > 0 && len(segDocs) > req.Limit {
		hasMore = true
		window = segDocs[:req.Limit]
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
		resp["LastEvaluatedKey"] = ts.KeyItem(window[len(window)-1].item)
	}
	if cc := consumedCapacityMap(ts.Name, req.ReturnConsumedCapacity, 1.0); cc != nil {
		resp["ConsumedCapacity"] = cc
	}
	return writeResponse(w, cls, http.StatusOK, resp)
}

func shardHashForID(docID string, total int) int {
	pk := docID
	if idx := strings.Index(docID, "#~#"); idx >= 0 {
		pk = docID[:idx]
	}
	var h uint32 = 2166136261
	for i := 0; i < len(pk); i++ {
		h ^= uint32(pk[i])
		h *= 16777619
	}
	return int(h % uint32(total))
}

// --- Batch & Transactions ---

func (h *Handler) handleBatchGetItem(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		RequestItems map[string]struct {
			Keys                     []Item            `json:"Keys"`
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
		docIDs := make([]string, len(tblReq.Keys))
		for i, k := range tblReq.Keys {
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
				Item Item `json:"Item"`
			} `json:"PutRequest"`
			DeleteRequest *struct {
				Key Item `json:"Key"`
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
		for _, op := range ops {
			switch {
			case op.PutRequest != nil:
				item, err := ValidateAndNormalizeItem(op.PutRequest.Item)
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
				if _, err := h.timedPut(ctx, "BatchWriteItem", &nosqlstore.Document{
					Collection: ts.Name,
					ID:         docID,
					Fields:     fields,
					ExpireAt:   extractTTL(ts, item),
				}); err != nil {
					return err
				}
			case op.DeleteRequest != nil:
				docID, err := DocIDForKey(ts, op.DeleteRequest.Key)
				if err != nil {
					return err
				}
				_, err = h.timedDelete(ctx, "BatchWriteItem", ts.Name, docID)
				if err != nil && !errors.Is(err, nosqlstore.ErrNotFound) {
					return err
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
		Key                                 Item              `json:"Key"`
		ConditionExpression                 string            `json:"ConditionExpression"`
		ExpressionAttributeNames            map[string]string `json:"ExpressionAttributeNames"`
		ExpressionAttributeValues           Item              `json:"ExpressionAttributeValues"`
		ReturnValuesOnConditionCheckFailure string            `json:"ReturnValuesOnConditionCheckFailure"`
	} `json:"ConditionCheck"`
	Put *struct {
		TableName                           string            `json:"TableName"`
		Item                                Item              `json:"Item"`
		ConditionExpression                 string            `json:"ConditionExpression"`
		ExpressionAttributeNames            map[string]string `json:"ExpressionAttributeNames"`
		ExpressionAttributeValues           Item              `json:"ExpressionAttributeValues"`
		ReturnValuesOnConditionCheckFailure string            `json:"ReturnValuesOnConditionCheckFailure"`
	} `json:"Put"`
	Delete *struct {
		TableName                           string            `json:"TableName"`
		Key                                 Item              `json:"Key"`
		ConditionExpression                 string            `json:"ConditionExpression"`
		ExpressionAttributeNames            map[string]string `json:"ExpressionAttributeNames"`
		ExpressionAttributeValues           Item              `json:"ExpressionAttributeValues"`
		ReturnValuesOnConditionCheckFailure string            `json:"ReturnValuesOnConditionCheckFailure"`
	} `json:"Delete"`
	Update *struct {
		TableName                           string            `json:"TableName"`
		Key                                 Item              `json:"Key"`
		UpdateExpression                    string            `json:"UpdateExpression"`
		ConditionExpression                 string            `json:"ConditionExpression"`
		ExpressionAttributeNames            map[string]string `json:"ExpressionAttributeNames"`
		ExpressionAttributeValues           Item              `json:"ExpressionAttributeValues"`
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
			docID, err := DocIDForKey(ts, cc.Key)
			if err != nil {
				return err
			}
			cond, err := ParseConditionExpression(cc.ConditionExpression, cc.ExpressionAttributeNames, cc.ExpressionAttributeValues)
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
			item, err := ValidateAndNormalizeItem(p.Item)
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
			cond, err := ParseConditionExpression(p.ConditionExpression, p.ExpressionAttributeNames, p.ExpressionAttributeValues)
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
			docID, err := DocIDForKey(ts, d.Key)
			if err != nil {
				return err
			}
			cond, err := ParseConditionExpression(d.ConditionExpression, d.ExpressionAttributeNames, d.ExpressionAttributeValues)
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
			docID, err := DocIDForKey(ts, u.Key)
			if err != nil {
				return err
			}
			cond, err := ParseConditionExpression(u.ConditionExpression, u.ExpressionAttributeNames, u.ExpressionAttributeValues)
			if err != nil {
				return err
			}
			upd, err := ParseUpdateExpression(u.UpdateExpression, u.ExpressionAttributeNames, u.ExpressionAttributeValues)
			if err != nil {
				return err
			}
			uniq := ts.Name + "\x00" + docID
			if _, dup := seenKeys[uniq]; dup {
				return validationErr("Transaction request cannot include multiple operations on one item")
			}
			seenKeys[uniq] = struct{}{}
			prepared[i] = preparedWrite{table: ts, docID: docID, kind: "update", cond: cond, keyItem: u.Key, updPlan: upd, retFail: u.ReturnValuesOnConditionCheckFailure}

		default:
			return validationErr("TransactItem must specify ConditionCheck, Put, Update, or Delete")
		}
	}

	canonicalItems, _ := json.Marshal(req.TransactItems)
	sum := sha256.Sum256(canonicalItems)
	payloadHash := hex.EncodeToString(sum[:])

	err := h.timedRunTx(ctx, "TransactWriteItems", func(tctx context.Context, tx nosqlstore.Tx) error {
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

		// Phase 1: Read all target items and evaluate ALL condition checks.
		oldItems := make([]Item, len(prepared))
		reasons := make([]errmap.CancellationReason, len(prepared))
		anyFailed := false

		for i, pw := range prepared {
			reasons[i] = errmap.CancellationReason{Code: "None"}
			existingDoc, gerr := tx.Get(tctx, pw.table.Name, pw.docID)
			if gerr != nil && !errors.Is(gerr, nosqlstore.ErrNotFound) {
				return gerr
			}
			if existingDoc != nil {
				oldItems[i], _ = DocumentFieldsToItem(existingDoc.Fields, h.schemaMode)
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
				if err := tx.Set(tctx, &nosqlstore.Document{
					Collection: pw.table.Name,
					ID:         pw.docID,
					Fields:     fields,
					ExpireAt:   extractTTL(pw.table, pw.putItem),
				}, nosqlstore.Precondition{}); err != nil {
					return err
				}
			case "delete":
				if oldItems[i] != nil {
					if err := tx.Delete(tctx, pw.table.Name, pw.docID, nosqlstore.Precondition{}); err != nil {
						return err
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
				if err := tx.Set(tctx, &nosqlstore.Document{
					Collection: pw.table.Name,
					ID:         pw.docID,
					Fields:     fields,
					ExpireAt:   extractTTL(pw.table, newItem),
				}, nosqlstore.Precondition{}); err != nil {
					return err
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
	return writeResponse(w, cls, http.StatusOK, map[string]any{})
}

func (h *Handler) handleTransactGetItems(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TransactItems []struct {
			Get struct {
				TableName                string            `json:"TableName"`
				Key                      Item              `json:"Key"`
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

	responses := make([]map[string]any, len(req.TransactItems))
	err := h.timedRunTx(ctx, "TransactGetItems", func(tctx context.Context, tx nosqlstore.Tx) error {
		for i, entry := range req.TransactItems {
			ts, err := h.requireTable(entry.Get.TableName)
			if err != nil {
				return err
			}
			docID, err := DocIDForKey(ts, entry.Get.Key)
			if err != nil {
				return err
			}
			projPaths, err := ParseProjectionPaths(entry.Get.ProjectionExpression, entry.Get.ExpressionAttributeNames)
			if err != nil {
				return err
			}
			doc, err := tx.Get(tctx, ts.Name, docID)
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
			if len(projPaths) > 0 {
				it = ApplyProjection(it, projPaths)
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

// --- PartiQL ---

func (h *Handler) handleExecuteStatement(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		Statement  string           `json:"Statement"`
		Parameters []AttributeValue `json:"Parameters"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	items, err := h.execPartiQL(ctx, nil, req.Statement, req.Parameters)
	if err != nil {
		return err
	}
	if items == nil {
		items = []Item{}
	}
	return writeResponse(w, cls, http.StatusOK, map[string]any{"Items": items})
}

func (h *Handler) handleBatchExecuteStatement(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		Statements []struct {
			Statement  string           `json:"Statement"`
			Parameters []AttributeValue `json:"Parameters"`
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
		items, err := h.execPartiQL(ctx, nil, st.Statement, st.Parameters)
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
			Statement  string           `json:"Statement"`
			Parameters []AttributeValue `json:"Parameters"`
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
			items, err := h.execPartiQL(tctx, tx, st.Statement, st.Parameters)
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

func (h *Handler) execPartiQL(ctx context.Context, tx nosqlstore.Tx, stmt string, params []AttributeValue) ([]Item, error) {
	parsed, err := parsePartiQLStatement(stmt, params)
	if err != nil {
		return nil, err
	}
	ts, err := h.requireTable(parsed.table)
	if err != nil {
		return nil, err
	}

	scanCollection := func() ([]*nosqlstore.Document, error) {
		kr := nosqlstore.KeyRange{Collection: ts.Name}
		if tx != nil {
			docs, _, serr := tx.ScanRange(ctx, kr)
			return docs, serr
		}
		docs, _, serr := h.store.ScanRange(ctx, kr)
		return docs, serr
	}

	putDoc := func(doc *nosqlstore.Document, precond nosqlstore.Precondition) error {
		if tx != nil {
			return tx.Set(ctx, doc, precond)
		}
		_, perr := h.store.Put(ctx, doc, precond)
		return perr
	}

	deleteDoc := func(id string) error {
		if tx != nil {
			return tx.Delete(ctx, ts.Name, id, nosqlstore.Precondition{})
		}
		_, derr := h.store.Delete(ctx, ts.Name, id, nosqlstore.Precondition{})
		return derr
	}

	switch parsed.kind {
	case pqlInsert:
		item, err := ValidateAndNormalizeItem(parsed.insertItem)
		if err != nil {
			return nil, err
		}
		if h.strictItemLimit && CalculateItemSizeBytes(item) > MaxDynamoDBItemBytes {
			return nil, validationErr("Item size exceeds 409600 bytes")
		}
		docID, err := DocIDForKey(ts, item)
		if err != nil {
			return nil, err
		}
		fields, err := ItemToDocumentFields(item, h.schemaMode)
		if err != nil {
			return nil, err
		}
		err = putDoc(&nosqlstore.Document{
			Collection: ts.Name,
			ID:         docID,
			Fields:     fields,
			ExpireAt:   extractTTL(ts, item),
		}, nosqlstore.Precondition{MustNotExist: true})
		if err != nil {
			if errors.Is(err, nosqlstore.ErrAlreadyExists) {
				return nil, &errmap.DomainError{
					Kind:       errmap.KindConditionalCheckFailed,
					Code:       "DuplicateItemException",
					HTTPStatus: http.StatusBadRequest,
					Message:    "Item already exists",
				}
			}
			return nil, err
		}
		return nil, nil

	case pqlSelect:
		docs, err := scanCollection()
		if err != nil {
			return nil, err
		}
		var out []Item
		for _, d := range docs {
			it, err := DocumentFieldsToItem(d.Fields, h.schemaMode)
			if err != nil {
				return nil, err
			}
			if parsed.where != nil {
				ok, err := parsed.where.Eval(it)
				if err != nil {
					return nil, err
				}
				if !ok {
					continue
				}
			}
			if parsed.selectAll || len(parsed.selectCols) == 0 {
				out = append(out, it)
			} else {
				proj := make(Item, len(parsed.selectCols))
				for _, col := range parsed.selectCols {
					if v, ok := it[col]; ok {
						proj[col] = v
					}
				}
				out = append(out, proj)
			}
		}
		return out, nil

	case pqlUpdate:
		docs, err := scanCollection()
		if err != nil {
			return nil, err
		}
		for _, d := range docs {
			it, err := DocumentFieldsToItem(d.Fields, h.schemaMode)
			if err != nil {
				return nil, err
			}
			if parsed.where != nil {
				ok, err := parsed.where.Eval(it)
				if err != nil {
					return nil, err
				}
				if !ok {
					continue
				}
			}
			for _, sa := range parsed.sets {
				it[sa.col] = CloneAV(sa.val)
			}
			it, err = ValidateAndNormalizeItem(it)
			if err != nil {
				return nil, err
			}
			if h.strictItemLimit && CalculateItemSizeBytes(it) > MaxDynamoDBItemBytes {
				return nil, validationErr("Item size exceeds 409600 bytes")
			}
			fields, err := ItemToDocumentFields(it, h.schemaMode)
			if err != nil {
				return nil, err
			}
			if err := putDoc(&nosqlstore.Document{
				Collection: ts.Name,
				ID:         d.ID,
				Fields:     fields,
				ExpireAt:   extractTTL(ts, it),
			}, nosqlstore.Precondition{}); err != nil {
				return nil, err
			}
		}
		return nil, nil

	case pqlDelete:
		docs, err := scanCollection()
		if err != nil {
			return nil, err
		}
		for _, d := range docs {
			it, err := DocumentFieldsToItem(d.Fields, h.schemaMode)
			if err != nil {
				return nil, err
			}
			if parsed.where != nil {
				ok, err := parsed.where.Eval(it)
				if err != nil {
					return nil, err
				}
				if !ok {
					continue
				}
			}
			if err := deleteDoc(d.ID); err != nil && !errors.Is(err, nosqlstore.ErrNotFound) {
				return nil, err
			}
		}
		return nil, nil
	}
	return nil, nil
}

// --- Control Plane ---

func (h *Handler) handleListTables(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		ExclusiveStartTableName string `json:"ExclusiveStartTableName"`
		Limit                   int    `json:"Limit"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	// Consult store (triggers FaultInjectingStore if fault injected on ListTables as in E2E-T2-F05-02).
	if _, err := h.timedListCollections(ctx, "ListTables"); err != nil {
		return err
	}
	names := h.catalog.List()
	if req.ExclusiveStartTableName != "" {
		idx := 0
		for idx < len(names) && names[idx] <= req.ExclusiveStartTableName {
			idx++
		}
		names = names[idx:]
	}
	var last string
	if req.Limit > 0 && len(names) > req.Limit {
		names = names[:req.Limit]
		last = names[len(names)-1]
	}
	resp := map[string]any{"TableNames": names}
	if last != "" {
		resp["LastEvaluatedTableName"] = last
	}
	return writeResponse(w, cls, http.StatusOK, resp)
}

func (h *Handler) handleDescribeTable(_ context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TableName string `json:"TableName"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	ts, err := h.requireTable(req.TableName)
	if err != nil {
		return err
	}
	return writeResponse(w, cls, http.StatusOK, map[string]any{
		"Table": ts.DescribeMap(),
	})
}

func (h *Handler) handleCreateTable(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TableName string `json:"TableName"`
		KeySchema []struct {
			AttributeName string `json:"AttributeName"`
			KeyType       string `json:"KeyType"`
		} `json:"KeySchema"`
		AttributeDefinitions []struct {
			AttributeName string `json:"AttributeName"`
			AttributeType string `json:"AttributeType"`
		} `json:"AttributeDefinitions"`
		GlobalSecondaryIndexes []struct {
			IndexName string `json:"IndexName"`
			KeySchema []struct {
				AttributeName string `json:"AttributeName"`
				KeyType       string `json:"KeyType"`
			} `json:"KeySchema"`
			Projection struct {
				ProjectionType   string   `json:"ProjectionType"`
				NonKeyAttributes []string `json:"NonKeyAttributes"`
			} `json:"Projection"`
		} `json:"GlobalSecondaryIndexes"`
		StreamSpecification *struct {
			StreamEnabled bool `json:"StreamEnabled"`
		} `json:"StreamSpecification"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	if req.TableName == "" {
		return validationErr("TableName is required")
	}

	if existing, found := h.catalog.Get(req.TableName); found {
		if cpRes, ok := cpguard.ResultFromContext(ctx); ok && cpRes.Decision == cpguard.DecisionAllowIdempotent {
			return writeResponse(w, cls, http.StatusOK, map[string]any{
				"TableDescription": existing.DescribeMap(),
			})
		}
		return &errmap.DomainError{
			Kind:       errmap.KindAlreadyExists,
			Code:       "ResourceInUseException",
			HTTPStatus: http.StatusBadRequest,
			Message:    fmt.Sprintf("Table already exists: %s", req.TableName),
		}
	}

	attrTypes := make(map[string]string, len(req.AttributeDefinitions))
	for _, ad := range req.AttributeDefinitions {
		attrTypes[ad.AttributeName] = ad.AttributeType
	}
	var pk KeyAttr
	var sk *KeyAttr
	for _, ks := range req.KeySchema {
		t := attrTypes[ks.AttributeName]
		if t == "" {
			t = "S"
		}
		if ks.KeyType == "HASH" {
			pk = KeyAttr{Name: ks.AttributeName, Type: t}
		} else if ks.KeyType == "RANGE" {
			sk = &KeyAttr{Name: ks.AttributeName, Type: t}
		}
	}
	if pk.Name == "" {
		pk = KeyAttr{Name: "PK", Type: "S"}
	}
	gsis := make(map[string]IndexSchema)
	for _, g := range req.GlobalSecondaryIndexes {
		var gpk KeyAttr
		var gsk *KeyAttr
		for _, ks := range g.KeySchema {
			t := attrTypes[ks.AttributeName]
			if t == "" {
				t = "S"
			}
			if ks.KeyType == "HASH" {
				gpk = KeyAttr{Name: ks.AttributeName, Type: t}
			} else if ks.KeyType == "RANGE" {
				gsk = &KeyAttr{Name: ks.AttributeName, Type: t}
			}
		}
		gsis[g.IndexName] = IndexSchema{
			Name:             g.IndexName,
			IsGSI:            true,
			PK:               gpk,
			SK:               gsk,
			ProjectionType:   g.Projection.ProjectionType,
			NonKeyAttributes: g.Projection.NonKeyAttributes,
		}
	}
	ts := TableSchema{
		Name:          req.TableName,
		PK:            pk,
		SK:            sk,
		GSIs:          gsis,
		StreamEnabled: req.StreamSpecification != nil && req.StreamSpecification.StreamEnabled,
		CreatedAt:     time.Now().UTC(),
	}
	if err := h.store.EnsureCollection(ctx, ts.Name); err != nil {
		return err
	}
	h.catalog.Put(ts)
	return writeResponse(w, cls, http.StatusOK, map[string]any{
		"TableDescription": ts.DescribeMap(),
	})
}

func (h *Handler) handleUpdateTable(_ context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TableName           string `json:"TableName"`
		StreamSpecification *struct {
			StreamEnabled bool `json:"StreamEnabled"`
		} `json:"StreamSpecification"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	ts, err := h.requireTable(req.TableName)
	if err != nil {
		return err
	}
	if req.StreamSpecification != nil {
		ts.StreamEnabled = req.StreamSpecification.StreamEnabled
		if ts.StreamEnabled && ts.StreamARN == "" {
			ts.StreamARN = streamARNForTable(ts.Name)
		}
		h.catalog.Put(ts)
	}
	return writeResponse(w, cls, http.StatusOK, map[string]any{
		"TableDescription": ts.DescribeMap(),
	})
}

func (h *Handler) handleDeleteTable(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TableName string `json:"TableName"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	ts, err := h.requireTable(req.TableName)
	if err != nil {
		return err
	}
	if err := h.store.DeleteCollection(ctx, ts.Name); err != nil {
		return err
	}
	h.catalog.Delete(ts.Name)
	desc := ts.DescribeMap()
	desc["TableStatus"] = "DELETING"
	return writeResponse(w, cls, http.StatusOK, map[string]any{
		"TableDescription": desc,
	})
}

func (h *Handler) handleDescribeTTL(_ context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TableName string `json:"TableName"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	ts, err := h.requireTable(req.TableName)
	if err != nil {
		return err
	}
	ttlStatus := "DISABLED"
	if ts.TTLEnabled {
		ttlStatus = "ENABLED"
	}
	desc := map[string]any{"TimeToLiveStatus": ttlStatus}
	if ts.TTLAttribute != "" {
		desc["AttributeName"] = ts.TTLAttribute
	}
	return writeResponse(w, cls, http.StatusOK, map[string]any{
		"TimeToLiveDescription": desc,
	})
}

func (h *Handler) handleUpdateTTL(_ context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TableName               string `json:"TableName"`
		TimeToLiveSpecification struct {
			AttributeName string `json:"AttributeName"`
			Enabled       bool   `json:"Enabled"`
		} `json:"TimeToLiveSpecification"`
	}
	if err := decodeRequest(r, cls, &req); err != nil {
		return err
	}
	ts, err := h.requireTable(req.TableName)
	if err != nil {
		return err
	}
	ts.TTLAttribute = req.TimeToLiveSpecification.AttributeName
	ts.TTLEnabled = req.TimeToLiveSpecification.Enabled
	h.catalog.Put(ts)
	return writeResponse(w, cls, http.StatusOK, map[string]any{
		"TimeToLiveSpecification": map[string]any{
			"AttributeName": ts.TTLAttribute,
			"Enabled":       ts.TTLEnabled,
		},
	})
}

func (h *Handler) handleDescribeLimits(_ context.Context, w http.ResponseWriter, _ *http.Request, cls protocol.Classification) error {
	return writeResponse(w, cls, http.StatusOK, map[string]any{
		"AccountMaxReadCapacityUnits":  80000,
		"AccountMaxWriteCapacityUnits": 80000,
		"TableMaxReadCapacityUnits":    40000,
		"TableMaxWriteCapacityUnits":   40000,
	})
}

func (h *Handler) handleDescribeEndpoints(_ context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	addr := h.advertisedHost
	if addr == "" {
		addr = r.Host
	}
	if addr == "" {
		addr = "127.0.0.1:8081"
	}
	return writeResponse(w, cls, http.StatusOK, map[string]any{
		"Endpoints": []map[string]any{
			{
				"Address":              addr,
				"CachePeriodInMinutes": 1440,
			},
		},
	})
}

func tableNameFromARN(arn string) string {
	if idx := strings.Index(arn, ":table/"); idx >= 0 {
		rest := arn[idx+len(":table/"):]
		if slash := strings.IndexByte(rest, '/'); slash >= 0 {
			rest = rest[:slash]
		}
		return rest
	}
	return ""
}

func (h *Handler) handleTags(_ context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	switch cls.Operation {
	case "ListTagsOfResource":
		var req struct {
			ResourceArn string `json:"ResourceArn"`
		}
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		tbl := tableNameFromARN(req.ResourceArn)
		ts, err := h.requireTable(tbl)
		if err != nil {
			return err
		}
		keys := make([]string, 0, len(ts.Tags))
		for k := range ts.Tags {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		tags := make([]map[string]string, 0, len(keys))
		for _, k := range keys {
			tags = append(tags, map[string]string{"Key": k, "Value": ts.Tags[k]})
		}
		return writeResponse(w, cls, http.StatusOK, map[string]any{"Tags": tags})
	case "TagResource":
		var req struct {
			ResourceArn string `json:"ResourceArn"`
			Tags        []struct {
				Key   string `json:"Key"`
				Value string `json:"Value"`
			} `json:"Tags"`
		}
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		tbl := tableNameFromARN(req.ResourceArn)
		if _, err := h.requireTable(tbl); err != nil {
			return err
		}
		tagMap := make(map[string]string, len(req.Tags))
		for _, t := range req.Tags {
			if t.Key == "" {
				return validationErr("Tag Key cannot be empty")
			}
			tagMap[t.Key] = t.Value
		}
		h.catalog.SetTags(tbl, tagMap)
		return writeResponse(w, cls, http.StatusOK, map[string]any{})
	case "UntagResource":
		var req struct {
			ResourceArn string   `json:"ResourceArn"`
			TagKeys     []string `json:"TagKeys"`
		}
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		tbl := tableNameFromARN(req.ResourceArn)
		if _, err := h.requireTable(tbl); err != nil {
			return err
		}
		h.catalog.RemoveTags(tbl, req.TagKeys)
		return writeResponse(w, cls, http.StatusOK, map[string]any{})
	}
	return nil
}

// --- Store Timing Helpers ---

func (h *Handler) observeBackend(op string, start time.Time) {
	if h.metrics != nil {
		h.metrics.ObserveBackendDuration(h.bridgeName, "dynamodb."+op, h.store.BackendName(), time.Since(start))
	}
}

func (h *Handler) timedGet(ctx context.Context, op, coll, id string) (*nosqlstore.Document, error) {
	start := time.Now()
	defer h.observeBackend(op, start)
	return h.store.Get(ctx, coll, id)
}

func (h *Handler) timedBatchGet(ctx context.Context, op, coll string, ids []string) (map[string]*nosqlstore.Document, error) {
	start := time.Now()
	defer h.observeBackend(op, start)
	return h.store.BatchGet(ctx, coll, ids)
}

func (h *Handler) timedPut(ctx context.Context, op string, doc *nosqlstore.Document) (*nosqlstore.Document, error) {
	start := time.Now()
	defer h.observeBackend(op, start)
	return h.store.Put(ctx, doc, nosqlstore.Precondition{})
}

func (h *Handler) timedDelete(ctx context.Context, op, coll, id string) (*nosqlstore.Document, error) {
	start := time.Now()
	defer h.observeBackend(op, start)
	return h.store.Delete(ctx, coll, id, nosqlstore.Precondition{})
}

func (h *Handler) timedScanRange(ctx context.Context, op string, q nosqlstore.KeyRange) ([]*nosqlstore.Document, bool, error) {
	start := time.Now()
	defer h.observeBackend(op, start)
	return h.store.ScanRange(ctx, q)
}

func (h *Handler) timedRunTx(ctx context.Context, op string, fn func(context.Context, nosqlstore.Tx) error) error {
	start := time.Now()
	defer h.observeBackend(op, start)
	return h.store.RunTx(ctx, fn)
}

func (h *Handler) timedListCollections(ctx context.Context, op string) ([]string, error) {
	start := time.Now()
	defer h.observeBackend(op, start)
	return h.store.ListCollections(ctx)
}

func (h *Handler) timedReadChanges(ctx context.Context, op, coll string, shard int, afterLSN int64, limit int) ([]nosqlstore.ChangeEvent, int64, error) {
	start := time.Now()
	defer h.observeBackend(op, start)
	return h.store.ReadChanges(ctx, coll, shard, afterLSN, limit)
}

func extractTTL(ts TableSchema, item Item) *time.Time {
	if !ts.TTLEnabled || ts.TTLAttribute == "" {
		return nil
	}
	av, ok := item[ts.TTLAttribute]
	if !ok || av.N == nil {
		return nil
	}
	secs, err := strconv.ParseInt(*av.N, 10, 64)
	if err != nil {
		return nil
	}
	t := time.Unix(secs, 0).UTC()
	return &t
}

func peekRequestBody(r *http.Request, maxBytes int64) ([]byte, error) {
	if r == nil || r.Body == nil {
		return nil, nil
	}
	origBody := r.Body
	raw, err := io.ReadAll(io.LimitReader(origBody, maxBytes+1))
	if err != nil {
		_ = origBody.Close()
		r.Body = io.NopCloser(bytes.NewReader(raw))
		return nil, err
	}
	if int64(len(raw)) <= maxBytes {
		_ = origBody.Close()
		r.Body = io.NopCloser(bytes.NewReader(raw))
		r.GetBody = func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(raw)), nil
		}
		return raw, nil
	}
	r.Body = struct {
		io.Reader
		io.Closer
	}{
		Reader: io.MultiReader(bytes.NewReader(raw), origBody),
		Closer: origBody,
	}
	return raw[:maxBytes], nil
}

func peekTableName(r *http.Request, cls protocol.Classification) string {
	tbl, _ := peekTableAndRawKey(r, cls)
	return tbl
}

func peekTableAndRawKey(r *http.Request, cls protocol.Classification) (string, string) {
	if r == nil {
		return "", ""
	}
	raw, err := peekRequestBody(r, maxRequestBodyBytes)
	if err != nil || len(raw) == 0 {
		return "", ""
	}
	var m map[string]any
	if cls.Protocol == protocol.ProtocolSmithyRPCv2CBOR {
		if protocol.UnmarshalCBOR(protocol.CBORModeSmithyRPCv2, raw, &m) != nil {
			return "", ""
		}
	} else if json.Unmarshal(raw, &m) != nil {
		return "", ""
	}
	tbl, _ := m["TableName"].(string)
	if tbl == "" {
		if arn, ok := m["ResourceArn"].(string); ok {
			tbl = tableNameFromARN(arn)
		}
	}
	var keyPart any
	if k, ok := m["Key"]; ok {
		keyPart = k
	} else if it, ok := m["Item"]; ok {
		keyPart = it
	}
	var rawKey string
	if km, ok := keyPart.(map[string]any); ok {
		pkStr := extractScalarFromAnyMap(km["PK"])
		skStr := extractScalarFromAnyMap(km["SK"])
		if pkStr != "" && skStr != "" {
			rawKey = pkStr + "#" + skStr
		} else if pkStr != "" {
			rawKey = pkStr
		}
	}
	return tbl, rawKey
}

func extractScalarFromAnyMap(v any) string {
	m, ok := v.(map[string]any)
	if !ok {
		return ""
	}
	if s, ok := m["S"].(string); ok {
		return s
	}
	if n, ok := m["N"].(string); ok {
		return n
	}
	return ""
}

func peekStatement(r *http.Request, cls protocol.Classification) string {
	if r == nil {
		return ""
	}
	raw, err := peekRequestBody(r, maxRequestBodyBytes)
	if err != nil || len(raw) == 0 {
		return ""
	}
	var m map[string]any
	if cls.Protocol == protocol.ProtocolSmithyRPCv2CBOR {
		if protocol.UnmarshalCBOR(protocol.CBORModeSmithyRPCv2, raw, &m) != nil {
			return ""
		}
	} else if json.Unmarshal(raw, &m) != nil {
		return ""
	}
	s, _ := m["Statement"].(string)
	return s
}
