package ddb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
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

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/semantics"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/ddbcore"
)

const (
	txTokenCollection = "_ddb_tx_tokens"
	txTokenTTL        = 10 * time.Minute
)

// Config configures the DynamoDB HTTP handler.
type Config struct {
	BridgeName            string
	TerraformModule       string
	SchemaMode            codec.SchemaMode
	BackendProfile        string
	StrictItemLimit       bool
	MaxResidualScanDocs   int
	UnlimitedResidualScan bool
	AdvertisedEndpoint    string
	Metrics               *telemetry.Metrics
	Semantics             *semantics.Evaluator
}

// Handler translates DynamoDB JSON 1.0, Smithy rpc-v2-cbor, and DynamoDBStreams
// requests onto nosqlstore.Store.
type Handler struct {
	store                 nosqlstore.Store
	catalog               *Catalog
	bridgeName            string
	terraformModule       string
	schemaMode            codec.SchemaMode
	backendProfile        string
	strictItemLimit       bool
	maxResidualScanDocs   int
	unlimitedResidualScan bool
	advertisedHost        string
	metrics               *telemetry.Metrics
	semantics             *semantics.Evaluator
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
	if (cfg.MaxResidualScanDocs == 0 && !cfg.UnlimitedResidualScan) || cfg.MaxResidualScanDocs < 0 {
		cfg.MaxResidualScanDocs, cfg.UnlimitedResidualScan = nosqlstore.MaxResidualScanDocsFromEnv()
	}
	return &Handler{
		store:                 store,
		catalog:               catalog,
		bridgeName:            cfg.BridgeName,
		terraformModule:       cfg.TerraformModule,
		schemaMode:            cfg.SchemaMode,
		backendProfile:        backendProfile,
		strictItemLimit:       cfg.StrictItemLimit,
		maxResidualScanDocs:   cfg.MaxResidualScanDocs,
		unlimitedResidualScan: cfg.UnlimitedResidualScan,
		advertisedHost:        strings.TrimSpace(cfg.AdvertisedEndpoint),
		metrics:               cfg.Metrics,
		semantics:             cfg.Semantics,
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
		LocalSecondaryIndexes []struct {
			IndexName string `json:"IndexName"`
			KeySchema []struct {
				AttributeName string `json:"AttributeName"`
				KeyType       string `json:"KeyType"`
			} `json:"KeySchema"`
			Projection struct {
				ProjectionType   string   `json:"ProjectionType"`
				NonKeyAttributes []string `json:"NonKeyAttributes"`
			} `json:"Projection"`
		} `json:"LocalSecondaryIndexes"`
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
	lsis := make(map[string]IndexSchema)
	for _, l := range req.LocalSecondaryIndexes {
		var lpk KeyAttr
		var lsk *KeyAttr
		for _, ks := range l.KeySchema {
			t := attrTypes[ks.AttributeName]
			if t == "" {
				t = "S"
			}
			if ks.KeyType == "HASH" {
				lpk = KeyAttr{Name: ks.AttributeName, Type: t}
			} else if ks.KeyType == "RANGE" {
				lsk = &KeyAttr{Name: ks.AttributeName, Type: t}
			}
		}
		lsis[l.IndexName] = IndexSchema{
			Name:             l.IndexName,
			IsGSI:            false,
			PK:               lpk,
			SK:               lsk,
			ProjectionType:   l.Projection.ProjectionType,
			NonKeyAttributes: l.Projection.NonKeyAttributes,
		}
	}
	ts := TableSchema{
		Name:          req.TableName,
		PK:            pk,
		SK:            sk,
		GSIs:          gsis,
		LSIs:          lsis,
		StreamEnabled: req.StreamSpecification != nil && req.StreamSpecification.StreamEnabled,
		CreatedAt:     time.Now().UTC(),
	}
	if err := h.store.EnsureCollection(ctx, ts.Name); err != nil {
		return err
	}
	for _, idx := range allTableIndexes(ts) {
		if err := h.store.EnsureCollection(ctx, IndexCollectionName(ts.Name, idx.Name)); err != nil {
			return err
		}
	}
	h.catalog.Put(ts)
	return writeResponse(w, cls, http.StatusOK, map[string]any{
		"TableDescription": ts.DescribeMap(),
	})
}

func (h *Handler) handleUpdateTable(ctx context.Context, w http.ResponseWriter, r *http.Request, cls protocol.Classification) error {
	var req struct {
		TableName            string `json:"TableName"`
		AttributeDefinitions []struct {
			AttributeName string `json:"AttributeName"`
			AttributeType string `json:"AttributeType"`
		} `json:"AttributeDefinitions"`
		GlobalSecondaryIndexUpdates []struct {
			Create *struct {
				IndexName string `json:"IndexName"`
				KeySchema []struct {
					AttributeName string `json:"AttributeName"`
					KeyType       string `json:"KeyType"`
				} `json:"KeySchema"`
				Projection struct {
					ProjectionType   string   `json:"ProjectionType"`
					NonKeyAttributes []string `json:"NonKeyAttributes"`
				} `json:"Projection"`
			} `json:"Create"`
			Delete *struct {
				IndexName string `json:"IndexName"`
			} `json:"Delete"`
			Update *struct {
				IndexName string `json:"IndexName"`
			} `json:"Update"`
		} `json:"GlobalSecondaryIndexUpdates"`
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

	changed := false
	if req.StreamSpecification != nil {
		ts.StreamEnabled = req.StreamSpecification.StreamEnabled
		if ts.StreamEnabled && ts.StreamARN == "" {
			ts.StreamARN = streamARNForTable(ts.Name)
		}
		changed = true
	}

	if len(req.GlobalSecondaryIndexUpdates) > 0 {
		attrTypes := make(map[string]string, len(req.AttributeDefinitions)+4)
		attrTypes[ts.PK.Name] = ts.PK.Type
		if ts.SK != nil {
			attrTypes[ts.SK.Name] = ts.SK.Type
		}
		for _, g := range ts.GSIs {
			attrTypes[g.PK.Name] = g.PK.Type
			if g.SK != nil {
				attrTypes[g.SK.Name] = g.SK.Type
			}
		}
		for _, ad := range req.AttributeDefinitions {
			attrTypes[ad.AttributeName] = ad.AttributeType
		}

		newGSIs := make(map[string]IndexSchema, len(ts.GSIs)+len(req.GlobalSecondaryIndexUpdates))
		for k, v := range ts.GSIs {
			newGSIs[k] = v
		}
		ts.GSIs = newGSIs

		for _, upd := range req.GlobalSecondaryIndexUpdates {
			switch {
			case upd.Create != nil:
				c := upd.Create
				if c.IndexName == "" {
					return validationErr("GlobalSecondaryIndexUpdates.Create.IndexName is required")
				}
				if _, exists := ts.GSIs[c.IndexName]; exists {
					return validationErr("Global secondary index already exists: " + c.IndexName)
				}
				if _, exists := ts.LSIs[c.IndexName]; exists {
					return validationErr("Local secondary index already exists: " + c.IndexName)
				}
				var gpk KeyAttr
				var gsk *KeyAttr
				for _, ks := range c.KeySchema {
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
				if gpk.Name == "" {
					return validationErr("GlobalSecondaryIndexUpdates.Create requires HASH KeySchema")
				}
				idx := IndexSchema{
					Name:             c.IndexName,
					IsGSI:            true,
					PK:               gpk,
					SK:               gsk,
					ProjectionType:   c.Projection.ProjectionType,
					NonKeyAttributes: c.Projection.NonKeyAttributes,
				}
				ts.GSIs[idx.Name] = idx
				if err := h.backfillIndex(ctx, ts, idx); err != nil {
					return err
				}
				changed = true

			case upd.Delete != nil:
				idxName := upd.Delete.IndexName
				if _, exists := ts.GSIs[idxName]; !exists {
					return &errmap.DomainError{
						Kind:       errmap.KindNotFound,
						Code:       "ResourceNotFoundException",
						HTTPStatus: http.StatusBadRequest,
						Message:    "Global secondary index not found: " + idxName,
					}
				}
				delete(ts.GSIs, idxName)
				if err := h.store.DeleteCollection(ctx, IndexCollectionName(ts.Name, idxName)); err != nil {
					return err
				}
				changed = true

			case upd.Update != nil:
				if _, exists := ts.GSIs[upd.Update.IndexName]; !exists {
					return &errmap.DomainError{
						Kind:       errmap.KindNotFound,
						Code:       "ResourceNotFoundException",
						HTTPStatus: http.StatusBadRequest,
						Message:    "Global secondary index not found: " + upd.Update.IndexName,
					}
				}
				changed = true
			}
		}
	}

	if changed {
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
	for _, idx := range allTableIndexes(ts) {
		if err := h.store.DeleteCollection(ctx, IndexCollectionName(ts.Name, idx.Name)); err != nil {
			return err
		}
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

func (h *Handler) timedRunReadOnlyTx(ctx context.Context, op string, fn func(context.Context, nosqlstore.Tx) error) error {
	start := time.Now()
	defer h.observeBackend(op, start)
	return nosqlstore.RunReadOnlyTx(ctx, h.store, fn)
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
