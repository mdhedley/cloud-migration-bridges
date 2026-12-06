package ddb

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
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
