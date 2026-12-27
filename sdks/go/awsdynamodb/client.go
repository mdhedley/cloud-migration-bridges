package awsdynamodb

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"

	"cloud.google.com/go/firestore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/ddbcore"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
	"google.golang.org/api/option"
	"google.golang.org/grpc/metadata"
)

// DocumentStoreBackend abstracts Firestore CRUD so tests can run 100% offline.
type DocumentStoreBackend interface {
	Get(ctx context.Context, collection, id string) (map[string]any, error)
	Set(ctx context.Context, collection, id string, fields map[string]any) error
	Delete(ctx context.Context, collection, id string) error
}

// RangeScanBackend is an optional extension of DocumentStoreBackend supporting
// ordered, bounded document-ID range scans matching Firestore Query pushdown.
type RangeScanBackend interface {
	ScanRange(ctx context.Context, collection string, kr coretypes.KeyRange, maxReadDocs int) (RangeScanResult, error)
}

// TxBackend represents an atomic read/write transaction over a DocumentStoreBackend.
type TxBackend interface {
	Get(ctx context.Context, collection, id string) (map[string]any, error)
	Set(ctx context.Context, collection, id string, fields map[string]any) error
	Delete(ctx context.Context, collection, id string) error
}

// TransactionalBackend is an optional extension of DocumentStoreBackend providing atomic transactions.
type TransactionalBackend interface {
	RunTx(ctx context.Context, fn func(context.Context, TxBackend) error) error
}

// Options configures NewClient.
type Options struct {
	ProjectID           string
	DatabaseID          string
	SchemaMode          core.SchemaMode
	BoundAuditActor     *core.AuditActor
	FirestoreClient     *firestore.Client
	Backend             DocumentStoreBackend
	StrictItemLimit     *bool
	ClientOptions       []option.ClientOption
	TableSchemas        map[string]ddbcore.TableSchema
	MaxResidualScanDocs *int
}

// TransactPut models one Put action in TransactWritePuts.
type TransactPut struct {
	TableName           string
	Item                Item
	ConditionExpression string
}

// Client is a Stage 2 source-compatible DynamoDB wrapper around *firestore.Client.
type Client struct {
	*core.BridgeClient[*firestore.Client]
	projectID           string
	databaseID          string
	backend             DocumentStoreBackend
	strictItemLimit     bool
	ownsClient          bool
	maxResidualScanDocs *int

	schemaMu     sync.RWMutex
	tableSchemas map[string]ddbcore.TableSchema

	txMu     sync.Mutex
	txTokens map[string]string
}

func resolveProjectID(explicit string) (string, error) {
	if p := strings.TrimSpace(explicit); p != "" {
		return p, nil
	}
	if p := strings.TrimSpace(os.Getenv("GOOGLE_CLOUD_PROJECT")); p != "" {
		return p, nil
	}
	if p := strings.TrimSpace(os.Getenv("GCP_PROJECT")); p != "" {
		return p, nil
	}
	return "", errors.New("awsdynamodb: project ID is required (set Options.ProjectID or GOOGLE_CLOUD_PROJECT)")
}

// NewClient constructs a Stage 2 DynamoDB Client wrapping *firestore.Client.
func NewClient(ctx context.Context, opts Options) (*Client, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	proj, err := resolveProjectID(opts.ProjectID)
	if err != nil {
		return nil, err
	}
	db := strings.TrimSpace(opts.DatabaseID)
	if db == "" {
		db = firestore.DefaultDatabaseID
	}
	mode := opts.SchemaMode
	if mode == "" {
		var err error
		mode, err = core.SchemaModeFromEnv()
		if err != nil {
			return nil, err
		}
	} else {
		var err error
		mode, err = core.ParseSchemaMode(string(mode))
		if err != nil {
			return nil, err
		}
	}

	fs := opts.FirestoreClient
	owns := false
	if fs == nil && (opts.Backend == nil || len(opts.ClientOptions) > 0) {
		fs, err = firestore.NewClientWithDatabase(ctx, proj, db, opts.ClientOptions...)
		if err != nil {
			return nil, fmt.Errorf("awsdynamodb: firestore.NewClientWithDatabase: %w", err)
		}
		owns = true
	}

	var coreOpts []core.ClientOption
	coreOpts = append(coreOpts, core.WithSchemaMode(mode))
	if opts.BoundAuditActor != nil {
		coreOpts = append(coreOpts, core.WithBoundAuditActor(*opts.BoundAuditActor))
	}
	bc, err := core.NewBridgeClient(fs, coreOpts...)
	if err != nil {
		if owns {
			_ = fs.Close()
		}
		return nil, err
	}

	backend := opts.Backend
	if backend == nil {
		backend = firestoreBackend{fs: fs}
	}
	strictLimit := true
	if opts.StrictItemLimit != nil {
		strictLimit = *opts.StrictItemLimit
	}

	schemas := make(map[string]ddbcore.TableSchema, len(opts.TableSchemas))
	for k, v := range opts.TableSchemas {
		if v.Name == "" {
			v.Name = k
		}
		schemas[k] = v
	}

	return &Client{
		BridgeClient:        bc,
		projectID:           proj,
		databaseID:          db,
		backend:             backend,
		strictItemLimit:     strictLimit,
		ownsClient:          owns,
		maxResidualScanDocs: opts.MaxResidualScanDocs,
		tableSchemas:        schemas,
		txTokens:            make(map[string]string),
	}, nil
}

// SetTableSchema registers or updates the TableSchema used for key encoding,
// GSI/LSI shadow index synchronization, and Query/Scan pushdown on tableName.
func (c *Client) SetTableSchema(tableName string, schema ddbcore.TableSchema) {
	if schema.Name == "" {
		schema.Name = tableName
	}
	c.schemaMu.Lock()
	c.tableSchemas[tableName] = schema
	c.schemaMu.Unlock()
}

func (c *Client) lookupTableSchema(tableName string) (ddbcore.TableSchema, bool) {
	c.schemaMu.RLock()
	ts, ok := c.tableSchemas[tableName]
	c.schemaMu.RUnlock()
	return ts, ok
}

// NativeFirestore returns the wrapped first-party *firestore.Client (Stage 3 escape hatch).
func (c *Client) NativeFirestore() *firestore.Client { return c.Native() }

// Close closes the underlying *firestore.Client if created by NewClient.
func (c *Client) Close() error {
	if c.ownsClient && c.Native() != nil {
		return c.Native().Close()
	}
	return nil
}

// WithAuditActor returns an audit-actor context matching core.WithAuditActor.
func (c *Client) WithAuditActor(ctx context.Context, actor core.AuditActor) context.Context {
	return core.WithAuditActor(ctx, actor)
}

func (c *Client) withAuditOutgoingContext(ctx context.Context, op, table string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	headers := c.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "dynamodb." + op, Table: table})
	if headers.RequestReason != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, core.MetadataRequestReason, headers.RequestReason)
	}
	return ctx
}

func (c *Client) runTx(ctx context.Context, fn func(context.Context, TxBackend) error) error {
	if tb, ok := c.backend.(TransactionalBackend); ok {
		return tb.RunTx(ctx, fn)
	}
	var ops []func() error
	shim := &fallbackTx{
		backend: c.backend,
		ops:     &ops,
	}
	if err := fn(ctx, shim); err != nil {
		return err
	}
	for _, op := range ops {
		if err := op(); err != nil {
			return err
		}
	}
	return nil
}

type fallbackTx struct {
	backend DocumentStoreBackend
	ops     *[]func() error
}

func (t *fallbackTx) Get(ctx context.Context, collection, id string) (map[string]any, error) {
	return t.backend.Get(ctx, collection, id)
}

func (t *fallbackTx) Set(ctx context.Context, collection, id string, fields map[string]any) error {
	*t.ops = append(*t.ops, func() error { return t.backend.Set(ctx, collection, id, fields) })
	return nil
}

func (t *fallbackTx) Delete(ctx context.Context, collection, id string) error {
	*t.ops = append(*t.ops, func() error { return t.backend.Delete(ctx, collection, id) })
	return nil
}

func (c *Client) PutItem(ctx context.Context, tableName string, item Item, conditionExpression string) error {
	_, err := c.putItemInternal(ctx, PutItemInput{
		TableName:           tableName,
		Item:                item,
		ConditionExpression: conditionExpression,
	})
	return err
}

// PutItemWithInput writes an item with optional ConditionExpression, expression aliases, ReturnValues, and TableSchema.
func (c *Client) PutItemWithInput(ctx context.Context, in PutItemInput) (*PutItemOutput, error) {
	return c.putItemInternal(ctx, in)
}

func (c *Client) GetItem(ctx context.Context, tableName string, key Item) (Item, error) {
	ctx = c.withAuditOutgoingContext(ctx, "GetItem", tableName)
	_, _, id, err := c.resolveDocIDForItemOrKey(tableName, nil, key, false)
	if err != nil {
		return nil, err
	}
	fields, err := c.backend.Get(ctx, tableName, id)
	if err != nil || fields == nil {
		return nil, err
	}
	return DocumentFieldsToItem(fields)
}

func (c *Client) DeleteItem(ctx context.Context, tableName string, key Item) error {
	_, err := c.deleteItemInternal(ctx, DeleteItemInput{
		TableName: tableName,
		Key:       key,
	})
	return err
}

// DeleteItemWithInput deletes an item with optional ConditionExpression, expression aliases, ReturnValues, and TableSchema.
func (c *Client) DeleteItemWithInput(ctx context.Context, in DeleteItemInput) (*DeleteItemOutput, error) {
	return c.deleteItemInternal(ctx, in)
}

// UpdateItem performs a transactional read-modify-write update using UpdateExpression
// (SET/REMOVE/ADD/DELETE, if_not_exists, list_append, +/-) and optional ConditionExpression.
func (c *Client) UpdateItem(ctx context.Context, in UpdateItemInput) (*UpdateItemOutput, error) {
	return c.applyUpdateItem(ctx, in)
}

// Query executes a single-page DynamoDB Query using KeyConditionExpression, optional
// FilterExpression, ProjectionExpression, shadow IndexName, ScanIndexForward, and pre-filter Limit.
func (c *Client) Query(ctx context.Context, in QueryInput) (*QueryOutput, error) {
	return c.QueryPage(ctx, in)
}

// QueryPage executes a single-page DynamoDB Query returning Items, Count, ScannedCount, and LastEvaluatedKey.
func (c *Client) QueryPage(ctx context.Context, in QueryInput) (*QueryOutput, error) {
	return c.executePagedQueryOrScan(ctx, queryOrScanReq{
		IsScan:                    false,
		TableName:                 in.TableName,
		IndexName:                 in.IndexName,
		KeyConditionExpression:    in.KeyConditionExpression,
		FilterExpression:          in.FilterExpression,
		ProjectionExpression:      in.ProjectionExpression,
		ExpressionAttributeNames:  in.ExpressionAttributeNames,
		ExpressionAttributeValues: in.ExpressionAttributeValues,
		ExclusiveStartKey:         in.ExclusiveStartKey,
		Limit:                     in.Limit,
		ScanIndexForward:          in.ScanIndexForward,
		Select:                    in.Select,
		ConsistentRead:            in.ConsistentRead,
		TableSchema:               in.TableSchema,
	})
}

// Scan executes a single-page DynamoDB Scan using optional FilterExpression,
// ProjectionExpression, shadow IndexName, pre-filter Limit, and BRIDGE_MAX_RESIDUAL_SCAN_DOCS enforcement.
func (c *Client) Scan(ctx context.Context, in ScanInput) (*ScanOutput, error) {
	return c.ScanPage(ctx, in)
}

// ScanPage executes a single-page DynamoDB Scan returning Items, Count, ScannedCount, and LastEvaluatedKey.
func (c *Client) ScanPage(ctx context.Context, in ScanInput) (*ScanOutput, error) {
	out, err := c.executePagedQueryOrScan(ctx, queryOrScanReq{
		IsScan:                    true,
		TableName:                 in.TableName,
		IndexName:                 in.IndexName,
		FilterExpression:          in.FilterExpression,
		ProjectionExpression:      in.ProjectionExpression,
		ExpressionAttributeNames:  in.ExpressionAttributeNames,
		ExpressionAttributeValues: in.ExpressionAttributeValues,
		ExclusiveStartKey:         in.ExclusiveStartKey,
		Limit:                     in.Limit,
		Select:                    in.Select,
		ConsistentRead:            in.ConsistentRead,
		Segment:                   in.Segment,
		TotalSegments:             in.TotalSegments,
		TableSchema:               in.TableSchema,
	})
	if err != nil {
		return nil, err
	}
	return &ScanOutput{
		Items:            out.Items,
		Count:            out.Count,
		ScannedCount:     out.ScannedCount,
		LastEvaluatedKey: out.LastEvaluatedKey,
	}, nil
}

// ExecuteStatement executes a DynamoDB PartiQL SELECT, INSERT, UPDATE, or DELETE statement.
func (c *Client) ExecuteStatement(ctx context.Context, in ExecuteStatementInput) (*ExecuteStatementOutput, error) {
	return c.executePartiQL(ctx, in)
}

func (c *Client) TransactWritePuts(ctx context.Context, puts []TransactPut, clientRequestToken string) error {
	condNodes := make([]ddbcore.CondNode, len(puts))
	for i, p := range puts {
		if len(p.Item) == 0 {
			return validationErr("Item cannot be empty")
		}
		if p.ConditionExpression != "" {
			cn, err := ddbcore.ParseConditionExpression(p.ConditionExpression, nil, nil)
			if err != nil {
				return toBridgeValidationErr(err)
			}
			condNodes[i] = cn
		}
	}
	ctx = c.withAuditOutgoingContext(ctx, "TransactWriteItems", "<tx>")
	rawFP, _ := json.Marshal(puts)
	fp := string(rawFP)

	if clientRequestToken != "" {
		c.txMu.Lock()
		prev, seen := c.txTokens[clientRequestToken]
		c.txMu.Unlock()
		if seen {
			if prev != fp {
				return &BridgeError{
					Code:       "IdempotentParameterMismatchException",
					Message:    "ClientRequestToken reused with different parameters",
					HTTPStatus: 400,
					Sentinel:   ErrIdempotentParameterMismatch,
				}
			}
			return nil
		}
	}

	type stagedWrite struct {
		table     string
		id        string
		fields    map[string]any
		ts        ddbcore.TableSchema
		hasSchema bool
		oldItem   Item
		newItem   Item
	}
	err := c.runTx(ctx, func(tctx context.Context, tx TxBackend) error {
		var writes []stagedWrite
		reasons := make([]CancellationReason, len(puts))
		failed := false
		for i, p := range puts {
			ts, hasSchema, id, err := c.resolveDocIDForItemOrKey(p.TableName, nil, p.Item, true)
			if err != nil {
				return err
			}
			existing, err := tx.Get(tctx, p.TableName, id)
			if err != nil {
				return err
			}
			oldIt, derr := decodeExistingFields(existing)
			if derr != nil {
				return derr
			}
			condOk := true
			if condNodes[i] != nil {
				var cerr error
				condOk, cerr = condNodes[i].Eval(oldIt)
				if cerr != nil {
					return toBridgeValidationErr(cerr)
				}
			}
			if !condOk {
				failed = true
				reasons[i] = CancellationReason{Code: "ConditionalCheckFailed", Item: oldIt}
			} else {
				reasons[i] = CancellationReason{Code: "None"}
				fields, err := ItemToDocumentFields(p.Item, c.SchemaMode(), c.strictItemLimit)
				if err != nil {
					return err
				}
				writes = append(writes, stagedWrite{
					table:     p.TableName,
					id:        id,
					fields:    fields,
					ts:        ts,
					hasSchema: hasSchema,
					oldItem:   oldIt,
					newItem:   p.Item,
				})
			}
		}
		if failed {
			return &BridgeError{
				Code:                "TransactionCanceledException",
				Message:             "Transaction cancelled",
				HTTPStatus:          400,
				Sentinel:            ErrTransactionCanceled,
				CancellationReasons: reasons,
			}
		}
		for _, w := range writes {
			if err := tx.Set(tctx, w.table, w.id, w.fields); err != nil {
				return err
			}
			if w.hasSchema && (len(w.ts.GSIs) > 0 || len(w.ts.LSIs) > 0) {
				if err := syncIndexesInTx(tctx, tx, w.ts, w.id, w.oldItem, w.newItem, c.SchemaMode(), c.strictItemLimit); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if clientRequestToken != "" {
		c.txMu.Lock()
		c.txTokens[clientRequestToken] = fp
		c.txMu.Unlock()
	}
	return nil
}

func extractKey(item Item) Item {
	if pk, ok := item["PK"]; ok {
		k := Item{"PK": pk}
		if sk, ok := item["SK"]; ok {
			k["SK"] = sk
		}
		return k
	}
	return ddbcore.CloneItem(item)
}

func docIDForKey(key Item) (string, error) {
	if len(key) == 0 {
		return "", validationErr("Key cannot be empty")
	}
	if pk, ok := key["PK"]; ok {
		encPK, err := encodeKeyPart(pk, false)
		if err != nil {
			return "", err
		}
		if sk, ok := key["SK"]; ok {
			encSK, err := encodeKeyPart(sk, true)
			if err != nil {
				return "", err
			}
			return encPK + "#~#" + encSK, nil
		}
		return encPK, nil
	}
	keys := make([]string, 0, len(key))
	for k := range key {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		p, err := encodeKeyPart(key[k], i > 0)
		if err != nil {
			return "", err
		}
		parts[i] = p
	}
	return strings.Join(parts, "#~#"), nil
}

func encodeKeyPart(av AttributeValue, isSortKey bool) (string, error) {
	switch {
	case av.S != nil:
		if isSortKey {
			return EncodeOrderedStringKey(*av.S), nil
		}
		return EncodeDocKeyComponent(*av.S), nil
	case av.N != nil:
		return EncodeELEN(*av.N)
	case av.HasB():
		return hex.EncodeToString(av.B), nil
	default:
		return "", validationErr("Unsupported key AttributeValue type")
	}
}
