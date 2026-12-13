package azcosmos

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"cloud.google.com/go/firestore"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type StoredDoc struct {
	ID           string
	Fields       map[string]any
	UpdateTimeNs int64
}

type TxBackend interface {
	Get(ctx context.Context, collection, id string) (*StoredDoc, error)
	Set(ctx context.Context, collection, id string, fields map[string]any) error
	Delete(ctx context.Context, collection, id string) error
}

type DocumentStoreBackend interface {
	Get(ctx context.Context, collection, id string) (*StoredDoc, error)
	Set(ctx context.Context, collection, id string, fields map[string]any) error
	Delete(ctx context.Context, collection, id string) error
	List(ctx context.Context, collection string) ([]StoredDoc, error)
	RunTx(ctx context.Context, fn func(context.Context, TxBackend) error) error
}

type ClientOptions struct {
	ProjectID       string
	DatabaseID      string
	SchemaMode      core.SchemaMode
	BoundAuditActor *core.AuditActor
	FirestoreClient *firestore.Client
	Backend         DocumentStoreBackend
	OverflowMode    OverflowMode
	StrictItemLimit *bool
	ClientOptions   []option.ClientOption
}

type BatchOp struct {
	OperationType string
	ID            string
	IfMatch       string
	ResourceBody  map[string]any
}

type Client struct {
	*core.BridgeClient[*firestore.Client]
	projectID       string
	databaseID      string
	backend         DocumentStoreBackend
	overflowMode    OverflowMode
	strictItemLimit bool
	ownsClient      bool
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
	return "", errors.New("azcosmos: project ID is required (set ClientOptions.ProjectID or GOOGLE_CLOUD_PROJECT)")
}

func NewClient(ctx context.Context, opts ClientOptions) (*Client, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	proj, err := resolveProjectID(opts.ProjectID)
	if err != nil {
		return nil, err
	}
	db := opts.DatabaseID
	if db == "" {
		db = "(default)"
	}
	fs := opts.FirestoreClient
	owns := false
	if fs == nil && (opts.Backend == nil || len(opts.ClientOptions) > 0) {
		fs, err = firestore.NewClientWithDatabase(ctx, proj, db, opts.ClientOptions...)
		if err != nil {
			return nil, fmt.Errorf("azcosmos: create firestore client: %w", err)
		}
		owns = true
	}

	var coreOpts []core.ClientOption
	if opts.SchemaMode != "" {
		coreOpts = append(coreOpts, core.WithSchemaMode(opts.SchemaMode))
	}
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
	ov := opts.OverflowMode
	if ov == "" {
		ov = OverflowAutoChunk
	}
	strict := true
	if opts.StrictItemLimit != nil {
		strict = *opts.StrictItemLimit
	}
	return &Client{
		BridgeClient:    bc,
		projectID:       proj,
		databaseID:      db,
		backend:         backend,
		overflowMode:    ov,
		strictItemLimit: strict,
		ownsClient:      owns,
	}, nil
}

func (c *Client) NativeFirestore() *firestore.Client { return c.Native() }

func (c *Client) Close() error {
	if c.ownsClient && c.Native() != nil {
		return c.Native().Close()
	}
	return nil
}

func (c *Client) WithAuditActor(ctx context.Context, actor core.AuditActor) context.Context {
	return core.WithAuditActor(ctx, actor)
}

// ForAuditActor returns a concrete *azcosmos.Client sharing the underlying Firestore client
// with the specified actor bound.
func (c *Client) ForAuditActor(actor core.AuditActor) (*Client, error) {
	return NewClient(context.Background(), ClientOptions{
		ProjectID:       c.projectID,
		DatabaseID:      c.databaseID,
		SchemaMode:      c.SchemaMode(),
		BoundAuditActor: &actor,
		FirestoreClient: c.Native(),
		Backend:         c.backend,
		OverflowMode:    c.overflowMode,
		StrictItemLimit: &c.strictItemLimit,
	})
}

func (c *Client) withAuditOutgoingContext(ctx context.Context, svc, op, collection string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	headers := c.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: svc + "." + op, Table: collection})
	if headers.RequestReason != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, core.MetadataRequestReason, headers.RequestReason)
	}
	return ctx
}

func (c *Client) Database(databaseID string) *DatabaseClient {
	return &DatabaseClient{client: c, databaseID: databaseID}
}

func (c *Client) TableClient(tableName string) *TableClient {
	return &TableClient{client: c, tableName: tableName}
}

type DatabaseClient struct {
	client     *Client
	databaseID string
}

func (d *DatabaseClient) NativeFirestore() *firestore.Client { return d.client.Native() }

func (d *DatabaseClient) Container(containerID string) *ContainerClient {
	return &ContainerClient{client: d.client, databaseID: d.databaseID, containerID: containerID}
}

type ContainerClient struct {
	client      *Client
	databaseID  string
	containerID string
}

func (c *ContainerClient) NativeFirestore() *firestore.Client { return c.client.Native() }

func (c *ContainerClient) getActiveDoc(ctx context.Context, docID string) (*StoredDoc, error) {
	sd, err := c.client.backend.Get(ctx, c.containerID, docID)
	if err != nil {
		return nil, err
	}
	if sd == nil || IsDocExpired(sd.Fields) {
		return nil, nil
	}
	return sd, nil
}

func (c *ContainerClient) chunkFetcher(ctx context.Context, tx TxBackend) ChunkFetcher {
	return func(chunkID string) (map[string]any, error) {
		var sd *StoredDoc
		var err error
		if tx != nil {
			sd, err = tx.Get(ctx, OverflowCollection, chunkID)
		} else {
			sd, err = c.client.backend.Get(ctx, OverflowCollection, chunkID)
		}
		if err != nil || sd == nil {
			return nil, err
		}
		return sd.Fields, nil
	}
}

func (c *ContainerClient) saveWithOverflow(ctx context.Context, docID string, fields map[string]any, chunks []OverflowChunk) error {
	if len(chunks) == 0 {
		return c.client.backend.Set(ctx, c.containerID, docID, fields)
	}
	return c.client.backend.RunTx(ctx, func(txCtx context.Context, tx TxBackend) error {
		if err := tx.Set(txCtx, c.containerID, docID, fields); err != nil {
			return err
		}
		for _, ch := range chunks {
			if err := tx.Set(txCtx, OverflowCollection, ch.ID, ch.Fields); err != nil {
				return err
			}
		}
		return nil
	})
}

func (c *ContainerClient) CreateItem(ctx context.Context, partitionKey any, item map[string]any) (map[string]any, error) {
	ctx = c.client.withAuditOutgoingContext(ctx, "cosmos", "CreateItem", c.containerID)
	itemID, ok := item["id"].(string)
	if !ok || strings.TrimSpace(itemID) == "" {
		return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "Document must contain a non-empty string 'id'"}
	}
	docID := CosmosDocID(partitionKey, itemID)
	existing, err := c.getActiveDoc(ctx, docID)
	if err != nil {
		return nil, err
	}
	if existing != nil {
		return nil, &BridgeError{Sentinel: ErrConflict, StatusCode: 409, Message: "item already exists"}
	}
	fields, chunks, err := EncodeCosmosDocumentWithOverflow(item, partitionKey, c.containerID, docID, c.client.SchemaMode(), c.client.overflowMode, c.client.strictItemLimit)
	if err != nil {
		return nil, err
	}
	if err := c.saveWithOverflow(ctx, docID, fields, chunks); err != nil {
		return nil, err
	}
	saved, err := c.getActiveDoc(ctx, docID)
	if err != nil {
		return nil, err
	}
	ns := time.Now().UTC().UnixNano()
	if saved != nil {
		fields = saved.Fields
		ns = saved.UpdateTimeNs
	}
	return DocumentFieldsToCosmosItemWithFetcher(fields, c.databaseID, c.containerID, docID, ns, c.chunkFetcher(ctx, nil))
}

func (c *ContainerClient) UpsertItem(ctx context.Context, partitionKey any, item map[string]any) (map[string]any, error) {
	ctx = c.client.withAuditOutgoingContext(ctx, "cosmos", "UpsertItem", c.containerID)
	itemID, ok := item["id"].(string)
	if !ok || strings.TrimSpace(itemID) == "" {
		return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "Document must contain a non-empty string 'id'"}
	}
	docID := CosmosDocID(partitionKey, itemID)
	fields, chunks, err := EncodeCosmosDocumentWithOverflow(item, partitionKey, c.containerID, docID, c.client.SchemaMode(), c.client.overflowMode, c.client.strictItemLimit)
	if err != nil {
		return nil, err
	}
	if err := c.saveWithOverflow(ctx, docID, fields, chunks); err != nil {
		return nil, err
	}
	saved, err := c.getActiveDoc(ctx, docID)
	if err != nil {
		return nil, err
	}
	ns := time.Now().UTC().UnixNano()
	if saved != nil {
		fields = saved.Fields
		ns = saved.UpdateTimeNs
	}
	return DocumentFieldsToCosmosItemWithFetcher(fields, c.databaseID, c.containerID, docID, ns, c.chunkFetcher(ctx, nil))
}

func (c *ContainerClient) ReadItem(ctx context.Context, partitionKey any, itemID string) (map[string]any, error) {
	ctx = c.client.withAuditOutgoingContext(ctx, "cosmos", "ReadItem", c.containerID)
	docID := CosmosDocID(partitionKey, itemID)
	found, err := c.getActiveDoc(ctx, docID)
	if err != nil {
		return nil, err
	}
	if found == nil {
		return nil, &BridgeError{Sentinel: ErrNotFound, StatusCode: 404, Message: "item not found"}
	}
	return DocumentFieldsToCosmosItemWithFetcher(found.Fields, c.databaseID, c.containerID, docID, found.UpdateTimeNs, c.chunkFetcher(ctx, nil))
}

func (c *ContainerClient) ReplaceItem(ctx context.Context, partitionKey any, itemID string, item map[string]any, ifMatch string) (map[string]any, error) {
	ctx = c.client.withAuditOutgoingContext(ctx, "cosmos", "ReplaceItem", c.containerID)
	docID := CosmosDocID(partitionKey, itemID)
	existing, err := c.getActiveDoc(ctx, docID)
	if err != nil {
		return nil, err
	}
	if existing == nil {
		return nil, &BridgeError{Sentinel: ErrNotFound, StatusCode: 404, Message: "item not found"}
	}
	if ifMatch != "" && ifMatch != "*" {
		wantNs, err := ParseCosmosETag(ifMatch)
		if err != nil || wantNs != existing.UpdateTimeNs {
			return nil, &BridgeError{Sentinel: ErrPreconditionFailed, StatusCode: 412, Message: "etag mismatch"}
		}
	}
	fields, chunks, err := EncodeCosmosDocumentWithOverflow(item, partitionKey, c.containerID, docID, c.client.SchemaMode(), c.client.overflowMode, c.client.strictItemLimit)
	if err != nil {
		return nil, err
	}
	if err := c.saveWithOverflow(ctx, docID, fields, chunks); err != nil {
		return nil, err
	}
	saved, err := c.getActiveDoc(ctx, docID)
	if err != nil {
		return nil, err
	}
	ns := time.Now().UTC().UnixNano()
	if saved != nil {
		fields = saved.Fields
		ns = saved.UpdateTimeNs
	}
	return DocumentFieldsToCosmosItemWithFetcher(fields, c.databaseID, c.containerID, docID, ns, c.chunkFetcher(ctx, nil))
}

func (c *ContainerClient) PatchItem(ctx context.Context, partitionKey any, itemID string, ops []PatchOp, condition, ifMatch string) (map[string]any, error) {
	ctx = c.client.withAuditOutgoingContext(ctx, "cosmos", "PatchItem", c.containerID)
	docID := CosmosDocID(partitionKey, itemID)
	existing, err := c.getActiveDoc(ctx, docID)
	if err != nil {
		return nil, err
	}
	if existing == nil {
		return nil, &BridgeError{Sentinel: ErrNotFound, StatusCode: 404, Message: "item not found"}
	}
	if ifMatch != "" && ifMatch != "*" {
		wantNs, err := ParseCosmosETag(ifMatch)
		if err != nil || wantNs != existing.UpdateTimeNs {
			return nil, &BridgeError{Sentinel: ErrPreconditionFailed, StatusCode: 412, Message: "etag mismatch"}
		}
	}
	decoded, err := DocumentFieldsToCosmosItemWithFetcher(existing.Fields, c.databaseID, c.containerID, docID, existing.UpdateTimeNs, c.chunkFetcher(ctx, nil))
	if err != nil {
		return nil, err
	}
	patched, err := ApplyPatch(StripSystemFields(decoded), ops, condition)
	if err != nil {
		return nil, err
	}
	fields, chunks, err := EncodeCosmosDocumentWithOverflow(patched, partitionKey, c.containerID, docID, c.client.SchemaMode(), c.client.overflowMode, c.client.strictItemLimit)
	if err != nil {
		return nil, err
	}
	if err := c.saveWithOverflow(ctx, docID, fields, chunks); err != nil {
		return nil, err
	}
	saved, err := c.getActiveDoc(ctx, docID)
	if err != nil {
		return nil, err
	}
	ns := time.Now().UTC().UnixNano()
	if saved != nil {
		fields = saved.Fields
		ns = saved.UpdateTimeNs
	}
	return DocumentFieldsToCosmosItemWithFetcher(fields, c.databaseID, c.containerID, docID, ns, c.chunkFetcher(ctx, nil))
}

func (c *ContainerClient) DeleteItem(ctx context.Context, partitionKey any, itemID string) error {
	ctx = c.client.withAuditOutgoingContext(ctx, "cosmos", "DeleteItem", c.containerID)
	docID := CosmosDocID(partitionKey, itemID)
	existing, err := c.getActiveDoc(ctx, docID)
	if err != nil {
		return err
	}
	if existing == nil {
		return &BridgeError{Sentinel: ErrNotFound, StatusCode: 404, Message: "item not found"}
	}
	return c.client.backend.Delete(ctx, c.containerID, docID)
}

func (c *ContainerClient) QueryItems(ctx context.Context, query string, params map[string]any, partitionKey any) ([]any, error) {
	ctx = c.client.withAuditOutgoingContext(ctx, "cosmos", "QueryItems", c.containerID)
	pkPrefix := ""
	if partitionKey != nil {
		pkPrefix = EncodeDocKeyComponent(fmt.Sprint(partitionKey)) + "#~#"
	}
	rawDocs, err := c.client.backend.List(ctx, c.containerID)
	if err != nil {
		return nil, err
	}
	fetcher := c.chunkFetcher(ctx, nil)
	docs := make([]map[string]any, 0, len(rawDocs))
	for _, sd := range rawDocs {
		if IsDocExpired(sd.Fields) {
			continue
		}
		if pkPrefix != "" && strings.Contains(sd.ID, "#~#") {
			if !strings.HasPrefix(sd.ID, pkPrefix) {
				continue
			}
		}
		effectiveID := sd.ID
		if effectiveID == "" {
			effectiveID = "doc"
		}
		doc, derr := DocumentFieldsToCosmosItemWithFetcher(sd.Fields, c.databaseID, c.containerID, effectiveID, sd.UpdateTimeNs, fetcher)
		if derr != nil {
			continue
		}
		if pkPrefix != "" && !strings.Contains(sd.ID, "#~#") && fmt.Sprint(doc["pk"]) != fmt.Sprint(partitionKey) {
			continue
		}
		docs = append(docs, doc)
	}
	return ExecuteCosmosSQL(query, docs, params)
}

func extractBatchPatchOps(body map[string]any) ([]PatchOp, string) {
	if body == nil {
		return nil, ""
	}
	cond, _ := body["condition"].(string)
	switch raw := body["operations"].(type) {
	case []PatchOp:
		return raw, cond
	case []any:
		ops := make([]PatchOp, 0, len(raw))
		for _, item := range raw {
			if po, ok := item.(PatchOp); ok {
				ops = append(ops, po)
				continue
			}
			if m, ok := item.(map[string]any); ok {
				op, _ := m["op"].(string)
				path, _ := m["path"].(string)
				from, _ := m["from"].(string)
				ops = append(ops, PatchOp{Op: op, Path: path, From: from, Value: m["value"]})
			}
		}
		return ops, cond
	}
	return nil, cond
}

func (c *ContainerClient) ExecuteTransactionalBatch(ctx context.Context, partitionKey any, ops []BatchOp) ([]BatchResultEntry, error) {
	if len(ops) == 0 || len(ops) > 100 {
		return nil, &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "TransactionalBatch requires 1..100 ops"}
	}
	ctx = c.client.withAuditOutgoingContext(ctx, "cosmos", "TransactionalBatch", c.containerID)
	var results []BatchResultEntry
	err := c.client.backend.RunTx(ctx, func(txCtx context.Context, tx TxBackend) error {
		results = nil
		working := map[string]*StoredDoc{}
		for idx, op := range ops {
			itemID := op.ID
			if itemID == "" && op.ResourceBody != nil {
				itemID, _ = op.ResourceBody["id"].(string)
			}
			did := CosmosDocID(partitionKey, itemID)
			existing, ok := working[did]
			if !ok {
				var gerr error
				existing, gerr = tx.Get(txCtx, c.containerID, did)
				if gerr != nil {
					return gerr
				}
				if existing != nil && IsDocExpired(existing.Fields) {
					existing = nil
				}
			}
			fail := func(code int, msg string) error {
				rb := make([]BatchResultEntry, len(ops))
				for j := range ops {
					if j == idx {
						rb[j] = BatchResultEntry{StatusCode: code}
					} else {
						rb[j] = BatchResultEntry{StatusCode: 424}
					}
				}
				return &BatchFailedError{StatusCode: code, Message: msg, Results: rb}
			}
			switch op.OperationType {
			case "Create":
				if existing != nil {
					return fail(409, "duplicate id")
				}
				fields, chunks, err := EncodeCosmosDocumentWithOverflow(op.ResourceBody, partitionKey, c.containerID, did, c.client.SchemaMode(), c.client.overflowMode, c.client.strictItemLimit)
				if err != nil {
					return fail(400, err.Error())
				}
				ns := time.Now().UTC().UnixNano()
				working[did] = &StoredDoc{ID: did, Fields: fields, UpdateTimeNs: ns}
				if err := tx.Set(txCtx, c.containerID, did, fields); err != nil {
					return err
				}
				for _, ch := range chunks {
					if err := tx.Set(txCtx, OverflowCollection, ch.ID, ch.Fields); err != nil {
						return err
					}
				}
				results = append(results, BatchResultEntry{StatusCode: 201, ETag: FormatCosmosETag(ns)})
			case "Upsert":
				fields, chunks, err := EncodeCosmosDocumentWithOverflow(op.ResourceBody, partitionKey, c.containerID, did, c.client.SchemaMode(), c.client.overflowMode, c.client.strictItemLimit)
				if err != nil {
					return fail(400, err.Error())
				}
				ns := time.Now().UTC().UnixNano()
				working[did] = &StoredDoc{ID: did, Fields: fields, UpdateTimeNs: ns}
				if err := tx.Set(txCtx, c.containerID, did, fields); err != nil {
					return err
				}
				for _, ch := range chunks {
					if err := tx.Set(txCtx, OverflowCollection, ch.ID, ch.Fields); err != nil {
						return err
					}
				}
				code := 201
				if existing != nil {
					code = 200
				}
				results = append(results, BatchResultEntry{StatusCode: code, ETag: FormatCosmosETag(ns)})
			case "Replace":
				if existing == nil {
					return fail(404, "missing item")
				}
				if op.IfMatch != "" && op.IfMatch != "*" {
					want, err := ParseCosmosETag(op.IfMatch)
					if err != nil || want != existing.UpdateTimeNs {
						return fail(412, "etag mismatch")
					}
				}
				fields, chunks, err := EncodeCosmosDocumentWithOverflow(op.ResourceBody, partitionKey, c.containerID, did, c.client.SchemaMode(), c.client.overflowMode, c.client.strictItemLimit)
				if err != nil {
					return fail(400, err.Error())
				}
				ns := time.Now().UTC().UnixNano()
				working[did] = &StoredDoc{ID: did, Fields: fields, UpdateTimeNs: ns}
				if err := tx.Set(txCtx, c.containerID, did, fields); err != nil {
					return err
				}
				for _, ch := range chunks {
					if err := tx.Set(txCtx, OverflowCollection, ch.ID, ch.Fields); err != nil {
						return err
					}
				}
				results = append(results, BatchResultEntry{StatusCode: 200, ETag: FormatCosmosETag(ns)})
			case "Patch":
				if existing == nil {
					return fail(404, "missing item")
				}
				if op.IfMatch != "" && op.IfMatch != "*" {
					want, err := ParseCosmosETag(op.IfMatch)
					if err != nil || want != existing.UpdateTimeNs {
						return fail(412, "etag mismatch")
					}
				}
				decoded, derr := DocumentFieldsToCosmosItemWithFetcher(existing.Fields, c.databaseID, c.containerID, did, existing.UpdateTimeNs, c.chunkFetcher(txCtx, tx))
				if derr != nil {
					return fail(400, derr.Error())
				}
				patchOps, cond := extractBatchPatchOps(op.ResourceBody)
				patched, perr := ApplyPatch(StripSystemFields(decoded), patchOps, cond)
				if perr != nil {
					code := 400
					if be, ok := perr.(*BridgeError); ok {
						code = be.StatusCode
					}
					return fail(code, perr.Error())
				}
				fields, chunks, err := EncodeCosmosDocumentWithOverflow(patched, partitionKey, c.containerID, did, c.client.SchemaMode(), c.client.overflowMode, c.client.strictItemLimit)
				if err != nil {
					return fail(400, err.Error())
				}
				ns := time.Now().UTC().UnixNano()
				working[did] = &StoredDoc{ID: did, Fields: fields, UpdateTimeNs: ns}
				if err := tx.Set(txCtx, c.containerID, did, fields); err != nil {
					return err
				}
				for _, ch := range chunks {
					if err := tx.Set(txCtx, OverflowCollection, ch.ID, ch.Fields); err != nil {
						return err
					}
				}
				results = append(results, BatchResultEntry{StatusCode: 200, ETag: FormatCosmosETag(ns)})
			case "Delete":
				if existing == nil {
					return fail(404, "missing item")
				}
				working[did] = nil
				if err := tx.Delete(txCtx, c.containerID, did); err != nil {
					return err
				}
				results = append(results, BatchResultEntry{StatusCode: 204})
			default:
				return fail(400, "unsupported op")
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return results, nil
}

type TableClient struct {
	client    *Client
	tableName string
}

func (t *TableClient) NativeFirestore() *firestore.Client { return t.client.Native() }

func (t *TableClient) CreateEntity(ctx context.Context, entity map[string]any) (map[string]any, error) {
	ctx = t.client.withAuditOutgoingContext(ctx, "table", "InsertEntity", t.tableName)
	pk, rk := fmt.Sprint(entity["PartitionKey"]), fmt.Sprint(entity["RowKey"])
	did := TableDocID(pk, rk)
	existing, err := t.client.backend.Get(ctx, t.tableName, did)
	if err != nil {
		return nil, err
	}
	if existing != nil {
		return nil, &BridgeError{Sentinel: ErrConflict, StatusCode: 409, Message: "entity already exists"}
	}
	fields := cloneValue(entity).(map[string]any)
	fields["Timestamp"] = time.Now().UTC().Format(time.RFC3339Nano)
	if err := t.client.backend.Set(ctx, t.tableName, did, fields); err != nil {
		return nil, err
	}
	saved, _ := t.client.backend.Get(ctx, t.tableName, did)
	ns := time.Now().UTC().UnixNano()
	if saved != nil {
		ns = saved.UpdateTimeNs
	}
	fields["odata.etag"] = FormatAzureTableETag(ns)
	return fields, nil
}

func (t *TableClient) GetEntity(ctx context.Context, pk, rk string) (map[string]any, error) {
	ctx = t.client.withAuditOutgoingContext(ctx, "table", "GetEntity", t.tableName)
	did := TableDocID(pk, rk)
	found, err := t.client.backend.Get(ctx, t.tableName, did)
	if err != nil {
		return nil, err
	}
	if found == nil {
		return nil, &BridgeError{Sentinel: ErrNotFound, StatusCode: 404, Message: "entity not found"}
	}
	out := cloneValue(found.Fields).(map[string]any)
	out["odata.etag"] = FormatAzureTableETag(found.UpdateTimeNs)
	return out, nil
}

func (t *TableClient) SubmitTransaction(ctx context.Context, entities []map[string]any) error {
	if len(entities) == 0 || len(entities) > 100 {
		return &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "table batch requires 1..100 entities"}
	}
	firstPK := fmt.Sprint(entities[0]["PartitionKey"])
	for _, ent := range entities {
		if fmt.Sprint(ent["PartitionKey"]) != firstPK {
			return &BridgeError{Sentinel: ErrBadRequest, StatusCode: 400, Message: "cross-partition batch not allowed"}
		}
	}
	ctx = t.client.withAuditOutgoingContext(ctx, "table", "SubmitTransaction", t.tableName)
	return t.client.backend.RunTx(ctx, func(txCtx context.Context, tx TxBackend) error {
		seen := make(map[string]struct{}, len(entities))
		for _, ent := range entities {
			did := TableDocID(fmt.Sprint(ent["PartitionKey"]), fmt.Sprint(ent["RowKey"]))
			if _, dup := seen[did]; dup {
				return &BridgeError{Sentinel: ErrConflict, StatusCode: 409, Message: "entity already exists"}
			}
			existing, err := tx.Get(txCtx, t.tableName, did)
			if err != nil {
				return err
			}
			if existing != nil {
				return &BridgeError{Sentinel: ErrConflict, StatusCode: 409, Message: "entity already exists"}
			}
			seen[did] = struct{}{}
			fields := cloneValue(ent).(map[string]any)
			fields["Timestamp"] = time.Now().UTC().Format(time.RFC3339Nano)
			if err := tx.Set(txCtx, t.tableName, did, fields); err != nil {
				return err
			}
		}
		return nil
	})
}

type firestoreBackend struct {
	fs *firestore.Client
}

func (f firestoreBackend) Get(ctx context.Context, collection, id string) (*StoredDoc, error) {
	snap, err := f.fs.Collection(collection).Doc(id).Get(ctx)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, nil
		}
		return nil, err
	}
	if !snap.Exists() {
		return nil, nil
	}
	fields := snap.Data()
	if IsDocExpired(fields) {
		return nil, nil
	}
	return &StoredDoc{ID: snap.Ref.ID, Fields: fields, UpdateTimeNs: snap.UpdateTime.UnixNano()}, nil
}

func (f firestoreBackend) Set(ctx context.Context, collection, id string, fields map[string]any) error {
	_, err := f.fs.Collection(collection).Doc(id).Set(ctx, fields)
	return err
}

func (f firestoreBackend) Delete(ctx context.Context, collection, id string) error {
	_, err := f.fs.Collection(collection).Doc(id).Delete(ctx)
	return err
}

func (f firestoreBackend) List(ctx context.Context, collection string) ([]StoredDoc, error) {
	it := f.fs.Collection(collection).Documents(ctx)
	defer it.Stop()
	var docs []StoredDoc
	for {
		snap, err := it.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			return nil, err
		}
		fields := snap.Data()
		if IsDocExpired(fields) {
			continue
		}
		docs = append(docs, StoredDoc{ID: snap.Ref.ID, Fields: fields, UpdateTimeNs: snap.UpdateTime.UnixNano()})
	}
	return docs, nil
}

func (f firestoreBackend) RunTx(ctx context.Context, fn func(context.Context, TxBackend) error) error {
	return f.fs.RunTransaction(ctx, func(txCtx context.Context, tx *firestore.Transaction) error {
		return fn(txCtx, &fsTx{fs: f.fs, tx: tx})
	})
}

type fsTx struct {
	fs *firestore.Client
	tx *firestore.Transaction
}

func (t *fsTx) Get(_ context.Context, collection, id string) (*StoredDoc, error) {
	snap, err := t.tx.Get(t.fs.Collection(collection).Doc(id))
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, nil
		}
		return nil, err
	}
	if !snap.Exists() {
		return nil, nil
	}
	fields := snap.Data()
	if IsDocExpired(fields) {
		return nil, nil
	}
	return &StoredDoc{ID: snap.Ref.ID, Fields: fields, UpdateTimeNs: snap.UpdateTime.UnixNano()}, nil
}

func (t *fsTx) Set(_ context.Context, collection, id string, fields map[string]any) error {
	return t.tx.Set(t.fs.Collection(collection).Doc(id), fields)
}

func (t *fsTx) Delete(_ context.Context, collection, id string) error {
	return t.tx.Delete(t.fs.Collection(collection).Doc(id))
}
