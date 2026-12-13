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
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/ddbcore"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// DocumentStoreBackend abstracts Firestore CRUD so tests can run 100% offline.
type DocumentStoreBackend interface {
	Get(ctx context.Context, collection, id string) (map[string]any, error)
	Set(ctx context.Context, collection, id string, fields map[string]any) error
	Delete(ctx context.Context, collection, id string) error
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
	ProjectID       string
	DatabaseID      string
	SchemaMode      core.SchemaMode
	BoundAuditActor *core.AuditActor
	FirestoreClient *firestore.Client
	Backend         DocumentStoreBackend
	StrictItemLimit *bool
	ClientOptions   []option.ClientOption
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
	projectID       string
	databaseID      string
	backend         DocumentStoreBackend
	strictItemLimit bool
	ownsClient      bool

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

	return &Client{
		BridgeClient:    bc,
		projectID:       proj,
		databaseID:      db,
		backend:         backend,
		strictItemLimit: strictLimit,
		ownsClient:      owns,
		txTokens:        make(map[string]string),
	}, nil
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
	if len(item) == 0 {
		return validationErr("Item cannot be empty")
	}
	ctx = c.withAuditOutgoingContext(ctx, "PutItem", tableName)
	id, err := docIDForKey(extractKey(item))
	if err != nil {
		return err
	}
	fields, err := ItemToDocumentFields(item, c.SchemaMode(), c.strictItemLimit)
	if err != nil {
		return err
	}
	if conditionExpression == "" {
		return c.backend.Set(ctx, tableName, id, fields)
	}
	condNode, err := ddbcore.ParseConditionExpression(conditionExpression, nil, nil)
	if err != nil {
		return toBridgeValidationErr(err)
	}
	return c.runTx(ctx, func(tctx context.Context, tx TxBackend) error {
		existing, err := tx.Get(tctx, tableName, id)
		if err != nil {
			return err
		}
		var oldIt Item
		if existing != nil {
			var derr error
			oldIt, derr = DocumentFieldsToItem(existing)
			if derr != nil {
				return derr
			}
		}
		if condNode != nil {
			ok, cerr := condNode.Eval(oldIt)
			if cerr != nil {
				return toBridgeValidationErr(cerr)
			}
			if !ok {
				return &BridgeError{
					Code:       "ConditionalCheckFailedException",
					Message:    "The conditional request failed",
					HTTPStatus: 400,
					Sentinel:   ErrConditionalCheckFailed,
					Item:       oldIt,
				}
			}
		}
		return tx.Set(tctx, tableName, id, fields)
	})
}

func (c *Client) GetItem(ctx context.Context, tableName string, key Item) (Item, error) {
	ctx = c.withAuditOutgoingContext(ctx, "GetItem", tableName)
	id, err := docIDForKey(key)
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
	ctx = c.withAuditOutgoingContext(ctx, "DeleteItem", tableName)
	id, err := docIDForKey(key)
	if err != nil {
		return err
	}
	return c.backend.Delete(ctx, tableName, id)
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
		table  string
		id     string
		fields map[string]any
	}
	err := c.runTx(ctx, func(tctx context.Context, tx TxBackend) error {
		var writes []stagedWrite
		reasons := make([]CancellationReason, len(puts))
		failed := false
		for i, p := range puts {
			id, err := docIDForKey(extractKey(p.Item))
			if err != nil {
				return err
			}
			existing, err := tx.Get(tctx, p.TableName, id)
			if err != nil {
				return err
			}
			var oldIt Item
			if existing != nil {
				var derr error
				oldIt, derr = DocumentFieldsToItem(existing)
				if derr != nil {
					return derr
				}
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
				writes = append(writes, stagedWrite{table: p.TableName, id: id, fields: fields})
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

type firestoreBackend struct {
	fs *firestore.Client
}

func (b firestoreBackend) Get(ctx context.Context, collection, id string) (map[string]any, error) {
	snap, err := b.fs.Collection(collection).Doc(id).Get(ctx)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, nil
		}
		return nil, err
	}
	return snap.Data(), nil
}

func (b firestoreBackend) Set(ctx context.Context, collection, id string, fields map[string]any) error {
	_, err := b.fs.Collection(collection).Doc(id).Set(ctx, fields)
	return err
}

func (b firestoreBackend) Delete(ctx context.Context, collection, id string) error {
	_, err := b.fs.Collection(collection).Doc(id).Delete(ctx)
	return err
}

func (b firestoreBackend) RunTx(ctx context.Context, fn func(context.Context, TxBackend) error) error {
	return b.fs.RunTransaction(ctx, func(tctx context.Context, ftx *firestore.Transaction) error {
		return fn(tctx, firestoreTx{fs: b.fs, ftx: ftx})
	})
}

type firestoreTx struct {
	fs  *firestore.Client
	ftx *firestore.Transaction
}

func (t firestoreTx) Get(_ context.Context, collection, id string) (map[string]any, error) {
	snap, err := t.ftx.Get(t.fs.Collection(collection).Doc(id))
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, nil
		}
		return nil, err
	}
	return snap.Data(), nil
}

func (t firestoreTx) Set(_ context.Context, collection, id string, fields map[string]any) error {
	return t.ftx.Set(t.fs.Collection(collection).Doc(id), fields)
}

func (t firestoreTx) Delete(_ context.Context, collection, id string) error {
	return t.ftx.Delete(t.fs.Collection(collection).Doc(id))
}
