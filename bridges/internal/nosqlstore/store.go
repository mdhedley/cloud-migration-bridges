package nosqlstore

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// BackendProfile identifies the active GCP backing database profile.
type BackendProfile string

const (
	ProfileFirestore BackendProfile = "FIRESTORE_ENTERPRISE"
	ProfileSpanner   BackendProfile = "SPANNER"
	ProfileBigtable  BackendProfile = "BIGTABLE"
)

var (
	// ErrNotFound is returned when a requested document or collection does not exist.
	ErrNotFound = status.Error(codes.NotFound, "document not found")
	// ErrAlreadyExists is returned when MustNotExist precondition fails.
	ErrAlreadyExists = status.Error(codes.AlreadyExists, "document already exists")
	// ErrPreconditionFailed is returned when MustExist or ExpectedUpdTime precondition fails.
	ErrPreconditionFailed = status.Error(codes.FailedPrecondition, "precondition failed")
	// ErrTxUnsupported is returned on backends (e.g. Bigtable) that cannot run multi-row ACID transactions.
	ErrTxUnsupported = status.Error(codes.InvalidArgument, "multi-row transactions are not supported on BIGTABLE backend profile")
)

// Document is the backend-agnostic stored record.
// In BILINGUAL_NATIVE mode, Fields holds clean native Go/JSON types:
// string, int64, float64, bool, []byte, nil, []any, map[string]any, time.Time.
type Document struct {
	Collection string
	ID         string
	Fields     map[string]any
	UpdateTime time.Time
	LSN        int64
	ExpireAt   *time.Time
}

// KeyRange configures lexicographical ID range scans.
type KeyRange struct {
	Collection string
	PrefixID   string
	StartAfter string
	EndAt      string
	Limit      int
	Descending bool
}

// Precondition specifies optimistic concurrency / existence checks on writes.
type Precondition struct {
	MustExist       bool
	MustNotExist    bool
	ExpectedUpdTime *time.Time
}

// Tx provides snapshot-isolated reads, range scans, and buffered conditional/atomic mutations.
type Tx interface {
	Get(ctx context.Context, collection, id string) (*Document, error)
	Set(ctx context.Context, doc *Document, precond Precondition) error
	Delete(ctx context.Context, collection, id string, precond Precondition) error
	ScanRange(ctx context.Context, q KeyRange) ([]*Document, bool, error)
}

// ChangeEvent records a committed mutation for DynamoDB Streams and Cosmos Change Feed.
type ChangeEvent struct {
	LSN        int64
	ShardID    int
	EventName  string // "INSERT", "MODIFY", "REMOVE"
	Collection string
	DocID      string
	OldFields  map[string]any
	NewFields  map[string]any
	Timestamp  time.Time
}

// Store abstracts transactional KV/document/index/CDC operations across
// MemoryStore (Dockerless local mode), Firestore, Spanner, and Bigtable.
type Store interface {
	BackendName() string
	CollectionExists(ctx context.Context, collection string) (bool, error)
	EnsureCollection(ctx context.Context, collection string) error
	DeleteCollection(ctx context.Context, collection string) error
	ListCollections(ctx context.Context) ([]string, error)

	Get(ctx context.Context, collection, id string) (*Document, error)
	BatchGet(ctx context.Context, collection string, ids []string) (map[string]*Document, error)
	Put(ctx context.Context, doc *Document, precond Precondition) (*Document, error)
	Delete(ctx context.Context, collection, id string, precond Precondition) (*Document, error)
	ScanRange(ctx context.Context, q KeyRange) ([]*Document, bool, error)
	RunTx(ctx context.Context, fn func(ctx context.Context, tx Tx) error) error

	ReadChanges(ctx context.Context, collection string, shardID int, afterLSN int64, limit int) ([]ChangeEvent, int64, error)
	HealthCheck(ctx context.Context) error
	Close() error
}
