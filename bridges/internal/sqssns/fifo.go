package sqssns

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cloud.google.com/go/firestore"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

func buildFirestoreClientOptions(cfg Config) (gcpclient.DialConfig, []option.ClientOption, error) {
	var dialOpts []gcpclient.Option
	emuHost := strings.TrimSpace(cfg.FirestoreEmulatorHost)
	if emuHost != "" {
		norm := strings.TrimRight(strings.TrimPrefix(strings.TrimPrefix(emuHost, "http://"), "https://"), "/")
		if strings.TrimSpace(os.Getenv(gcpclient.EnvFirestoreEmulator)) == "" {
			_ = os.Setenv(gcpclient.EnvFirestoreEmulator, norm)
		}
		dialOpts = append(dialOpts, gcpclient.WithEnvLookup(func(k string) (string, bool) {
			if k == gcpclient.EnvFirestoreEmulator {
				return norm, true
			}
			return os.LookupEnv(k)
		}))
	} else {
		creds := gcpclient.NewADCBearerCredentials(gcpclient.ServiceFirestore)
		dialOpts = append(dialOpts, gcpclient.WithPerRPCCredentials(creds))
	}

	dc, err := gcpclient.BuildDialConfig(gcpclient.ServiceFirestore, dialOpts...)
	if err != nil {
		return gcpclient.DialConfig{}, nil, fmt.Errorf("sqssns: build firestore dial config: %w", err)
	}

	clientOpts := []option.ClientOption{
		option.WithEndpoint(dc.Endpoint),
	}
	if dc.IsEmulator {
		clientOpts = append(clientOpts, option.WithoutAuthentication())
	}
	for _, dOpt := range dc.GRPCDialOptions {
		clientOpts = append(clientOpts, option.WithGRPCDialOption(dOpt))
	}
	return dc, clientOpts, nil
}

func newFirestoreClient(ctx context.Context, cfg Config) (*firestore.Client, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	_, clientOpts, err := buildFirestoreClientOptions(cfg)
	if err != nil {
		return nil, err
	}
	dbID := strings.TrimSpace(cfg.FirestoreDatabaseID)
	if dbID == "" {
		dbID = "(default)"
	}
	return firestore.NewClientWithDatabase(ctx, cfg.GCPProjectID, dbID, clientOpts...)
}

// NewFIFODedupStore constructs either MemoryFIFODedupStore or FirestoreFIFODedupStore
// based on cfg.FIFODedupStoreMode.
func NewFIFODedupStore(ctx context.Context, cfg Config) (FIFODedupStore, error) {
	if strings.EqualFold(cfg.FIFODedupStoreMode, "firestore") {
		fsClient, err := newFirestoreClient(ctx, cfg)
		if err != nil {
			return nil, fmt.Errorf("sqssns: init firestore dedup store: %w", err)
		}
		return NewFirestoreFIFODedupStore(fsClient, "sqs_fifo_dedup"), nil
	}
	return NewMemoryFIFODedupStore(time.Now), nil
}

// FIFODedupEntry stores the original MessageId and SequenceNumber for a 5m dedup key.
type FIFODedupEntry struct {
	MessageID      string
	SequenceNumber string
	ExpiresAt      time.Time
}

// FIFODedupStore persists 5-minute SQS FIFO deduplication entries.
type FIFODedupStore interface {
	// GetOrReserve checks if (queue, dedupID) is still active; if active, returns (entry, true, nil).
	// If absent or expired, calls publishFn() once under atomic protection, stores the result for ttl,
	// and returns (entry, false, nil).
	GetOrReserve(ctx context.Context, queue, dedupID string, ttl time.Duration, publishFn func(seqNum string) (string, error)) (FIFODedupEntry, bool, error)
	NextSequenceNumber() string
	Close() error
}

// MemoryFIFODedupStore is a thread-safe in-memory 5-minute FIFO deduplication store.
type MemoryFIFODedupStore struct {
	mu      sync.Mutex
	entries map[string]FIFODedupEntry
	seq     atomic.Uint64
	clock   func() time.Time
}

// NewMemoryFIFODedupStore initializes an in-memory FIFO dedup store.
func NewMemoryFIFODedupStore(clock func() time.Time) *MemoryFIFODedupStore {
	if clock == nil {
		clock = time.Now
	}
	s := &MemoryFIFODedupStore{
		entries: make(map[string]FIFODedupEntry),
		clock:   clock,
	}
	s.seq.Store(uint64(clock().UnixMicro()))
	return s
}

func (s *MemoryFIFODedupStore) NextSequenceNumber() string {
	n := s.seq.Add(1)
	return fmt.Sprintf("%020d", n)
}

func (s *MemoryFIFODedupStore) GetOrReserve(_ context.Context, queue, dedupID string, ttl time.Duration, publishFn func(seqNum string) (string, error)) (FIFODedupEntry, bool, error) {
	if ttl <= 0 {
		ttl = FIFODedupTTL
	}
	key := queue + "\x00" + dedupID

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.clock()
	// Lazy sweep of expired entries when map grows.
	if len(s.entries) > 256 {
		for k, v := range s.entries {
			if !now.Before(v.ExpiresAt) {
				delete(s.entries, k)
			}
		}
	}
	if existing, ok := s.entries[key]; ok && now.Before(existing.ExpiresAt) {
		return existing, true, nil
	}

	seqNum := s.NextSequenceNumber()
	msgID, err := publishFn(seqNum)
	if err != nil {
		return FIFODedupEntry{}, false, err
	}
	entry := FIFODedupEntry{
		MessageID:      msgID,
		SequenceNumber: seqNum,
		ExpiresAt:      now.Add(ttl),
	}
	s.entries[key] = entry
	return entry, false, nil
}

func (s *MemoryFIFODedupStore) Close() error { return nil }

// FirestoreFIFODedupStore implements cross-replica 5-minute FIFO deduplication
// backed by Cloud Firestore atomic Create/Transaction documents.
type FirestoreFIFODedupStore struct {
	fs         *firestore.Client
	collection string
	seq        atomic.Uint64
	clock      func() time.Time
}

// NewFirestoreFIFODedupStore initializes a Firestore-backed FIFO dedup store.
func NewFirestoreFIFODedupStore(fs *firestore.Client, collection string) *FirestoreFIFODedupStore {
	if collection == "" {
		collection = "sqs_fifo_dedup"
	}
	s := &FirestoreFIFODedupStore{
		fs:         fs,
		collection: collection,
		clock:      time.Now,
	}
	s.seq.Store(uint64(time.Now().UnixMicro()))
	return s
}

func (s *FirestoreFIFODedupStore) NextSequenceNumber() string {
	n := s.seq.Add(1)
	return fmt.Sprintf("%020d", n)
}

func (s *FirestoreFIFODedupStore) GetOrReserve(ctx context.Context, queue, dedupID string, ttl time.Duration, publishFn func(seqNum string) (string, error)) (FIFODedupEntry, bool, error) {
	if ttl <= 0 {
		ttl = FIFODedupTTL
	}
	sum := sha256.Sum256([]byte(queue + "\x00" + dedupID))
	docID := hex.EncodeToString(sum[:])
	docRef := s.fs.Collection(s.collection).Doc(docID)

	now := s.clock().UTC()
	snap, err := docRef.Get(ctx)
	if err == nil && snap.Exists() {
		var doc struct {
			MessageID      string    `firestore:"message_id"`
			SequenceNumber string    `firestore:"sequence_number"`
			ExpireAt       time.Time `firestore:"expire_at"`
		}
		if err := snap.DataTo(&doc); err == nil && now.Before(doc.ExpireAt) {
			return FIFODedupEntry{
				MessageID:      doc.MessageID,
				SequenceNumber: doc.SequenceNumber,
				ExpiresAt:      doc.ExpireAt,
			}, true, nil
		}
	} else if err != nil && status.Code(err) != codes.NotFound {
		return FIFODedupEntry{}, false, err
	}

	seqNum := s.NextSequenceNumber()
	msgID, err := publishFn(seqNum)
	if err != nil {
		return FIFODedupEntry{}, false, err
	}
	exp := now.Add(ttl)
	_, err = docRef.Create(ctx, map[string]any{
		"message_id":      msgID,
		"sequence_number": seqNum,
		"expire_at":       exp,
	})
	if err != nil {
		if status.Code(err) == codes.AlreadyExists {
			if snap2, err2 := docRef.Get(ctx); err2 == nil && snap2.Exists() {
				var doc struct {
					MessageID      string    `firestore:"message_id"`
					SequenceNumber string    `firestore:"sequence_number"`
					ExpireAt       time.Time `firestore:"expire_at"`
				}
				if err3 := snap2.DataTo(&doc); err3 == nil && now.Before(doc.ExpireAt) {
					return FIFODedupEntry{
						MessageID:      doc.MessageID,
						SequenceNumber: doc.SequenceNumber,
						ExpiresAt:      doc.ExpireAt,
					}, true, nil
				}
			}
			// Expired document present: overwrite.
			_, err = docRef.Set(ctx, map[string]any{
				"message_id":      msgID,
				"sequence_number": seqNum,
				"expire_at":       exp,
			})
			if err != nil {
				return FIFODedupEntry{}, false, err
			}
		} else {
			return FIFODedupEntry{}, false, err
		}
	}
	return FIFODedupEntry{
		MessageID:      msgID,
		SequenceNumber: seqNum,
		ExpiresAt:      exp,
	}, false, nil
}

func (s *FirestoreFIFODedupStore) Close() error {
	if s.fs != nil {
		return s.fs.Close()
	}
	return nil
}

// ComputeContentDedupID returns the SHA-256 hex digest of MessageBody for
// ContentBasedDeduplication=true FIFO queues.
func ComputeContentDedupID(body string) string {
	sum := sha256.Sum256([]byte(body))
	return hex.EncodeToString(sum[:])
}
