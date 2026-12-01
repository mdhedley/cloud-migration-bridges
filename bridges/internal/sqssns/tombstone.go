package sqssns

import (
	"context"
	"time"

	"cloud.google.com/go/firestore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/lease"
)

// FirestoreTombstoneStore implements lease.TombstoneStore backed by Cloud Firestore
// for distributed multi-replica ACK/NACK lease cancellation.
type FirestoreTombstoneStore struct {
	fs         *firestore.Client
	collection string
	clock      func() time.Time
}

var _ lease.TombstoneStore = (*FirestoreTombstoneStore)(nil)

// NewFirestoreTombstoneStore constructs a Firestore-backed TombstoneStore.
func NewFirestoreTombstoneStore(fs *firestore.Client, collection string) *FirestoreTombstoneStore {
	if collection == "" {
		collection = "sqs_lease_tombstones"
	}
	return &FirestoreTombstoneStore{
		fs:         fs,
		collection: collection,
		clock:      time.Now,
	}
}

// MarkTombstoned writes a TTL tombstone document for leaseID.
func (s *FirestoreTombstoneStore) MarkTombstoned(ctx context.Context, leaseID string, ttl time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	} else if err := ctx.Err(); err != nil {
		return err
	}
	if leaseID == "" {
		return lease.ErrInvalidLease
	}
	if ttl <= 0 {
		ttl = lease.DefaultMaxLifetime
	}
	now := s.clock().UTC()
	_, err := s.fs.Collection(s.collection).Doc(leaseID).Set(ctx, map[string]any{
		"lease_id":  leaseID,
		"expire_at": now.Add(ttl),
	})
	return err
}

// IsTombstoned reports whether leaseID has an active non-expired tombstone in Firestore.
func (s *FirestoreTombstoneStore) IsTombstoned(ctx context.Context, leaseID string) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	} else if err := ctx.Err(); err != nil {
		return false, err
	}
	if leaseID == "" {
		return false, nil
	}
	snap, err := s.fs.Collection(s.collection).Doc(leaseID).Get(ctx)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return false, nil
		}
		return false, err
	}
	var doc struct {
		ExpireAt time.Time `firestore:"expire_at"`
	}
	if err := snap.DataTo(&doc); err != nil {
		return false, err
	}
	if !s.clock().UTC().Before(doc.ExpireAt) {
		return false, nil
	}
	return true, nil
}

// Close closes the underlying Firestore client.
func (s *FirestoreTombstoneStore) Close() error {
	if s.fs != nil {
		return s.fs.Close()
	}
	return nil
}
