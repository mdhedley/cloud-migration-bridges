package servicebus

import (
	"context"
	"encoding/base64"
	"fmt"
	"os"
	"strings"
	"time"

	"cloud.google.com/go/firestore"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/lease"
)

func newFirestoreClient(ctx context.Context, cfg Config) (*firestore.Client, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var dialOpts []gcpclient.Option
	if emuHost := strings.TrimSpace(cfg.FirestoreEmulatorHost); emuHost != "" {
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
		return nil, fmt.Errorf("servicebus: build firestore dial config: %w", err)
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

	dbID := cfg.FirestoreDatabaseID
	if dbID == "" {
		dbID = "(default)"
	}
	return firestore.NewClientWithDatabase(ctx, cfg.GCPProjectID, dbID, clientOpts...)
}

// FirestoreTombstoneStore implements lease.TombstoneStore backed by Cloud Firestore.
type FirestoreTombstoneStore struct {
	fs         *firestore.Client
	collection string
	clock      func() time.Time
}

var _ lease.TombstoneStore = (*FirestoreTombstoneStore)(nil)

// NewFirestoreTombstoneStore constructs a Firestore-backed TombstoneStore.
func NewFirestoreTombstoneStore(fs *firestore.Client, collection string) *FirestoreTombstoneStore {
	if collection == "" {
		collection = "sb_lease_tombstones"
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

// FirestoreStateStore persists session state/locks and deferred messages in Cloud Firestore.
type FirestoreStateStore struct {
	fs    *firestore.Client
	clock func() time.Time
}

// NewFirestoreStateStore wraps fs for session state and deferred message persistence.
func NewFirestoreStateStore(fs *firestore.Client) *FirestoreStateStore {
	return &FirestoreStateStore{
		fs:    fs,
		clock: time.Now,
	}
}

func firestoreSafeDocID(parts ...string) string {
	joined := strings.Join(parts, "|")
	return base64.RawURLEncoding.EncodeToString([]byte(joined))
}

func (s *FirestoreStateStore) GetSessionState(ctx context.Context, entity, sessionID string) ([]byte, error) {
	docID := firestoreSafeDocID(entity, sessionID)
	snap, err := s.fs.Collection("sb_sessions").Doc(docID).Get(ctx)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, nil
		}
		return nil, err
	}
	var doc struct {
		StateBytes []byte `firestore:"state_bytes"`
	}
	if err := snap.DataTo(&doc); err != nil {
		return nil, err
	}
	return doc.StateBytes, nil
}

func (s *FirestoreStateStore) SetSessionState(ctx context.Context, entity, sessionID string, state []byte) error {
	docID := firestoreSafeDocID(entity, sessionID)
	_, err := s.fs.Collection("sb_sessions").Doc(docID).Set(ctx, map[string]any{
		"entity":      entity,
		"session_id":  sessionID,
		"state_bytes": append([]byte(nil), state...),
		"updated_at":  s.clock().UTC(),
	}, firestore.MergeAll)
	return err
}

func (s *FirestoreStateStore) SaveDeferred(ctx context.Context, entity string, msg Message) error {
	docID := firestoreSafeDocID(entity, fmt.Sprintf("%d", msg.SequenceNumber))
	_, err := s.fs.Collection("sb_deferred_messages").Doc(docID).Set(ctx, map[string]any{
		"entity":          entity,
		"sequence_number": msg.SequenceNumber,
		"message_id":      msg.MessageID,
		"body":            append([]byte(nil), msg.Body...),
		"attributes":      msg.Attributes,
		"properties":      msg.Properties,
		"enqueued_at":     msg.EnqueuedTimeUtc,
		"delivery_count":  msg.DeliveryCount,
	})
	return err
}

func (s *FirestoreStateStore) PopDeferred(ctx context.Context, entity string, seq int64) (*Message, error) {
	docID := firestoreSafeDocID(entity, fmt.Sprintf("%d", seq))
	ref := s.fs.Collection("sb_deferred_messages").Doc(docID)
	snap, err := ref.Get(ctx)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return nil, nil
		}
		return nil, err
	}
	var doc struct {
		SequenceNumber int64             `firestore:"sequence_number"`
		MessageID      string            `firestore:"message_id"`
		Body           []byte            `firestore:"body"`
		Attributes     map[string]string `firestore:"attributes"`
		Properties     BrokerProperties  `firestore:"properties"`
		EnqueuedAt     time.Time         `firestore:"enqueued_at"`
		DeliveryCount  int               `firestore:"delivery_count"`
	}
	if err := snap.DataTo(&doc); err != nil {
		return nil, err
	}
	_, _ = ref.Delete(ctx)
	return &Message{
		SequenceNumber:  doc.SequenceNumber,
		MessageID:       doc.MessageID,
		Body:            doc.Body,
		Attributes:      doc.Attributes,
		Properties:      doc.Properties,
		EnqueuedTimeUtc: doc.EnqueuedAt,
		DeliveryCount:   doc.DeliveryCount,
	}, nil
}

func (s *FirestoreStateStore) Close() error {
	if s.fs != nil {
		return s.fs.Close()
	}
	return nil
}
