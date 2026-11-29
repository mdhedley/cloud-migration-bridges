package eventhubs

import (
	"context"
	"time"
)

// EventHubsBackend abstracts the in-memory and Cloud Pub/Sub Event Hubs drivers.
type EventHubsBackend interface {
	BackendName() string
	HealthCheck(ctx context.Context) error
	Close() error

	EnsureHub(ctx context.Context, seed EventHubSeed) (EventHubMeta, error)
	GetHub(ctx context.Context, name string) (EventHubMeta, bool)
	HubExists(ctx context.Context, name string) bool
	ListHubs(ctx context.Context) []EventHubMeta
	DeleteHub(ctx context.Context, name string) error

	EnsureConsumerGroup(ctx context.Context, hub, cg string) error
	ConsumerGroupExists(ctx context.Context, hub, cg string) bool
	DeleteConsumerGroup(ctx context.Context, hub, cg string) error

	GetPartitionRuntimeInfo(ctx context.Context, hub, partitionID string) (PartitionRuntimeInfo, error)

	PublishBatch(ctx context.Context, hub string, explicitPartition string, events []EventData) ([]int64, error)

	OpenReceiver(ctx context.Context, linkID, hub, cg, partitionID string, sel Selector) error
	ReceiveEvents(ctx context.Context, linkID, hub, cg, partitionID string, max int, wait time.Duration) ([]EventData, error)
	CloseReceiver(ctx context.Context, linkID string)
}
