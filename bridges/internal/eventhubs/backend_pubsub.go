package eventhubs

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	pubsub "cloud.google.com/go/pubsub/v2/apiv1"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

// PubSubDriver implements EventHubsBackend against Cloud Pub/Sub (or PUBSUB_EMULATOR_HOST)
// using ordered topics (eh-<hub>) and partition-filtered subscriptions
// (eh-<hub>-cg-<sanitized_group>-p<id>) with retain_acked_messages = true.
type PubSubDriver struct {
	mem               *MemoryDriver
	cfg               Config
	metrics           *EventHubsMetrics
	topicAdmin        *pubsub.TopicAdminClient
	subAdmin          *pubsub.SubscriptionAdminClient
	seekMu            sync.Mutex
	seekFallbackLinks map[string]bool
}

var _ EventHubsBackend = (*PubSubDriver)(nil)

// NewPubSubDriver initializes gRPC Pub/Sub clients and provisions seeded hubs & partition subscriptions.
func NewPubSubDriver(ctx context.Context, cfg Config, metrics *EventHubsMetrics) (*PubSubDriver, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	var dialOpts []gcpclient.Option
	if cfg.PubSubEmulatorHost != "" {
		dialOpts = append(dialOpts, gcpclient.WithEnvLookup(func(k string) (string, bool) {
			if k == gcpclient.EnvPubSubEmulator {
				return cfg.PubSubEmulatorHost, true
			}
			return "", false
		}))
	} else {
		creds := gcpclient.NewADCBearerCredentials(gcpclient.ServicePubSub)
		dialOpts = append(dialOpts, gcpclient.WithPerRPCCredentials(creds))
	}

	dc, err := gcpclient.BuildDialConfig(gcpclient.ServicePubSub, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("eventhubs: build pubsub dial config: %w", err)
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

	topicAdmin, err := pubsub.NewTopicAdminClient(ctx, clientOpts...)
	if err != nil {
		return nil, fmt.Errorf("eventhubs: NewTopicAdminClient: %w", err)
	}
	subAdmin, err := pubsub.NewSubscriptionAdminClient(ctx, clientOpts...)
	if err != nil {
		_ = topicAdmin.Close()
		return nil, fmt.Errorf("eventhubs: NewSubscriptionAdminClient: %w", err)
	}

	mem := NewMemoryDriver(cfg, metrics)
	d := &PubSubDriver{
		mem:               mem,
		cfg:               cfg,
		metrics:           metrics,
		topicAdmin:        topicAdmin,
		subAdmin:          subAdmin,
		seekFallbackLinks: make(map[string]bool),
	}

	seedCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for _, seed := range cfg.SeedHubs {
		_ = d.ensurePubSubTopology(seedCtx, seed.Name, seed.PartitionCount, seed.RetentionDays, seed.ConsumerGroups)
	}
	return d, nil
}

func (d *PubSubDriver) BackendName() string { return "pubsub" }

func (d *PubSubDriver) HealthCheck(ctx context.Context) error {
	return d.cfg.HealthCheck(ctx)
}

func (d *PubSubDriver) Close() error {
	var err1, err2 error
	if d.topicAdmin != nil {
		err1 = d.topicAdmin.Close()
	}
	if d.subAdmin != nil {
		err2 = d.subAdmin.Close()
	}
	if err1 != nil {
		return err1
	}
	return err2
}

func (d *PubSubDriver) fullTopic(hub string) string {
	return fmt.Sprintf("projects/%s/topics/%s", d.cfg.GCPProjectID, TopicShortName(hub))
}

func (d *PubSubDriver) fullSub(hub, cg, partitionID string) string {
	return fmt.Sprintf("projects/%s/subscriptions/%s", d.cfg.GCPProjectID, SubscriptionShortName(hub, cg, partitionID))
}

func (d *PubSubDriver) withAuditContext(ctx context.Context) context.Context {
	if attr, ok := audit.AttributionFromContext(ctx); ok && attr.RequestReason != "" {
		return audit.AppendGRPCRequestReason(ctx, attr.RequestReason)
	}
	return ctx
}

func (d *PubSubDriver) ensurePubSubTopology(ctx context.Context, hub string, partCount, retDays int, cgs []string) error {
	if partCount <= 0 {
		partCount = DefaultPartitionCount
	}
	if retDays <= 0 {
		retDays = DefaultRetentionDays
	}
	topicName := d.fullTopic(hub)
	_, err := d.topicAdmin.CreateTopic(d.withAuditContext(ctx), &pubsubpb.Topic{
		Name:                     topicName,
		MessageRetentionDuration: durationpb.New(time.Duration(retDays) * 24 * time.Hour),
	})
	if err != nil && status.Code(err) != codes.AlreadyExists {
		return err
	}

	allCGs := appendUniqueString(nil, DefaultConsumerGroup)
	for _, cg := range cgs {
		allCGs = appendUniqueString(allCGs, cg)
	}
	for _, cg := range allCGs {
		if err := d.ensureConsumerGroupSubs(ctx, hub, topicName, cg, partCount, retDays); err != nil {
			return err
		}
	}
	return nil
}

func (d *PubSubDriver) ensureConsumerGroupSubs(ctx context.Context, hub, topicName, cg string, partCount, retDays int) error {
	for i := 0; i < partCount; i++ {
		pid := strconv.Itoa(i)
		subName := d.fullSub(hub, cg, pid)
		_, err := d.subAdmin.CreateSubscription(d.withAuditContext(ctx), &pubsubpb.Subscription{
			Name:                     subName,
			Topic:                    topicName,
			AckDeadlineSeconds:       60,
			RetainAckedMessages:      true,
			EnableMessageOrdering:    true,
			MessageRetentionDuration: durationpb.New(time.Duration(retDays) * 24 * time.Hour),
			Filter:                   fmt.Sprintf(`attributes._eh_part = %q`, pid),
		})
		if err != nil && status.Code(err) != codes.AlreadyExists {
			return err
		}
	}
	return nil
}

func (d *PubSubDriver) EnsureHub(ctx context.Context, seed EventHubSeed) (EventHubMeta, error) {
	existed := d.mem.HubExists(ctx, seed.Name)
	meta, err := d.mem.EnsureHub(ctx, seed)
	if err != nil {
		return EventHubMeta{}, err
	}
	retDays := int(meta.RetentionDuration / (24 * time.Hour))
	if retDays <= 0 {
		retDays = DefaultRetentionDays
	}
	if err := d.ensurePubSubTopology(ctx, meta.Name, meta.PartitionCount, retDays, meta.ConsumerGroups); err != nil {
		if !existed {
			_ = d.mem.DeleteHub(ctx, meta.Name)
		}
		return EventHubMeta{}, err
	}
	return meta, nil
}

func (d *PubSubDriver) GetHub(ctx context.Context, name string) (EventHubMeta, bool) {
	return d.mem.GetHub(ctx, name)
}

func (d *PubSubDriver) HubExists(ctx context.Context, name string) bool {
	if d.mem.HubExists(ctx, name) {
		return true
	}
	_, err := d.topicAdmin.GetTopic(d.withAuditContext(ctx), &pubsubpb.GetTopicRequest{Topic: d.fullTopic(name)})
	return err == nil
}

func (d *PubSubDriver) ListHubs(ctx context.Context) []EventHubMeta {
	return d.mem.ListHubs(ctx)
}

func (d *PubSubDriver) DeleteHub(ctx context.Context, name string) error {
	meta, ok := d.mem.GetHub(ctx, name)
	if !ok {
		return hubNotFoundErr(name)
	}
	err := d.topicAdmin.DeleteTopic(d.withAuditContext(ctx), &pubsubpb.DeleteTopicRequest{
		Topic: d.fullTopic(meta.Name),
	})
	if err != nil && status.Code(err) != codes.NotFound {
		return err
	}
	return d.mem.DeleteHub(ctx, meta.Name)
}

func (d *PubSubDriver) EnsureConsumerGroup(ctx context.Context, hub, cg string) error {
	if err := d.mem.EnsureConsumerGroup(ctx, hub, cg); err != nil {
		return err
	}
	meta, ok := d.mem.GetHub(ctx, hub)
	if !ok {
		return hubNotFoundErr(hub)
	}
	retDays := int(meta.RetentionDuration / (24 * time.Hour))
	if retDays <= 0 {
		retDays = DefaultRetentionDays
	}
	return d.ensureConsumerGroupSubs(ctx, meta.Name, d.fullTopic(meta.Name), cg, meta.PartitionCount, retDays)
}

func (d *PubSubDriver) ConsumerGroupExists(ctx context.Context, hub, cg string) bool {
	return d.mem.ConsumerGroupExists(ctx, hub, cg)
}

func (d *PubSubDriver) DeleteConsumerGroup(ctx context.Context, hub, cg string) error {
	meta, ok := d.mem.GetHub(ctx, hub)
	if !ok {
		return hubNotFoundErr(hub)
	}
	if !d.mem.ConsumerGroupExists(ctx, meta.Name, cg) {
		return consumerGroupNotFoundErr(meta.Name, cg)
	}
	for _, pid := range meta.PartitionIDs {
		err := d.subAdmin.DeleteSubscription(d.withAuditContext(ctx), &pubsubpb.DeleteSubscriptionRequest{
			Subscription: d.fullSub(meta.Name, cg, pid),
		})
		if err != nil && status.Code(err) != codes.NotFound {
			return err
		}
	}
	return d.mem.DeleteConsumerGroup(ctx, meta.Name, cg)
}

func (d *PubSubDriver) GetPartitionRuntimeInfo(ctx context.Context, hub, partitionID string) (PartitionRuntimeInfo, error) {
	return d.mem.GetPartitionRuntimeInfo(ctx, hub, partitionID)
}

func (d *PubSubDriver) PublishBatch(ctx context.Context, hub string, explicitPartition string, events []EventData) ([]int64, error) {
	h, ok := d.mem.getHub(hub)
	if !ok {
		return nil, hubNotFoundErr(hub)
	}
	assigned, err := d.mem.prepareEvents(h, explicitPartition, events)
	if err != nil {
		return nil, err
	}

	// Lock target partitions in deterministic order to keep Pub/Sub and watermark sequence numbers strictly monotonic.
	idxSet := make(map[int]struct{}, len(assigned))
	idxs := make([]int, 0, len(assigned))
	for _, ae := range assigned {
		if _, ok := idxSet[ae.partIdx]; !ok {
			idxSet[ae.partIdx] = struct{}{}
			idxs = append(idxs, ae.partIdx)
		}
	}
	sort.Ints(idxs)
	for _, idx := range idxs {
		h.partitions[idx].mu.Lock()
	}
	defer func() {
		for i := len(idxs) - 1; i >= 0; i-- {
			h.partitions[idxs[i]].mu.Unlock()
		}
	}()

	now := d.mem.clock()
	pbMsgs := make([]*pubsubpb.PubsubMessage, len(assigned))
	seqs := make([]int64, len(assigned))

	for i := range assigned {
		p := h.partitions[assigned[i].partIdx]
		seq, offset, enq := p.nextSeqLocked(now)
		assigned[i].ev.SequenceNumber = seq
		assigned[i].ev.Offset = offset
		assigned[i].ev.EnqueuedTimeUTC = enq
		seqs[i] = seq

		data, attrs := encodeEventToPubSub(assigned[i].ev, assigned[i].partID, assigned[i].orderingKey, d.cfg.SchemaMode)
		pbMsgs[i] = &pubsubpb.PubsubMessage{
			Data:        data,
			OrderingKey: assigned[i].orderingKey,
			Attributes:  attrs,
		}
	}

	_, pubErr := d.topicAdmin.Publish(d.withAuditContext(ctx), &pubsubpb.PublishRequest{
		Topic:    d.fullTopic(h.meta.Name),
		Messages: pbMsgs,
	})
	if pubErr != nil {
		return nil, pubErr
	}

	for i := range assigned {
		p := h.partitions[assigned[i].partIdx]
		p.events = append(p.events, assigned[i].ev)
		if d.metrics != nil {
			d.metrics.EventsIngested.WithLabelValues(h.meta.Name, assigned[i].partID).Inc()
		}
	}
	return seqs, nil
}

func (d *PubSubDriver) OpenReceiver(ctx context.Context, linkID, hub, cg, partitionID string, sel Selector) error {
	if err := d.mem.OpenReceiver(ctx, linkID, hub, cg, partitionID, sel); err != nil {
		return err
	}
	if strings.TrimSpace(cg) == "" {
		cg = DefaultConsumerGroup
	}
	meta, ok := d.mem.GetHub(ctx, hub)
	if !ok {
		return nil
	}
	var seekTime time.Time
	now := d.mem.clock().UTC()
	switch sel.Kind {
	case SelectorEarliest:
		seekTime = now.Add(-meta.RetentionDuration)
	case SelectorLatest:
		seekTime = now
	case SelectorEnqueuedTime:
		seekTime = sel.Enqueued.UTC()
	case SelectorOffset:
		seekTime = ExtractPublishTimeFromSeq(sel.Offset).Add(-1 * time.Millisecond)
	case SelectorSequenceNumber:
		seekTime = ExtractPublishTimeFromSeq(sel.SeqNum).Add(-1 * time.Millisecond)
	}
	if !seekTime.IsZero() {
		if _, err := d.subAdmin.Seek(d.withAuditContext(ctx), &pubsubpb.SeekRequest{
			Subscription: d.fullSub(meta.Name, cg, partitionID),
			Target:       &pubsubpb.SeekRequest_Time{Time: timestamppb.New(seekTime)},
		}); err != nil {
			if status.Code(err) == codes.Unimplemented && d.cfg.PubSubEmulatorHost != "" {
				d.seekMu.Lock()
				if d.seekFallbackLinks == nil {
					d.seekFallbackLinks = make(map[string]bool)
				}
				d.seekFallbackLinks[linkID] = true
				d.seekMu.Unlock()
				return nil
			}
			d.mem.CloseReceiver(ctx, linkID)
			return err
		}
	}
	return nil
}

func (d *PubSubDriver) isSeekFallback(linkID string) bool {
	d.seekMu.Lock()
	defer d.seekMu.Unlock()
	return d.seekFallbackLinks[linkID]
}

func (d *PubSubDriver) pullOnce(ctx context.Context, subPath string, maxMsgs int32) (*pubsubpb.PullResponse, error) {
	pullCtx, cancel := context.WithTimeout(d.withAuditContext(ctx), 3*time.Second)
	defer cancel()
	resp, err := d.subAdmin.Pull(pullCtx, &pubsubpb.PullRequest{
		Subscription:      subPath,
		MaxMessages:       maxMsgs,
		ReturnImmediately: true,
	})
	if err != nil {
		if (status.Code(err) == codes.DeadlineExceeded || errors.Is(err, context.DeadlineExceeded)) && ctx.Err() == nil {
			return &pubsubpb.PullResponse{}, nil
		}
		return nil, err
	}
	return resp, nil
}

func (d *PubSubDriver) ReceiveEvents(ctx context.Context, linkID, hub, cg, partitionID string, max int, wait time.Duration) ([]EventData, error) {
	if max <= 0 {
		max = 1
	}
	if strings.TrimSpace(cg) == "" {
		cg = DefaultConsumerGroup
	}
	meta, ok := d.mem.GetHub(ctx, hub)
	if !ok {
		return nil, hubNotFoundErr(hub)
	}
	if !d.mem.ConsumerGroupExists(ctx, meta.Name, cg) {
		return nil, consumerGroupNotFoundErr(meta.Name, cg)
	}
	if _, err := ValidatePartitionID(partitionID, meta.PartitionCount); err != nil {
		return nil, err
	}

	d.mem.mu.RLock()
	rx := d.mem.receivers[linkID]
	var sel Selector
	var lastSeq int64
	if rx != nil {
		sel = rx.sel
		lastSeq = rx.lastSeq
	}
	d.mem.mu.RUnlock()

	subPath := d.fullSub(meta.Name, cg, partitionID)
	deadline := d.mem.clock().Add(wait)
	const maxDrainIters = 1024

	for iter := 0; iter < maxDrainIters; iter++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		pullResp, pullErr := d.pullOnce(ctx, subPath, int32(max))
		if pullErr != nil {
			return nil, pullErr
		}

		var matched []EventData
		var ackIDs []string
		for _, rm := range pullResp.GetReceivedMessages() {
			msg := rm.GetMessage()
			if msg == nil {
				continue
			}
			pubTime := time.Now().UTC()
			if msg.PublishTime != nil {
				pubTime = msg.PublishTime.AsTime().UTC()
			}
			ev := decodePubSubToEvent(msg.Data, msg.Attributes, msg.MessageId, pubTime, msg.OrderingKey)
			if rm.AckId != "" {
				ackIDs = append(ackIDs, rm.AckId)
			}
			if sel.Matches(ev) && ev.SequenceNumber > lastSeq {
				matched = append(matched, ev)
				lastSeq = ev.SequenceNumber
			}
		}

		if len(ackIDs) > 0 {
			if err := d.subAdmin.Acknowledge(d.withAuditContext(ctx), &pubsubpb.AcknowledgeRequest{
				Subscription: subPath,
				AckIds:       ackIDs,
			}); err != nil {
				return nil, err
			}
		}

		if len(matched) > 0 {
			for _, ev := range matched {
				d.mem.syncEventEnqueuedTime(meta.Name, partitionID, ev.SequenceNumber, ev.EnqueuedTimeUTC)
			}
			d.mem.advanceReceiverPastSeq(linkID, lastSeq)
			if d.metrics != nil {
				d.metrics.EventsDelivered.WithLabelValues(meta.Name, cg, partitionID).Add(float64(len(matched)))
			}
			return matched, nil
		}

		if len(ackIDs) > 0 {
			// Drained filtered-out messages; continue pulling immediately without sleeping.
			if wait > 0 && !d.mem.clock().Before(deadline) {
				return nil, nil
			}
			continue
		}

		if d.isSeekFallback(linkID) {
			if memOut, memErr := d.mem.tryReceiveOnce(linkID, meta.Name, cg, partitionID, max); memErr == nil && len(memOut) > 0 {
				return memOut, nil
			}
		}

		if wait <= 0 || !d.mem.clock().Before(deadline) {
			return nil, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(15 * time.Millisecond):
		}
	}
	return nil, nil
}

func (d *PubSubDriver) CloseReceiver(ctx context.Context, linkID string) {
	d.seekMu.Lock()
	delete(d.seekFallbackLinks, linkID)
	d.seekMu.Unlock()
	d.mem.CloseReceiver(ctx, linkID)
}
