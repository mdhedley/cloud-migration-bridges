package emulators

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type psPublishedMsg struct {
	seq         uint64
	publishTime time.Time
	msg         *pubsubpb.PubsubMessage
}

type psSubMsg struct {
	ackID            string
	seq              uint64
	publishTime      time.Time
	msg              *pubsubpb.PubsubMessage
	acked            bool
	outstandingUntil time.Time
	deliveryAttempt  int32
}

type psTopic struct {
	proto *pubsubpb.Topic
	msgs  []*psPublishedMsg
}

type psSub struct {
	proto       *pubsubpb.Subscription
	topic       string
	ackDeadline time.Duration
	deliveries  []*psSubMsg
	notifyCh    chan struct{}
}

func (s *psSub) notify() {
	if s.notifyCh != nil {
		close(s.notifyCh)
		s.notifyCh = make(chan struct{})
	}
}

// PubSubEmulator implements stateful Pub/Sub v1 PublisherServer + SubscriberServer
// over gRPC and REST JSON without pstest's Seek nil-pointer panic or single-message
// per ordering-key Pull truncation.
type PubSubEmulator struct {
	pubsubpb.UnimplementedPublisherServer
	pubsubpb.UnimplementedSubscriberServer

	mu     sync.Mutex
	topics map[string]*psTopic
	subs   map[string]*psSub
	msgSeq atomic.Uint64
	ackSeq atomic.Uint64
}

// NewPubSubEmulator creates a new stateful Pub/Sub emulator.
func NewPubSubEmulator() *PubSubEmulator {
	return &PubSubEmulator{
		topics: make(map[string]*psTopic),
		subs:   make(map[string]*psSub),
	}
}

// Close satisfies io.Closer for lifecycle symmetry.
func (p *PubSubEmulator) Close() error {
	return nil
}

// Handler returns an HTTP/1.1 + h2c + gRPC handler serving Pub/Sub gRPC and REST v1.
func (p *PubSubEmulator) Handler() http.Handler {
	grpcSrv := grpc.NewServer()
	pubsubpb.RegisterPublisherServer(grpcSrv, p)
	pubsubpb.RegisterSubscriberServer(grpcSrv, p)

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("/v1/", p.handleREST)

	root := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor == 2 && strings.HasPrefix(r.Header.Get("Content-Type"), "application/grpc") {
			grpcSrv.ServeHTTP(w, r)
			return
		}
		mux.ServeHTTP(w, r)
	})
	return h2c.NewHandler(root, &http2.Server{})
}

func (p *PubSubEmulator) handleREST(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "Only GET is supported on Pub/Sub REST endpoint")
		return
	}
	escaped := strings.TrimPrefix(r.URL.EscapedPath(), "/v1/")
	parts := strings.Split(escaped, "/")
	if len(parts) != 3 || parts[0] != "projects" {
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "Unknown Pub/Sub REST path")
		return
	}
	proj, _ := url.PathUnescape(parts[1])
	pageSize := int32(0)
	if ps := r.URL.Query().Get("pageSize"); ps != "" {
		if n, err := strconv.Atoi(ps); err == nil && n > 0 {
			pageSize = int32(n)
		}
	}
	pageToken := r.URL.Query().Get("pageToken")

	switch parts[2] {
	case "topics":
		resp, err := p.ListTopics(r.Context(), &pubsubpb.ListTopicsRequest{
			Project:   "projects/" + proj,
			PageSize:  pageSize,
			PageToken: pageToken,
		})
		if err != nil {
			writeGRPCStatusAsHTTP(w, err)
			return
		}
		b, err := protojson.MarshalOptions{EmitUnpopulated: false}.Marshal(resp)
		if err != nil {
			writeJSONError(w, http.StatusInternalServerError, "INTERNAL", err.Error())
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(b)

	case "subscriptions":
		resp, err := p.ListSubscriptions(r.Context(), &pubsubpb.ListSubscriptionsRequest{
			Project:   "projects/" + proj,
			PageSize:  pageSize,
			PageToken: pageToken,
		})
		if err != nil {
			writeGRPCStatusAsHTTP(w, err)
			return
		}
		b, err := protojson.MarshalOptions{EmitUnpopulated: false}.Marshal(resp)
		if err != nil {
			writeJSONError(w, http.StatusInternalServerError, "INTERNAL", err.Error())
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(b)

	default:
		writeJSONError(w, http.StatusNotFound, "NOT_FOUND", "Unknown Pub/Sub REST resource")
	}
}

func (p *PubSubEmulator) CreateTopic(_ context.Context, req *pubsubpb.Topic) (*pubsubpb.Topic, error) {
	if req == nil || strings.TrimSpace(req.Name) == "" {
		return nil, status.Error(codes.InvalidArgument, "topic name is required")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, exists := p.topics[req.Name]; exists {
		return nil, status.Errorf(codes.AlreadyExists, "topic %q already exists", req.Name)
	}
	cp := proto.Clone(req).(*pubsubpb.Topic)
	p.topics[req.Name] = &psTopic{proto: cp}
	return proto.Clone(cp).(*pubsubpb.Topic), nil
}

func (p *PubSubEmulator) GetTopic(_ context.Context, req *pubsubpb.GetTopicRequest) (*pubsubpb.Topic, error) {
	if req == nil || req.Topic == "" {
		return nil, status.Error(codes.InvalidArgument, "topic is required")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	t, ok := p.topics[req.Topic]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "topic %q not found", req.Topic)
	}
	return proto.Clone(t.proto).(*pubsubpb.Topic), nil
}

func (p *PubSubEmulator) ListTopics(_ context.Context, req *pubsubpb.ListTopicsRequest) (*pubsubpb.ListTopicsResponse, error) {
	if req == nil || req.Project == "" {
		return nil, status.Error(codes.InvalidArgument, "project is required")
	}
	prefix := strings.TrimRight(req.Project, "/") + "/topics/"
	p.mu.Lock()
	var matched []*pubsubpb.Topic
	for name, t := range p.topics {
		if strings.HasPrefix(name, prefix) {
			matched = append(matched, proto.Clone(t.proto).(*pubsubpb.Topic))
		}
	}
	p.mu.Unlock()

	sort.Slice(matched, func(i, j int) bool { return matched[i].Name < matched[j].Name })
	startIdx := 0
	if req.PageToken != "" {
		if idx, err := strconv.Atoi(req.PageToken); err == nil && idx >= 0 && idx <= len(matched) {
			startIdx = idx
		}
	}
	matched = matched[startIdx:]
	nextToken := ""
	if req.PageSize > 0 && int(req.PageSize) < len(matched) {
		nextToken = strconv.Itoa(startIdx + int(req.PageSize))
		matched = matched[:req.PageSize]
	}
	return &pubsubpb.ListTopicsResponse{Topics: matched, NextPageToken: nextToken}, nil
}

func (p *PubSubEmulator) DeleteTopic(_ context.Context, req *pubsubpb.DeleteTopicRequest) (*emptypb.Empty, error) {
	if req == nil || req.Topic == "" {
		return nil, status.Error(codes.InvalidArgument, "topic is required")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.topics[req.Topic]; !ok {
		return nil, status.Errorf(codes.NotFound, "topic %q not found", req.Topic)
	}
	delete(p.topics, req.Topic)
	return &emptypb.Empty{}, nil
}

func (p *PubSubEmulator) Publish(_ context.Context, req *pubsubpb.PublishRequest) (*pubsubpb.PublishResponse, error) {
	if req == nil || req.Topic == "" {
		return nil, status.Error(codes.InvalidArgument, "topic is required")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	t, ok := p.topics[req.Topic]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "topic %q not found", req.Topic)
	}
	ids := p.publishLocked(t, req.Messages)
	return &pubsubpb.PublishResponse{MessageIds: ids}, nil
}

func (p *PubSubEmulator) publishLocked(t *psTopic, msgs []*pubsubpb.PubsubMessage) []string {
	ids := make([]string, 0, len(msgs))
	for _, raw := range msgs {
		seq := p.msgSeq.Add(1)
		now := time.Now().UTC()
		msgID := fmt.Sprintf("msg-%d", seq)
		cp := &pubsubpb.PubsubMessage{
			Data:        append([]byte(nil), raw.Data...),
			Attributes:  maps.Clone(raw.Attributes),
			MessageId:   msgID,
			PublishTime: timestamppb.New(now),
			OrderingKey: raw.OrderingKey,
		}
		pub := &psPublishedMsg{
			seq:         seq,
			publishTime: now,
			msg:         cp,
		}
		t.msgs = append(t.msgs, pub)
		ids = append(ids, msgID)

		for _, sub := range p.subs {
			if sub.topic != t.proto.Name {
				continue
			}
			if !matchesPSFilter(cp, sub.proto.Filter) {
				continue
			}
			ackID := fmt.Sprintf("ack-%d", p.ackSeq.Add(1))
			sub.deliveries = append(sub.deliveries, &psSubMsg{
				ackID:       ackID,
				seq:         seq,
				publishTime: now,
				msg:         proto.Clone(cp).(*pubsubpb.PubsubMessage),
			})
			sub.notify()
		}
	}
	return ids
}

func (p *PubSubEmulator) CreateSubscription(_ context.Context, req *pubsubpb.Subscription) (*pubsubpb.Subscription, error) {
	if req == nil || strings.TrimSpace(req.Name) == "" || strings.TrimSpace(req.Topic) == "" {
		return nil, status.Error(codes.InvalidArgument, "subscription name and topic are required")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, exists := p.subs[req.Name]; exists {
		return nil, status.Errorf(codes.AlreadyExists, "subscription %q already exists", req.Name)
	}
	if _, ok := p.topics[req.Topic]; !ok {
		return nil, status.Errorf(codes.NotFound, "topic %q not found", req.Topic)
	}
	cp := proto.Clone(req).(*pubsubpb.Subscription)
	ackSecs := cp.AckDeadlineSeconds
	if ackSecs <= 0 {
		ackSecs = 10
		cp.AckDeadlineSeconds = ackSecs
	}
	p.subs[req.Name] = &psSub{
		proto:       cp,
		topic:       req.Topic,
		ackDeadline: time.Duration(ackSecs) * time.Second,
		notifyCh:    make(chan struct{}),
	}
	return proto.Clone(cp).(*pubsubpb.Subscription), nil
}

func (p *PubSubEmulator) GetSubscription(_ context.Context, req *pubsubpb.GetSubscriptionRequest) (*pubsubpb.Subscription, error) {
	if req == nil || req.Subscription == "" {
		return nil, status.Error(codes.InvalidArgument, "subscription is required")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	sub, ok := p.subs[req.Subscription]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "subscription %q not found", req.Subscription)
	}
	return proto.Clone(sub.proto).(*pubsubpb.Subscription), nil
}

func (p *PubSubEmulator) UpdateSubscription(_ context.Context, req *pubsubpb.UpdateSubscriptionRequest) (*pubsubpb.Subscription, error) {
	if req == nil || req.Subscription == nil || req.Subscription.Name == "" {
		return nil, status.Error(codes.InvalidArgument, "subscription is required")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	sub, ok := p.subs[req.Subscription.Name]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "subscription %q not found", req.Subscription.Name)
	}
	if req.Subscription.AckDeadlineSeconds > 0 {
		sub.proto.AckDeadlineSeconds = req.Subscription.AckDeadlineSeconds
		sub.ackDeadline = time.Duration(req.Subscription.AckDeadlineSeconds) * time.Second
	}
	if req.Subscription.MessageRetentionDuration != nil {
		sub.proto.MessageRetentionDuration = req.Subscription.MessageRetentionDuration
	}
	if req.Subscription.DeadLetterPolicy != nil {
		sub.proto.DeadLetterPolicy = proto.Clone(req.Subscription.DeadLetterPolicy).(*pubsubpb.DeadLetterPolicy)
	}
	return proto.Clone(sub.proto).(*pubsubpb.Subscription), nil
}

func (p *PubSubEmulator) ListSubscriptions(_ context.Context, req *pubsubpb.ListSubscriptionsRequest) (*pubsubpb.ListSubscriptionsResponse, error) {
	if req == nil || req.Project == "" {
		return nil, status.Error(codes.InvalidArgument, "project is required")
	}
	prefix := strings.TrimRight(req.Project, "/") + "/subscriptions/"
	p.mu.Lock()
	var matched []*pubsubpb.Subscription
	for name, sub := range p.subs {
		if strings.HasPrefix(name, prefix) {
			matched = append(matched, proto.Clone(sub.proto).(*pubsubpb.Subscription))
		}
	}
	p.mu.Unlock()

	sort.Slice(matched, func(i, j int) bool { return matched[i].Name < matched[j].Name })
	startIdx := 0
	if req.PageToken != "" {
		if idx, err := strconv.Atoi(req.PageToken); err == nil && idx >= 0 && idx <= len(matched) {
			startIdx = idx
		}
	}
	matched = matched[startIdx:]
	nextToken := ""
	if req.PageSize > 0 && int(req.PageSize) < len(matched) {
		nextToken = strconv.Itoa(startIdx + int(req.PageSize))
		matched = matched[:req.PageSize]
	}
	return &pubsubpb.ListSubscriptionsResponse{Subscriptions: matched, NextPageToken: nextToken}, nil
}

func (p *PubSubEmulator) DeleteSubscription(_ context.Context, req *pubsubpb.DeleteSubscriptionRequest) (*emptypb.Empty, error) {
	if req == nil || req.Subscription == "" {
		return nil, status.Error(codes.InvalidArgument, "subscription is required")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	sub, ok := p.subs[req.Subscription]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "subscription %q not found", req.Subscription)
	}
	delete(p.subs, req.Subscription)
	if sub.notifyCh != nil {
		close(sub.notifyCh)
		sub.notifyCh = nil
	}
	return &emptypb.Empty{}, nil
}

func (p *PubSubEmulator) Pull(ctx context.Context, req *pubsubpb.PullRequest) (*pubsubpb.PullResponse, error) {
	if req == nil || req.Subscription == "" {
		return nil, status.Error(codes.InvalidArgument, "subscription is required")
	}
	maxMsgs := int(req.MaxMessages)
	if maxMsgs <= 0 {
		maxMsgs = 100
	}

	for {
		p.mu.Lock()
		sub, ok := p.subs[req.Subscription]
		if !ok {
			p.mu.Unlock()
			return nil, status.Errorf(codes.NotFound, "subscription %q not found", req.Subscription)
		}
		received := p.pullLocked(sub, maxMsgs)
		notifyCh := sub.notifyCh
		p.mu.Unlock()

		if len(received) > 0 || req.ReturnImmediately {
			return &pubsubpb.PullResponse{ReceivedMessages: received}, nil
		}
		select {
		case <-ctx.Done():
			return &pubsubpb.PullResponse{}, nil
		case <-notifyCh:
		}
	}
}

func (p *PubSubEmulator) pullLocked(sub *psSub, maxMsgs int) []*pubsubpb.ReceivedMessage {
	now := time.Now().UTC()
	blockedOrderKeys := make(map[string]bool)
	if sub.proto.EnableMessageOrdering {
		for _, m := range sub.deliveries {
			if !m.acked && now.Before(m.outstandingUntil) && m.msg != nil && m.msg.OrderingKey != "" {
				blockedOrderKeys[m.msg.OrderingKey] = true
			}
		}
	}

	var received []*pubsubpb.ReceivedMessage
	for _, m := range sub.deliveries {
		if m.acked || now.Before(m.outstandingUntil) {
			continue
		}
		if sub.proto.EnableMessageOrdering && m.msg != nil && m.msg.OrderingKey != "" {
			if blockedOrderKeys[m.msg.OrderingKey] {
				continue
			}
		}
		if sub.proto.DeadLetterPolicy != nil && sub.proto.DeadLetterPolicy.MaxDeliveryAttempts > 0 &&
			m.deliveryAttempt >= sub.proto.DeadLetterPolicy.MaxDeliveryAttempts {
			m.acked = true
			if dlTopic, ok := p.topics[sub.proto.DeadLetterPolicy.DeadLetterTopic]; ok && m.msg != nil {
				p.publishLocked(dlTopic, []*pubsubpb.PubsubMessage{m.msg})
			}
			continue
		}
		m.deliveryAttempt++
		m.outstandingUntil = now.Add(sub.ackDeadline)
		rm := &pubsubpb.ReceivedMessage{
			AckId:   m.ackID,
			Message: proto.Clone(m.msg).(*pubsubpb.PubsubMessage),
		}
		if sub.proto.DeadLetterPolicy != nil {
			rm.DeliveryAttempt = m.deliveryAttempt
		}
		received = append(received, rm)
		if len(received) >= maxMsgs {
			break
		}
	}
	return received
}

func (p *PubSubEmulator) Acknowledge(_ context.Context, req *pubsubpb.AcknowledgeRequest) (*emptypb.Empty, error) {
	if req == nil || req.Subscription == "" {
		return nil, status.Error(codes.InvalidArgument, "subscription is required")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	sub, ok := p.subs[req.Subscription]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "subscription %q not found", req.Subscription)
	}
	ackSet := make(map[string]struct{}, len(req.AckIds))
	for _, id := range req.AckIds {
		ackSet[id] = struct{}{}
	}
	for _, m := range sub.deliveries {
		if _, ok := ackSet[m.ackID]; ok {
			m.acked = true
		}
	}
	return &emptypb.Empty{}, nil
}

func (p *PubSubEmulator) ModifyAckDeadline(_ context.Context, req *pubsubpb.ModifyAckDeadlineRequest) (*emptypb.Empty, error) {
	if req == nil || req.Subscription == "" {
		return nil, status.Error(codes.InvalidArgument, "subscription is required")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	sub, ok := p.subs[req.Subscription]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "subscription %q not found", req.Subscription)
	}
	ackSet := make(map[string]struct{}, len(req.AckIds))
	for _, id := range req.AckIds {
		ackSet[id] = struct{}{}
	}
	deadline := time.Now().UTC().Add(time.Duration(req.AckDeadlineSeconds) * time.Second)
	for _, m := range sub.deliveries {
		if _, ok := ackSet[m.ackID]; ok && !m.acked {
			m.outstandingUntil = deadline
		}
	}
	if req.AckDeadlineSeconds == 0 {
		sub.notify()
	}
	return &emptypb.Empty{}, nil
}

func (p *PubSubEmulator) Seek(_ context.Context, req *pubsubpb.SeekRequest) (*pubsubpb.SeekResponse, error) {
	if req == nil || req.Subscription == "" {
		return nil, status.Error(codes.InvalidArgument, "subscription is required")
	}
	tVal, ok := req.Target.(*pubsubpb.SeekRequest_Time)
	if !ok || tVal.Time == nil {
		return nil, status.Error(codes.InvalidArgument, "time target is required")
	}
	target := tVal.Time.AsTime()

	p.mu.Lock()
	defer p.mu.Unlock()
	sub, ok := p.subs[req.Subscription]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "subscription %q not found", req.Subscription)
	}
	topic := p.topics[sub.topic]
	if topic == nil {
		return &pubsubpb.SeekResponse{}, nil
	}

	sub.deliveries = sub.deliveries[:0]
	for _, pm := range topic.msgs {
		if pm.publishTime.Before(target) {
			continue
		}
		if !matchesPSFilter(pm.msg, sub.proto.Filter) {
			continue
		}
		ackID := fmt.Sprintf("ack-%d", p.ackSeq.Add(1))
		sub.deliveries = append(sub.deliveries, &psSubMsg{
			ackID:       ackID,
			seq:         pm.seq,
			publishTime: pm.publishTime,
			msg:         proto.Clone(pm.msg).(*pubsubpb.PubsubMessage),
		})
	}
	sub.notify()
	return &pubsubpb.SeekResponse{}, nil
}

func matchesPSFilter(msg *pubsubpb.PubsubMessage, filter string) bool {
	f := strings.TrimSpace(filter)
	if f == "" {
		return true
	}
	// Support simple AIP-160 attribute equality expressions like: attributes.k = "v"
	if strings.HasPrefix(f, "attributes.") {
		rest := strings.TrimPrefix(f, "attributes.")
		if k, v, ok := strings.Cut(rest, "="); ok {
			key := strings.TrimSpace(k)
			val := strings.Trim(strings.TrimSpace(v), `"'`)
			return msg != nil && msg.Attributes[key] == val
		}
	}
	return true
}
