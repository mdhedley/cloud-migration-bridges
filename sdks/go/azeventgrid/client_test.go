package azeventgrid

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/mdhedley/gcp-migration-bridges/sdks/go/core"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type fakeEventarcTransport struct {
	mu      sync.Mutex
	calls   []struct{ bus, jsonCE, reason string }
	nextErr error
}

func (f *fakeEventarcTransport) PublishJSON(ctx context.Context, bus, jsonCE string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.nextErr != nil {
		return f.nextErr
	}
	reason := ""
	if md, ok := metadata.FromOutgoingContext(ctx); ok {
		if vals := md.Get(core.MetadataRequestReason); len(vals) > 0 {
			reason = vals[0]
		}
	}
	f.calls = append(f.calls, struct{ bus, jsonCE, reason string }{bus, jsonCE, reason})
	return nil
}

type fakeNamespaceTransport struct {
	mu   sync.Mutex
	msgs []struct {
		topic string
		data  []byte
		attrs map[string]string
	}
	acked   []string
	modAcks []struct {
		ackID string
		secs  int32
	}
	failNextAck error
}

func (f *fakeNamespaceTransport) Publish(_ context.Context, topicPath string, data []byte, attrs map[string]string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.msgs = append(f.msgs, struct {
		topic string
		data  []byte
		attrs map[string]string
	}{topicPath, data, attrs})
	return fmt.Sprintf("go-ps-%d", len(f.msgs)), nil
}

func (f *fakeNamespaceTransport) Pull(_ context.Context, _ string, maxEvents int32) ([]PulledMessage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []PulledMessage
	for i, m := range f.msgs {
		if int32(len(out)) >= maxEvents {
			break
		}
		out = append(out, PulledMessage{
			AckID:           fmt.Sprintf("ack-go-%d", i+1),
			MessageID:       fmt.Sprintf("m-%d", i+1),
			Data:            m.data,
			Attributes:      m.attrs,
			DeliveryAttempt: 1,
		})
	}
	return out, nil
}

func (f *fakeNamespaceTransport) Acknowledge(_ context.Context, _ string, ackIDs []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failNextAck != nil {
		err := f.failNextAck
		f.failNextAck = nil
		return err
	}
	f.acked = append(f.acked, ackIDs...)
	return nil
}

func (f *fakeNamespaceTransport) ModifyAckDeadline(_ context.Context, _ string, ackIDs []string, seconds int32) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, id := range ackIDs {
		f.modAcks = append(f.modAcks, struct {
			ackID string
			secs  int32
		}{id, seconds})
	}
	return nil
}

func TestPublisherNativeActorSchemasAndLimits(t *testing.T) {
	ctx := t.Context()
	fakeEA := &fakeEventarcTransport{}
	base, err := NewPublisherClient(ctx, PublisherConfig{
		ProjectID:         "proj-go",
		Location:          "us-central1",
		TopicName:         "orders-topic",
		EventarcTransport: fakeEA,
	})
	if err != nil {
		t.Fatalf("NewPublisherClient: %v", err)
	}
	defer func() { _ = base.Close() }()
	if base.Native() == nil {
		t.Fatalf("expected non-nil Native() Eventarc PublisherClient")
	}

	scoped := base.ForAuditActor(core.AuditActor{
		Actor:     "alice@contoso.com",
		OIDCToken: "eyJhbGciOiJSUzI1NiJ9.go-eg-secret",
		AuthMode:  core.AuthModeFederatedPrincipal,
		Reason:    "checkout",
	})

	if err := scoped.PublishEvents(ctx, []EventGridEvent{{
		ID:          "eg-go-1",
		Topic:       "/domains/orders-domain/topics/tenant-alpha",
		Subject:     "/orders/1",
		EventType:   "Acme.OrderCreated",
		DataVersion: "1.0",
		Data:        map[string]any{"amount": 42},
	}}); err != nil {
		t.Fatalf("PublishEvents: %v", err)
	}
	if len(fakeEA.calls) != 1 {
		t.Fatalf("expected 1 call, got %d", len(fakeEA.calls))
	}
	var ce map[string]any
	_ = json.Unmarshal([]byte(fakeEA.calls[0].jsonCE), &ce)
	if ce["egdomaintopic"] != "tenant-alpha" || ce["actorsubject"] != "alice@contoso.com" {
		t.Fatalf("unexpected CloudEvent attrs: %+v", ce)
	}
	if !strings.Contains(fakeEA.calls[0].reason, "alice@contoso.com") {
		t.Fatalf("expected x-goog-request-reason with actor, got %q", fakeEA.calls[0].reason)
	}

	actorCtx := core.WithAuditActor(ctx, core.AuditActor{Actor: "ctx@contoso.com"})
	if err := base.PublishCloudEvents(actorCtx, []CloudEvent{{Source: "/acme", Type: "com.acme.ce"}}); err != nil {
		t.Fatalf("PublishCloudEvents: %v", err)
	}
	if !strings.Contains(fakeEA.calls[1].jsonCE, "ctx@contoso.com") {
		t.Fatalf("expected ctx actor in CloudEvent: %s", fakeEA.calls[1].jsonCE)
	}

	// 1 MiB limit
	err = base.PublishCloudEvents(ctx, []CloudEvent{{
		Source: "/big",
		Type:   "com.acme.big",
		Data:   map[string]any{"b": strings.Repeat("X", MaxEventBytes+64)},
	}})
	if !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("expected ErrPayloadTooLarge, got %v", err)
	}

	// gRPC error mapping
	fakeEA.nextErr = status.Error(codes.NotFound, "missing bus")
	err = base.PublishCloudEvents(ctx, []CloudEvent{{Source: "/s", Type: "t"}})
	if !errors.Is(err, ErrResourceNotFound) {
		t.Fatalf("expected ErrResourceNotFound, got %v", err)
	}
}

func TestNamespacePullLifecycleAndTokenLost(t *testing.T) {
	ctx := t.Context()
	fakeNS := &fakeNamespaceTransport{}
	ns, err := NewNamespaceClient(ctx, NamespaceConfig{
		ProjectID:          "proj-go",
		TopicName:          "orders-ns",
		SubscriptionName:   "orders-pull-sub",
		NamespaceTransport: fakeNS,
	})
	if err != nil {
		t.Fatalf("NewNamespaceClient: %v", err)
	}
	defer func() { _ = ns.Close() }()
	if ns.Native() == nil {
		t.Fatalf("expected non-nil Native() PubSubClient")
	}

	scoped := ns.ForAuditActor(core.AuditActor{Actor: "worker@contoso.com"})

	ids, err := scoped.PublishCloudEvents(ctx, []CloudEvent{
		{ID: "ns-go-1", Source: "/ns", Type: "com.acme.ns", Subject: "/orders/us/1", Data: map[string]any{"amount": 250}},
		{ID: "ns-go-2", Source: "/ns", Type: "com.acme.ns", Subject: "/orders/us/2", Data: map[string]any{"amount": 300}},
	})
	if err != nil || len(ids) != 2 {
		t.Fatalf("PublishCloudEvents: ids=%v err=%v", ids, err)
	}
	if fakeNS.msgs[0].attrs[core.AttrCEActorSubject] != "worker@contoso.com" {
		t.Fatalf("expected ce-actorsubject stamped, got %+v", fakeNS.msgs[0].attrs)
	}

	rcv, err := scoped.ReceiveCloudEvents(ctx, 2)
	if err != nil || len(rcv.Value) != 2 {
		t.Fatalf("ReceiveCloudEvents: %+v err=%v", rcv, err)
	}
	tok1 := rcv.Value[0].BrokerProperties.LockToken
	tok2 := rcv.Value[1].BrokerProperties.LockToken
	if !strings.HasPrefix(tok1, "EgV1.") {
		t.Fatalf("expected EgV1. token, got %q", tok1)
	}

	ren, err := scoped.RenewCloudEventLocks(ctx, []string{tok1})
	if err != nil || len(ren.SucceededLockTokens) != 1 {
		t.Fatalf("RenewCloudEventLocks: %+v err=%v", ren, err)
	}

	rel, err := scoped.ReleaseCloudEvents(ctx, []string{tok1}, 10)
	if err != nil || len(rel.SucceededLockTokens) != 1 {
		t.Fatalf("ReleaseCloudEvents: %+v err=%v", rel, err)
	}

	rej, err := scoped.RejectCloudEvents(ctx, []string{tok2, "EgV1.bogus"})
	if err != nil || len(rej.SucceededLockTokens) != 1 || len(rej.FailedLockTokens) != 1 || rej.FailedLockTokens[0].Error.Code != "TokenLost" {
		t.Fatalf("RejectCloudEvents: %+v err=%v", rej, err)
	}
	if fakeNS.msgs[len(fakeNS.msgs)-1].attrs["_eg_rejected"] != "true" {
		t.Fatalf("expected _eg_rejected=true in DLQ attrs: %+v", fakeNS.msgs[len(fakeNS.msgs)-1].attrs)
	}
}

func TestNamespaceExtensionsArrayLimitAndTransientLockRetention(t *testing.T) {
	ctx := t.Context()
	fakeNS := &fakeNamespaceTransport{}
	ns, err := NewNamespaceClient(ctx, NamespaceConfig{
		ProjectID:          "proj-go",
		TopicName:          "orders-ns",
		SubscriptionName:   "orders-pull-sub",
		NamespaceTransport: fakeNS,
	})
	if err != nil {
		t.Fatalf("NewNamespaceClient: %v", err)
	}
	defer func() { _ = ns.Close() }()

	// 1. Extensions & egdomaintopic preserved in JSON & Pub/Sub attrs
	ids, err := ns.PublishCloudEvents(ctx, []CloudEvent{
		{
			ID:         "ext-1",
			Source:     "/domains/orders-domain",
			Type:       "com.acme.domain",
			Data:       map[string]any{"k": "v"},
			Extensions: map[string]any{"egdomaintopic": "tenant-alpha", "customext": "abc"},
		},
	})
	if err != nil || len(ids) != 1 {
		t.Fatalf("PublishCloudEvents with extensions: ids=%v err=%v", ids, err)
	}
	if fakeNS.msgs[0].attrs["egdomaintopic"] != "tenant-alpha" {
		t.Fatalf("expected egdomaintopic attr, got %+v", fakeNS.msgs[0].attrs)
	}
	var ceMap map[string]any
	if err := json.Unmarshal(fakeNS.msgs[0].data, &ceMap); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if ceMap["egdomaintopic"] != "tenant-alpha" || ceMap["customext"] != "abc" {
		t.Fatalf("expected extensions in JSON payload, got %+v", ceMap)
	}

	// 2. Exact JSON-array 1 MiB limit enforcement (two events whose array framing pushes total over MaxEventBytes)
	halfPayload := strings.Repeat("A", (MaxEventBytes/2)+64)
	_, err = ns.PublishCloudEvents(ctx, []CloudEvent{
		{ID: "b1", Source: "/ns", Type: "t", Data: map[string]any{"p": halfPayload}},
		{ID: "b2", Source: "/ns", Type: "t", Data: map[string]any{"p": halfPayload}},
	})
	if !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("expected ErrPayloadTooLarge for oversized array batch, got %v", err)
	}

	// 3. Transient ServiceUnavailable retains lockToken for retry
	rcv, err := ns.ReceiveCloudEvents(ctx, 1)
	if err != nil || len(rcv.Value) != 1 {
		t.Fatalf("ReceiveCloudEvents: %+v err=%v", rcv, err)
	}
	tok := rcv.Value[0].BrokerProperties.LockToken

	fakeNS.mu.Lock()
	fakeNS.failNextAck = status.Error(codes.Unavailable, "transient")
	fakeNS.mu.Unlock()

	res1, err := ns.AcknowledgeCloudEvents(ctx, []string{tok})
	if err != nil || len(res1.SucceededLockTokens) != 0 || len(res1.FailedLockTokens) != 1 || res1.FailedLockTokens[0].Error.Code != "ServiceUnavailable" {
		t.Fatalf("expected transient failure without evicting token, got %+v err=%v", res1, err)
	}

	res2, err := ns.AcknowledgeCloudEvents(ctx, []string{tok})
	if err != nil || len(res2.SucceededLockTokens) != 1 || len(res2.FailedLockTokens) != 0 {
		t.Fatalf("expected retry ack to succeed, got %+v err=%v", res2, err)
	}
}

func TestMapGCPErrorContextDeadlineExceeded(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "bare", err: context.DeadlineExceeded},
		{name: "wrapped", err: fmt.Errorf("ack retry exhausted: %w", context.DeadlineExceeded)},
	} {
		mapped := mapGCPError(tc.err)
		var egErr *Error
		if !errors.As(mapped, &egErr) {
			t.Fatalf("%s: expected *Error, got %T", tc.name, mapped)
		}
		if egErr.Code != "ServiceUnavailable" || egErr.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("%s: unexpected error code/status: %+v", tc.name, egErr)
		}
		if !errors.Is(mapped, ErrTransient) {
			t.Fatalf("%s: expected errors.Is(mapped, ErrTransient)", tc.name)
		}
	}

	ctx := t.Context()
	fakeNS := &fakeNamespaceTransport{}
	ns, err := NewNamespaceClient(ctx, NamespaceConfig{
		ProjectID:          "proj-go",
		TopicName:          "orders-ns",
		SubscriptionName:   "orders-pull-sub",
		NamespaceTransport: fakeNS,
	})
	if err != nil {
		t.Fatalf("NewNamespaceClient: %v", err)
	}
	defer func() { _ = ns.Close() }()

	_, err = ns.PublishCloudEvents(ctx, []CloudEvent{{ID: "dl-1", Source: "/ns", Type: "com.acme.dl"}})
	if err != nil {
		t.Fatalf("PublishCloudEvents: %v", err)
	}
	rcv, err := ns.ReceiveCloudEvents(ctx, 1)
	if err != nil || len(rcv.Value) != 1 {
		t.Fatalf("ReceiveCloudEvents: %+v err=%v", rcv, err)
	}
	tok := rcv.Value[0].BrokerProperties.LockToken

	fakeNS.mu.Lock()
	fakeNS.failNextAck = fmt.Errorf("retry exhausted: %w", context.DeadlineExceeded)
	fakeNS.mu.Unlock()

	res1, err := ns.AcknowledgeCloudEvents(ctx, []string{tok})
	if err != nil || len(res1.SucceededLockTokens) != 0 || len(res1.FailedLockTokens) != 1 || res1.FailedLockTokens[0].Error.Code != "ServiceUnavailable" {
		t.Fatalf("expected ServiceUnavailable without evicting token, got %+v err=%v", res1, err)
	}
	res2, err := ns.AcknowledgeCloudEvents(ctx, []string{tok})
	if err != nil || len(res2.SucceededLockTokens) != 1 || len(res2.FailedLockTokens) != 0 {
		t.Fatalf("expected retry ack to succeed, got %+v err=%v", res2, err)
	}
}

func TestClientCloseIdempotentRace(t *testing.T) {
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "/nonexistent")
	ctx := t.Context()

	pub, err := NewPublisherClient(ctx, PublisherConfig{ProjectID: "proj-go"})
	if err != nil {
		t.Fatalf("NewPublisherClient: %v", err)
	}
	ns, err := NewNamespaceClient(ctx, NamespaceConfig{ProjectID: "proj-go"})
	if err != nil {
		_ = pub.Close()
		t.Fatalf("NewNamespaceClient: %v", err)
	}

	pubClone := pub.ForAuditActor(core.AuditActor{Actor: "clone@contoso.com"})
	if err := pubClone.Close(); err != nil {
		t.Fatalf("pubClone.Close: %v", err)
	}
	nsClone := ns.ForAuditActor(core.AuditActor{Actor: "clone@contoso.com"})
	if err := nsClone.Close(); err != nil {
		t.Fatalf("nsClone.Close: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			if err := pub.Close(); err != nil {
				t.Errorf("concurrent pub.Close: %v", err)
			}
		}()
		go func() {
			defer wg.Done()
			if err := ns.Close(); err != nil {
				t.Errorf("concurrent ns.Close: %v", err)
			}
		}()
	}
	wg.Wait()

	if err := pub.Close(); err != nil {
		t.Fatalf("second sequential pub.Close: %v", err)
	}
	if err := ns.Close(); err != nil {
		t.Fatalf("second sequential ns.Close: %v", err)
	}
}
