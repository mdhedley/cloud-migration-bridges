package awseventbridge

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	pubsub "cloud.google.com/go/pubsub/v2"
	"github.com/mdhedley/gcp-migration-bridges/sdks/go/core"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type publishedRec struct {
	Topic  string
	Data   []byte
	Attrs  map[string]string
	Reason string
}

type fakeTransport struct {
	published []publishedRec
	topics    map[string]bool
	nextErr   error
}

func (f *fakeTransport) Publish(ctx context.Context, topicPath string, data []byte, attrs map[string]string) (string, error) {
	if f.nextErr != nil {
		return "", f.nextErr
	}
	if !f.topics[topicPath] {
		return "", status.Error(codes.NotFound, "missing topic")
	}
	var reason string
	if md, ok := metadata.FromOutgoingContext(ctx); ok {
		vals := md.Get(core.MetadataRequestReason)
		if len(vals) > 0 {
			reason = vals[0]
		}
	}
	f.published = append(f.published, publishedRec{
		Topic:  topicPath,
		Data:   append([]byte(nil), data...),
		Attrs:  attrs,
		Reason: reason,
	})
	return "go-eb-1", nil
}

func (f *fakeTransport) TopicExists(_ context.Context, topicPath string) (bool, error) {
	if !f.topics[topicPath] {
		return false, status.Error(codes.NotFound, "missing bus")
	}
	return true, nil
}

func TestNativeAuditActorAndCloudEvents(t *testing.T) {
	tr := &fakeTransport{
		topics: map[string]bool{"projects/proj-go/topics/eb-default": true},
	}
	client, err := NewClient(context.Background(), ClientOptions{
		ProjectID: "proj-go",
		Transport: tr,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = client.Close() }()

	if _, ok := any(client.Native()).(*pubsub.Client); !ok {
		t.Fatalf("expected *pubsub.Client from Native()")
	}

	actor := core.AuditActor{
		Actor:     "arn:aws:sts::123456789012:assumed-role/app/go",
		OIDCToken: "eyJhbGciOiJSUzI1NiJ9.go-secret",
		AuthMode:  core.AuthModeFederatedPrincipal,
		Reason:    "checkout",
	}
	scoped := client.ForAuditActor(actor)
	if scoped == client {
		t.Fatalf("expected new client from ForAuditActor")
	}

	ts := time.Unix(1764266400, 0).UTC()
	out, err := scoped.PutEvents(context.Background(), []PutEventsRequestEntry{{
		Time:         &ts,
		Source:       "com.acme.checkout",
		DetailType:   "Order Completed",
		Detail:       `{"orderId":"ord-1"}`,
		Resources:    []string{"arn:aws:s3:::orders"},
		EventBusName: "default",
		TraceHeader:  "Root=1-67475e20-12a4b8c9d0e1f2a3b4c5d6e7;Parent=53995c3f42cd8ad8;Sampled=1",
	}})
	if err != nil {
		t.Fatalf("PutEvents: %v", err)
	}
	if out.FailedEntryCount != 0 || len(out.Entries) != 1 || out.Entries[0].EventID != "go-eb-1" {
		t.Fatalf("unexpected PutEvents output: %+v", out)
	}

	rec := tr.published[0]
	if rec.Attrs[core.AttrCEActorSubject] != actor.Actor {
		t.Errorf("ce-actorsubject = %q, want %q", rec.Attrs[core.AttrCEActorSubject], actor.Actor)
	}
	if rec.Attrs["ce-type"] != "eb.com.acme.checkout.Order_Completed" {
		t.Errorf("ce-type = %q", rec.Attrs["ce-type"])
	}
	if rec.Attrs["ebdetailtype"] != "Order Completed" {
		t.Errorf("ebdetailtype = %q", rec.Attrs["ebdetailtype"])
	}
	if !strings.Contains(rec.Attrs["traceparent"], "67475e2012a4b8c9d0e1f2a3b4c5d6e7") {
		t.Errorf("traceparent = %q", rec.Attrs["traceparent"])
	}
	if !strings.Contains(rec.Reason, "src=events.PutEvents") {
		t.Errorf("reason = %q", rec.Reason)
	}
	if strings.Contains(actor.String(), "go-secret") {
		t.Errorf("actor leaked oidcToken: %s", actor.String())
	}

	ctxWith := core.WithAuditActor(context.Background(), core.AuditActor{Actor: "ctx@corp.com"})
	if _, err := client.PutEvents(ctxWith, []PutEventsRequestEntry{{Source: "s", DetailType: "t", Detail: `{"ok":true}`}}); err != nil {
		t.Fatalf("PutEvents with context actor: %v", err)
	}
	if tr.published[1].Attrs[core.AttrCEActorSubject] != "ctx@corp.com" {
		t.Errorf("context actor = %q", tr.published[1].Attrs[core.AttrCEActorSubject])
	}
}

func TestLimitsPartialFailurePatternAndErrors(t *testing.T) {
	tr := &fakeTransport{
		topics: map[string]bool{"projects/proj-go/topics/eb-default": true},
	}
	client, err := NewClient(context.Background(), ClientOptions{
		ProjectID:  "proj-go",
		SchemaMode: core.StrictEnvelope,
		Transport:  tr,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = client.Close() }()

	ts := time.Unix(1764266400, 0).UTC()
	base := PutEventsRequestEntry{
		Time:         &ts,
		Source:       "com.acme.limit",
		DetailType:   "SizeBoundary",
		Resources:    []string{"arn:aws:s3:::b"},
		TraceHeader:  "Root=1-67475e20-12a4b8c9d0e1f2a3b4c5d6e7",
		Detail:       `{"p":""}`,
		EventBusName: "default",
	}
	pad := MaxPutEventsBytes - EntryByteSize(base)
	okEntry := base
	okEntry.Detail = `{"p":"` + strings.Repeat("A", pad) + `"}`
	if EntryByteSize(okEntry) != 262144 {
		t.Fatalf("EntryByteSize = %d, want 262144", EntryByteSize(okEntry))
	}
	okOut, err := client.PutEvents(context.Background(), []PutEventsRequestEntry{okEntry})
	if err != nil || okOut.FailedEntryCount != 0 {
		t.Fatalf("exact 262144B failed: %+v err=%v", okOut, err)
	}
	var strictDoc map[string]any
	_ = json.Unmarshal(tr.published[0].Data, &strictDoc)
	if strictDoc["version"] != "0" {
		t.Errorf("expected strict envelope version=0, got %v", strictDoc)
	}

	over := base
	over.Detail = `{"p":"` + strings.Repeat("A", pad+1) + `"}`
	if _, err := client.PutEvents(context.Background(), []PutEventsRequestEntry{over}); !errors.Is(err, ErrValidation) {
		t.Errorf("262145B err = %v, want ErrValidation", err)
	}
	if _, err := client.PutEvents(context.Background(), nil); !errors.Is(err, ErrValidation) {
		t.Errorf("0 entries err = %v, want ErrValidation", err)
	}
	eleven := make([]PutEventsRequestEntry, 11)
	for i := range eleven {
		eleven[i] = PutEventsRequestEntry{Source: "s", DetailType: "t", Detail: "{}"}
	}
	if _, err := client.PutEvents(context.Background(), eleven); !errors.Is(err, ErrValidation) {
		t.Errorf("11 entries err = %v, want ErrValidation", err)
	}

	partial, err := client.PutEvents(context.Background(), []PutEventsRequestEntry{
		{Source: "com.acme.ok", DetailType: "Good", Detail: `{"ok":true}`},
		{Source: "com.acme.bad", DetailType: "Bad", Detail: "NOT_JSON"},
		{DetailType: "MissingSource", Detail: `{"x":1}`},
	})
	if err != nil || partial.FailedEntryCount != 2 {
		t.Fatalf("partial unexpected: %+v err=%v", partial, err)
	}
	if partial.Entries[0].ErrorCode != "" || partial.Entries[1].ErrorCode != "MalformedDetail" || partial.Entries[2].ErrorCode != "InvalidArgument" {
		t.Fatalf("partial entries mismatch: %+v", partial.Entries)
	}

	matched, err := client.TestEventPattern(
		`{"$or":[{"detail":{"amount":[{"numeric":[">=",10,"<",50]}],"ip":[{"cidr":"10.0.0.0/8"}],"env":[{"anything-but":["dev"]}]}},{"detail":{"vip":[true]}}]}`,
		`{"detail":{"amount":25,"ip":"10.1.2.3","env":"prod"}}`,
	)
	if err != nil || !matched {
		t.Fatalf("TestEventPattern positive: matched=%v err=%v", matched, err)
	}
	matchedNeg, err := client.TestEventPattern(`{"detail":{"coupon":[{"exists":false}]}}`, `{"detail":{"coupon":"SAVE"}}`)
	if err != nil || matchedNeg {
		t.Fatalf("TestEventPattern negative: matched=%v err=%v", matchedNeg, err)
	}

	for _, bad := range []string{`{bad`, `{"detail":{"x":[{"bogus-op":1}]}}`, `{"detail":{"x":[{"numeric":["==","bad"]}]}}`, `{"detail":{"x":[1]}} trailing`} {
		if _, err := client.TestEventPattern(bad, `{"detail":{"x":1}}`); !errors.Is(err, ErrInvalidEventPattern) {
			t.Errorf("bad pattern %q err = %v, want ErrInvalidEventPattern", bad, err)
		}
	}
	if _, err := client.TestEventPattern(`{"detail":{"x":[1]}}`, `{"detail":{"x":1}} trailing`); !errors.Is(err, ErrValidation) {
		t.Errorf("trailing event JSON err = %v, want ErrValidation", err)
	}

	// Multi-byte UTF-8 case folding (Kelvin sign U+212A vs 'k') in prefix/suffix equals-ignore-case.
	if ok, err := client.TestEventPattern(`{"detail":{"k":[{"prefix":{"equals-ignore-case":"K"}}]}}`, `{"detail":{"k":"k12"}}`); err != nil || !ok {
		t.Errorf("Kelvin prefix equals-ignore-case got=(%v, %v), want=(true, nil)", ok, err)
	}
	if ok, err := client.TestEventPattern(`{"detail":{"k":[{"suffix":{"equals-ignore-case":"K"}}]}}`, `{"detail":{"k":"12k"}}`); err != nil || !ok {
		t.Errorf("Kelvin suffix equals-ignore-case got=(%v, %v), want=(true, nil)", ok, err)
	}

	trailingDetailOut, err := client.PutEvents(context.Background(), []PutEventsRequestEntry{
		{Source: "com.acme.bad", DetailType: "Trailing", Detail: `{"a":1} trailing`},
	})
	if err != nil || trailingDetailOut.FailedEntryCount != 1 || trailingDetailOut.Entries[0].ErrorCode != "MalformedDetail" {
		t.Errorf("trailing detail output = %+v err=%v, want FailedEntryCount=1 MalformedDetail", trailingDetailOut, err)
	}

	sum, err := client.DescribeEventBus(context.Background(), "default")
	if err != nil || sum.Name != "default" {
		t.Fatalf("DescribeEventBus default: %+v err=%v", sum, err)
	}
	if _, err := client.DescribeEventBus(context.Background(), "missing"); !errors.Is(err, ErrResourceNotFound) {
		t.Errorf("DescribeEventBus missing err = %v, want ErrResourceNotFound", err)
	}

	tr.nextErr = status.Error(codes.Unavailable, "down")
	if _, err := client.PutEvents(context.Background(), []PutEventsRequestEntry{{Source: "s", DetailType: "t", Detail: "{}"}}); !errors.Is(err, ErrTransientService) {
		t.Errorf("unavailable err = %v, want ErrTransientService", err)
	}
}
