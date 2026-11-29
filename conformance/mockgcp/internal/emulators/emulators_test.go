package emulators

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/firestore"
	"cloud.google.com/go/firestore/apiv1/firestorepb"
	pubsub "cloud.google.com/go/pubsub/v2/apiv1"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestFirestoreEmulatorGRPCAndREST(t *testing.T) {
	fs := NewFirestoreEmulator()
	srv := httptest.NewUnstartedServer(fs.Handler())
	srv.EnableHTTP2 = true
	srv.Start()
	defer srv.Close()

	addr := strings.TrimPrefix(srv.URL, "http://")
	t.Setenv("FIRESTORE_EMULATOR_HOST", addr)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client, err := firestore.NewClientWithDatabase(ctx, "demo-project", "(default)")
	if err != nil {
		t.Fatalf("firestore.NewClientWithDatabase: %v", err)
	}
	defer func() { _ = client.Close() }()

	// Transaction Set + Get
	err = client.RunTransaction(ctx, func(_ context.Context, tx *firestore.Transaction) error {
		ref1 := client.Collection("Orders").Doc("ord-1")
		ref2 := client.Collection("Orders").Doc("ord-2")
		if err := tx.Set(ref1, map[string]any{"PK": "ord-1", "status": "OPEN", "qty": int64(7)}); err != nil {
			return err
		}
		return tx.Set(ref2, map[string]any{"PK": "ord-2", "status": "CLOSED", "qty": int64(3)})
	})
	if err != nil {
		t.Fatalf("RunTransaction: %v", err)
	}

	// Single Get
	snap, err := client.Collection("Orders").Doc("ord-1").Get(ctx)
	if err != nil {
		t.Fatalf("Doc.Get: %v", err)
	}
	if got := snap.Data()["status"]; got != "OPEN" {
		t.Fatalf("status = %v, want OPEN", got)
	}

	// BatchGetDocuments via GetAll
	snaps, err := client.GetAll(ctx, []*firestore.DocumentRef{
		client.Collection("Orders").Doc("ord-1"),
		client.Collection("Orders").Doc("missing"),
		client.Collection("Orders").Doc("ord-2"),
	})
	if err != nil {
		t.Fatalf("GetAll: %v", err)
	}
	if len(snaps) != 3 || !snaps[0].Exists() || snaps[1].Exists() || !snaps[2].Exists() {
		t.Fatalf("unexpected GetAll existence: %v", snaps)
	}

	// RunQuery with OrderBy DocumentID + StartAfter + Limit
	qSnaps, err := client.Collection("Orders").
		OrderBy(firestore.DocumentID, firestore.Asc).
		StartAfter("ord-1").
		Limit(5).
		Documents(ctx).
		GetAll()
	if err != nil {
		t.Fatalf("RunQuery: %v", err)
	}
	if len(qSnaps) != 1 || qSnaps[0].Ref.ID != "ord-2" {
		t.Fatalf("RunQuery got %d docs, want [ord-2]", len(qSnaps))
	}

	// ListCollectionIds
	colIter := client.Collections(ctx)
	var colIDs []string
	for {
		c, err := colIter.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			t.Fatalf("Collections.Next: %v", err)
		}
		colIDs = append(colIDs, c.ID)
	}
	if len(colIDs) != 1 || colIDs[0] != "Orders" {
		t.Fatalf("Collections = %v, want [Orders]", colIDs)
	}

	// REST GET /v1/projects/demo-project/databases/(default)/documents/Orders
	resp, err := http.Get(srv.URL + "/v1/projects/demo-project/databases/(default)/documents/Orders?pageSize=1000")
	if err != nil {
		t.Fatalf("REST GET: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("REST GET status = %d", resp.StatusCode)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	txt := strings.ReplaceAll(string(bodyBytes), `":"`, `": "`)
	if !strings.Contains(txt, "ord-1") || !strings.Contains(txt, `"stringValue": "OPEN"`) {
		t.Fatalf("REST body missing expected fields: %s", txt)
	}

	// Delete + verify gone
	if _, err := client.Collection("Orders").Doc("ord-2").Delete(ctx); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := client.Collection("Orders").Doc("ord-2").Get(ctx); err == nil {
		t.Fatal("expected ord-2 to be deleted")
	}
}

func TestPubSubEmulatorGRPCAndREST(t *testing.T) {
	ps := NewPubSubEmulator()
	defer func() { _ = ps.Close() }()

	srv := httptest.NewUnstartedServer(ps.Handler())
	srv.EnableHTTP2 = true
	srv.Start()
	defer srv.Close()

	addr := strings.TrimPrefix(srv.URL, "http://")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	clientOpts := []option.ClientOption{
		option.WithEndpoint(addr),
		option.WithoutAuthentication(),
		option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
	}
	topicAdmin, err := pubsub.NewTopicAdminClient(ctx, clientOpts...)
	if err != nil {
		t.Fatalf("NewTopicAdminClient: %v", err)
	}
	defer func() { _ = topicAdmin.Close() }()

	subAdmin, err := pubsub.NewSubscriptionAdminClient(ctx, clientOpts...)
	if err != nil {
		t.Fatalf("NewSubscriptionAdminClient: %v", err)
	}
	defer func() { _ = subAdmin.Close() }()

	topicName := "projects/demo-project/topics/e2e-orders"
	subName := "projects/demo-project/subscriptions/e2e-orders-sub"
	if _, err := topicAdmin.CreateTopic(ctx, &pubsubpb.Topic{Name: topicName}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	if _, err := subAdmin.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name:  subName,
		Topic: topicName,
	}); err != nil {
		t.Fatalf("CreateSubscription: %v", err)
	}

	pubResp, err := topicAdmin.Publish(ctx, &pubsubpb.PublishRequest{
		Topic:    topicName,
		Messages: []*pubsubpb.PubsubMessage{{Data: []byte("hello-pubsub"), Attributes: map[string]string{"k": "v"}}},
	})
	if err != nil || len(pubResp.MessageIds) != 1 {
		t.Fatalf("Publish: err=%v resp=%v", err, pubResp)
	}

	pullResp, err := subAdmin.Pull(ctx, &pubsubpb.PullRequest{
		Subscription: subName,
		MaxMessages:  10,
	})
	if err != nil || len(pullResp.ReceivedMessages) != 1 {
		t.Fatalf("Pull: err=%v resp=%v", err, pullResp)
	}
	ackID := pullResp.ReceivedMessages[0].AckId
	if err := subAdmin.Acknowledge(ctx, &pubsubpb.AcknowledgeRequest{
		Subscription: subName,
		AckIds:       []string{ackID},
	}); err != nil {
		t.Fatalf("Acknowledge: %v", err)
	}

	if _, err := subAdmin.Seek(ctx, &pubsubpb.SeekRequest{
		Subscription: subName,
		Target:       &pubsubpb.SeekRequest_Time{Time: timestamppb.New(time.Now().Add(-time.Minute))},
	}); err != nil {
		t.Fatalf("Seek: %v", err)
	}
	// Pull after Seek MUST return the full non-nil Message without panicking.
	replayResp, err := subAdmin.Pull(ctx, &pubsubpb.PullRequest{
		Subscription: subName,
		MaxMessages:  10,
	})
	if err != nil || len(replayResp.ReceivedMessages) != 1 || replayResp.ReceivedMessages[0].Message == nil || string(replayResp.ReceivedMessages[0].Message.Data) != "hello-pubsub" {
		t.Fatalf("Pull after Seek = (%v, %v), want hello-pubsub", err, replayResp)
	}
	_ = subAdmin.Acknowledge(ctx, &pubsubpb.AcknowledgeRequest{
		Subscription: subName,
		AckIds:       []string{replayResp.ReceivedMessages[0].AckId},
	})

	// Ordered subscription delivering multiple messages in same ordering key in one Pull batch.
	ordTopic := "projects/demo-project/topics/e2e-fifo"
	ordSub := "projects/demo-project/subscriptions/e2e-fifo-sub"
	if _, err := topicAdmin.CreateTopic(ctx, &pubsubpb.Topic{Name: ordTopic}); err != nil {
		t.Fatalf("CreateTopic ord: %v", err)
	}
	if _, err := subAdmin.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name:                  ordSub,
		Topic:                 ordTopic,
		EnableMessageOrdering: true,
	}); err != nil {
		t.Fatalf("CreateSubscription ord: %v", err)
	}
	for _, body := range []string{"first", "second"} {
		if _, err := topicAdmin.Publish(ctx, &pubsubpb.PublishRequest{
			Topic:    ordTopic,
			Messages: []*pubsubpb.PubsubMessage{{Data: []byte(body), OrderingKey: "grp-1"}},
		}); err != nil {
			t.Fatalf("Publish ord %s: %v", body, err)
		}
	}
	ordPull, err := subAdmin.Pull(ctx, &pubsubpb.PullRequest{
		Subscription: ordSub,
		MaxMessages:  10,
	})
	if err != nil || len(ordPull.ReceivedMessages) != 2 ||
		string(ordPull.ReceivedMessages[0].Message.Data) != "first" ||
		string(ordPull.ReceivedMessages[1].Message.Data) != "second" {
		t.Fatalf("Ordered Pull = (%v, %v), want [first, second]", err, ordPull)
	}

	// Filtered subscription + Seek must preserve filter isolation (only matching messages replayed).
	fltSub := "projects/demo-project/subscriptions/e2e-flt-sub"
	if _, err := subAdmin.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name:   fltSub,
		Topic:  ordTopic,
		Filter: `attributes._eh_part = "1"`,
	}); err != nil {
		t.Fatalf("CreateSubscription flt: %v", err)
	}
	if _, err := topicAdmin.Publish(ctx, &pubsubpb.PublishRequest{
		Topic: ordTopic,
		Messages: []*pubsubpb.PubsubMessage{
			{Data: []byte("part0"), Attributes: map[string]string{"_eh_part": "0"}},
			{Data: []byte("part1"), Attributes: map[string]string{"_eh_part": "1"}},
		},
	}); err != nil {
		t.Fatalf("Publish filtered: %v", err)
	}
	if _, err := subAdmin.Seek(ctx, &pubsubpb.SeekRequest{
		Subscription: fltSub,
		Target:       &pubsubpb.SeekRequest_Time{Time: timestamppb.New(time.Now().Add(-time.Minute))},
	}); err != nil {
		t.Fatalf("Seek filtered: %v", err)
	}
	fltPull, err := subAdmin.Pull(ctx, &pubsubpb.PullRequest{
		Subscription:      fltSub,
		MaxMessages:       10,
		ReturnImmediately: true,
	})
	if err != nil || len(fltPull.ReceivedMessages) != 1 || string(fltPull.ReceivedMessages[0].Message.Data) != "part1" {
		t.Fatalf("Filtered Seek+Pull = (%v, %v), want only [part1]", err, fltPull)
	}

	// REST GET /v1/projects/demo-project/topics
	resp, err := http.Get(srv.URL + "/v1/projects/demo-project/topics")
	if err != nil {
		t.Fatalf("REST GET topics: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("REST topics status = %d", resp.StatusCode)
	}
	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), topicName) {
		t.Fatalf("REST topics missing %s: %s", topicName, string(body))
	}
}

func TestGCSEmulatorAPI(t *testing.T) {
	gcs := NewGCSEmulator()
	srv := httptest.NewServer(gcs.Handler())
	defer srv.Close()

	// Create bucket
	resp, err := http.Post(srv.URL+"/storage/v1/b?project=demo-project", "application/json", strings.NewReader(`{"name":"test-bucket"}`))
	if err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("CreateBucket status = %d", resp.StatusCode)
	}

	// Duplicate bucket -> 409
	respDup, err := http.Post(srv.URL+"/storage/v1/b?project=demo-project", "application/json", strings.NewReader(`{"name":"test-bucket"}`))
	if err != nil {
		t.Fatalf("CreateBucket dup: %v", err)
	}
	_ = respDup.Body.Close()
	if respDup.StatusCode != http.StatusConflict {
		t.Fatalf("Duplicate CreateBucket status = %d, want 409", respDup.StatusCode)
	}

	// Upload two objects (one with %2F in name)
	for _, tc := range []struct {
		name string
		data string
	}{
		{"dir/part1.bin", "hello-"},
		{"dir/part2.bin", "world!"},
	} {
		u := srv.URL + "/upload/storage/v1/b/test-bucket/o?uploadType=media&name=" + strings.ReplaceAll(tc.name, "/", "%2F")
		rUp, err := http.Post(u, "application/octet-stream", strings.NewReader(tc.data))
		if err != nil {
			t.Fatalf("Upload %s: %v", tc.name, err)
		}
		_ = rUp.Body.Close()
		if rUp.StatusCode != http.StatusOK {
			t.Fatalf("Upload %s status = %d", tc.name, rUp.StatusCode)
		}
	}

	// Compose into combined.bin
	composeReq := `{"sourceObjects":[{"name":"dir/part1.bin"},{"name":"dir/part2.bin"}],"destination":{"contentType":"text/plain"}}`
	rComp, err := http.Post(srv.URL+"/storage/v1/b/test-bucket/o/combined.bin/compose", "application/json", strings.NewReader(composeReq))
	if err != nil {
		t.Fatalf("Compose: %v", err)
	}
	_ = rComp.Body.Close()
	if rComp.StatusCode != http.StatusOK {
		t.Fatalf("Compose status = %d", rComp.StatusCode)
	}

	// Patch metadata
	patchReq, _ := http.NewRequest(http.MethodPatch, srv.URL+"/storage/v1/b/test-bucket/o/combined.bin", strings.NewReader(`{"metadata":{"env":"e2e"}}`))
	patchReq.Header.Set("Content-Type", "application/json")
	rPatch, err := http.DefaultClient.Do(patchReq)
	if err != nil {
		t.Fatalf("Patch: %v", err)
	}
	_ = rPatch.Body.Close()
	if rPatch.StatusCode != http.StatusOK {
		t.Fatalf("Patch status = %d", rPatch.StatusCode)
	}

	// Full download ?alt=media
	rGet, err := http.Get(srv.URL + "/storage/v1/b/test-bucket/o/combined.bin?alt=media")
	if err != nil {
		t.Fatalf("Get media: %v", err)
	}
	gotData, _ := io.ReadAll(rGet.Body)
	_ = rGet.Body.Close()
	if rGet.StatusCode != http.StatusOK || string(gotData) != "hello-world!" {
		t.Fatalf("Get media = (%d, %q), want (200, hello-world!)", rGet.StatusCode, string(gotData))
	}

	// Range request -> 206
	rngReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/storage/v1/b/test-bucket/o/combined.bin?alt=media", nil)
	rngReq.Header.Set("Range", "bytes=6-10")
	rRng, err := http.DefaultClient.Do(rngReq)
	if err != nil {
		t.Fatalf("Range GET: %v", err)
	}
	rngData, _ := io.ReadAll(rRng.Body)
	_ = rRng.Body.Close()
	if rRng.StatusCode != http.StatusPartialContent || string(rngData) != "world" {
		t.Fatalf("Range GET = (%d, %q), want (206, world)", rRng.StatusCode, string(rngData))
	}

	// Invalid range -> 416
	badRngReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/storage/v1/b/test-bucket/o/combined.bin?alt=media", nil)
	badRngReq.Header.Set("Range", "bytes=999-1000")
	rBadRng, err := http.DefaultClient.Do(badRngReq)
	if err != nil {
		t.Fatalf("Bad range GET: %v", err)
	}
	_ = rBadRng.Body.Close()
	if rBadRng.StatusCode != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("Bad range status = %d, want 416", rBadRng.StatusCode)
	}

	// List objects with delimiter="/" and maxResults=1 (verifies merged pagination without duplicate prefixes)
	var allItems []string
	var allPrefixes []string
	token := ""
	for page := 0; page < 10; page++ {
		u := srv.URL + "/storage/v1/b/test-bucket/o?delimiter=/&maxResults=1"
		if token != "" {
			u += "&pageToken=" + token
		}
		rList, err := http.Get(u)
		if err != nil {
			t.Fatalf("ListObjects: %v", err)
		}
		var listPayload struct {
			Items         []gcsObjectWire `json:"items"`
			Prefixes      []string        `json:"prefixes"`
			NextPageToken string          `json:"nextPageToken"`
		}
		_ = json.NewDecoder(rList.Body).Decode(&listPayload)
		_ = rList.Body.Close()
		for _, it := range listPayload.Items {
			allItems = append(allItems, it.Name)
		}
		allPrefixes = append(allPrefixes, listPayload.Prefixes...)
		token = listPayload.NextPageToken
		if token == "" {
			break
		}
	}
	if len(allItems) != 1 || allItems[0] != "combined.bin" || len(allPrefixes) != 1 || allPrefixes[0] != "dir/" {
		t.Fatalf("unexpected paginated list output: items=%v prefixes=%v", allItems, allPrefixes)
	}

	// Delete objects + bucket
	for _, obj := range []string{"dir%2Fpart1.bin", "dir%2Fpart2.bin", "combined.bin"} {
		dReq, _ := http.NewRequest(http.MethodDelete, srv.URL+"/storage/v1/b/test-bucket/o/"+obj, nil)
		rDel, err := http.DefaultClient.Do(dReq)
		if err != nil {
			t.Fatalf("Delete object %s: %v", obj, err)
		}
		_ = rDel.Body.Close()
		if rDel.StatusCode != http.StatusNoContent {
			t.Fatalf("Delete object %s status = %d", obj, rDel.StatusCode)
		}
	}
	bDelReq, _ := http.NewRequest(http.MethodDelete, srv.URL+"/storage/v1/b/test-bucket", nil)
	rBDel, err := http.DefaultClient.Do(bDelReq)
	if err != nil {
		t.Fatalf("Delete bucket: %v", err)
	}
	_ = rBDel.Body.Close()
	if rBDel.StatusCode != http.StatusNoContent {
		t.Fatalf("Delete bucket status = %d", rBDel.StatusCode)
	}

	_ = bytes.Equal
}

func TestFirestoreEmulatorBatchWriteInvalidUpdate(t *testing.T) {
	fs := NewFirestoreEmulator()
	resp, err := fs.BatchWrite(context.Background(), &firestorepb.BatchWriteRequest{
		Database: "projects/demo-project/databases/(default)",
		Writes: []*firestorepb.Write{
			{Operation: &firestorepb.Write_Update{Update: nil}},
			{Operation: &firestorepb.Write_Update{Update: &firestorepb.Document{Name: ""}}},
			nil,
		},
	})
	if err != nil {
		t.Fatalf("BatchWrite returned unexpected RPC error: %v", err)
	}
	if len(resp.WriteResults) != 3 || len(resp.Status) != 3 {
		t.Fatalf("unexpected BatchWrite response lengths: results=%d status=%d", len(resp.WriteResults), len(resp.Status))
	}
	for i, st := range resp.Status {
		if st.GetCode() != int32(codes.InvalidArgument) {
			t.Fatalf("status[%d].Code = %d, want %d (InvalidArgument)", i, st.GetCode(), codes.InvalidArgument)
		}
	}
}

func TestPubSubEmulatorDeleteSubscriptionWakesBlockedPull(t *testing.T) {
	ps := NewPubSubEmulator()
	defer func() { _ = ps.Close() }()

	srv := httptest.NewUnstartedServer(ps.Handler())
	srv.EnableHTTP2 = true
	srv.Start()
	defer srv.Close()

	addr := strings.TrimPrefix(srv.URL, "http://")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	clientOpts := []option.ClientOption{
		option.WithEndpoint(addr),
		option.WithoutAuthentication(),
		option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
	}
	topicAdmin, err := pubsub.NewTopicAdminClient(ctx, clientOpts...)
	if err != nil {
		t.Fatalf("NewTopicAdminClient: %v", err)
	}
	defer func() { _ = topicAdmin.Close() }()

	subAdmin, err := pubsub.NewSubscriptionAdminClient(ctx, clientOpts...)
	if err != nil {
		t.Fatalf("NewSubscriptionAdminClient: %v", err)
	}
	defer func() { _ = subAdmin.Close() }()

	topicName := "projects/demo-project/topics/wake-topic"
	subName := "projects/demo-project/subscriptions/wake-sub"
	if _, err := topicAdmin.CreateTopic(ctx, &pubsubpb.Topic{Name: topicName}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	if _, err := subAdmin.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name:  subName,
		Topic: topicName,
	}); err != nil {
		t.Fatalf("CreateSubscription: %v", err)
	}

	pullErrCh := make(chan error, 1)
	go func() {
		_, pullErr := subAdmin.Pull(ctx, &pubsubpb.PullRequest{
			Subscription: subName,
			MaxMessages:  1,
		})
		pullErrCh <- pullErr
	}()

	time.Sleep(50 * time.Millisecond)
	if err := subAdmin.DeleteSubscription(ctx, &pubsubpb.DeleteSubscriptionRequest{Subscription: subName}); err != nil {
		t.Fatalf("DeleteSubscription: %v", err)
	}

	select {
	case pullErr := <-pullErrCh:
		if status.Code(pullErr) != codes.NotFound {
			t.Fatalf("Pull after DeleteSubscription = %v (code=%v), want NotFound", pullErr, status.Code(pullErr))
		}
	case <-time.After(1 * time.Second):
		t.Fatal("blocked Pull did not wake up promptly after DeleteSubscription")
	}
}

func TestFirestoreAndPubSubAdversarialRegressions(t *testing.T) {
	ctx := context.Background()

	// 1. Firestore Commit nil write entry and RunQuery nil From selector return InvalidArgument (no panic).
	fs := NewFirestoreEmulator()
	if _, err := fs.Commit(ctx, &firestorepb.CommitRequest{
		Database: "projects/demo/databases/(default)",
		Writes:   []*firestorepb.Write{nil},
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Commit with nil write = %v, want InvalidArgument", err)
	}
	if err := fs.RunQuery(&firestorepb.RunQueryRequest{
		Parent: "projects/demo/databases/(default)/documents",
		QueryType: &firestorepb.RunQueryRequest_StructuredQuery{
			StructuredQuery: &firestorepb.StructuredQuery{
				From: []*firestorepb.StructuredQuery_CollectionSelector{nil},
			},
		},
	}, nil); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("RunQuery with nil From[0] = %v, want InvalidArgument", err)
	}
	for _, sq := range []*firestorepb.StructuredQuery{
		{
			From:    []*firestorepb.StructuredQuery_CollectionSelector{{CollectionId: "items"}},
			OrderBy: []*firestorepb.StructuredQuery_Order{nil},
		},
		{
			From: []*firestorepb.StructuredQuery_CollectionSelector{{CollectionId: "items"}},
			OrderBy: []*firestorepb.StructuredQuery_Order{
				{Field: &firestorepb.StructuredQuery_FieldReference{FieldPath: "__name__"}},
				nil,
			},
		},
		{
			From:    []*firestorepb.StructuredQuery_CollectionSelector{{CollectionId: "items"}},
			OrderBy: []*firestorepb.StructuredQuery_Order{{Field: nil}},
		},
		{
			From:   []*firestorepb.StructuredQuery_CollectionSelector{{CollectionId: "items"}},
			Select: &firestorepb.StructuredQuery_Projection{Fields: []*firestorepb.StructuredQuery_FieldReference{nil}},
		},
	} {
		if err := fs.RunQuery(&firestorepb.RunQueryRequest{
			Parent:    "projects/demo/databases/(default)/documents",
			QueryType: &firestorepb.RunQueryRequest_StructuredQuery{StructuredQuery: sq},
		}, nil); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("RunQuery(%+v) = %v, want InvalidArgument", sq, err)
		}
	}

	// 2. Out-of-range PageToken ("999") clamps to 0 items instead of looping back to page 0.
	_, err := fs.CreateDocument(ctx, &firestorepb.CreateDocumentRequest{
		Parent:       "projects/demo/databases/(default)/documents",
		CollectionId: "items",
		DocumentId:   "d1",
		Document:     &firestorepb.Document{},
	})
	if err != nil {
		t.Fatalf("CreateDocument: %v", err)
	}
	listDocs, err := fs.ListDocuments(ctx, &firestorepb.ListDocumentsRequest{
		Parent:       "projects/demo/databases/(default)/documents",
		CollectionId: "items",
		PageToken:    "999",
	})
	if err != nil || len(listDocs.Documents) != 0 {
		t.Fatalf("ListDocuments(PageToken=999) = (%d docs, %v), want (0, nil)", len(listDocs.Documents), err)
	}

	ps := NewPubSubEmulator()
	defer func() { _ = ps.Close() }()
	topic := "projects/demo/topics/t1"
	sub := "projects/demo/subscriptions/s1"
	if _, err := ps.CreateTopic(ctx, &pubsubpb.Topic{Name: topic}); err != nil {
		t.Fatal(err)
	}
	if _, err := ps.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name:               sub,
		Topic:              topic,
		AckDeadlineSeconds: 1,
	}); err != nil {
		t.Fatal(err)
	}
	listTops, err := ps.ListTopics(ctx, &pubsubpb.ListTopicsRequest{Project: "projects/demo", PageToken: "999"})
	if err != nil || len(listTops.Topics) != 0 {
		t.Fatalf("ListTopics(PageToken=999) = (%d, %v), want (0, nil)", len(listTops.Topics), err)
	}
	listSubs, err := ps.ListSubscriptions(ctx, &pubsubpb.ListSubscriptionsRequest{Project: "projects/demo", PageToken: "999"})
	if err != nil || len(listSubs.Subscriptions) != 0 {
		t.Fatalf("ListSubscriptions(PageToken=999) = (%d, %v), want (0, nil)", len(listSubs.Subscriptions), err)
	}

	// 3. Blocking Pull wakes up passively when 1s ackDeadline expires.
	if _, err := ps.Publish(ctx, &pubsubpb.PublishRequest{
		Topic:    topic,
		Messages: []*pubsubpb.PubsubMessage{{Data: []byte("redeliver-me")}},
	}); err != nil {
		t.Fatal(err)
	}
	firstPull, err := ps.Pull(ctx, &pubsubpb.PullRequest{Subscription: sub, MaxMessages: 1, ReturnImmediately: true})
	if err != nil || len(firstPull.ReceivedMessages) != 1 {
		t.Fatalf("first Pull = (%v, %v)", firstPull, err)
	}
	pullCtx, pullCancel := context.WithTimeout(ctx, 2500*time.Millisecond)
	defer pullCancel()
	secondPull, err := ps.Pull(pullCtx, &pubsubpb.PullRequest{Subscription: sub, MaxMessages: 1, ReturnImmediately: false})
	if err != nil || len(secondPull.ReceivedMessages) != 1 {
		t.Fatalf("blocking Pull after ackDeadline expiry = (%d msgs, %v), want 1", len(secondPull.ReceivedMessages), err)
	}

	// 4. Pub/Sub filter evaluation: NOT attributes:env + invalid syntax rejected.
	if _, err := ps.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name:   "projects/demo/subscriptions/bad-filter",
		Topic:  topic,
		Filter: "UNSUPPORTED_FUNC(attributes.x)",
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("CreateSubscription invalid filter = %v, want InvalidArgument", err)
	}
	if matchesPSFilter(&pubsubpb.PubsubMessage{Attributes: map[string]string{"env": "prod"}}, "NOT attributes:env") {
		t.Fatal("NOT attributes:env matched message that HAS env attribute")
	}
	if !matchesPSFilter(&pubsubpb.PubsubMessage{Attributes: map[string]string{"tier": "1"}}, "NOT attributes:env") {
		t.Fatal("NOT attributes:env did not match message lacking env attribute")
	}
	if matchesPSFilter(&pubsubpb.PubsubMessage{Attributes: map[string]string{"a": "1"}}, "UNSUPPORTED_FUNC(x)") {
		t.Fatal("matchesPSFilter silently returned true on unsupported filter")
	}

	// 5. PubSubEmulator.Publish rejects nil message elements with InvalidArgument (no panic).
	if _, err := ps.Publish(ctx, &pubsubpb.PublishRequest{
		Topic:    topic,
		Messages: []*pubsubpb.PubsubMessage{nil},
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Publish([nil]) = %v, want InvalidArgument", err)
	}
	if _, err := ps.Publish(ctx, &pubsubpb.PublishRequest{
		Topic:    topic,
		Messages: []*pubsubpb.PubsubMessage{{Data: []byte("ok")}, nil},
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Publish([msg, nil]) = %v, want InvalidArgument", err)
	}
	if ids := ps.publishLocked(ps.topics[topic], []*pubsubpb.PubsubMessage{nil}); len(ids) != 0 {
		t.Fatalf("publishLocked([nil]) = %v, want empty", ids)
	}
}
