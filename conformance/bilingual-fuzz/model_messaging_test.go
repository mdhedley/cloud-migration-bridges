package bilingualfuzz_test

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	pubsub "cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	stage2sqs "github.com/mdhedley/cloud-migration-bridges/sdks/go/awssqssns"
	stage2sb "github.com/mdhedley/cloud-migration-bridges/sdks/go/azservicebus"
	stage2core "github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type expectedMessage struct {
	MessageID string
	Body      string
	MD5Hex    string
	Attrs     map[string]string
	FromStage string
}

type sbBrokerProperties struct {
	MessageId      string `json:"MessageId"`
	LockToken      string `json:"LockToken"`
	SequenceNumber int64  `json:"SequenceNumber"`
	DeliveryCount  int    `json:"DeliveryCount"`
}

func TestBilingualMessagingFuzz(t *testing.T) {
	requireEmulators(t, envPubSubEmulator)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	psHost := stripURLScheme(os.Getenv(envPubSubEmulator))
	_ = os.Setenv(envPubSubEmulator, psHost)

	proj := projectIDFromEnv()
	psClient, err := pubsub.NewClient(ctx, proj)
	if err != nil {
		t.Fatalf("pubsub.NewClient: %v", err)
	}
	defer psClient.Close()

	runSuffix := strconv.FormatInt(time.Now().UTC().UnixNano(), 36)
	sqsQueueS1 := "fuzz-sqs-s1-" + runSuffix
	sqsQueueS2 := "fuzz-sqs-s2-" + runSuffix
	sbQueueS1 := "fuzz-sb-s1-" + runSuffix
	sbQueueS2 := "fuzz-sb-s2-" + runSuffix

	// Stage 1 -> Stage 3 reverse queues (so Stage 3 Pull reads without competing with Stage 1/2 consumers)
	sqsQueueRevS1 := "fuzz-sqs-rev-s1-" + runSuffix
	sqsQueueRevS2 := "fuzz-sqs-rev-s2-" + runSuffix
	sbQueueRevS1 := "fuzz-sb-rev-s1-" + runSuffix
	sbQueueRevS2 := "fuzz-sb-rev-s2-" + runSuffix

	sqsQueuesJSON, _ := json.Marshal([]map[string]any{
		{"name": sqsQueueS1, "visibilityTimeoutSeconds": 30},
		{"name": sqsQueueRevS1, "visibilityTimeoutSeconds": 30},
	})
	sbQueuesJSON, _ := json.Marshal([]map[string]any{
		{"name": sbQueueS1, "lock_duration_seconds": 60, "max_delivery_count": 10},
		{"name": sbQueueS2, "lock_duration_seconds": 60, "max_delivery_count": 10},
		{"name": sbQueueRevS1, "lock_duration_seconds": 60, "max_delivery_count": 10},
		{"name": sbQueueRevS2, "lock_duration_seconds": 60, "max_delivery_count": 10},
	})

	sqsBridge := startBridge(t, bridgeSpec{
		CmdName: "aws-sqs-sns",
		ExtraEnv: map[string]string{
			"BRIDGE_SEED_E2E_TOPOLOGY": "false",
			"SQS_QUEUES_JSON":          string(sqsQueuesJSON),
		},
	})
	sbBridge := startBridge(t, bridgeSpec{
		CmdName:      "azure-servicebus-queues",
		NeedAMQPPort: true,
		ExtraEnv: map[string]string{
			"BRIDGE_SEED_E2E_TOPOLOGY": "false",
			"ENABLE_FIRESTORE_STATE":   "false",
			"SB_QUEUES_JSON":           string(sbQueuesJSON),
		},
	})

	// Ensure Stage 2 SQS Pub/Sub topics & subscriptions (sdks/go/awssqssns uses sub "sqs-<q>" without "-sub")
	ensurePubSubTopicAndSub(ctx, t, psClient, proj, "sqs-"+sqsQueueS2, "sqs-"+sqsQueueS2)
	ensurePubSubTopicAndSub(ctx, t, psClient, proj, "sqs-"+sqsQueueRevS2, "sqs-"+sqsQueueRevS2)

	awsCfg, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRegion("us-east-1"),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("test", "test", "")),
	)
	if err != nil {
		t.Fatalf("awsconfig.LoadDefaultConfig: %v", err)
	}
	sqsClient := sqs.NewFromConfig(awsCfg, func(o *sqs.Options) {
		o.BaseEndpoint = aws.String(sqsBridge.Endpoint)
	})

	sqsS1URLResp, err := sqsClient.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String(sqsQueueS1)})
	if err != nil {
		t.Fatalf("SQS GetQueueUrl(%s): %v", sqsQueueS1, err)
	}
	sqsS1URL := aws.ToString(sqsS1URLResp.QueueUrl)

	sqsRevS1URLResp, err := sqsClient.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String(sqsQueueRevS1)})
	if err != nil {
		t.Fatalf("SQS GetQueueUrl(%s): %v", sqsQueueRevS1, err)
	}
	sqsRevS1URL := aws.ToString(sqsRevS1URLResp.QueueUrl)

	s2SQS, err := stage2sqs.NewSQSClient(ctx, stage2sqs.ClientOptions{
		ProjectID:    proj,
		PubSubClient: psClient,
		SchemaMode:   stage2core.BilingualNative,
	})
	if err != nil {
		t.Fatalf("stage2sqs.NewSQSClient: %v", err)
	}
	sqsS2URL := s2SQS.GetQueueURL(sqsQueueS2)
	sqsRevS2URL := s2SQS.GetQueueURL(sqsQueueRevS2)

	s2SB, err := stage2sb.NewClient(ctx, stage2sb.ClientOptions{
		ProjectID:    proj,
		PubSubClient: psClient,
		SchemaMode:   stage2core.BilingualNative,
	})
	if err != nil {
		t.Fatalf("stage2sb.NewClient: %v", err)
	}

	httpClient := &http.Client{Timeout: 5 * time.Second}

	pubSQSS1 := psClient.Publisher(fmt.Sprintf("projects/%s/topics/sqs-%s", proj, sqsQueueS1))
	defer pubSQSS1.Stop()
	pubSQSS2 := psClient.Publisher(fmt.Sprintf("projects/%s/topics/sqs-%s", proj, sqsQueueS2))
	defer pubSQSS2.Stop()
	pubSBS1 := psClient.Publisher(fmt.Sprintf("projects/%s/topics/sb-%s", proj, sbQueueS1))
	defer pubSBS1.Stop()
	pubSBS2 := psClient.Publisher(fmt.Sprintf("projects/%s/topics/sb-%s", proj, sbQueueS2))
	defer pubSBS2.Stop()

	subRevSQSS1 := fmt.Sprintf("projects/%s/subscriptions/sqs-%s-sub", proj, sqsQueueRevS1)
	subRevSQSS2 := fmt.Sprintf("projects/%s/subscriptions/sqs-%s", proj, sqsQueueRevS2)
	subRevSBS1 := fmt.Sprintf("projects/%s/subscriptions/sb-%s-sub", proj, sbQueueRevS1)
	subRevSBS2 := fmt.Sprintf("projects/%s/subscriptions/sb-%s-sub", proj, sbQueueRevS2)

	for _, seed := range selectedSeeds() {
		rng := rand.New(rand.NewSource(seed))

		pendingSQSS1 := make(map[string]expectedMessage)
		pendingSQSS2 := make(map[string]expectedMessage)
		pendingSBS1 := make(map[string]expectedMessage)
		pendingSBS2 := make(map[string]expectedMessage)
		pendingRevSQSS1 := make(map[string]expectedMessage)
		pendingRevSQSS2 := make(map[string]expectedMessage)
		pendingRevSBS1 := make(map[string]expectedMessage)
		pendingRevSBS2 := make(map[string]expectedMessage)

		for step := 0; step < stepsPerSeed; step++ {
			lane := rng.Intn(8)
			trace := fmt.Sprintf("-seed=%d step=%d lane=%d", seed, step, lane)

			switch lane {
			case 0: // Stage 3 Pub/Sub -> Stage 1 SQS
				exp := publishNativePubSub(ctx, t, trace, rng, pubSQSS1, step)
				pendingSQSS1[exp.MessageID] = exp
				if rng.Intn(2) == 0 {
					consumeStage1SQS(ctx, t, trace, sqsClient, sqsS1URL, pendingSQSS1)
				}

			case 1: // Stage 3 Pub/Sub -> Stage 2 SQS
				exp := publishNativePubSub(ctx, t, trace, rng, pubSQSS2, step)
				pendingSQSS2[exp.MessageID] = exp
				if rng.Intn(2) == 0 {
					consumeStage2SQS(ctx, t, trace, s2SQS, sqsS2URL, pendingSQSS2)
				}

			case 2: // Stage 3 Pub/Sub -> Stage 1 Service Bus (ReceivePeekLock + Complete)
				exp := publishNativePubSub(ctx, t, trace, rng, pubSBS1, step)
				pendingSBS1[exp.MessageID] = exp
				if rng.Intn(2) == 0 {
					consumeStage1ServiceBus(ctx, t, trace, httpClient, sbBridge.Endpoint, sbQueueS1, pendingSBS1)
				}

			case 3: // Stage 3 Pub/Sub -> Stage 2 Service Bus (ReceiveMessages + CompleteMessage)
				exp := publishNativePubSub(ctx, t, trace, rng, pubSBS2, step)
				pendingSBS2[exp.MessageID] = exp
				if rng.Intn(2) == 0 {
					consumeStage2ServiceBus(ctx, t, trace, s2SB, sbQueueS2, pendingSBS2)
				}

			case 4: // Stage 1 SQS SendMessage -> Stage 3 Pub/Sub Pull
				body := fmt.Sprintf(`{"seed":%d,"step":%d,"stage":"s1-sqs","rand":%d}`, seed, step, rng.Intn(100000))
				attrKey := "native_custom"
				attrVal := fmt.Sprintf("v-%d-%d", seed, step)
				out, err := sqsClient.SendMessage(ctx, &sqs.SendMessageInput{
					QueueUrl:    aws.String(sqsRevS1URL),
					MessageBody: aws.String(body),
					MessageAttributes: map[string]sqstypes.MessageAttributeValue{
						attrKey: {DataType: aws.String("String"), StringValue: aws.String(attrVal)},
					},
				})
				if err != nil {
					t.Fatalf("[%s] Stage1 SQS SendMessage: %v", trace, err)
				}
				id := aws.ToString(out.MessageId)
				if id == "" {
					t.Fatalf("[%s] Stage1 SQS SendMessage returned empty MessageId", trace)
				}
				pendingRevSQSS1[body] = expectedMessage{
					MessageID: id,
					Body:      body,
					MD5Hex:    hexMD5(body),
					Attrs:     map[string]string{attrKey: attrVal},
					FromStage: "stage1-sqs",
				}
				consumeNativePubSub(ctx, t, trace, psClient, subRevSQSS1, pendingRevSQSS1)

			case 5: // Stage 2 SQS SendMessage -> Stage 3 Pub/Sub Pull
				body := fmt.Sprintf(`{"seed":%d,"step":%d,"stage":"s2-sqs","rand":%d}`, seed, step, rng.Intn(100000))
				attrKey := "native_custom"
				attrVal := fmt.Sprintf("s2-%d-%d", seed, step)
				out, err := s2SQS.SendMessage(ctx, stage2sqs.SendMessageInput{
					QueueURL:    sqsRevS2URL,
					MessageBody: body,
					MessageAttributes: map[string]stage2sqs.MessageAttributeValue{
						attrKey: {DataType: "String", StringValue: attrVal},
					},
				})
				if err != nil {
					t.Fatalf("[%s] Stage2 SQS SendMessage: %v", trace, err)
				}
				pendingRevSQSS2[body] = expectedMessage{
					MessageID: out.MessageID,
					Body:      body,
					MD5Hex:    hexMD5(body),
					Attrs:     map[string]string{attrKey: attrVal},
					FromStage: "stage2-sqs",
				}
				consumeNativePubSub(ctx, t, trace, psClient, subRevSQSS2, pendingRevSQSS2)

			case 6: // Stage 1 Service Bus SendMessage -> Stage 3 Pub/Sub Pull
				body := fmt.Sprintf(`{"seed":%d,"step":%d,"stage":"s1-sb","rand":%d}`, seed, step, rng.Intn(100000))
				attrKey := "native_custom"
				attrVal := fmt.Sprintf("sb1-%d-%d", seed, step)
				sendStage1ServiceBus(ctx, t, trace, httpClient, sbBridge.Endpoint, sbQueueRevS1, body, map[string]string{attrKey: attrVal})
				pendingRevSBS1[body] = expectedMessage{
					Body:      body,
					MD5Hex:    hexMD5(body),
					Attrs:     map[string]string{attrKey: attrVal},
					FromStage: "stage1-sb",
				}
				consumeNativePubSub(ctx, t, trace, psClient, subRevSBS1, pendingRevSBS1)

			case 7: // Stage 2 Service Bus SendMessages -> Stage 3 Pub/Sub Pull
				body := fmt.Sprintf(`{"seed":%d,"step":%d,"stage":"s2-sb","rand":%d}`, seed, step, rng.Intn(100000))
				attrKey := "native_custom"
				attrVal := fmt.Sprintf("sb2-%d-%d", seed, step)
				sender := s2SB.NewSender(sbQueueRevS2)
				if _, err := sender.SendMessages(ctx, []stage2sb.Message{
					{
						Body:                  []byte(body),
						ContentType:           "application/json",
						ApplicationProperties: map[string]any{attrKey: attrVal},
					},
				}); err != nil {
					t.Fatalf("[%s] Stage2 ServiceBus SendMessages: %v", trace, err)
				}
				pendingRevSBS2[body] = expectedMessage{
					Body:      body,
					MD5Hex:    hexMD5(body),
					Attrs:     map[string]string{attrKey: attrVal},
					FromStage: "stage2-sb",
				}
				consumeNativePubSub(ctx, t, trace, psClient, subRevSBS2, pendingRevSBS2)
			}
		}

		// Drain any buffered messages at end of seed so seeds are fully isolated and verified.
		drainTrace := fmt.Sprintf("-seed=%d drain", seed)
		if len(pendingSQSS1) > 0 {
			consumeStage1SQS(ctx, t, drainTrace, sqsClient, sqsS1URL, pendingSQSS1)
		}
		if len(pendingSQSS2) > 0 {
			consumeStage2SQS(ctx, t, drainTrace, s2SQS, sqsS2URL, pendingSQSS2)
		}
		if len(pendingSBS1) > 0 {
			consumeStage1ServiceBus(ctx, t, drainTrace, httpClient, sbBridge.Endpoint, sbQueueS1, pendingSBS1)
		}
		if len(pendingSBS2) > 0 {
			consumeStage2ServiceBus(ctx, t, drainTrace, s2SB, sbQueueS2, pendingSBS2)
		}
	}
}

func ensurePubSubTopicAndSub(ctx context.Context, t *testing.T, client *pubsub.Client, proj, topicShort, subShort string) {
	t.Helper()
	tFull := fmt.Sprintf("projects/%s/topics/%s", proj, topicShort)
	sFull := fmt.Sprintf("projects/%s/subscriptions/%s", proj, subShort)
	if _, err := client.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{Name: tFull}); err != nil && status.Code(err) != codes.AlreadyExists {
		t.Fatalf("CreateTopic(%s): %v", tFull, err)
	}
	if _, err := client.SubscriptionAdminClient.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name:               sFull,
		Topic:              tFull,
		AckDeadlineSeconds: 30,
	}); err != nil && status.Code(err) != codes.AlreadyExists {
		t.Fatalf("CreateSubscription(%s): %v", sFull, err)
	}
}

func publishNativePubSub(ctx context.Context, t *testing.T, trace string, rng *rand.Rand, pub *pubsub.Publisher, step int) expectedMessage {
	t.Helper()
	body := fmt.Sprintf(`{"native":true,"step":%d,"nonce":%d}`, step, rng.Intn(1000000))
	attrs := map[string]string{
		"native_src":   "stage3-pubsub",
		"native_trace": fmt.Sprintf("tr-%d-%d", step, rng.Intn(10000)),
	}
	// Pure native pubsub.Message with zero SQS/SB bridge attributes.
	msgID, err := pub.Publish(ctx, &pubsub.Message{
		Data:       []byte(body),
		Attributes: attrs,
	}).Get(ctx)
	if err != nil {
		t.Fatalf("[%s] native pubsub Publish: %v", trace, err)
	}
	if msgID == "" {
		t.Fatalf("[%s] native pubsub Publish returned empty MessageId", trace)
	}
	return expectedMessage{
		MessageID: msgID,
		Body:      body,
		MD5Hex:    hexMD5(body),
		Attrs:     attrs,
		FromStage: "stage3-pubsub",
	}
}

func consumeStage1SQS(ctx context.Context, t *testing.T, trace string, client *sqs.Client, queueURL string, pending map[string]expectedMessage) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for len(pending) > 0 && time.Now().Before(deadline) {
		out, err := client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
			QueueUrl:              aws.String(queueURL),
			MaxNumberOfMessages:   10,
			WaitTimeSeconds:       0,
			MessageAttributeNames: []string{"All"},
		})
		if err != nil {
			t.Fatalf("[%s] Stage1 SQS ReceiveMessage: %v", trace, err)
		}
		if len(out.Messages) == 0 {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		for _, m := range out.Messages {
			mid := aws.ToString(m.MessageId)
			exp, ok := pending[mid]
			if !ok {
				t.Fatalf("[%s] B-4 Stage1 SQS unexpected MessageId=%q (pending keys=%d)", trace, mid, len(pending))
			}
			if aws.ToString(m.Body) != exp.Body {
				t.Fatalf("[%s] B-4 Stage1 SQS Body mismatch: got %q, want %q", trace, aws.ToString(m.Body), exp.Body)
			}
			if aws.ToString(m.MD5OfBody) != exp.MD5Hex {
				t.Fatalf("[%s] B-4 Stage1 SQS MD5OfBody mismatch: got %q, want %q", trace, aws.ToString(m.MD5OfBody), exp.MD5Hex)
			}
			for k, wantV := range exp.Attrs {
				ma, exists := m.MessageAttributes[k]
				if !exists || aws.ToString(ma.StringValue) != wantV {
					t.Fatalf("[%s] B-4 Stage1 SQS native attribute %q mismatch: got %+v (exists=%v), want %q", trace, k, ma, exists, wantV)
				}
			}
			if _, err := client.DeleteMessage(ctx, &sqs.DeleteMessageInput{
				QueueUrl:      aws.String(queueURL),
				ReceiptHandle: m.ReceiptHandle,
			}); err != nil {
				t.Fatalf("[%s] Stage1 SQS DeleteMessage: %v", trace, err)
			}
			delete(pending, mid)
		}
	}
	if len(pending) > 0 {
		t.Fatalf("[%s] Stage1 SQS timed out with %d unconsumed native messages", trace, len(pending))
	}
}

func consumeStage2SQS(ctx context.Context, t *testing.T, trace string, client *stage2sqs.SQSClient, queueURL string, pending map[string]expectedMessage) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for len(pending) > 0 && time.Now().Before(deadline) {
		msgs, err := client.ReceiveMessage(ctx, stage2sqs.ReceiveMessageInput{
			QueueURL:              queueURL,
			MaxNumberOfMessages:   10,
			WaitTimeSeconds:       0,
			MessageAttributeNames: []string{"All"},
		})
		if err != nil {
			t.Fatalf("[%s] Stage2 SQS ReceiveMessage: %v", trace, err)
		}
		if len(msgs) == 0 {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		for _, m := range msgs {
			exp, ok := pending[m.MessageID]
			if !ok {
				t.Fatalf("[%s] B-4 Stage2 SQS unexpected MessageID=%q", trace, m.MessageID)
			}
			if m.Body != exp.Body {
				t.Fatalf("[%s] B-4 Stage2 SQS Body mismatch: got %q, want %q", trace, m.Body, exp.Body)
			}
			if m.MD5OfBody != exp.MD5Hex {
				t.Fatalf("[%s] B-4 Stage2 SQS MD5OfBody mismatch: got %q, want %q", trace, m.MD5OfBody, exp.MD5Hex)
			}
			for k, wantV := range exp.Attrs {
				ma, exists := m.MessageAttributes[k]
				if !exists || ma.StringValue != wantV {
					t.Fatalf("[%s] B-4 Stage2 SQS native attribute %q mismatch: got %+v, want %q", trace, k, ma, wantV)
				}
			}
			if err := client.DeleteMessage(ctx, queueURL, m.ReceiptHandle); err != nil {
				t.Fatalf("[%s] Stage2 SQS DeleteMessage: %v", trace, err)
			}
			delete(pending, m.MessageID)
		}
	}
	if len(pending) > 0 {
		t.Fatalf("[%s] Stage2 SQS timed out with %d unconsumed native messages", trace, len(pending))
	}
}

func sendStage1ServiceBus(ctx context.Context, t *testing.T, trace string, hc *http.Client, endpoint, entity, body string, appProps map[string]string) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, fmt.Sprintf("%s/%s/messages", endpoint, entity), strings.NewReader(body))
	if err != nil {
		t.Fatalf("[%s] build ServiceBus SendMessage req: %v", trace, err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range appProps {
		req.Header.Set(k, strconv.Quote(v))
	}
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatalf("[%s] Stage1 ServiceBus SendMessage HTTP: %v", trace, err)
	}
	respBody, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		t.Fatalf("[%s] Stage1 ServiceBus SendMessage status=%d body=%s", trace, resp.StatusCode, string(respBody))
	}
}

func consumeStage1ServiceBus(ctx context.Context, t *testing.T, trace string, hc *http.Client, endpoint, entity string, pending map[string]expectedMessage) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for len(pending) > 0 && time.Now().Before(deadline) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, fmt.Sprintf("%s/%s/messages/head?timeout=0", endpoint, entity), nil)
		if err != nil {
			t.Fatalf("[%s] build ServiceBus ReceivePeekLock req: %v", trace, err)
		}
		resp, err := hc.Do(req)
		if err != nil {
			t.Fatalf("[%s] Stage1 ServiceBus ReceivePeekLock HTTP: %v", trace, err)
		}
		rawBody, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			t.Fatalf("[%s] Stage1 ServiceBus ReceivePeekLock read: %v", trace, readErr)
		}
		if resp.StatusCode == http.StatusNoContent {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
			t.Fatalf("[%s] Stage1 ServiceBus ReceivePeekLock status=%d body=%s", trace, resp.StatusCode, string(rawBody))
		}

		var bp sbBrokerProperties
		if err := json.Unmarshal([]byte(resp.Header.Get("BrokerProperties")), &bp); err != nil {
			t.Fatalf("[%s] Stage1 ServiceBus BrokerProperties parse: %v (raw=%q)", trace, err, resp.Header.Get("BrokerProperties"))
		}
		exp, ok := pending[bp.MessageId]
		if !ok {
			t.Fatalf("[%s] B-4 Stage1 ServiceBus unexpected MessageId=%q", trace, bp.MessageId)
		}
		if string(rawBody) != exp.Body {
			t.Fatalf("[%s] B-4 Stage1 ServiceBus Body mismatch: got %q, want %q", trace, string(rawBody), exp.Body)
		}
		for k, wantV := range exp.Attrs {
			gotRaw := resp.Header.Get(k)
			if unq, uerr := strconv.Unquote(gotRaw); uerr == nil {
				gotRaw = unq
			}
			if gotRaw != wantV {
				t.Fatalf("[%s] B-4 Stage1 ServiceBus native attribute %q mismatch: got %q, want %q", trace, k, gotRaw, wantV)
			}
		}

		delReq, err := http.NewRequestWithContext(ctx, http.MethodDelete, fmt.Sprintf("%s/%s/messages/%d/%s", endpoint, entity, bp.SequenceNumber, bp.LockToken), nil)
		if err != nil {
			t.Fatalf("[%s] build ServiceBus Complete req: %v", trace, err)
		}
		delResp, err := hc.Do(delReq)
		if err != nil {
			t.Fatalf("[%s] Stage1 ServiceBus Complete HTTP: %v", trace, err)
		}
		_ = delResp.Body.Close()
		if delResp.StatusCode != http.StatusOK {
			t.Fatalf("[%s] Stage1 ServiceBus Complete status=%d", trace, delResp.StatusCode)
		}
		delete(pending, bp.MessageId)
	}
	if len(pending) > 0 {
		t.Fatalf("[%s] Stage1 ServiceBus timed out with %d unconsumed native messages", trace, len(pending))
	}
}

func consumeStage2ServiceBus(ctx context.Context, t *testing.T, trace string, client *stage2sb.Client, entity string, pending map[string]expectedMessage) {
	t.Helper()
	rx := client.NewReceiverForQueue(entity, 30, "")
	deadline := time.Now().Add(4 * time.Second)
	for len(pending) > 0 && time.Now().Before(deadline) {
		msgs, err := rx.ReceiveMessages(ctx, 10)
		if err != nil {
			t.Fatalf("[%s] Stage2 ServiceBus ReceiveMessages: %v", trace, err)
		}
		if len(msgs) == 0 {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		for _, m := range msgs {
			exp, ok := pending[m.MessageID]
			if !ok {
				t.Fatalf("[%s] B-4 Stage2 ServiceBus unexpected MessageID=%q", trace, m.MessageID)
			}
			if !bytes.Equal(m.Body, []byte(exp.Body)) {
				t.Fatalf("[%s] B-4 Stage2 ServiceBus Body mismatch: got %q, want %q", trace, string(m.Body), exp.Body)
			}
			for k, wantV := range exp.Attrs {
				if m.ApplicationProperties[k] != wantV {
					t.Fatalf("[%s] B-4 Stage2 ServiceBus native attribute %q mismatch: got %q, want %q", trace, k, m.ApplicationProperties[k], wantV)
				}
			}
			if err := rx.CompleteMessage(ctx, m); err != nil {
				t.Fatalf("[%s] Stage2 ServiceBus CompleteMessage: %v", trace, err)
			}
			delete(pending, m.MessageID)
		}
	}
	if len(pending) > 0 {
		t.Fatalf("[%s] Stage2 ServiceBus timed out with %d unconsumed native messages", trace, len(pending))
	}
}

func consumeNativePubSub(ctx context.Context, t *testing.T, trace string, client *pubsub.Client, subPath string, pending map[string]expectedMessage) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for len(pending) > 0 && time.Now().Before(deadline) {
		resp, err := client.SubscriptionAdminClient.Pull(ctx, &pubsubpb.PullRequest{
			Subscription: subPath,
			MaxMessages:  10,
		})
		if err != nil {
			t.Fatalf("[%s] Stage3 Pub/Sub Pull(%s): %v", trace, subPath, err)
		}
		if len(resp.ReceivedMessages) == 0 {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		ackIDs := make([]string, 0, len(resp.ReceivedMessages))
		for _, rm := range resp.ReceivedMessages {
			if rm.Message == nil {
				continue
			}
			body := string(rm.Message.Data)
			exp, ok := pending[body]
			if !ok {
				t.Fatalf("[%s] B-4 Stage3 Pub/Sub received unexpected/wrapped body %q", trace, body)
			}
			if _, wrapped := rm.Message.Attributes["_bridge_envelope"]; wrapped {
				t.Fatalf("[%s] B-4 Stage3 Pub/Sub received strict envelope instead of BILINGUAL_NATIVE payload", trace)
			}
			for k, wantV := range exp.Attrs {
				if rm.Message.Attributes[k] != wantV {
					t.Fatalf("[%s] B-4 Stage3 Pub/Sub attribute %q mismatch: got %q, want %q", trace, k, rm.Message.Attributes[k], wantV)
				}
			}
			ackIDs = append(ackIDs, rm.AckId)
			delete(pending, body)
		}
		if len(ackIDs) > 0 {
			if err := client.SubscriptionAdminClient.Acknowledge(ctx, &pubsubpb.AcknowledgeRequest{
				Subscription: subPath,
				AckIds:       ackIDs,
			}); err != nil {
				t.Fatalf("[%s] Stage3 Pub/Sub Acknowledge: %v", trace, err)
			}
		}
	}
	if len(pending) > 0 {
		t.Fatalf("[%s] Stage3 Pub/Sub timed out with %d unconsumed Stage 1/2 messages", trace, len(pending))
	}
}

func hexMD5(s string) string {
	sum := md5.Sum([]byte(s))
	return hex.EncodeToString(sum[:])
}
