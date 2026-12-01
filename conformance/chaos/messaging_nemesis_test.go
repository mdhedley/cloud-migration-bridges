package chaos_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"github.com/mdhedley/cloud-migration-bridges/conformance/chaos/history"
)

const (
	chaosGroupsCount      = 8
	chaosMsgsPerGroup     = 50 // 8 * 50 = 400 normal messages
	chaosPoisonCount      = 10 // maxReceiveCount = 3
	chaosConsumerWorkers  = 16
	chaosVisibilityMs     = 1500
	chaosRenewInterval    = "400ms"
	chaosExtendDuration   = "1500ms"
	chaosTombstoneTTL     = "10s"
	chaosNemesisInterval  = 150 * time.Millisecond
	chaosLeaseDrainWindow = 3 * time.Second
)

type chaosMsgPayload struct {
	Group  string `json:"group,omitempty"`
	Seq    int    `json:"seq,omitempty"`
	ID     string `json:"id"`
	Poison bool   `json:"poison,omitempty"`
}

func chaosGroups(prefix string) []string {
	out := make([]string, chaosGroupsCount)
	for i := 0; i < chaosGroupsCount; i++ {
		out[i] = fmt.Sprintf("%s-%d", prefix, i)
	}
	return out
}

func chaosPoisonIDs(prefix string) []string {
	out := make([]string, chaosPoisonCount)
	for i := 0; i < chaosPoisonCount; i++ {
		out[i] = fmt.Sprintf("%s-poison-%02d", prefix, i)
	}
	return out
}

func TestMessagingNemesis(t *testing.T) {
	emu := requireEmulators(t, "PUBSUB_EMULATOR_HOST", "FIRESTORE_EMULATOR_HOST")
	binDir := t.TempDir()
	sqsBin := buildBridgeBinary(t, binDir, "aws-sqs-sns", false)
	sbBin := buildBridgeBinary(t, binDir, "azure-servicebus-queues", false)

	baseChaosEnv := map[string]string{
		"PUBSUB_EMULATOR_HOST":         emu["PUBSUB_EMULATOR_HOST"],
		"FIRESTORE_EMULATOR_HOST":      emu["FIRESTORE_EMULATOR_HOST"],
		"LEASE_STORE":                  "firestore",
		"FIFO_DEDUP_STORE":             "firestore",
		"BRIDGE_CHAOS_ENABLE":          "true",
		"BRIDGE_CHAOS_VISIBILITY_MS":   strconv.Itoa(chaosVisibilityMs),
		"BRIDGE_CHAOS_RENEW_INTERVAL":  chaosRenewInterval,
		"BRIDGE_CHAOS_EXTEND_DURATION": chaosExtendDuration,
		"BRIDGE_CHAOS_TOMBSTONE_TTL":   chaosTombstoneTTL,
	}

	t.Run("SQS", func(t *testing.T) {
		runID := fmt.Sprintf("c%d", time.Now().UnixNano()%1_000_000_000)
		fifoQ := fmt.Sprintf("chaos-%s-fifo.fifo", runID)
		poisonQ := fmt.Sprintf("chaos-%s-poison", runID)
		dlqQ := fmt.Sprintf("chaos-%s-dlq", runID)
		probeQ := fmt.Sprintf("chaos-%s-probe", runID)

		queuesSeed, err := json.Marshal([]map[string]any{
			{
				"name":                     fifoQ,
				"fifo":                     true,
				"visibilityTimeoutSeconds": 2,
			},
			{
				"name":                     dlqQ,
				"visibilityTimeoutSeconds": 2,
			},
			{
				"name":                     poisonQ,
				"visibilityTimeoutSeconds": 2,
				"redrivePolicy": map[string]any{
					"maxReceiveCount":  3,
					"deadLetterTarget": dlqQ,
				},
			},
			{
				"name":                     probeQ,
				"visibilityTimeoutSeconds": 2,
			},
		})
		if err != nil {
			t.Fatalf("marshal SQS_QUEUES_JSON: %v", err)
		}
		env := mapsCopy(baseChaosEnv)
		env["SQS_QUEUES_JSON"] = string(queuesSeed)

		rb := startBridgeProcess(t, bridgeLaunchSpec{
			BridgeName: "aws-sqs-sns",
			BinaryPath: sqsBin,
			ExtraEnv:   env,
		})
		runSQSChaos(t, rb, fifoQ, poisonQ, dlqQ, probeQ)
	})

	t.Run("ServiceBus", func(t *testing.T) {
		runID := fmt.Sprintf("c%d", time.Now().UnixNano()%1_000_000_000)
		sessQ := fmt.Sprintf("chaos-%s-sessions", runID)
		poisonQ := fmt.Sprintf("chaos-%s-poison", runID)
		probeQ := fmt.Sprintf("chaos-%s-probe", runID)

		queuesSeed, err := json.Marshal([]map[string]any{
			{
				"name":                  sessQ,
				"requires_session":      true,
				"lock_duration_seconds": 2,
				"max_delivery_count":    10,
			},
			{
				"name":                  poisonQ,
				"requires_session":      false,
				"lock_duration_seconds": 2,
				"max_delivery_count":    3,
			},
			{
				"name":                  probeQ,
				"requires_session":      false,
				"lock_duration_seconds": 2,
				"max_delivery_count":    10,
			},
		})
		if err != nil {
			t.Fatalf("marshal SB_QUEUES_JSON: %v", err)
		}
		env := mapsCopy(baseChaosEnv)
		env["SB_QUEUES_JSON"] = string(queuesSeed)

		rb := startBridgeProcess(t, bridgeLaunchSpec{
			BridgeName: "azure-servicebus-queues",
			BinaryPath: sbBin,
			NeedAMQP:   true,
			ExtraEnv:   env,
		})
		runServiceBusChaos(t, rb, sessQ, poisonQ, probeQ)
	})
}

func mapsCopy(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// --- SQS Nemesis Chaos Runner ---

func newSQSClient(t *testing.T, endpoint string) *sqs.Client {
	t.Helper()
	cfg, err := awsconfig.LoadDefaultConfig(context.Background(),
		awsconfig.WithRegion("us-east-1"),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("chaos-akid", "chaos-secret", "")),
	)
	if err != nil {
		t.Fatalf("awsconfig.LoadDefaultConfig: %v", err)
	}
	return sqs.NewFromConfig(cfg, func(o *sqs.Options) {
		o.BaseEndpoint = aws.String(endpoint)
	})
}

type sqsInflightHandle struct {
	queueURL string
	receipt  string
}

func runSQSChaos(t *testing.T, rb *runningBridge, fifoQ, poisonQ, dlqQ, probeQ string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	client := newSQSClient(t, rb.BaseURL())
	getURL := func(q string) string {
		out, err := client.GetQueueUrl(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String(q)})
		if err != nil {
			t.Fatalf("GetQueueUrl(%s): %v", q, err)
		}
		return aws.ToString(out.QueueUrl)
	}
	fifoURL := getURL(fifoQ)
	poisonURL := getURL(poisonQ)
	dlqURL := getURL(dlqQ)
	probeURL := getURL(probeQ)

	groups := chaosGroups("grp")
	poisonIDs := chaosPoisonIDs("sqs")
	hist := history.NewMessagingHistory(groups, chaosMsgsPerGroup, poisonIDs)
	hist.SetMaxDrainWindow(chaosLeaseDrainWindow)

	// Nemesis-4: Verify streak=2 ModifyAckDeadline errors survive vs streak=3 evict (StopReasonRenewalFailed).
	n4Res := verifySQSNemesis4(t, ctx, rb, client, probeURL)
	hist.RecordRenewalFaultResult(n4Res)

	// P=8 producers publishing M=400 normal FIFO messages across G=8 groups (seq=1..50 per group)
	// plus 10 poison messages (maxReceiveCount=3).
	var prodWG sync.WaitGroup
	var prodErr atomic.Value
	for p := 0; p < chaosGroupsCount; p++ {
		prodWG.Add(1)
		go func(gIdx int) {
			defer prodWG.Done()
			g := groups[gIdx]
			for s := 1; s <= chaosMsgsPerGroup; s++ {
				id := fmt.Sprintf("%s-%03d", g, s)
				raw, _ := json.Marshal(chaosMsgPayload{Group: g, Seq: s, ID: id})
				_, err := client.SendMessage(ctx, &sqs.SendMessageInput{
					QueueUrl:               aws.String(fifoURL),
					MessageBody:            aws.String(string(raw)),
					MessageGroupId:         aws.String(g),
					MessageDeduplicationId: aws.String(id),
				})
				if err != nil {
					prodErr.CompareAndSwap(nil, fmt.Errorf("SQS SendMessage (%s,%d): %w", g, s, err))
					return
				}
				hist.RecordPublished(g, s, id, false)
			}
		}(p)
	}
	prodWG.Add(1)
	go func() {
		defer prodWG.Done()
		for _, pid := range poisonIDs {
			raw, _ := json.Marshal(chaosMsgPayload{ID: pid, Poison: true})
			_, err := client.SendMessage(ctx, &sqs.SendMessageInput{
				QueueUrl:    aws.String(poisonURL),
				MessageBody: aws.String(string(raw)),
			})
			if err != nil {
				prodErr.CompareAndSwap(nil, fmt.Errorf("SQS SendMessage poison %s: %w", pid, err))
				return
			}
			hist.RecordPublished("", 0, pid, true)
		}
	}()
	prodWG.Wait()
	if perr := prodErr.Load(); perr != nil {
		t.Fatal(perr)
	}

	// Track active in-flight handles for Nemesis-3 concurrent Nack+Ack collision.
	var inflightMu sync.Mutex
	var inflight []sqsInflightHandle
	addInflight := func(q, rh string) {
		inflightMu.Lock()
		inflight = append(inflight, sqsInflightHandle{queueURL: q, receipt: rh})
		if len(inflight) > 64 {
			inflight = inflight[len(inflight)-64:]
		}
		inflightMu.Unlock()
	}
	popRandomInflight := func(rng *rand.Rand) (sqsInflightHandle, bool) {
		inflightMu.Lock()
		defer inflightMu.Unlock()
		if len(inflight) == 0 {
			return sqsInflightHandle{}, false
		}
		idx := rng.IntN(len(inflight))
		h := inflight[idx]
		inflight[idx] = inflight[len(inflight)-1]
		inflight = inflight[:len(inflight)-1]
		return h, true
	}

	// Idempotent consumer commit log keyed by (GroupId, Seq).
	var commitLogMu sync.Mutex
	committedSet := make(map[string]bool, chaosGroupsCount*chaosMsgsPerGroup)
	isCommitted := func(g string, s int) bool {
		commitLogMu.Lock()
		defer commitLogMu.Unlock()
		return committedSet[fmt.Sprintf("%s#%d", g, s)]
	}
	markCommitted := func(g string, s int) bool {
		commitLogMu.Lock()
		defer commitLogMu.Unlock()
		k := fmt.Sprintf("%s#%d", g, s)
		if committedSet[k] {
			return false
		}
		committedSet[k] = true
		return true
	}

	consumeCtx, stopConsumers := context.WithCancel(ctx)
	defer stopConsumers()

	// Nemesis loop every 150ms: Nemesis-3 (ChangeMessageVisibility(0) + DeleteMessage collision).
	var nemesisWG sync.WaitGroup
	nemesisWG.Add(1)
	go func() {
		defer nemesisWG.Done()
		rng := rand.New(rand.NewPCG(0x13572468, 0x24681357))
		ticker := time.NewTicker(chaosNemesisInterval)
		defer ticker.Stop()
		for {
			select {
			case <-consumeCtx.Done():
				return
			case <-ticker.C:
				h, ok := popRandomInflight(rng)
				if !ok {
					continue
				}
				// Concurrent ChangeMessageVisibility(0) race against worker DeleteMessage.
				_, _ = client.ChangeMessageVisibility(consumeCtx, &sqs.ChangeMessageVisibilityInput{
					QueueUrl:          aws.String(h.queueURL),
					ReceiptHandle:     aws.String(h.receipt),
					VisibilityTimeout: 0,
				})
			}
		}
	}()

	var workerWG sync.WaitGroup
	// C=16 consumers: 12 on FIFO normal queue, 2 on poison queue (nack until DLQ), 2 on DLQ drain.
	for c := 0; c < chaosConsumerWorkers-4; c++ {
		workerWG.Add(1)
		go func(workerID int) {
			defer workerWG.Done()
			rng := rand.New(rand.NewPCG(uint64(workerID+101), 0xbeef))
			for {
				if consumeCtx.Err() != nil {
					return
				}
				out, err := client.ReceiveMessage(consumeCtx, &sqs.ReceiveMessageInput{
					QueueUrl:                    aws.String(fifoURL),
					MaxNumberOfMessages:         1,
					WaitTimeSeconds:             1,
					MessageSystemAttributeNames: []sqstypes.MessageSystemAttributeName{sqstypes.MessageSystemAttributeNameApproximateReceiveCount},
				})
				if err != nil {
					if consumeCtx.Err() != nil {
						return
					}
					time.Sleep(20 * time.Millisecond)
					continue
				}
				for _, m := range out.Messages {
					var p chaosMsgPayload
					if uerr := json.Unmarshal([]byte(aws.ToString(m.Body)), &p); uerr != nil {
						continue
					}
					attempt := 1
					if rawRC, ok := m.Attributes[string(sqstypes.MessageSystemAttributeNameApproximateReceiveCount)]; ok {
						if n, nerr := strconv.Atoi(rawRC); nerr == nil && n > 0 {
							attempt = n
						}
					}
					rh := aws.ToString(m.ReceiptHandle)
					hist.RecordDelivered(p.Group, p.Seq, p.ID, attempt, time.Now().UTC())

					if isCommitted(p.Group, p.Seq) {
						// Redelivered duplicate after expiry-edge race: ack idempotently.
						_, _ = client.DeleteMessage(consumeCtx, &sqs.DeleteMessageInput{
							QueueUrl:      aws.String(fifoURL),
							ReceiptHandle: aws.String(rh),
						})
						continue
					}

					addInflight(fifoURL, rh)
					// Nemesis-1: Hold 15% of deliveries for 1495ms..1505ms (ExpiresAt ± 5ms)
					// to trigger expiry-edge DeleteMessage vs re-delivery race.
					if rng.IntN(100) < 15 {
						hold := time.Duration(chaosVisibilityMs-5+rng.IntN(11)) * time.Millisecond
						select {
						case <-consumeCtx.Done():
							return
						case <-time.After(hold):
						}
					} else {
						time.Sleep(time.Duration(5+rng.IntN(20)) * time.Millisecond)
					}

					ackStart := time.Now().UTC()
					_, derr := client.DeleteMessage(consumeCtx, &sqs.DeleteMessageInput{
						QueueUrl:      aws.String(fifoURL),
						ReceiptHandle: aws.String(rh),
					})
					ackEnd := time.Now().UTC()
					if derr == nil && markCommitted(p.Group, p.Seq) {
						hist.RecordCommitted(p.Group, p.Seq, p.ID, ackStart, ackEnd)
					}
				}
			}
		}(c)
	}

	// Poison workers: nack via ChangeMessageVisibility(0) until bridge DLQ routes after maxReceiveCount=3.
	for c := 0; c < 2; c++ {
		workerWG.Add(1)
		go func() {
			defer workerWG.Done()
			for {
				if consumeCtx.Err() != nil {
					return
				}
				out, err := client.ReceiveMessage(consumeCtx, &sqs.ReceiveMessageInput{
					QueueUrl:            aws.String(poisonURL),
					MaxNumberOfMessages: 5,
					WaitTimeSeconds:     1,
				})
				if err != nil {
					if consumeCtx.Err() != nil {
						return
					}
					time.Sleep(20 * time.Millisecond)
					continue
				}
				for _, m := range out.Messages {
					_, _ = client.ChangeMessageVisibility(consumeCtx, &sqs.ChangeMessageVisibilityInput{
						QueueUrl:          aws.String(poisonURL),
						ReceiptHandle:     m.ReceiptHandle,
						VisibilityTimeout: 0,
					})
				}
			}
		}()
	}

	// DLQ collectors: receive and delete routed poison messages once.
	for c := 0; c < 2; c++ {
		workerWG.Add(1)
		go func() {
			defer workerWG.Done()
			for {
				if consumeCtx.Err() != nil {
					return
				}
				out, err := client.ReceiveMessage(consumeCtx, &sqs.ReceiveMessageInput{
					QueueUrl:            aws.String(dlqURL),
					MaxNumberOfMessages: 10,
					WaitTimeSeconds:     1,
				})
				if err != nil {
					if consumeCtx.Err() != nil {
						return
					}
					time.Sleep(20 * time.Millisecond)
					continue
				}
				for _, m := range out.Messages {
					var p chaosMsgPayload
					if uerr := json.Unmarshal([]byte(aws.ToString(m.Body)), &p); uerr != nil {
						continue
					}
					if _, derr := client.DeleteMessage(consumeCtx, &sqs.DeleteMessageInput{
						QueueUrl:      aws.String(dlqURL),
						ReceiptHandle: m.ReceiptHandle,
					}); derr == nil {
						hist.RecordDLQ(p.ID, time.Now().UTC())
					}
				}
			}
		}()
	}

	// Wait until all 400 normal messages are committed and all 10 poison messages reach DLQ.
	wantNormal := chaosGroupsCount * chaosMsgsPerGroup
	drainDeadline := time.Now().Add(45 * time.Second)
	for {
		if hist.CommittedCount() >= wantNormal && hist.DLQUniqueCount() >= chaosPoisonCount {
			break
		}
		if time.Now().After(drainDeadline) {
			stopConsumers()
			workerWG.Wait()
			nemesisWG.Wait()
			t.Fatalf("SQS chaos timed out waiting for drain: committed=%d/%d dlq=%d/%d\nlogs:\n%s",
				hist.CommittedCount(), wantNormal, hist.DLQUniqueCount(), chaosPoisonCount, rb.Logs())
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Drain complete -> stop consumers and verify M-3 (gcp_bridge_active_leases == 0 within 3s).
	drainDone := time.Now()
	stopConsumers()
	workerWG.Wait()
	nemesisWG.Wait()

	scrapeDeadline := drainDone.Add(chaosLeaseDrainWindow)
	for {
		val, serr := rb.ScrapeActiveLeases(ctx)
		if serr == nil {
			hist.RecordLeaseMetric("aws-sqs-sns", val, time.Since(drainDone))
			if val == 0 {
				break
			}
		}
		if time.Now().After(scrapeDeadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	if err := hist.Verify(); err != nil {
		t.Fatalf("SQS chaos invariants M-1..M-3 failed:\n%v\nlogs:\n%s", err, rb.Logs())
	}
	t.Logf("SQS chaos PASS: committed=%d/%d dlq=%d/%d", hist.CommittedCount(), wantNormal, hist.DLQUniqueCount(), chaosPoisonCount)
}

func verifySQSNemesis4(t *testing.T, ctx context.Context, rb *runningBridge, client *sqs.Client, probeURL string) history.RenewalFaultResult {
	t.Helper()
	// 1. streak=2 (< DefaultMaxConsecutiveErrors=3): lease MUST survive and DeleteMessage succeeds.
	if _, err := client.SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl:    aws.String(probeURL),
		MessageBody: aws.String("nemesis4-streak2"),
	}); err != nil {
		t.Fatalf("Nemesis-4 SQS send streak2: %v", err)
	}
	r2, err := client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl:            aws.String(probeURL),
		MaxNumberOfMessages: 1,
		WaitTimeSeconds:     2,
	})
	if err != nil || len(r2.Messages) != 1 {
		t.Fatalf("Nemesis-4 SQS receive streak2 failed: len=%d err=%v", len(r2.Messages), err)
	}
	if err := rb.TriggerModifyAckFault(ctx, 2); err != nil {
		t.Fatalf("Nemesis-4 SQS TriggerModifyAckFault(2): %v", err)
	}
	// Wait across 2+ renew cycles (2 * 400ms = 800ms -> wait 1050ms).
	time.Sleep(1050 * time.Millisecond)
	activeDuring2, _ := rb.ScrapeActiveLeases(ctx)
	_, del2Err := client.DeleteMessage(ctx, &sqs.DeleteMessageInput{
		QueueUrl:      aws.String(probeURL),
		ReceiptHandle: r2.Messages[0].ReceiptHandle,
	})
	streak2Survived := del2Err == nil && activeDuring2 >= 1

	// 2. streak=3 (== DefaultMaxConsecutiveErrors=3): lease MUST be evicted cleanly (StopReasonRenewalFailed).
	if _, err := client.SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl:    aws.String(probeURL),
		MessageBody: aws.String("nemesis4-streak3"),
	}); err != nil {
		t.Fatalf("Nemesis-4 SQS send streak3: %v", err)
	}
	r3, err := client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl:            aws.String(probeURL),
		MaxNumberOfMessages: 1,
		WaitTimeSeconds:     2,
	})
	if err != nil || len(r3.Messages) != 1 {
		t.Fatalf("Nemesis-4 SQS receive streak3 failed: len=%d err=%v", len(r3.Messages), err)
	}
	if err := rb.TriggerModifyAckFault(ctx, 3); err != nil {
		t.Fatalf("Nemesis-4 SQS TriggerModifyAckFault(3): %v", err)
	}
	// Wait across 3+ renew cycles (3 * 400ms + 400ms margin = 1600ms).
	evicted := false
	evictDeadline := time.Now().Add(2200 * time.Millisecond)
	for time.Now().Before(evictDeadline) {
		val, serr := rb.ScrapeActiveLeases(ctx)
		if serr == nil && val == 0 {
			evicted = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	// Drain probe message cleanly before main chaos workload.
	_, _ = client.DeleteMessage(ctx, &sqs.DeleteMessageInput{
		QueueUrl:      aws.String(probeURL),
		ReceiptHandle: r3.Messages[0].ReceiptHandle,
	})
	if rCleanup, cerr := client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl:            aws.String(probeURL),
		MaxNumberOfMessages: 5,
		WaitTimeSeconds:     0,
	}); cerr == nil {
		for _, m := range rCleanup.Messages {
			_, _ = client.DeleteMessage(ctx, &sqs.DeleteMessageInput{
				QueueUrl:      aws.String(probeURL),
				ReceiptHandle: m.ReceiptHandle,
			})
		}
	}

	stats, hasStats, _ := rb.ScrapeChaosLeaseStats(ctx)
	evictionObserved := strings.Contains(rb.Logs(), "renewal_failed")
	if hasStats && stats.Evictions >= 1 {
		evictionObserved = true
	}

	return history.RenewalFaultResult{
		Streak2Survived: streak2Survived,
		Streak3Evicted:  evicted && evictionObserved,
	}
}

// --- Azure Service Bus (HTTP REST + AMQP 1.0 TCP) Nemesis Chaos Runner ---

type sbHTTPClient struct {
	baseURL string
	http    *http.Client
}

type sbBrokerProps struct {
	MessageId      string `json:"MessageId,omitempty"`
	SessionId      string `json:"SessionId,omitempty"`
	LockToken      string `json:"LockToken,omitempty"`
	SequenceNumber int64  `json:"SequenceNumber,omitempty"`
	DeliveryCount  int    `json:"DeliveryCount,omitempty"`
}

func (c *sbHTTPClient) sendMessage(ctx context.Context, entity string, bp sbBrokerProps, body []byte) error {
	bpRaw, _ := json.Marshal(bp)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, fmt.Sprintf("%s/%s/messages", c.baseURL, entity), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("BrokerProperties", string(bpRaw))
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return fmt.Errorf("SB send %s status=%d body=%s", entity, resp.StatusCode, string(raw))
	}
	return nil
}

func (c *sbHTTPClient) acquireSessionLock(ctx context.Context, entity, sessionID, clientID string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, fmt.Sprintf("%s/%s/sessions/%s/lock", c.baseURL, entity, sessionID), nil)
	if err != nil {
		return err
	}
	req.Header.Set("X-Client-Id", clientID)
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("AcquireSessionLock status=%d", resp.StatusCode)
	}
	return nil
}

func (c *sbHTTPClient) releaseSessionLock(ctx context.Context, entity, sessionID, clientID string) {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, fmt.Sprintf("%s/%s/sessions/%s/lock", c.baseURL, entity, sessionID), nil)
	if err != nil {
		return
	}
	req.Header.Set("X-Client-Id", clientID)
	resp, err := c.http.Do(req)
	if err == nil {
		_ = resp.Body.Close()
	}
}

func (c *sbHTTPClient) peekLock(ctx context.Context, path string) (sbBrokerProps, []byte, bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, nil)
	if err != nil {
		return sbBrokerProps{}, nil, false, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return sbBrokerProps{}, nil, false, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return sbBrokerProps{}, nil, false, err
	}
	if resp.StatusCode == http.StatusNoContent {
		return sbBrokerProps{}, nil, false, nil
	}
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return sbBrokerProps{}, nil, false, fmt.Errorf("SB peekLock %s status=%d body=%s", path, resp.StatusCode, string(raw))
	}
	var bp sbBrokerProps
	if hdr := resp.Header.Get("BrokerProperties"); hdr != "" {
		_ = json.Unmarshal([]byte(hdr), &bp)
	}
	return bp, raw, true, nil
}

func (c *sbHTTPClient) complete(ctx context.Context, entity string, seq int64, lockToken string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, fmt.Sprintf("%s/%s/messages/%d/%s", c.baseURL, entity, seq, lockToken), nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("SB complete status=%d body=%s", resp.StatusCode, string(raw))
	}
	return nil
}

func (c *sbHTTPClient) abandon(ctx context.Context, entity string, seq int64, lockToken string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, fmt.Sprintf("%s/%s/messages/%d/%s", c.baseURL, entity, seq, lockToken), nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("SB abandon status=%d", resp.StatusCode)
	}
	return nil
}

type sbInflightHandle struct {
	entity    string
	seq       int64
	lockToken string
}

func runServiceBusChaos(t *testing.T, rb *runningBridge, sessQ, poisonQ, probeQ string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	client := &sbHTTPClient{
		baseURL: rb.BaseURL(),
		http:    &http.Client{Timeout: 5 * time.Second},
	}

	groups := chaosGroups("sess")
	poisonIDs := chaosPoisonIDs("sb")
	hist := history.NewMessagingHistory(groups, chaosMsgsPerGroup, poisonIDs)
	hist.SetMaxDrainWindow(chaosLeaseDrainWindow)

	// Nemesis-4: streak=2 survival vs streak=3 StopReasonRenewalFailed eviction.
	n4Res := verifyServiceBusNemesis4(t, ctx, rb, client, probeQ)
	hist.RecordRenewalFaultResult(n4Res)

	// P=8 producers publishing M=400 normal messages across G=8 SessionIds (seq=1..50 per session)
	// plus 10 poison messages (MaxDeliveryCount=3).
	var prodWG sync.WaitGroup
	var prodErr atomic.Value
	for p := 0; p < chaosGroupsCount; p++ {
		prodWG.Add(1)
		go func(gIdx int) {
			defer prodWG.Done()
			g := groups[gIdx]
			for s := 1; s <= chaosMsgsPerGroup; s++ {
				id := fmt.Sprintf("%s-%03d", g, s)
				raw, _ := json.Marshal(chaosMsgPayload{Group: g, Seq: s, ID: id})
				err := client.sendMessage(ctx, sessQ, sbBrokerProps{
					MessageId: id,
					SessionId: g,
				}, raw)
				if err != nil {
					prodErr.CompareAndSwap(nil, fmt.Errorf("SB SendMessage (%s,%d): %w", g, s, err))
					return
				}
				hist.RecordPublished(g, s, id, false)
			}
		}(p)
	}
	prodWG.Add(1)
	go func() {
		defer prodWG.Done()
		for _, pid := range poisonIDs {
			raw, _ := json.Marshal(chaosMsgPayload{ID: pid, Poison: true})
			if err := client.sendMessage(ctx, poisonQ, sbBrokerProps{MessageId: pid}, raw); err != nil {
				prodErr.CompareAndSwap(nil, fmt.Errorf("SB SendMessage poison %s: %w", pid, err))
				return
			}
			hist.RecordPublished("", 0, pid, true)
		}
	}()
	prodWG.Wait()
	if perr := prodErr.Load(); perr != nil {
		t.Fatal(perr)
	}

	// Track active in-flight HTTP LockTokens for Nemesis-3 concurrent Abandon + Complete collision.
	var inflightMu sync.Mutex
	var inflight []sbInflightHandle
	addInflight := func(entity string, seq int64, tok string) {
		inflightMu.Lock()
		inflight = append(inflight, sbInflightHandle{entity: entity, seq: seq, lockToken: tok})
		if len(inflight) > 64 {
			inflight = inflight[len(inflight)-64:]
		}
		inflightMu.Unlock()
	}
	popRandomInflight := func(rng *rand.Rand) (sbInflightHandle, bool) {
		inflightMu.Lock()
		defer inflightMu.Unlock()
		if len(inflight) == 0 {
			return sbInflightHandle{}, false
		}
		idx := rng.IntN(len(inflight))
		h := inflight[idx]
		inflight[idx] = inflight[len(inflight)-1]
		inflight = inflight[:len(inflight)-1]
		return h, true
	}

	var commitLogMu sync.Mutex
	committedSet := make(map[string]bool, chaosGroupsCount*chaosMsgsPerGroup)
	isCommitted := func(g string, s int) bool {
		commitLogMu.Lock()
		defer commitLogMu.Unlock()
		return committedSet[fmt.Sprintf("%s#%d", g, s)]
	}
	markCommitted := func(g string, s int) bool {
		commitLogMu.Lock()
		defer commitLogMu.Unlock()
		k := fmt.Sprintf("%s#%d", g, s)
		if committedSet[k] {
			return false
		}
		committedSet[k] = true
		return true
	}

	consumeCtx, stopConsumers := context.WithCancel(ctx)
	defer stopConsumers()

	// Nemesis-2: Open an AMQP 1.0 TCP connection, acquire SessionId lock(s) and pull
	// 3 unsettled messages across 3 session links (1 head-of-line message per session so
	// M-2 FIFO ordering holds!), then abruptly kill the TCP socket (SO_LINGER=0 RST).
	runNemesis2SocketKill := func(tag string) int {
		ac, err := dialChaosAMQP(rb.AMQPAddr(), "nemesis2-"+tag)
		if err != nil {
			return 0
		}
		unsettled := 0
		for i := 0; i < 3; i++ {
			sid := groups[(i+int(time.Now().UnixNano()))%len(groups)]
			h, aerr := ac.AttachReceiver(fmt.Sprintf("n2-%s-%d", tag, i), sessQ, sid)
			if aerr != nil {
				continue
			}
			if ferr := ac.Flow(h, 1); ferr != nil {
				continue
			}
			d, rerr := ac.ReadTransfer(350 * time.Millisecond)
			if rerr == nil && len(d.Body) > 0 {
				var p chaosMsgPayload
				if json.Unmarshal(d.Body, &p) == nil && p.Group != "" {
					hist.RecordDelivered(p.Group, p.Seq, p.ID, d.DeliveryCount, time.Now().UTC())
					unsettled++
				}
			}
		}
		// Abruptly drop TCP socket while holding SessionId lock + unsettled deliveries!
		_ = ac.AbruptKill()
		return unsettled
	}

	// Fire an initial Nemesis-2 burst while queues are full so we guarantee active
	// SessionId lock + 3 unsettled messages socket drop.
	killedInitial := runNemesis2SocketKill("init")
	t.Logf("ServiceBus Nemesis-2 initial AMQP abrupt kill unsettled=%d", killedInitial)

	// 150ms Nemesis loop executing Nemesis-2 (AMQP TCP RST) and Nemesis-3 (Abandon vs Complete).
	var nemesisWG sync.WaitGroup
	nemesisWG.Add(1)
	go func() {
		defer nemesisWG.Done()
		rng := rand.New(rand.NewPCG(0xabcdef01, 0x10fedcba))
		ticker := time.NewTicker(chaosNemesisInterval)
		defer ticker.Stop()
		tick := 0
		for {
			select {
			case <-consumeCtx.Done():
				return
			case <-ticker.C:
				tick++
				if h, ok := popRandomInflight(rng); ok {
					_ = client.abandon(consumeCtx, h.entity, h.seq, h.lockToken)
				}
				if tick%6 == 0 {
					_ = runNemesis2SocketKill(fmt.Sprintf("t%d", tick))
				}
			}
		}
	}()

	// C=16 consumers: 12 HTTP session workers (acquiring SessionId lock), 2 poison workers, 2 DLQ collectors.
	var workerWG sync.WaitGroup
	for c := 0; c < chaosConsumerWorkers-4; c++ {
		workerWG.Add(1)
		go func(workerID int) {
			defer workerWG.Done()
			rng := rand.New(rand.NewPCG(uint64(workerID+201), 0xcafe))
			clientID := fmt.Sprintf("sb-worker-%d", workerID)
			for {
				if consumeCtx.Err() != nil {
					return
				}
				sid := groups[rng.IntN(len(groups))]
				if lerr := client.acquireSessionLock(consumeCtx, sessQ, sid, clientID); lerr != nil {
					// Session locked by another worker or Nemesis-2; retry shortly.
					time.Sleep(15 * time.Millisecond)
					continue
				}

				for {
					if consumeCtx.Err() != nil {
						client.releaseSessionLock(context.Background(), sessQ, sid, clientID)
						return
					}
					bp, raw, ok, perr := client.peekLock(consumeCtx, fmt.Sprintf("/%s/sessions/%s/messages/head?timeout=0", sessQ, sid))
					if perr != nil || !ok {
						break
					}
					var p chaosMsgPayload
					if uerr := json.Unmarshal(raw, &p); uerr != nil {
						break
					}
					attempt := bp.DeliveryCount
					if attempt <= 0 {
						attempt = 1
					}
					hist.RecordDelivered(p.Group, p.Seq, p.ID, attempt, time.Now().UTC())

					if isCommitted(p.Group, p.Seq) {
						_ = client.complete(consumeCtx, sessQ, bp.SequenceNumber, bp.LockToken)
						continue
					}

					addInflight(sessQ, bp.SequenceNumber, bp.LockToken)
					// Nemesis-1: Hold 15% of deliveries for 1495ms..1505ms (ExpiresAt ± 5ms).
					if rng.IntN(100) < 15 {
						hold := time.Duration(chaosVisibilityMs-5+rng.IntN(11)) * time.Millisecond
						select {
						case <-consumeCtx.Done():
							client.releaseSessionLock(context.Background(), sessQ, sid, clientID)
							return
						case <-time.After(hold):
						}
					} else {
						time.Sleep(time.Duration(5+rng.IntN(15)) * time.Millisecond)
					}

					ackStart := time.Now().UTC()
					cerr := client.complete(consumeCtx, sessQ, bp.SequenceNumber, bp.LockToken)
					ackEnd := time.Now().UTC()
					if cerr == nil && markCommitted(p.Group, p.Seq) {
						hist.RecordCommitted(p.Group, p.Seq, p.ID, ackStart, ackEnd)
					}
				}
				client.releaseSessionLock(context.Background(), sessQ, sid, clientID)
				time.Sleep(10 * time.Millisecond)
			}
		}(c)
	}

	// Poison workers: Abandon until MaxDeliveryCount=3 routes to $DeadLetterQueue.
	for c := 0; c < 2; c++ {
		workerWG.Add(1)
		go func() {
			defer workerWG.Done()
			for {
				if consumeCtx.Err() != nil {
					return
				}
				bp, _, ok, err := client.peekLock(consumeCtx, fmt.Sprintf("/%s/messages/head?timeout=1", poisonQ))
				if err != nil || !ok {
					time.Sleep(20 * time.Millisecond)
					continue
				}
				_ = client.abandon(consumeCtx, poisonQ, bp.SequenceNumber, bp.LockToken)
			}
		}()
	}

	// DLQ collectors: Receive and Complete from $DeadLetterQueue.
	for c := 0; c < 2; c++ {
		workerWG.Add(1)
		go func() {
			defer workerWG.Done()
			for {
				if consumeCtx.Err() != nil {
					return
				}
				bp, raw, ok, err := client.peekLock(consumeCtx, fmt.Sprintf("/%s/$DeadLetterQueue/messages/head?timeout=1", poisonQ))
				if err != nil || !ok {
					time.Sleep(20 * time.Millisecond)
					continue
				}
				var p chaosMsgPayload
				if uerr := json.Unmarshal(raw, &p); uerr != nil {
					continue
				}
				if cerr := client.complete(consumeCtx, poisonQ+"/$DeadLetterQueue", bp.SequenceNumber, bp.LockToken); cerr == nil {
					hist.RecordDLQ(p.ID, time.Now().UTC())
				}
			}
		}()
	}

	wantNormal := chaosGroupsCount * chaosMsgsPerGroup
	drainDeadline := time.Now().Add(45 * time.Second)
	for {
		if hist.CommittedCount() >= wantNormal && hist.DLQUniqueCount() >= chaosPoisonCount {
			break
		}
		if time.Now().After(drainDeadline) {
			stopConsumers()
			workerWG.Wait()
			nemesisWG.Wait()
			t.Fatalf("ServiceBus chaos timed out waiting for drain: committed=%d/%d dlq=%d/%d\nlogs:\n%s",
				hist.CommittedCount(), wantNormal, hist.DLQUniqueCount(), chaosPoisonCount, rb.Logs())
		}
		time.Sleep(50 * time.Millisecond)
	}

	drainDone := time.Now()
	stopConsumers()
	workerWG.Wait()
	nemesisWG.Wait()

	scrapeDeadline := drainDone.Add(chaosLeaseDrainWindow)
	for {
		val, serr := rb.ScrapeActiveLeases(ctx)
		if serr == nil {
			hist.RecordLeaseMetric("azure-servicebus-queues", val, time.Since(drainDone))
			if val == 0 {
				break
			}
		}
		if time.Now().After(scrapeDeadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	if err := hist.Verify(); err != nil {
		t.Fatalf("ServiceBus chaos invariants M-1..M-3 failed:\n%v\nlogs:\n%s", err, rb.Logs())
	}
	t.Logf("ServiceBus chaos PASS: committed=%d/%d dlq=%d/%d", hist.CommittedCount(), wantNormal, hist.DLQUniqueCount(), chaosPoisonCount)
}

func verifyServiceBusNemesis4(t *testing.T, ctx context.Context, rb *runningBridge, client *sbHTTPClient, probeQ string) history.RenewalFaultResult {
	t.Helper()
	// 1. streak=2: lease MUST survive and Complete succeeds.
	if err := client.sendMessage(ctx, probeQ, sbBrokerProps{MessageId: "sb-n4-s2"}, []byte("nemesis4-s2")); err != nil {
		t.Fatalf("Nemesis-4 SB send streak2: %v", err)
	}
	bp2, _, ok2, err := client.peekLock(ctx, fmt.Sprintf("/%s/messages/head?timeout=2", probeQ))
	if err != nil || !ok2 {
		t.Fatalf("Nemesis-4 SB peekLock streak2 failed: ok=%v err=%v", ok2, err)
	}
	if err := rb.TriggerModifyAckFault(ctx, 2); err != nil {
		t.Fatalf("Nemesis-4 SB TriggerModifyAckFault(2): %v", err)
	}
	time.Sleep(1050 * time.Millisecond)
	activeDuring2, _ := rb.ScrapeActiveLeases(ctx)
	comp2Err := client.complete(ctx, probeQ, bp2.SequenceNumber, bp2.LockToken)
	streak2Survived := comp2Err == nil && activeDuring2 >= 1

	// 2. streak=3: lease MUST be evicted cleanly (StopReasonRenewalFailed).
	if err := client.sendMessage(ctx, probeQ, sbBrokerProps{MessageId: "sb-n4-s3"}, []byte("nemesis4-s3")); err != nil {
		t.Fatalf("Nemesis-4 SB send streak3: %v", err)
	}
	bp3, _, ok3, err := client.peekLock(ctx, fmt.Sprintf("/%s/messages/head?timeout=2", probeQ))
	if err != nil || !ok3 {
		t.Fatalf("Nemesis-4 SB peekLock streak3 failed: ok=%v err=%v", ok3, err)
	}
	if err := rb.TriggerModifyAckFault(ctx, 3); err != nil {
		t.Fatalf("Nemesis-4 SB TriggerModifyAckFault(3): %v", err)
	}
	evicted := false
	evictDeadline := time.Now().Add(2200 * time.Millisecond)
	for time.Now().Before(evictDeadline) {
		val, serr := rb.ScrapeActiveLeases(ctx)
		if serr == nil && val == 0 {
			evicted = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	_ = client.complete(ctx, probeQ, bp3.SequenceNumber, bp3.LockToken)
	for {
		bpC, _, okC, cerr := client.peekLock(ctx, fmt.Sprintf("/%s/messages/head?timeout=0", probeQ))
		if cerr != nil || !okC {
			break
		}
		_ = client.complete(ctx, probeQ, bpC.SequenceNumber, bpC.LockToken)
	}

	stats, hasStats, _ := rb.ScrapeChaosLeaseStats(ctx)
	evictionObserved := strings.Contains(rb.Logs(), "renewal_failed")
	if hasStats && stats.Evictions >= 1 {
		evictionObserved = true
	}

	return history.RenewalFaultResult{
		Streak2Survived: streak2Survived,
		Streak3Evicted:  evicted && evictionObserved,
	}
}

var _ = errors.New
