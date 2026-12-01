package amqp_test

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/eventhubs"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/eventhubs/amqp"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func makeTestAMQPJWT(t *testing.T, subject string) string {
	t.Helper()
	hdrJSON, _ := json.Marshal(map[string]string{
		"alg": "HS256",
		"typ": "JWT",
		"kid": bridgeboot.E2ETestHMACKeyID,
	})
	now := time.Now().Unix()
	claimsJSON, _ := json.Marshal(map[string]any{
		"iss":   "https://issuer.e2e.local",
		"sub":   subject,
		"email": subject,
		"aud":   "cloud-migration-bridges",
		"iat":   now - 10,
		"exp":   now + 3600,
	})
	h := base64.RawURLEncoding.EncodeToString(hdrJSON)
	p := base64.RawURLEncoding.EncodeToString(claimsJSON)
	mac := hmac.New(sha256.New, []byte(bridgeboot.E2ETestHMACSecret))
	_, _ = mac.Write([]byte(h + "." + p))
	sig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return h + "." + p + "." + sig
}

func makeTestSASToken(resourceURI, keyName string, secret []byte, expiry time.Time) string {
	se := strconv.FormatInt(expiry.Unix(), 10)
	sr := url.QueryEscape(resourceURI)
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(sr + "\n" + se))
	sig := url.QueryEscape(base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	return fmt.Sprintf("SharedAccessSignature sr=%s&sig=%s&se=%s&skn=%s", sr, sig, se, url.QueryEscape(keyName))
}

func FuzzAMQPDecode(f *testing.F) {
	seed1, _ := amqp.EncodeFrame(amqp.DescOpen, []any{"c1", "localhost", amqp.UInt(65536)}, 0, nil, protocol.AMQPFrameTypeAMQP)
	seed2, _ := amqp.EncodeMessageSections([]amqp.Described{
		{Descriptor: amqp.DescProperties, Value: []any{"m1"}},
		{Descriptor: amqp.DescData, Value: []byte("hello")},
	})
	f.Add(seed1)
	f.Add(seed2)
	f.Add([]byte{0x00, 0x53, 0x75, 0xa0, 0x03, 'a', 'b', 'c'})

	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _, _ = amqp.DecodeValue(data, 0)
		_, _ = amqp.DecodeMessageSections(data)
		if len(data) > 0 {
			_, _, _, _ = amqp.DecodePerformative(&protocol.AMQPFrame{Payload: data})
		}
	})
}

func openAMQPSession(t *testing.T, c net.Conn) {
	t.Helper()
	if _, err := c.Write(protocol.AMQPHeaderBare[:]); err != nil {
		t.Fatal(err)
	}
	got, err := protocol.ReadAMQPProtocolHeader(c)
	if err != nil || got != protocol.AMQPHeaderBare {
		t.Fatalf("header = %v err=%v", got, err)
	}
	openB, _ := amqp.EncodeFrame(amqp.DescOpen, []any{"c-" + t.Name(), "localhost", amqp.UInt(65536)}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = c.Write(openB)
	if _, err := protocol.ReadAMQPFrame(c, 0); err != nil {
		t.Fatal(err)
	}
	begB, _ := amqp.EncodeFrame(amqp.DescBegin, []any{nil, amqp.UInt(0), amqp.UInt(100), amqp.UInt(100)}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = c.Write(begB)
	if _, err := protocol.ReadAMQPFrame(c, 0); err != nil {
		t.Fatal(err)
	}
}

func TestEventHubsAMQPCBSManagementBatchSeekAndEpochStealing(t *testing.T) {
	jwks, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		TestHMACSecret:   []byte(bridgeboot.E2ETestHMACSecret),
		TestHMACKeyID:    bridgeboot.E2ETestHMACKeyID,
		AllowedAudiences: []string{"cloud-migration-bridges"},
	})
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}
	defer jwks.Close()

	sasSecret := []byte("eh-sas-test-secret-32-bytes-long")
	sasProv := auth.NewStaticSecretProvider(&auth.HMACKeyRecord{
		KeyID:  "TestPolicy",
		Secret: sasSecret,
		Cloud:  auth.CloudAzure,
	})
	defer sasProv.Close()

	cfg := eventhubs.Config{
		BridgeName:      "azure-eventhubs",
		GCPProjectID:    "test-proj",
		GCPRegion:       "us-central1",
		AuthMode:        auth.AuthModeFederatedPrincipal,
		MaxMessageBytes: 1 << 20,
		JWKSVerifier:    jwks,
		SecretProvider:  sasProv,
		SeedHubs:        eventhubs.DefaultE2ESeedTopology(4),
	}
	backend := eventhubs.NewMemoryDriver(cfg, nil)
	defer backend.Close()
	svc, err := eventhubs.NewService(cfg, backend, nil)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	defer svc.Close()

	srv := amqp.NewServer(eventhubs.NewAMQPAdapter(svc), cfg.MaxMessageBytes)
	tcpLn := eventhubs.NewAMQPTCPListener("127.0.0.1:0", srv)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	boundAddr, err := tcpLn.Start(ctx)
	if err != nil {
		t.Fatalf("tcpLn.Start: %v", err)
	}
	defer tcpLn.Close()

	// 1. Test $cbs (bad JWT -> 401, good JWT -> 202) + $management kebab-case + 0x80013700 batch + Seek replay
	cConn, err := net.Dial("tcp", boundAddr)
	if err != nil {
		t.Fatalf("dial cConn: %v", err)
	}
	defer cConn.Close()

	openAMQPSession(t, cConn)

	// Attach $cbs tx & rx
	cbsTx, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"cbs-tx", amqp.UInt(0), false, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{"cbs-reply"}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"$cbs"}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(cbsTx)
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // flow

	cbsRx, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"cbs-rx", amqp.UInt(1), true, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{"$cbs"}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"cbs-reply"}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(cbsRx)
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach

	// Bad JWT -> 401
	badCBS, _ := amqp.EncodeMessageSections([]amqp.Described{
		{Descriptor: amqp.DescProperties, Value: []any{"cbs-bad", nil, "cbs-reply"}},
		{Descriptor: amqp.DescApplicationProperties, Value: map[string]any{"operation": "put-token", "type": "jwt", "name": "e2e-eh"}},
		{Descriptor: amqp.DescAmqpValue, Value: "bad.jwt.sig"},
	})
	fBad, _ := amqp.EncodeFrame(amqp.DescTransfer, []any{amqp.UInt(0), amqp.UInt(0), []byte{1}, amqp.UInt(0), false}, 0, badCBS, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(fBad)
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // disp
	cbsResp1, _ := protocol.ReadAMQPFrame(cConn, 0)
	_, _, pay1, _ := amqp.DecodePerformative(cbsResp1)
	secs1, _ := amqp.DecodeMessageSections(pay1)
	app1 := secs1[amqp.DescApplicationProperties].(map[string]any)
	if code, _ := app1["status-code"].(int32); code != 401 {
		t.Fatalf("expected $cbs 401 on bad JWT, got %v", app1)
	}

	// Good JWT -> 202
	goodCBS, _ := amqp.EncodeMessageSections([]amqp.Described{
		{Descriptor: amqp.DescProperties, Value: []any{"cbs-ok", nil, "cbs-reply"}},
		{Descriptor: amqp.DescApplicationProperties, Value: map[string]any{"operation": "put-token", "type": "jwt", "name": "e2e-eh"}},
		{Descriptor: amqp.DescAmqpValue, Value: makeTestAMQPJWT(t, "eh-amqp@corp.com")},
	})
	fGood, _ := amqp.EncodeFrame(amqp.DescTransfer, []any{amqp.UInt(0), amqp.UInt(1), []byte{2}, amqp.UInt(0), false}, 0, goodCBS, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(fGood)
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // disp
	cbsResp2, _ := protocol.ReadAMQPFrame(cConn, 0)
	_, _, pay2, _ := amqp.DecodePerformative(cbsResp2)
	secs2, _ := amqp.DecodeMessageSections(pay2)
	app2 := secs2[amqp.DescApplicationProperties].(map[string]any)
	if code, _ := app2["status-code"].(int32); code != 202 && code != 200 {
		t.Fatalf("expected $cbs 202 on good JWT, got %v", app2)
	}

	// Attach $management tx & rx
	mgmtTx, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"mgmt-tx", amqp.UInt(2), false, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{"mgmt-reply"}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"$management"}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(mgmtTx)
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // flow

	mgmtRx, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"mgmt-rx", amqp.UInt(3), true, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{"$management"}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"mgmt-reply"}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(mgmtRx)
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach

	// Query com.microsoft:eventhub via ApplicationProperties (0x74) ONLY
	mgmtBody, _ := amqp.EncodeMessageSections([]amqp.Described{
		{Descriptor: amqp.DescProperties, Value: []any{"m1", nil, "$management", nil, "mgmt-reply"}},
		{Descriptor: amqp.DescApplicationProperties, Value: map[string]any{
			"operation": "READ",
			"type":      "com.microsoft:eventhub",
			"name":      "e2e-eh",
		}},
	})
	mgmtXfer, _ := amqp.EncodeFrame(amqp.DescTransfer, []any{amqp.UInt(2), amqp.UInt(2), []byte{3}, amqp.UInt(0), false}, 0, mgmtBody, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(mgmtXfer)
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // disp
	mResp, _ := protocol.ReadAMQPFrame(cConn, 0)
	_, _, mPay, _ := amqp.DecodePerformative(mResp)
	mSecs, _ := amqp.DecodeMessageSections(mPay)
	mApp := mSecs[amqp.DescApplicationProperties].(map[string]any)
	if mApp["status-code"] != int32(200) {
		t.Fatalf("expected kebab-case status-code=200, got %v", mApp)
	}
	mVal := mSecs[amqp.DescAmqpValue].(map[string]any)
	if mVal["partition_count"] != int32(4) {
		t.Fatalf("expected partition_count=4, got %v", mVal)
	}

	// Send 0x80013700 batched messages to e2e-eh/Partitions/0
	txAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"pub-0", amqp.UInt(4), false, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"e2e-eh/Partitions/0"}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(txAtt)
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // attach
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // flow

	ev1, _ := amqp.EncodeMessageSections([]amqp.Described{
		{Descriptor: amqp.DescMessageAnnotations, Value: map[amqp.Symbol]any{"x-opt-partition-key": "pk-1"}},
		{Descriptor: amqp.DescData, Value: []byte("batch-ev-1")},
	})
	ev2, _ := amqp.EncodeMessageSections([]amqp.Described{
		{Descriptor: amqp.DescMessageAnnotations, Value: map[amqp.Symbol]any{"x-opt-partition-key": "pk-1"}},
		{Descriptor: amqp.DescData, Value: []byte("batch-ev-2")},
	})
	batchBytes, err := protocol.EncodeAMQPBatch([][]byte{ev1, ev2})
	if err != nil {
		t.Fatalf("EncodeAMQPBatch: %v", err)
	}
	batchXfer, _ := amqp.EncodeFrame(amqp.DescTransfer, []any{
		amqp.UInt(4), amqp.UInt(3), []byte{4}, amqp.UInt(protocol.AMQPBatchMessageFormat), false,
	}, 0, batchBytes, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(batchXfer)
	dispBatch, _ := protocol.ReadAMQPFrame(cConn, 0)
	dDesc, dFields, _, _ := amqp.DecodePerformative(dispBatch)
	if dDesc != amqp.DescDisposition || dFields[4].(amqp.Described).Descriptor.(uint64) != amqp.DescAccepted {
		t.Fatalf("expected Accepted disposition for 0x80013700 batch")
	}

	// Receive from e2e-eh/ConsumerGroups/$Default/Partitions/0 with selector filter
	rxAtt, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"sub-0", amqp.UInt(5), true, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{
			"e2e-eh/ConsumerGroups/$Default/Partitions/0",
			nil, nil, nil, false, nil, nil,
			map[amqp.Symbol]any{
				"apache.org:selector-filter:string": amqp.Described{
					Descriptor: uint64(0x0000468C00000004),
					Value:      "amqp.annotation.x-opt-offset > '-1'",
				},
			},
		}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{}},
		nil, nil, nil, nil, nil, nil,
		map[amqp.Symbol]any{"com.microsoft:epoch": int64(5)},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(rxAtt)
	_, _ = protocol.ReadAMQPFrame(cConn, 0) // server attach

	flowRx, _ := amqp.EncodeFrame(amqp.DescFlow, []any{
		amqp.UInt(0), amqp.UInt(100), amqp.UInt(0), amqp.UInt(100), amqp.UInt(5), amqp.UInt(0), amqp.UInt(2),
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = cConn.Write(flowRx)

	var offsets []string
	for i := 0; i < 2; i++ {
		xf, err := protocol.ReadAMQPFrame(cConn, 0)
		if err != nil {
			t.Fatalf("read delivery %d: %v", i, err)
		}
		_, xFields, xPay, _ := amqp.DecodePerformative(xf)
		if settled, _ := xFields[4].(bool); !settled {
			t.Fatalf("expected settled=true (rcv-settle-mode=0) on Event Hubs delivery")
		}
		xSecs, _ := amqp.DecodeMessageSections(xPay)
		ann := xSecs[amqp.DescMessageAnnotations].(map[string]any)
		off, _ := ann["x-opt-offset"].(string)
		if off == "" || ann["x-opt-sequence-number"] == nil || ann["x-opt-enqueued-time"] == nil {
			t.Fatalf("missing Event Hubs message annotations: %v", ann)
		}
		offsets = append(offsets, off)
	}
	if offsets[1] <= offsets[0] {
		t.Fatalf("expected strictly monotonic offsets, got %v", offsets)
	}

	// 2. Test cross-connection Epoch Stealing (epoch 3 rejected, epoch 10 steals epoch 5!)
	c2, err := net.Dial("tcp", boundAddr)
	if err != nil {
		t.Fatalf("dial c2: %v", err)
	}
	defer c2.Close()
	openAMQPSession(t, c2)
	cbsTx2, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"cbs-tx", amqp.UInt(0), false, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{"cbs-reply"}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"$cbs"}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = c2.Write(cbsTx2)
	_, _ = protocol.ReadAMQPFrame(c2, 0)
	_, _ = protocol.ReadAMQPFrame(c2, 0)
	cbsRx2, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"cbs-rx", amqp.UInt(1), true, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{"$cbs"}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"cbs-reply"}},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = c2.Write(cbsRx2)
	_, _ = protocol.ReadAMQPFrame(c2, 0)
	goodCBS2, _ := amqp.EncodeMessageSections([]amqp.Described{
		{Descriptor: amqp.DescProperties, Value: []any{"cbs-2", nil, "cbs-reply"}},
		{Descriptor: amqp.DescApplicationProperties, Value: map[string]any{"operation": "put-token", "type": "jwt", "name": "e2e-eh"}},
		{Descriptor: amqp.DescAmqpValue, Value: makeTestAMQPJWT(t, "eh-steal@corp.com")},
	})
	fGood2, _ := amqp.EncodeFrame(amqp.DescTransfer, []any{amqp.UInt(0), amqp.UInt(0), []byte{1}, amqp.UInt(0), false}, 0, goodCBS2, protocol.AMQPFrameTypeAMQP)
	_, _ = c2.Write(fGood2)
	_, _ = protocol.ReadAMQPFrame(c2, 0)
	_, _ = protocol.ReadAMQPFrame(c2, 0)

	// Attach epoch 3 -> must receive DETACH(amqp:link:stolen)
	ep3Att, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"rx-ep3", amqp.UInt(2), true, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{"e2e-eh/ConsumerGroups/$Default/Partitions/0"}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{}},
		nil, nil, nil, nil, nil, nil,
		map[amqp.Symbol]any{"com.microsoft:epoch": int64(3)},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = c2.Write(ep3Att)
	_, _ = protocol.ReadAMQPFrame(c2, 0) // attach
	det3, _ := protocol.ReadAMQPFrame(c2, 0)
	detDesc3, detFields3, _, _ := amqp.DecodePerformative(det3)
	if detDesc3 != amqp.DescDetach || !strings.Contains(fmt.Sprint(detFields3), "amqp:link:stolen") {
		t.Fatalf("expected DETACH amqp:link:stolen for epoch 3, got desc=0x%x fields=%v", detDesc3, detFields3)
	}

	// Attach epoch 10 -> must succeed and evict cConn's epoch 5 link!
	ep10Att, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"rx-ep10", amqp.UInt(3), true, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{"e2e-eh/ConsumerGroups/$Default/Partitions/0"}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{}},
		nil, nil, nil, nil, nil, nil,
		map[amqp.Symbol]any{"com.microsoft:epoch": int64(10)},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = c2.Write(ep10Att)
	_, _ = protocol.ReadAMQPFrame(c2, 0) // server attach for epoch 10

	det1, err := protocol.ReadAMQPFrame(cConn, 0)
	if err != nil {
		t.Fatalf("expected evicted DETACH on cConn: %v", err)
	}
	detDesc1, detFields1, _, _ := amqp.DecodePerformative(det1)
	if detDesc1 != amqp.DescDetach || !strings.Contains(fmt.Sprint(detFields1), "amqp:link:stolen") {
		t.Fatalf("expected evicted DETACH amqp:link:stolen on cConn, got desc=0x%x fields=%v", detDesc1, detFields1)
	}

	_ = cConn.Close()
	_ = c2.Close()

	// Unused helper guard
	_ = makeTestSASToken("amqp://localhost/e2e-eh", "TestPolicy", sasSecret, time.Now().Add(time.Hour))
}

type spyAMQPAdapter struct {
	amqp.BridgeAdapter

	mu            sync.Mutex
	inReceiveCh   chan string
	releaseRxCh   chan struct{}
	detachedLinks map[string]bool
	firstLinkID   string
}

func (s *spyAMQPAdapter) AttachReceiver(ctx context.Context, addr, linkID, selector string, epoch int64, hasEpoch bool, evict func(reason string)) error {
	if err := s.BridgeAdapter.AttachReceiver(ctx, addr, linkID, selector, epoch, hasEpoch, evict); err != nil {
		return err
	}
	s.mu.Lock()
	if s.firstLinkID == "" {
		s.firstLinkID = linkID
	}
	s.mu.Unlock()
	return nil
}

func (s *spyAMQPAdapter) DetachReceiver(ctx context.Context, addr, linkID string) {
	s.BridgeAdapter.DetachReceiver(ctx, addr, linkID)
	s.mu.Lock()
	if s.detachedLinks == nil {
		s.detachedLinks = make(map[string]bool)
	}
	s.detachedLinks[linkID] = true
	s.mu.Unlock()
}

func (s *spyAMQPAdapter) Receive(ctx context.Context, addr, linkID string, max int) ([]amqp.Delivery, error) {
	s.mu.Lock()
	isFirst := linkID == s.firstLinkID
	s.mu.Unlock()
	if isFirst {
		select {
		case s.inReceiveCh <- linkID:
		default:
		}
		select {
		case <-ctx.Done():
			// Even if Receive were to wake up with deliveries after eviction, conn.go must never emit TRANSFER after DETACH.
			<-s.releaseRxCh
		case <-s.releaseRxCh:
		}
	}
	return s.BridgeAdapter.Receive(context.Background(), addr, linkID, max)
}

func TestEpochEvictSynchronizedWithInFlightFlowAndNoReceiverLeak(t *testing.T) {
	cfg := eventhubs.Config{
		BridgeName:      "azure-eventhubs",
		GCPProjectID:    "test-proj",
		GCPRegion:       "us-central1",
		AuthMode:        auth.AuthModeWorkloadPassthrough,
		MaxMessageBytes: 1 << 20,
		SeedHubs:        eventhubs.DefaultE2ESeedTopology(4),
	}
	backend := eventhubs.NewMemoryDriver(cfg, nil)
	defer backend.Close()
	svc, err := eventhubs.NewService(cfg, backend, nil)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	defer svc.Close()

	spy := &spyAMQPAdapter{
		BridgeAdapter: eventhubs.NewAMQPAdapter(svc),
		inReceiveCh:   make(chan string, 1),
		releaseRxCh:   make(chan struct{}),
	}
	srv := amqp.NewServer(spy, cfg.MaxMessageBytes)
	tcpLn := eventhubs.NewAMQPTCPListener("127.0.0.1:0", srv)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	boundAddr, err := tcpLn.Start(ctx)
	if err != nil {
		t.Fatalf("tcpLn.Start: %v", err)
	}
	defer tcpLn.Close()

	c1, err := net.Dial("tcp", boundAddr)
	if err != nil {
		t.Fatalf("dial c1: %v", err)
	}
	defer c1.Close()
	openAMQPSession(t, c1)

	// Attach c1 with epoch=5 on Partitions/3 and send FLOW(credit=5).
	rx1Att, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"rx-c1", amqp.UInt(0), true, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{"e2e-eh/ConsumerGroups/$Default/Partitions/3"}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{}},
		nil, nil, nil, nil, nil, nil,
		map[amqp.Symbol]any{"com.microsoft:epoch": int64(5)},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = c1.Write(rx1Att)
	_, _ = protocol.ReadAMQPFrame(c1, 0) // server attach

	flow1, _ := amqp.EncodeFrame(amqp.DescFlow, []any{
		amqp.UInt(0), amqp.UInt(100), amqp.UInt(0), amqp.UInt(100), amqp.UInt(0), amqp.UInt(0), amqp.UInt(5),
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = c1.Write(flow1)

	var c1LinkID string
	select {
	case c1LinkID = <-spy.inReceiveCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for c1 to enter Receive")
	}

	// Publish "after-steal" to partition 3 and immediately steal with c2 (epoch=6).
	if _, err := svc.SendEvents(ctx, "e2e-eh", "3", []eventhubs.EventData{{Body: []byte("after-steal")}}); err != nil {
		t.Fatalf("SendEvents: %v", err)
	}

	c2, err := net.Dial("tcp", boundAddr)
	if err != nil {
		t.Fatalf("dial c2: %v", err)
	}
	defer c2.Close()
	openAMQPSession(t, c2)

	rx2Att, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"rx-c2", amqp.UInt(0), true, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{
			"e2e-eh/ConsumerGroups/$Default/Partitions/3",
			nil, nil, nil, false, nil, nil,
			map[amqp.Symbol]any{
				"apache.org:selector-filter:string": amqp.Described{
					Descriptor: uint64(0x0000468C00000004),
					Value:      "amqp.annotation.x-opt-offset > '-1'",
				},
			},
		}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{}},
		nil, nil, nil, nil, nil, nil,
		map[amqp.Symbol]any{"com.microsoft:epoch": int64(6)},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = c2.Write(rx2Att)
	_, _ = protocol.ReadAMQPFrame(c2, 0) // server attach for c2

	// Unblock c1's in-flight Receive after eviction has started.
	close(spy.releaseRxCh)

	// c1 must receive DETACH(amqp:link:stolen) and ZERO subsequent TRANSFER frames!
	_ = c1.SetReadDeadline(time.Now().Add(2 * time.Second))
	f1, err := protocol.ReadAMQPFrame(c1, 0)
	if err != nil {
		t.Fatalf("expected DETACH on c1, got err=%v", err)
	}
	d1, fields1, _, _ := amqp.DecodePerformative(f1)
	if d1 != amqp.DescDetach || !strings.Contains(fmt.Sprint(fields1), "amqp:link:stolen") {
		t.Fatalf("expected DETACH(amqp:link:stolen) on c1, got desc=0x%x fields=%v", d1, fields1)
	}

	// Wait briefly to verify no TRANSFER (0x14) leaks onto c1 after DETACH (0x16), while c1 is still open.
	_ = c1.SetReadDeadline(time.Now().Add(250 * time.Millisecond))
	if extra, err := protocol.ReadAMQPFrame(c1, 0); err == nil {
		ed, _, _, _ := amqp.DecodePerformative(extra)
		t.Fatalf("unexpected frame 0x%x sent to c1 after DETACH", ed)
	}

	// Verify DetachReceiver was called immediately for c1 without waiting for c1.Close().
	deadline := time.Now().Add(2 * time.Second)
	for {
		spy.mu.Lock()
		detached := spy.detachedLinks[c1LinkID]
		spy.mu.Unlock()
		if detached {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected DetachReceiver called immediately for evicted link %s", c1LinkID)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// c2 should receive "after-steal" cleanly.
	flow2, _ := amqp.EncodeFrame(amqp.DescFlow, []any{
		amqp.UInt(0), amqp.UInt(100), amqp.UInt(0), amqp.UInt(100), amqp.UInt(0), amqp.UInt(0), amqp.UInt(1),
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = c2.Write(flow2)
	xf2, err := protocol.ReadAMQPFrame(c2, 0)
	if err != nil {
		t.Fatalf("expected TRANSFER on c2: %v", err)
	}
	xd2, _, xPay2, _ := amqp.DecodePerformative(xf2)
	if xd2 != amqp.DescTransfer {
		t.Fatalf("expected TRANSFER on c2, got 0x%x", xd2)
	}
	xSecs2, _ := amqp.DecodeMessageSections(xPay2)
	if body, _ := xSecs2[amqp.DescData].([]byte); string(body) != "after-steal" {
		t.Fatalf("expected 'after-steal' on c2, got %q", string(body))
	}
}

func TestEpochStealSameConnectionHandleReuseNoDeadlock(t *testing.T) {
	cfg := eventhubs.Config{
		BridgeName:      "azure-eventhubs",
		GCPProjectID:    "test-proj",
		GCPRegion:       "us-central1",
		AuthMode:        auth.AuthModeWorkloadPassthrough,
		MaxMessageBytes: 1 << 20,
		SeedHubs:        eventhubs.DefaultE2ESeedTopology(4),
	}
	backend := eventhubs.NewMemoryDriver(cfg, nil)
	defer backend.Close()
	svc, err := eventhubs.NewService(cfg, backend, nil)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	defer svc.Close()

	spy := &spyAMQPAdapter{
		BridgeAdapter: eventhubs.NewAMQPAdapter(svc),
		inReceiveCh:   make(chan string, 1),
		releaseRxCh:   make(chan struct{}),
	}
	close(spy.releaseRxCh)

	srv := amqp.NewServer(spy, cfg.MaxMessageBytes)
	tcpLn := eventhubs.NewAMQPTCPListener("127.0.0.1:0", srv)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	boundAddr, err := tcpLn.Start(ctx)
	if err != nil {
		t.Fatalf("tcpLn.Start: %v", err)
	}
	defer tcpLn.Close()

	c1, err := net.Dial("tcp", boundAddr)
	if err != nil {
		t.Fatalf("dial c1: %v", err)
	}
	defer c1.Close()
	openAMQPSession(t, c1)

	// Attach initial receiver on handle=0 with epoch=5.
	rx1Att, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"rx-reuse-1", amqp.UInt(0), true, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{"e2e-eh/ConsumerGroups/$Default/Partitions/2"}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{}},
		nil, nil, nil, nil, nil, nil,
		map[amqp.Symbol]any{"com.microsoft:epoch": int64(5)},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = c1.Write(rx1Att)
	_ = c1.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := protocol.ReadAMQPFrame(c1, 0); err != nil {
		t.Fatalf("read initial attach: %v", err)
	}

	spy.mu.Lock()
	firstLinkID := spy.firstLinkID
	spy.mu.Unlock()
	if firstLinkID == "" {
		t.Fatalf("expected firstLinkID to be recorded")
	}

	if _, err := svc.SendEvents(ctx, "e2e-eh", "2", []eventhubs.EventData{{Body: []byte("same-conn-steal")}}); err != nil {
		t.Fatalf("SendEvents: %v", err)
	}

	// Reuse handle=0 on the SAME connection with higher epoch=6 without detaching first.
	rx2Att, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
		"rx-reuse-2", amqp.UInt(0), true, amqp.UByte(0), amqp.UByte(0),
		amqp.Described{Descriptor: amqp.DescSource, Value: []any{
			"e2e-eh/ConsumerGroups/$Default/Partitions/2",
			nil, nil, nil, false, nil, nil,
			map[amqp.Symbol]any{
				"apache.org:selector-filter:string": amqp.Described{
					Descriptor: uint64(0x0000468C00000004),
					Value:      "amqp.annotation.x-opt-offset > '-1'",
				},
			},
		}},
		amqp.Described{Descriptor: amqp.DescTarget, Value: []any{}},
		nil, nil, nil, nil, nil, nil,
		map[amqp.Symbol]any{"com.microsoft:epoch": int64(6)},
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = c1.Write(rx2Att)

	// Expect DETACH(amqp:link:stolen) for rx-reuse-1 followed by ATTACH for rx-reuse-2 without deadlock.
	_ = c1.SetReadDeadline(time.Now().Add(2 * time.Second))
	f1, err := protocol.ReadAMQPFrame(c1, 0)
	if err != nil {
		t.Fatalf("expected DETACH for stolen handle=0, got err=%v", err)
	}
	d1, fields1, _, _ := amqp.DecodePerformative(f1)
	if d1 != amqp.DescDetach || !strings.Contains(fmt.Sprint(fields1), "amqp:link:stolen") {
		t.Fatalf("expected DETACH(amqp:link:stolen), got desc=0x%x fields=%v", d1, fields1)
	}

	f2, err := protocol.ReadAMQPFrame(c1, 0)
	if err != nil {
		t.Fatalf("expected ATTACH for replacement handle=0, got err=%v", err)
	}
	d2, fields2, _, _ := amqp.DecodePerformative(f2)
	if d2 != amqp.DescAttach || fmt.Sprint(fields2[0]) != "rx-reuse-2" {
		t.Fatalf("expected ATTACH(rx-reuse-2), got desc=0x%x fields=%v", d2, fields2)
	}

	spy.mu.Lock()
	detached := spy.detachedLinks[firstLinkID]
	spy.mu.Unlock()
	if !detached {
		t.Fatalf("expected DetachReceiver called for stolen link %s", firstLinkID)
	}

	// Verify handle=0 remains mapped to the replacement link and delivers messages on FLOW.
	flow2, _ := amqp.EncodeFrame(amqp.DescFlow, []any{
		amqp.UInt(0), amqp.UInt(100), amqp.UInt(0), amqp.UInt(100), amqp.UInt(0), amqp.UInt(0), amqp.UInt(1),
	}, 0, nil, protocol.AMQPFrameTypeAMQP)
	_, _ = c1.Write(flow2)
	xf, err := protocol.ReadAMQPFrame(c1, 0)
	if err != nil {
		t.Fatalf("expected TRANSFER on replacement handle=0: %v", err)
	}
	xd, _, xPay, _ := amqp.DecodePerformative(xf)
	if xd != amqp.DescTransfer {
		t.Fatalf("expected TRANSFER on replacement handle=0, got 0x%x", xd)
	}
	xSecs, _ := amqp.DecodeMessageSections(xPay)
	if body, _ := xSecs[amqp.DescData].([]byte); string(body) != "same-conn-steal" {
		t.Fatalf("expected 'same-conn-steal', got %q", string(body))
	}
}

func TestEventHubsAMQPWebSocketHandshake(t *testing.T) {
	t.Setenv("BRIDGE_E2E_TEST_JWT_SECRET", bridgeboot.E2ETestHMACSecret)
	var router *eventhubs.Router
	opts := bridgeboot.Options{
		BridgeName:          "azure-eventhubs",
		DefaultListenAddr:   "127.0.0.1:0",
		TerraformModule:     "//terraform/modules/azure-eventhubs",
		GCPBackendName:      "pubsub",
		PrimaryEmulator:     gcpclient.ServicePubSub,
		DefaultProtocol:     protocol.ProtocolAzureREST,
		DefaultService:      "azure-eventhubs",
		DefaultAzureSurface: "eventhubs",
		OperationClassifier: func(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
			return router.OperationClassifier(r, cls)
		},
		AuditTargetExtractor: func(r *http.Request, cls protocol.Classification) audit.TargetInfo {
			return router.AuditTargetExtractor(r, cls)
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request) error {
			return router.HandleError(w, r)
		},
	}
	cfg := bridgecore.Config{
		BridgeName:   "azure-eventhubs",
		ListenAddr:   "127.0.0.1:0",
		AuthMode:     auth.AuthModeWorkloadPassthrough,
		GCPProjectID: "demo-proj",
		GCPRegion:    "us-central1",
	}
	rt, err := bridgeboot.NewRuntime(context.Background(), cfg, opts)
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	defer rt.Server.Shutdown(context.Background())

	ehCfg, err := eventhubs.ConfigFromEnv(cfg, rt, nil)
	if err != nil {
		t.Fatalf("ConfigFromEnv: %v", err)
	}
	backend := eventhubs.NewMemoryDriver(ehCfg, nil)
	defer backend.Close()
	svc, err := eventhubs.NewService(ehCfg, backend, nil)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	defer svc.Close()
	amqpSrv := amqp.NewServer(eventhubs.NewAMQPAdapter(svc), ehCfg.MaxMessageBytes)
	defer amqpSrv.Close()
	router = eventhubs.NewRouter(svc, amqpSrv)

	ts := httptest.NewServer(rt.Pipeline)
	defer ts.Close()

	u, _ := url.Parse(ts.URL)
	rawConn, err := net.Dial("tcp", u.Host)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer rawConn.Close()

	_, _ = io.WriteString(rawConn, "GET /$servicebus/websocket HTTP/1.1\r\nHost: "+u.Host+"\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: AMQPWSB10\r\n\r\n")
	br := bufio.NewReader(rawConn)
	statusLine, _ := br.ReadString('\n')
	if !strings.Contains(statusLine, "101 Switching Protocols") {
		t.Fatalf("expected 101 Switching Protocols, got %q", statusLine)
	}
	for {
		line, err := br.ReadString('\n')
		if err != nil || line == "\r\n" {
			break
		}
	}

	// Send masked binary WebSocket frame with AMQP bare header
	frame := make([]byte, 2+4+8)
	frame[0] = 0x82
	frame[1] = 0x88
	copy(frame[6:], protocol.AMQPHeaderBare[:])
	_, _ = rawConn.Write(frame)

	var hdr [2]byte
	if _, err := io.ReadFull(br, hdr[:]); err != nil {
		t.Fatalf("read ws reply hdr: %v", err)
	}
	if hdr[0] != 0x82 || hdr[1] != 8 {
		t.Fatalf("unexpected ws frame header: %x", hdr)
	}
	echoed := make([]byte, 8)
	_, _ = io.ReadFull(br, echoed)
	if string(echoed) != string(protocol.AMQPHeaderBare[:]) {
		t.Fatalf("unexpected echoed AMQP header: %v", echoed)
	}
}

func TestEventHubsAMQPDescErrorCarriesOriginInfoAndSuppression(t *testing.T) {
	for _, tc := range []struct {
		name         string
		suppress     bool
		wantInfoOrig string
	}{
		{name: "emits_origin_in_info", suppress: false, wantInfoOrig: string(errmap.OriginBridgeAuth)},
		{name: "suppresses_origin_when_configured", suppress: true, wantInfoOrig: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := eventhubs.Config{
				BridgeName:                "azure-eventhubs",
				GCPProjectID:              "demo-proj",
				GCPRegion:                 "us-central1",
				AuthMode:                  auth.AuthModeFederatedPrincipal,
				SuppressDiagnosticHeaders: tc.suppress,
				SeedHubs:                  []eventhubs.EventHubSeed{{Name: "eh1", PartitionCount: 2, ConsumerGroups: []string{"$Default"}}},
			}
			drv := eventhubs.NewMemoryDriver(cfg, nil)
			defer drv.Close()
			svc, err := eventhubs.NewService(cfg, drv, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer svc.Close()

			srv := amqp.NewServer(eventhubs.NewAMQPAdapter(svc), 1<<20)
			defer srv.Close()

			cConn, sConn := net.Pipe()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = srv.ServeConn(ctx, sConn)
			}()
			defer func() {
				_ = cConn.Close()
				wg.Wait()
			}()

			openAMQPSession(t, cConn)

			att, _ := amqp.EncodeFrame(amqp.DescAttach, []any{
				"unauth-tx", amqp.UInt(0), false, amqp.UByte(0), amqp.UByte(0),
				amqp.Described{Descriptor: amqp.DescSource, Value: []any{""}},
				amqp.Described{Descriptor: amqp.DescTarget, Value: []any{"eh1"}},
			}, 0, nil, protocol.AMQPFrameTypeAMQP)
			if _, err := cConn.Write(att); err != nil {
				t.Fatal(err)
			}
			if _, err := protocol.ReadAMQPFrame(cConn, 0); err != nil {
				t.Fatal(err)
			}
			detFrame, err := protocol.ReadAMQPFrame(cConn, 0)
			if err != nil {
				t.Fatal(err)
			}
			desc, fields, _, err := amqp.DecodePerformative(detFrame)
			if err != nil || desc != amqp.DescDetach || len(fields) < 3 {
				t.Fatalf("expected DETACH with error, got desc=0x%x fields=%v err=%v", desc, fields, err)
			}
			dErr, ok := fields[2].(amqp.Described)
			if !ok {
				t.Fatalf("expected Described DescError, got %T (%v)", fields[2], fields[2])
			}
			errFields, ok := dErr.Value.([]any)
			if !ok {
				t.Fatalf("expected []any error fields, got %T", dErr.Value)
			}
			if tc.wantInfoOrig == "" {
				if len(errFields) > 2 {
					t.Fatalf("expected info map omitted when suppressed, got %v", errFields)
				}
				return
			}
			if len(errFields) < 3 {
				t.Fatalf("expected 3-element DescError with info map, got %v", errFields)
			}
			infoMap, ok := errFields[2].(map[string]any)
			if !ok {
				t.Fatalf("expected decoded info map, got %T (%v)", errFields[2], errFields[2])
			}
			if infoMap["x-bridge-error-origin"] != tc.wantInfoOrig {
				t.Fatalf("info[x-bridge-error-origin] = %v, want %q", infoMap["x-bridge-error-origin"], tc.wantInfoOrig)
			}
		})
	}
}
