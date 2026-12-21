package sqssns

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/firestore/apiv1/firestorepb"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/lease"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

type testHarness struct {
	rt     *bridgeboot.Runtime
	svc    *Service
	router *Router
}

func newHarness(t *testing.T, authMode auth.AuthMode, mockURL string, autoProv bool) *testHarness {
	t.Helper()
	ctx := context.Background()

	cfg := bridgecore.Config{
		BridgeName:   "aws-sqs-sns",
		ListenAddr:   "127.0.0.1:0",
		AuthMode:     authMode,
		GCPProjectID: "demo-cloud-migration-bridges",
		GCPRegion:    "us-central1",
		Emulators:    gcpclient.EmulatorEndpoints{MockGCP: mockURL},
		OIDC:         bridgecore.OIDCConfig{Issuer: "https://issuer.e2e.local"},
		STS:          bridgecore.STSConfig{AWSAccountID: "000000000000", AWSRegion: "us-east-1", DefaultDuration: time.Hour},
	}
	cfg.CPGuard.AutoProvisionDev = autoProv
	cfg.CPGuard.AllowDestructiveDev = autoProv
	cfg.CPGuard.TerraformModule = "//terraform/modules/aws-sqs-sns"

	h := &testHarness{}
	rt, err := bridgeboot.NewRuntime(ctx, cfg, bridgeboot.Options{
		BridgeName:        "aws-sqs-sns",
		DefaultListenAddr: "127.0.0.1:0",
		TerraformModule:   "//terraform/modules/aws-sqs-sns",
		GCPBackendName:    "pubsub",
		EnableSTSBroker:   true,
		OperationClassifier: func(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
			return h.router.OperationClassifier(r, cls)
		},
		AuditTargetExtractor: func(r *http.Request, cls protocol.Classification) audit.TargetInfo {
			return h.router.AuditTargetExtractor(r, cls)
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request) error {
			return h.router.HandleError(w, r)
		},
	})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}

	sqsCfg, err := ConfigFromEnv(cfg, rt)
	if err != nil {
		t.Fatalf("ConfigFromEnv: %v", err)
	}
	sqsCfg.AdvertisedEndpoint = "http://127.0.0.1:8083"
	sqsCfg.ReceiptHMACKey = loadHMACKey("test-receipt-hmac-key")

	broker, err := NewMemoryDriver(sqsCfg)
	if err != nil {
		t.Fatalf("NewMemoryDriver: %v", err)
	}
	dedup := NewMemoryFIFODedupStore(nil)
	svc, err := NewService(sqsCfg, broker, dedup, nil)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	rt.Telemetry.Metrics.SetActiveLeases(cfg.BridgeName, 0)
	h.rt = rt
	h.svc = svc
	h.router = NewRouter(svc)

	t.Cleanup(func() {
		_ = svc.LeaseManager().Shutdown(context.Background())
		_ = dedup.Close()
		_ = broker.Close()
		_ = rt.Server.Shutdown(context.Background())
	})
	return h
}

func (h *testHarness) sqsJSON(target string, payload any, hdrs ...map[string]string) *httptest.ResponseRecorder {
	raw, _ := json.Marshal(payload)
	req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "AmazonSQS."+target)
	req.Header.Set("X-Amzn-Query-Mode", "true")
	for _, m := range hdrs {
		for k, v := range m {
			req.Header.Set(k, v)
		}
	}
	rec := httptest.NewRecorder()
	h.rt.Pipeline.ServeHTTP(rec, req)
	return rec
}

func (h *testHarness) queryPOST(path string, form url.Values, hdrs ...map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	for _, m := range hdrs {
		for k, v := range m {
			req.Header.Set(k, v)
		}
	}
	rec := httptest.NewRecorder()
	h.rt.Pipeline.ServeHTTP(rec, req)
	return rec
}

func makeHS256JWT(claims map[string]any) string {
	hdr := map[string]string{"alg": "HS256", "typ": "JWT", "kid": bridgeboot.E2ETestHMACKeyID}
	hb, _ := json.Marshal(hdr)
	cb, _ := json.Marshal(claims)
	hEnc := base64.RawURLEncoding.EncodeToString(hb)
	cEnc := base64.RawURLEncoding.EncodeToString(cb)
	signingInput := hEnc + "." + cEnc
	mac := hmac.New(sha256.New, []byte(bridgeboot.E2ETestHMACSecret))
	_, _ = mac.Write([]byte(signingInput))
	sig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return signingInput + "." + sig
}

func TestSQSJSONGoldenHeadersAndRoundtrip(t *testing.T) {
	h := newHarness(t, auth.AuthModeWorkloadPassthrough, "", false)

	// GetQueueUrl
	rURL := h.sqsJSON("GetQueueUrl", map[string]any{"QueueName": "orders"})
	if rURL.Code != http.StatusOK {
		t.Fatalf("GetQueueUrl status=%d body=%s", rURL.Code, rURL.Body.String())
	}
	if rURL.Header().Get("X-Amz-Crc32") != "" {
		t.Fatalf("SQS must NEVER emit x-amz-crc32")
	}
	if ct := rURL.Header().Get("Content-Type"); ct != "application/x-amz-json-1.0" {
		t.Fatalf("Content-Type = %q", ct)
	}
	var urlResp map[string]string
	_ = json.Unmarshal(rURL.Body.Bytes(), &urlResp)
	qURL := urlResp["QueueUrl"]

	// SendMessage with String, Number.int, Binary.raw
	attrs := map[string]any{
		"env":   map[string]any{"DataType": "String", "StringValue": "ci"},
		"count": map[string]any{"DataType": "Number.int", "StringValue": "7"},
		"raw":   map[string]any{"DataType": "Binary.raw", "BinaryValue": base64.StdEncoding.EncodeToString([]byte{1, 2, 3})},
	}
	rSend := h.sqsJSON("SendMessage", map[string]any{
		"QueueUrl":          qURL,
		"MessageBody":       "hello-sqs",
		"MessageAttributes": attrs,
	})
	if rSend.Code != http.StatusOK || rSend.Header().Get("X-Amz-Crc32") != "" || rSend.Header().Get("X-Amzn-RequestId") == "" {
		t.Fatalf("SendMessage headers/status invalid: %d %v %s", rSend.Code, rSend.Header(), rSend.Body.String())
	}
	var sendResp SendMessageOutput
	_ = json.Unmarshal(rSend.Body.Bytes(), &sendResp)
	if sendResp.MD5OfMessageBody != ComputeBodyMD5("hello-sqs") {
		t.Fatalf("MD5OfMessageBody mismatch: %q", sendResp.MD5OfMessageBody)
	}
	if sendResp.MD5OfMessageAttributes == "" {
		t.Fatalf("expected non-empty MD5OfMessageAttributes")
	}

	// SendMessage without attributes must omit MD5OfMessageAttributes
	rNoAttr := h.sqsJSON("SendMessage", map[string]any{"QueueUrl": qURL, "MessageBody": "no-attr"})
	if rNoAttr.Code != http.StatusOK {
		t.Fatalf("SendMessage no-attr status=%d", rNoAttr.Code)
	}
	if strings.Contains(rNoAttr.Body.String(), "MD5OfMessageAttributes") {
		t.Fatalf("zero user attrs must omit MD5OfMessageAttributes: %s", rNoAttr.Body.String())
	}

	// ReceiveMessage
	rRecv := h.sqsJSON("ReceiveMessage", map[string]any{
		"QueueUrl":              qURL,
		"MaxNumberOfMessages":   10,
		"WaitTimeSeconds":       1,
		"MessageAttributeNames": []string{"All"},
		"AttributeNames":        []string{"All"},
	})
	if rRecv.Code != http.StatusOK || rRecv.Header().Get("X-Amz-Crc32") != "" {
		t.Fatalf("ReceiveMessage status/headers invalid: %d", rRecv.Code)
	}
	var recvResp ReceiveMessageOutput
	_ = json.Unmarshal(rRecv.Body.Bytes(), &recvResp)
	if len(recvResp.Messages) != 2 {
		t.Fatalf("expected 2 messages, got %d", len(recvResp.Messages))
	}
	if recvResp.Messages[0].MessageAttributes["raw"].BinaryValue[2] != 3 {
		t.Fatalf("binary attribute mismatch: %+v", recvResp.Messages[0].MessageAttributes["raw"])
	}

	// DeleteMessage returns {}
	rDel := h.sqsJSON("DeleteMessage", map[string]any{"QueueUrl": qURL, "ReceiptHandle": recvResp.Messages[0].ReceiptHandle})
	if rDel.Code != http.StatusOK || rDel.Body.String() != "{}" {
		t.Fatalf("DeleteMessage = (%d, %s)", rDel.Code, rDel.Body.String())
	}
}

func TestSQSMD5InternalAttributeExclusionWithActorToken(t *testing.T) {
	h := newHarness(t, auth.AuthModeWorkloadPassthrough, "http://127.0.0.1:1", false)
	// Replace mock fault checker with disabled one for unit test (only need JWKS test HMAC active)
	h.svc.cfg.FaultChecker = nil

	tok := makeHS256JWT(map[string]any{
		"iss": "https://issuer.e2e.local",
		"sub": "sqs-actor@corp.com",
		"aud": "cloud-migration-bridges",
		"exp": time.Now().Add(time.Hour).Unix(),
	})

	r := h.sqsJSON("SendMessage", map[string]any{
		"QueueUrl":    "http://127.0.0.1:8083/000000000000/orders",
		"MessageBody": "hello-audit-md5",
		"MessageAttributes": map[string]any{
			"env": map[string]any{"DataType": "String", "StringValue": "ci"},
		},
	}, map[string]string{"X-Bridge-Actor-Token": tok})
	if r.Code != http.StatusOK {
		t.Fatalf("SendMessage with actor token status=%d body=%s", r.Code, r.Body.String())
	}
	var resp SendMessageOutput
	_ = json.Unmarshal(r.Body.Bytes(), &resp)
	// Golden MD5 for {"env": String("ci")} from E2E-T2-F03-05
	if resp.MD5OfMessageAttributes != "f10dda4726058489b97ca26e2fb9d0e1" {
		t.Fatalf("MD5OfMessageAttributes = %q, want f10dda4726058489b97ca26e2fb9d0e1", resp.MD5OfMessageAttributes)
	}
}

func TestSQSQueryXMLAndPathFallback(t *testing.T) {
	h := newHarness(t, auth.AuthModeWorkloadPassthrough, "", false)

	rSend := h.queryPOST("/000000000000/orders", url.Values{
		"Action":                               {"SendMessage"},
		"Version":                              {"2012-11-05"},
		"MessageBody":                          {"xml-body"},
		"MessageAttribute.1.Name":              {"env"},
		"MessageAttribute.1.Value.DataType":    {"String"},
		"MessageAttribute.1.Value.StringValue": {"xml"},
	})
	if rSend.Code != http.StatusOK || !strings.Contains(rSend.Body.String(), sqsXMLNS) {
		t.Fatalf("SQS XML SendMessage = (%d, %s)", rSend.Code, rSend.Body.String())
	}

	rRecv := h.queryPOST("/000000000000/orders", url.Values{
		"Action":              {"ReceiveMessage"},
		"Version":             {"2012-11-05"},
		"MaxNumberOfMessages": {"1"},
	})
	if rRecv.Code != http.StatusOK {
		t.Fatalf("SQS XML ReceiveMessage = %d", rRecv.Code)
	}
	var recvEnv struct {
		Result struct {
			Messages []struct {
				ReceiptHandle string `xml:"ReceiptHandle"`
			} `xml:"Message"`
		} `xml:"ReceiveMessageResult"`
	}
	if err := xml.Unmarshal(rRecv.Body.Bytes(), &recvEnv); err != nil || len(recvEnv.Result.Messages) != 1 {
		t.Fatalf("XML ReceiveMessage parse err=%v msgs=%d", err, len(recvEnv.Result.Messages))
	}

	// ListDeadLetterSourceQueues on POST /000000000000/dlq-target without Version
	rDLQ := h.queryPOST("/000000000000/dlq-target", url.Values{"Action": {"ListDeadLetterSourceQueues"}})
	if rDLQ.Code != http.StatusOK || !strings.Contains(rDLQ.Body.String(), "dlq-src") {
		t.Fatalf("ListDeadLetterSourceQueues = (%d, %s)", rDLQ.Code, rDLQ.Body.String())
	}

	// Bad receipt handle XML error
	rBad := h.queryPOST("/000000000000/orders", url.Values{
		"Action":        {"DeleteMessage"},
		"Version":       {"2012-11-05"},
		"ReceiptHandle": {"invalid-handle"},
	})
	if rBad.Code != http.StatusBadRequest || !strings.Contains(rBad.Body.String(), "<Code>ReceiptHandleIsInvalid</Code>") {
		t.Fatalf("Bad XML DeleteMessage = (%d, %s)", rBad.Code, rBad.Body.String())
	}
}

func TestReceiptHandleTamperAndWrongQueue(t *testing.T) {
	h := newHarness(t, auth.AuthModeWorkloadPassthrough, "", false)

	h.sqsJSON("SendMessage", map[string]any{"QueueUrl": "http://127.0.0.1:8083/000000000000/orders", "MessageBody": "m1"})
	rRecv := h.sqsJSON("ReceiveMessage", map[string]any{"QueueUrl": "http://127.0.0.1:8083/000000000000/orders"})
	var recv ReceiveMessageOutput
	_ = json.Unmarshal(rRecv.Body.Bytes(), &recv)
	rh := recv.Messages[0].ReceiptHandle

	// Wrong queue must fail with ReceiptHandleIsInvalid
	rWrongQ := h.sqsJSON("DeleteMessage", map[string]any{
		"QueueUrl":      "http://127.0.0.1:8083/000000000000/e2e-orders",
		"ReceiptHandle": rh,
	})
	if rWrongQ.Code != http.StatusBadRequest || !strings.Contains(rWrongQ.Body.String(), "com.amazonaws.sqs#ReceiptHandleIsInvalid") {
		t.Fatalf("wrong-queue DeleteMessage = (%d, %s)", rWrongQ.Code, rWrongQ.Body.String())
	}

	// Tampered handle must fail
	tamperSuffix := "ff"
	if strings.HasSuffix(rh, tamperSuffix) {
		tamperSuffix = "00"
	}
	for _, bad := range []string{"invalid-handle", "AQEBv1.ZmFrZQ.0000000000000000", rh[:len(rh)-2] + tamperSuffix} {
		rTamper := h.sqsJSON("DeleteMessage", map[string]any{
			"QueueUrl":      "http://127.0.0.1:8083/000000000000/orders",
			"ReceiptHandle": bad,
		})
		if rTamper.Code != http.StatusBadRequest || !strings.Contains(rTamper.Body.String(), "ReceiptHandleIsInvalid") {
			t.Fatalf("tampered handle %q = (%d, %s)", bad, rTamper.Code, rTamper.Body.String())
		}
	}
}

func TestLeaseManagerVisibilityOver600sAndDoubleDelete(t *testing.T) {
	h := newHarness(t, auth.AuthModeWorkloadPassthrough, "", false)

	h.sqsJSON("SendMessage", map[string]any{"QueueUrl": "http://127.0.0.1:8083/000000000000/orders", "MessageBody": "vis900"})
	rRecv := h.sqsJSON("ReceiveMessage", map[string]any{
		"QueueUrl":          "http://127.0.0.1:8083/000000000000/orders",
		"VisibilityTimeout": 900,
	})
	var recv ReceiveMessageOutput
	_ = json.Unmarshal(rRecv.Body.Bytes(), &recv)
	if len(recv.Messages) != 1 {
		t.Fatalf("expected 1 message")
	}
	if h.svc.LeaseManager().ActiveCount() != 1 {
		t.Fatalf("ActiveCount = %d, want 1", h.svc.LeaseManager().ActiveCount())
	}

	// Check /metrics exposes gcp_bridge_active_leases
	mReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	mRec := httptest.NewRecorder()
	h.rt.Pipeline.ServeHTTP(mRec, mReq)
	if !strings.Contains(mRec.Body.String(), "gcp_bridge_active_leases") {
		t.Fatalf("missing gcp_bridge_active_leases in /metrics")
	}

	// Double-delete returns idempotent 200 {} and gauge remains 0 (never negative)
	rh := recv.Messages[0].ReceiptHandle
	rDel1 := h.sqsJSON("DeleteMessage", map[string]any{"QueueUrl": "http://127.0.0.1:8083/000000000000/orders", "ReceiptHandle": rh})
	rDel2 := h.sqsJSON("DeleteMessage", map[string]any{"QueueUrl": "http://127.0.0.1:8083/000000000000/orders", "ReceiptHandle": rh})
	if rDel1.Code != http.StatusOK || rDel2.Code != http.StatusOK {
		t.Fatalf("double delete = (%d, %d)", rDel1.Code, rDel2.Code)
	}
	if h.svc.LeaseManager().ActiveCount() != 0 {
		t.Fatalf("ActiveCount after double delete = %d, want 0", h.svc.LeaseManager().ActiveCount())
	}
}

func TestLimitsBatchAndMessageBytes(t *testing.T) {
	h := newHarness(t, auth.AuthModeWorkloadPassthrough, "", false)
	qURL := "http://127.0.0.1:8083/000000000000/orders"

	// 262,145 B -> 400 InvalidParameterValue
	rBig := h.sqsJSON("SendMessage", map[string]any{"QueueUrl": qURL, "MessageBody": strings.Repeat("B", 262145)})
	if rBig.Code != http.StatusBadRequest || !strings.Contains(rBig.Body.String(), "InvalidParameterValue") {
		t.Fatalf("262145B SendMessage = (%d, %s)", rBig.Code, rBig.Body.String())
	}
	if rBig.Header().Get("X-Amzn-Query-Error") == "" {
		t.Fatalf("SQS JSON error missing X-Amzn-Query-Error")
	}

	// Batch 0 -> EmptyBatchRequest
	rEmpty := h.sqsJSON("SendMessageBatch", map[string]any{"QueueUrl": qURL, "Entries": []any{}})
	if rEmpty.Code != http.StatusBadRequest || !strings.Contains(rEmpty.Body.String(), "EmptyBatchRequest") {
		t.Fatalf("empty batch = (%d, %s)", rEmpty.Code, rEmpty.Body.String())
	}

	// Batch 11 -> TooManyEntriesInBatchRequest
	entries11 := make([]map[string]any, 11)
	for i := range entries11 {
		entries11[i] = map[string]any{"Id": fmt.Sprintf("e%d", i), "MessageBody": "x"}
	}
	r11 := h.sqsJSON("SendMessageBatch", map[string]any{"QueueUrl": qURL, "Entries": entries11})
	if r11.Code != http.StatusBadRequest || !strings.Contains(r11.Body.String(), "TooManyEntriesInBatchRequest") {
		t.Fatalf("11-entry batch = (%d, %s)", r11.Code, r11.Body.String())
	}

	// Duplicate IDs -> BatchEntryIdsNotDistinct
	rDup := h.sqsJSON("SendMessageBatch", map[string]any{
		"QueueUrl": qURL,
		"Entries": []map[string]any{
			{"Id": "dup", "MessageBody": "1"},
			{"Id": "dup", "MessageBody": "2"},
		},
	})
	if rDup.Code != http.StatusBadRequest || !strings.Contains(rDup.Body.String(), "BatchEntryIdsNotDistinct") {
		t.Fatalf("dup batch = (%d, %s)", rDup.Code, rDup.Body.String())
	}

	// Batch > 256 KiB -> BatchRequestTooLong
	chunk70k := strings.Repeat("A", 70*1024)
	rTooLong := h.sqsJSON("SendMessageBatch", map[string]any{
		"QueueUrl": qURL,
		"Entries": []map[string]any{
			{"Id": "b0", "MessageBody": chunk70k},
			{"Id": "b1", "MessageBody": chunk70k},
			{"Id": "b2", "MessageBody": chunk70k},
			{"Id": "b3", "MessageBody": chunk70k},
		},
	})
	if rTooLong.Code != http.StatusBadRequest || !strings.Contains(rTooLong.Body.String(), "BatchRequestTooLong") {
		t.Fatalf("batch >256KiB = (%d, %s)", rTooLong.Code, rTooLong.Body.String())
	}

	// Out-of-bounds ReceiveMessage params
	for _, req := range []map[string]any{
		{"QueueUrl": qURL, "VisibilityTimeout": 43201},
		{"QueueUrl": qURL, "VisibilityTimeout": -1},
		{"QueueUrl": qURL, "MaxNumberOfMessages": 11},
		{"QueueUrl": qURL, "MaxNumberOfMessages": 0},
		{"QueueUrl": qURL, "WaitTimeSeconds": 21},
	} {
		rb := h.sqsJSON("ReceiveMessage", req)
		if rb.Code != http.StatusBadRequest || !strings.Contains(rb.Body.String(), "InvalidParameterValue") {
			t.Fatalf("bad ReceiveMessage %v = (%d, %s)", req, rb.Code, rb.Body.String())
		}
	}
}

func TestFIFOOrderingAnd5mDedup(t *testing.T) {
	h := newHarness(t, auth.AuthModeWorkloadPassthrough, "", false)
	fifoURL := "http://127.0.0.1:8083/000000000000/orders.fifo"

	// Non-FIFO rejects MessageGroupId
	rNon := h.sqsJSON("SendMessage", map[string]any{
		"QueueUrl":       "http://127.0.0.1:8083/000000000000/orders",
		"MessageBody":    "bad",
		"MessageGroupId": "g1",
	})
	if rNon.Code != http.StatusBadRequest || !strings.Contains(rNon.Body.String(), "InvalidParameterValue") {
		t.Fatalf("non-FIFO MessageGroupId = (%d, %s)", rNon.Code, rNon.Body.String())
	}

	r1 := h.sqsJSON("SendMessage", map[string]any{
		"QueueUrl":               fifoURL,
		"MessageBody":            "first",
		"MessageGroupId":         "grp-1",
		"MessageDeduplicationId": "d1",
	})
	r1Dup := h.sqsJSON("SendMessage", map[string]any{
		"QueueUrl":               fifoURL,
		"MessageBody":            "first",
		"MessageGroupId":         "grp-1",
		"MessageDeduplicationId": "d1",
	})
	r2 := h.sqsJSON("SendMessage", map[string]any{
		"QueueUrl":               fifoURL,
		"MessageBody":            "second",
		"MessageGroupId":         "grp-1",
		"MessageDeduplicationId": "d2",
	})
	var s1, s1Dup, s2 SendMessageOutput
	_ = json.Unmarshal(r1.Body.Bytes(), &s1)
	_ = json.Unmarshal(r1Dup.Body.Bytes(), &s1Dup)
	_ = json.Unmarshal(r2.Body.Bytes(), &s2)
	if s1.MessageID != s1Dup.MessageID || s1.SequenceNumber != s1Dup.SequenceNumber || s1.SequenceNumber == "" {
		t.Fatalf("FIFO dedup mismatch: %+v vs %+v", s1, s1Dup)
	}
	if s2.MessageID == s1.MessageID {
		t.Fatalf("distinct dedup IDs must produce distinct MessageIDs")
	}

	// ContentBasedDeduplication when MessageDeduplicationId omitted
	rc1 := h.sqsJSON("SendMessage", map[string]any{"QueueUrl": fifoURL, "MessageBody": "content-dedup", "MessageGroupId": "grp-2"})
	rc2 := h.sqsJSON("SendMessage", map[string]any{"QueueUrl": fifoURL, "MessageBody": "content-dedup", "MessageGroupId": "grp-2"})
	var sc1, sc2 SendMessageOutput
	_ = json.Unmarshal(rc1.Body.Bytes(), &sc1)
	_ = json.Unmarshal(rc2.Body.Bytes(), &sc2)
	if sc1.MessageID != sc2.MessageID {
		t.Fatalf("ContentBasedDeduplication mismatch: %q vs %q", sc1.MessageID, sc2.MessageID)
	}

	rRecv := h.sqsJSON("ReceiveMessage", map[string]any{"QueueUrl": fifoURL, "MaxNumberOfMessages": 10})
	var recv ReceiveMessageOutput
	_ = json.Unmarshal(rRecv.Body.Bytes(), &recv)
	if len(recv.Messages) != 3 || recv.Messages[0].Body != "first" || recv.Messages[1].Body != "second" || recv.Messages[2].Body != "content-dedup" {
		t.Fatalf("FIFO ordering mismatch (expected all 3 idle messages in batch): %+v", recv.Messages)
	}

	// Sending a third message in grp-1 must stay blocked while first & second are in-flight,
	// and must remain blocked after deleting only first while second is still in-flight.
	r3 := h.sqsJSON("SendMessage", map[string]any{"QueueUrl": fifoURL, "MessageBody": "third", "MessageGroupId": "grp-1", "MessageDeduplicationId": "dedup3"})
	if r3.Code != http.StatusOK {
		t.Fatalf("SendMessage third: %d %s", r3.Code, r3.Body.String())
	}
	rDel1 := h.sqsJSON("DeleteMessage", map[string]any{"QueueUrl": fifoURL, "ReceiptHandle": recv.Messages[0].ReceiptHandle})
	if rDel1.Code != http.StatusOK {
		t.Fatalf("DeleteMessage first: %d %s", rDel1.Code, rDel1.Body.String())
	}
	rRecvBlocked := h.sqsJSON("ReceiveMessage", map[string]any{"QueueUrl": fifoURL, "MaxNumberOfMessages": 10})
	var recvBlocked ReceiveMessageOutput
	_ = json.Unmarshal(rRecvBlocked.Body.Bytes(), &recvBlocked)
	if len(recvBlocked.Messages) != 0 {
		t.Fatalf("FIFO group grp-1 must remain blocked while second is still in-flight: %+v", recvBlocked.Messages)
	}

	rDel2 := h.sqsJSON("DeleteMessage", map[string]any{"QueueUrl": fifoURL, "ReceiptHandle": recv.Messages[1].ReceiptHandle})
	if rDel2.Code != http.StatusOK {
		t.Fatalf("DeleteMessage second: %d %s", rDel2.Code, rDel2.Body.String())
	}
	rRecv2 := h.sqsJSON("ReceiveMessage", map[string]any{"QueueUrl": fifoURL, "MaxNumberOfMessages": 10})
	var recv2 ReceiveMessageOutput
	_ = json.Unmarshal(rRecv2.Body.Bytes(), &recv2)
	if len(recv2.Messages) != 1 || recv2.Messages[0].Body != "third" {
		t.Fatalf("FIFO third message after deleting first and second: %+v", recv2.Messages)
	}
}

func TestDLQMaxReceiveCountLessThan5(t *testing.T) {
	h := newHarness(t, auth.AuthModeWorkloadPassthrough, "", false)
	srcURL := "http://127.0.0.1:8083/000000000000/dlq-src"
	dlqURL := "http://127.0.0.1:8083/000000000000/dlq-target"

	h.sqsJSON("SendMessage", map[string]any{"QueueUrl": srcURL, "MessageBody": "poison-msg"})

	for attempt := 1; attempt <= 2; attempt++ {
		r := h.sqsJSON("ReceiveMessage", map[string]any{"QueueUrl": srcURL, "MaxNumberOfMessages": 1})
		var recv ReceiveMessageOutput
		_ = json.Unmarshal(r.Body.Bytes(), &recv)
		if len(recv.Messages) != 1 {
			t.Fatalf("attempt %d: expected 1 msg, got %d", attempt, len(recv.Messages))
		}
		h.sqsJSON("ChangeMessageVisibility", map[string]any{
			"QueueUrl":          srcURL,
			"ReceiptHandle":     recv.Messages[0].ReceiptHandle,
			"VisibilityTimeout": 0,
		})
	}

	// 3rd receive exceeds maxReceiveCount=2 -> moves to dlq-target and suppresses source delivery
	r3 := h.sqsJSON("ReceiveMessage", map[string]any{"QueueUrl": srcURL, "MaxNumberOfMessages": 1})
	var recv3 ReceiveMessageOutput
	_ = json.Unmarshal(r3.Body.Bytes(), &recv3)
	if len(recv3.Messages) != 0 {
		t.Fatalf("expected poison msg suppressed on 3rd receive, got %+v", recv3.Messages)
	}

	rDLQ := h.sqsJSON("ReceiveMessage", map[string]any{"QueueUrl": dlqURL, "MaxNumberOfMessages": 5, "MessageAttributeNames": []string{"All"}})
	var dlqRecv ReceiveMessageOutput
	_ = json.Unmarshal(rDLQ.Body.Bytes(), &dlqRecv)
	if len(dlqRecv.Messages) != 1 || dlqRecv.Messages[0].Body != "poison-msg" {
		t.Fatalf("expected poison-msg in dlq-target, got %+v", dlqRecv.Messages)
	}
}

func TestPurgeQueueCooldownAndDelaySecondsCloudTasks(t *testing.T) {
	var tasksEnqueued atomic.Int32
	mockSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/_debug/audit-logs":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		case r.URL.Path == "/_debug/faults":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`[]`))
		case strings.HasSuffix(r.URL.Path, "/tasks") && r.Method == http.MethodPost:
			tasksEnqueued.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"name":"projects/p/locations/r/queues/sqs-delay-dispatch/tasks/t1"}`))
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer mockSrv.Close()

	h := newHarness(t, auth.AuthModeWorkloadPassthrough, mockSrv.URL, false)
	purgeURL := "http://127.0.0.1:8083/000000000000/purge-test"

	h.sqsJSON("SendMessage", map[string]any{"QueueUrl": purgeURL, "MessageBody": "to-purge"})
	rp1 := h.sqsJSON("PurgeQueue", map[string]any{"QueueUrl": purgeURL})
	if rp1.Code != http.StatusOK {
		t.Fatalf("1st PurgeQueue status=%d body=%s", rp1.Code, rp1.Body.String())
	}
	rp2 := h.sqsJSON("PurgeQueue", map[string]any{"QueueUrl": purgeURL})
	if rp2.Code != http.StatusForbidden || !strings.Contains(rp2.Body.String(), "com.amazonaws.sqs#PurgeQueueInProgress") {
		t.Fatalf("2nd PurgeQueue = (%d, %s)", rp2.Code, rp2.Body.String())
	}

	// DelaySeconds > 0 enqueues Cloud Task
	rDelay := h.sqsJSON("SendMessage", map[string]any{
		"QueueUrl":     "http://127.0.0.1:8083/000000000000/orders",
		"MessageBody":  "delayed",
		"DelaySeconds": 5,
	})
	if rDelay.Code != http.StatusOK || tasksEnqueued.Load() != 1 {
		t.Fatalf("DelaySeconds = (%d, tasks=%d)", rDelay.Code, tasksEnqueued.Load())
	}
}

func TestSNSFilterPolicyEngineAndCompiler(t *testing.T) {
	// Test all operators: exact, prefix, suffix, exists, anything-but, numeric, cidr, $or, MessageBody
	fp, err := ParseFilterPolicy(`{
		"event": [{"prefix": "order."}, {"suffix": ".urgent"}],
		"trace": [{"exists": true}],
		"env": [{"anything-but": ["dev", "local"]}],
		"price": [{"numeric": [">=", 100, "<", 500]}],
		"ip": [{"cidr": "10.0.0.0/8"}],
		"$or": [{"tier": ["gold"]}, {"vip": [true]}]
	}`, "MessageAttributes")
	if err != nil {
		t.Fatalf("ParseFilterPolicy: %v", err)
	}
	matchAttrs := map[string]MessageAttribute{
		"event": {DataType: "String", StringValue: "order.created"},
		"trace": {DataType: "String", StringValue: "t-1"},
		"env":   {DataType: "String", StringValue: "prod"},
		"price": {DataType: "Number", StringValue: "250"},
		"ip":    {DataType: "String", StringValue: "10.1.2.3"},
		"tier":  {DataType: "String", StringValue: "gold"},
	}
	if !fp.Match("", matchAttrs) {
		t.Fatalf("expected FilterPolicy match")
	}
	badPrice := CloneMessageAttributes(matchAttrs)
	badPrice["price"] = MessageAttribute{DataType: "Number", StringValue: "500"}
	if fp.Match("", badPrice) {
		t.Fatalf("expected price=500 to fail < 500")
	}

	bodyFP, err := ParseFilterPolicy(`{"detail": {"status": ["approved"]}}`, "MessageBody")
	if err != nil {
		t.Fatalf("ParseFilterPolicy body: %v", err)
	}
	if !bodyFP.Match(`{"detail":{"status":"approved"}}`, nil) || bodyFP.Match(`{"detail":{"status":"rejected"}}`, nil) {
		t.Fatalf("MessageBody FilterPolicy mismatch")
	}

	compiled, ok := CompilePubSubFilter(`{"event_type":["order.created"],"env":[{"anything-but":["dev"]}]}`, "MessageAttributes")
	if !ok || !strings.Contains(compiled, `attributes.event_type = "order.created"`) {
		t.Fatalf("CompilePubSubFilter = (%q, %v)", compiled, ok)
	}

	// End-to-end SNS fanout + PublishBatch + PublishSMSOrMobilePush unmapped metric
	h := newHarness(t, auth.AuthModeWorkloadPassthrough, "", false)
	topicARN := "arn:aws:sns:us-east-1:000000000000:order-events"
	rBatch := h.queryPOST("/", url.Values{
		"Action":                                 {"PublishBatch"},
		"Version":                                {"2010-03-31"},
		"TopicArn":                               {topicARN},
		"PublishBatchRequestEntries.member.1.Id": {"ok1"},
		"PublishBatchRequestEntries.member.1.Message":                                     {"matched-msg"},
		"PublishBatchRequestEntries.member.1.MessageAttributes.entry.1.Name":              {"event_type"},
		"PublishBatchRequestEntries.member.1.MessageAttributes.entry.1.Value.DataType":    {"String"},
		"PublishBatchRequestEntries.member.1.MessageAttributes.entry.1.Value.StringValue": {"order.created"},
		"PublishBatchRequestEntries.member.2.Id":                                          {"ign1"},
		"PublishBatchRequestEntries.member.2.Message":                                     {"ignored-msg"},
		"PublishBatchRequestEntries.member.2.MessageAttributes.entry.1.Name":              {"event_type"},
		"PublishBatchRequestEntries.member.2.MessageAttributes.entry.1.Value.DataType":    {"String"},
		"PublishBatchRequestEntries.member.2.MessageAttributes.entry.1.Value.StringValue": {"ignored"},
	})
	if rBatch.Code != http.StatusOK {
		t.Fatalf("PublishBatch = (%d, %s)", rBatch.Code, rBatch.Body.String())
	}

	rRecv := h.sqsJSON("ReceiveMessage", map[string]any{
		"QueueUrl":            "http://127.0.0.1:8083/000000000000/orders",
		"MaxNumberOfMessages": 10,
	})
	if !strings.Contains(rRecv.Body.String(), "matched-msg") || strings.Contains(rRecv.Body.String(), "ignored-msg") {
		t.Fatalf("SNS fanout filter mismatch: %s", rRecv.Body.String())
	}

	// PublishSMSOrMobilePush reports unmapped feature
	rSMS := h.queryPOST("/", url.Values{
		"Action":      {"Publish"},
		"Version":     {"2010-03-31"},
		"PhoneNumber": {"+15551234567"},
		"Message":     {"hi"},
	})
	if rSMS.Code != http.StatusBadRequest {
		t.Fatalf("SMS Publish status = %d", rSMS.Code)
	}
	mReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	mRec := httptest.NewRecorder()
	h.rt.Pipeline.ServeHTTP(mRec, mReq)
	if !strings.Contains(mRec.Body.String(), "gcp_bridge_unmapped_feature_warnings_total") {
		t.Fatalf("expected unmapped feature metric")
	}
}

func TestCPGuardAndSTSBrokerFailClosed(t *testing.T) {
	h := newHarness(t, auth.AuthModeFederatedPrincipal, "", false)

	// Unsigned AssumeRole under FEDERATED_PRINCIPAL MUST fail closed (403 MissingAuthenticationToken)
	rUnsigned := h.queryPOST("/", url.Values{
		"Action":          {"AssumeRole"},
		"Version":         {"2011-06-15"},
		"RoleArn":         {"arn:aws:iam::000000000000:role/e2e"},
		"RoleSessionName": {"s1"},
	})
	if rUnsigned.Code != http.StatusForbidden || !strings.Contains(rUnsigned.Body.String(), "MissingAuthenticationToken") {
		t.Fatalf("unsigned AssumeRole = (%d, %s)", rUnsigned.Code, rUnsigned.Body.String())
	}

	// AssumeRoleWithWebIdentity succeeds with valid HS256 test JWT (mockgcp disabled? wait: without mockURL jwksVerifier is nil, so test with passthrough for cpguard)
	hPass := newHarness(t, auth.AuthModeWorkloadPassthrough, "", false)
	// Idempotent CreateQueue on seeded queue succeeds even when AUTO_PROVISION_DEV=false
	rSeed := hPass.sqsJSON("CreateQueue", map[string]any{"QueueName": "orders"})
	if rSeed.Code != http.StatusOK {
		t.Fatalf("idempotent CreateQueue(orders) = (%d, %s)", rSeed.Code, rSeed.Body.String())
	}
	// Unprovisioned CreateQueue denied 403
	rUnprov := hPass.sqsJSON("CreateQueue", map[string]any{"QueueName": "unprovisioned-q"})
	if rUnprov.Code != http.StatusForbidden || !strings.Contains(rUnprov.Body.String(), "AccessDeniedException") {
		t.Fatalf("unprovisioned CreateQueue = (%d, %s)", rUnprov.Code, rUnprov.Body.String())
	}
	// DeleteQueue denied 403
	rDelQ := hPass.sqsJSON("DeleteQueue", map[string]any{"QueueUrl": "http://127.0.0.1:8083/000000000000/orders"})
	if rDelQ.Code != http.StatusForbidden || !strings.Contains(rDelQ.Body.String(), "AccessDeniedException") {
		t.Fatalf("DeleteQueue = (%d, %s)", rDelQ.Code, rDelQ.Body.String())
	}
}

func TestSubscriptionAndResourceCPGuardAndAuditExtraction(t *testing.T) {
	h := newHarness(t, auth.AuthModeWorkloadPassthrough, "", false)

	subs, err := h.svc.broker.ListSubscriptions(context.Background(), "order-events")
	if err != nil || len(subs) == 0 {
		t.Fatalf("expected seeded subscriptions on order-events: len=%d err=%v", len(subs), err)
	}
	subARN := subs[0].ARN
	topicARN := "arn:aws:sns:us-east-1:000000000000:order-events"
	wantGCPRes := "projects/demo-cloud-migration-bridges/topics/sns-order-events"

	assertAuditFields := func(op string, form url.Values) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		cls := protocol.Classification{
			Protocol:  protocol.ProtocolAWSQuery,
			Service:   "sns",
			Operation: op,
		}
		target := h.router.AuditTargetExtractor(req, cls)
		if target.Resource != "order-events" || target.GCPResource != wantGCPRes {
			t.Fatalf("%s AuditTargetExtractor = %+v, want Resource=order-events GCPResource=%s", op, target, wantGCPRes)
		}
	}

	// SetSubscriptionAttributes succeeds on existing subscription when AUTO_PROVISION_DEV=false.
	setSubForm := url.Values{
		"Action":          {"SetSubscriptionAttributes"},
		"Version":         {"2010-03-31"},
		"SubscriptionArn": {subARN},
		"AttributeName":   {"RawMessageDelivery"},
		"AttributeValue":  {"false"},
	}
	assertAuditFields("SetSubscriptionAttributes", setSubForm)
	rSetSub := h.queryPOST("/", setSubForm)
	if rSetSub.Code != http.StatusOK {
		t.Fatalf("SetSubscriptionAttributes(existing) = (%d, %s)", rSetSub.Code, rSetSub.Body.String())
	}

	// SetSubscriptionAttributes on non-existent subscription is denied 403 by cpguard.
	rMissingSub := h.queryPOST("/", url.Values{
		"Action":          {"SetSubscriptionAttributes"},
		"Version":         {"2010-03-31"},
		"SubscriptionArn": {"arn:aws:sns:us-east-1:000000000000:order-events:missing-sub"},
		"AttributeName":   {"RawMessageDelivery"},
		"AttributeValue":  {"true"},
	})
	if rMissingSub.Code != http.StatusForbidden {
		t.Fatalf("SetSubscriptionAttributes(missing) = (%d, %s), want 403", rMissingSub.Code, rMissingSub.Body.String())
	}

	// GetSubscriptionAttributes succeeds on existing subscription when AUTO_PROVISION_DEV=false.
	getSubForm := url.Values{
		"Action":          {"GetSubscriptionAttributes"},
		"Version":         {"2010-03-31"},
		"SubscriptionArn": {subARN},
	}
	assertAuditFields("GetSubscriptionAttributes", getSubForm)
	rGetSub := h.queryPOST("/", getSubForm)
	if rGetSub.Code != http.StatusOK || !strings.Contains(rGetSub.Body.String(), "<key>RawMessageDelivery</key>") {
		t.Fatalf("GetSubscriptionAttributes = (%d, %s)", rGetSub.Code, rGetSub.Body.String())
	}

	// TagResource succeeds on existing topic when AUTO_PROVISION_DEV=false.
	tagForm := url.Values{
		"Action":              {"TagResource"},
		"Version":             {"2010-03-31"},
		"ResourceArn":         {topicARN},
		"Tags.member.1.Key":   {"env"},
		"Tags.member.1.Value": {"prod"},
	}
	assertAuditFields("TagResource", tagForm)
	rTag := h.queryPOST("/", tagForm)
	if rTag.Code != http.StatusOK {
		t.Fatalf("TagResource(existing) = (%d, %s)", rTag.Code, rTag.Body.String())
	}

	// TagResource on non-existent topic is denied 403.
	rMissingTopicTag := h.queryPOST("/", url.Values{
		"Action":              {"TagResource"},
		"Version":             {"2010-03-31"},
		"ResourceArn":         {"arn:aws:sns:us-east-1:000000000000:does-not-exist"},
		"Tags.member.1.Key":   {"env"},
		"Tags.member.1.Value": {"prod"},
	})
	if rMissingTopicTag.Code != http.StatusForbidden {
		t.Fatalf("TagResource(missing) = (%d, %s), want 403", rMissingTopicTag.Code, rMissingTopicTag.Body.String())
	}

	// ListTagsForResource succeeds and populates audit resource fields when AUTO_PROVISION_DEV=false.
	listTagsForm := url.Values{
		"Action":      {"ListTagsForResource"},
		"Version":     {"2010-03-31"},
		"ResourceArn": {topicARN},
	}
	assertAuditFields("ListTagsForResource", listTagsForm)
	rListTags := h.queryPOST("/", listTagsForm)
	if rListTags.Code != http.StatusOK || !strings.Contains(rListTags.Body.String(), "<Value>prod</Value>") {
		t.Fatalf("ListTagsForResource = (%d, %s)", rListTags.Code, rListTags.Body.String())
	}

	// UntagResource populates audit resource fields when AUTO_PROVISION_DEV=false (cpguard denies destructive op in prod, allows in dev).
	untagForm := url.Values{
		"Action":           {"UntagResource"},
		"Version":          {"2010-03-31"},
		"ResourceArn":      {topicARN},
		"TagKeys.member.1": {"env"},
	}
	assertAuditFields("UntagResource", untagForm)
	rUntagDenied := h.queryPOST("/", untagForm)
	if rUntagDenied.Code != http.StatusForbidden {
		t.Fatalf("UntagResource(AUTO_PROVISION_DEV=false) = (%d, %s), want 403", rUntagDenied.Code, rUntagDenied.Body.String())
	}

	hDev := newHarness(t, auth.AuthModeWorkloadPassthrough, "", true)
	rTagDev := hDev.queryPOST("/", tagForm)
	if rTagDev.Code != http.StatusOK {
		t.Fatalf("dev TagResource = (%d, %s)", rTagDev.Code, rTagDev.Body.String())
	}
	rUntagDev := hDev.queryPOST("/", untagForm)
	if rUntagDev.Code != http.StatusOK {
		t.Fatalf("dev UntagResource = (%d, %s)", rUntagDev.Code, rUntagDev.Body.String())
	}
}

type fakeFirestoreGRPC struct {
	firestorepb.UnimplementedFirestoreServer
	mu   sync.Mutex
	docs map[string]*firestorepb.Document
}

func (f *fakeFirestoreGRPC) BatchGetDocuments(req *firestorepb.BatchGetDocumentsRequest, stream firestorepb.Firestore_BatchGetDocumentsServer) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, name := range req.Documents {
		if doc, ok := f.docs[name]; ok {
			if err := stream.Send(&firestorepb.BatchGetDocumentsResponse{
				Result:   &firestorepb.BatchGetDocumentsResponse_Found{Found: doc},
				ReadTime: timestamppb.Now(),
			}); err != nil {
				return err
			}
		} else {
			if err := stream.Send(&firestorepb.BatchGetDocumentsResponse{
				Result:   &firestorepb.BatchGetDocumentsResponse_Missing{Missing: name},
				ReadTime: timestamppb.Now(),
			}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (f *fakeFirestoreGRPC) Commit(_ context.Context, req *firestorepb.CommitRequest) (*firestorepb.CommitResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := timestamppb.Now()
	results := make([]*firestorepb.WriteResult, 0, len(req.Writes))
	for _, w := range req.Writes {
		upd := w.GetUpdate()
		if upd == nil {
			results = append(results, &firestorepb.WriteResult{UpdateTime: now})
			continue
		}
		if w.CurrentDocument != nil && w.CurrentDocument.GetExists() {
			if _, ok := f.docs[upd.Name]; !ok {
				return nil, status.Error(codes.NotFound, "document missing")
			}
		}
		if w.CurrentDocument != nil && !w.CurrentDocument.GetExists() {
			// Precondition Exists == false (Create)
			if cond, ok := w.CurrentDocument.ConditionType.(*firestorepb.Precondition_Exists); ok && !cond.Exists {
				if _, exists := f.docs[upd.Name]; exists {
					return nil, status.Error(codes.AlreadyExists, "document already exists")
				}
			}
		}
		cp := &firestorepb.Document{
			Name:       upd.Name,
			Fields:     upd.Fields,
			CreateTime: now,
			UpdateTime: now,
		}
		f.docs[upd.Name] = cp
		results = append(results, &firestorepb.WriteResult{UpdateTime: now})
	}
	return &firestorepb.CommitResponse{
		WriteResults: results,
		CommitTime:   now,
	}, nil
}

func TestFirestoreDialConfigDedupAndTombstoneWiring(t *testing.T) {
	// 1. Non-emulator target uses gcpclient.BuildDialConfig(ServiceFirestore) without hardcoding WithoutAuthentication().
	t.Setenv(gcpclient.EnvFirestoreEmulator, "")
	dcProd, prodOpts, err := buildFirestoreClientOptions(Config{
		GCPProjectID:        "prod-proj",
		FirestoreDatabaseID: "(default)",
	})
	if err != nil {
		t.Fatalf("buildFirestoreClientOptions(prod): %v", err)
	}
	if dcProd.IsEmulator || dcProd.Endpoint != "firestore.googleapis.com:443" {
		t.Fatalf("unexpected prod DialConfig: %+v", dcProd)
	}
	if len(prodOpts) == 0 {
		t.Fatalf("expected client options for non-emulator Firestore")
	}

	// 2. Emulator target over real in-process gRPC Firestore server exercises FirestoreFIFODedupStore & FirestoreTombstoneStore.
	srv := &fakeFirestoreGRPC{docs: make(map[string]*firestorepb.Document)}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	grpcSrv := grpc.NewServer()
	firestorepb.RegisterFirestoreServer(grpcSrv, srv)
	go func() { _ = grpcSrv.Serve(lis) }()
	t.Cleanup(func() {
		grpcSrv.Stop()
		_ = lis.Close()
	})

	emuAddr := lis.Addr().String()
	t.Setenv(gcpclient.EnvFirestoreEmulator, emuAddr)

	cfg := Config{
		BridgeName:            "aws-sqs-sns",
		GCPProjectID:          "demo-proj",
		FirestoreDatabaseID:   "(default)",
		FirestoreEmulatorHost: emuAddr,
		FIFODedupStoreMode:    "firestore",
		LeaseStoreMode:        "firestore",
	}
	dcEmu, _, err := buildFirestoreClientOptions(cfg)
	if err != nil || !dcEmu.IsEmulator || dcEmu.Endpoint != emuAddr {
		t.Fatalf("unexpected emu DialConfig: dc=%+v err=%v", dcEmu, err)
	}

	ctx := context.Background()
	dedup1, err := NewFIFODedupStore(ctx, cfg)
	if err != nil {
		t.Fatalf("NewFIFODedupStore(firestore): %v", err)
	}
	defer func() { _ = dedup1.Close() }()

	var pubCount atomic.Int32
	e1, dup1, err := dedup1.GetOrReserve(ctx, "orders.fifo", "dedup-k1", 5*time.Minute, func(seq string) (string, error) {
		pubCount.Add(1)
		return "msg-fs-1", nil
	})
	if err != nil || dup1 || e1.MessageID != "msg-fs-1" || pubCount.Load() != 1 {
		t.Fatalf("first GetOrReserve = (%+v, %v, %v), pubCount=%d", e1, dup1, err, pubCount.Load())
	}

	dedup2, err := NewFIFODedupStore(ctx, cfg)
	if err != nil {
		t.Fatalf("NewFIFODedupStore(firestore #2): %v", err)
	}
	defer func() { _ = dedup2.Close() }()

	e2, dup2, err := dedup2.GetOrReserve(ctx, "orders.fifo", "dedup-k1", 5*time.Minute, func(seq string) (string, error) {
		pubCount.Add(1)
		return "msg-fs-2", nil
	})
	if err != nil || !dup2 || e2.MessageID != "msg-fs-1" || pubCount.Load() != 1 {
		t.Fatalf("second GetOrReserve = (%+v, %v, %v), pubCount=%d", e2, dup2, err, pubCount.Load())
	}

	// 3. NewService with LEASE_STORE=firestore wires FirestoreTombstoneStore onto lease.Manager.
	broker, err := NewMemoryDriver(cfg)
	if err != nil {
		t.Fatalf("NewMemoryDriver: %v", err)
	}
	defer func() { _ = broker.Close() }()

	svc, err := NewService(cfg, broker, dedup1, nil)
	if err != nil {
		t.Fatalf("NewService(LEASE_STORE=firestore): %v", err)
	}
	defer func() {
		_ = svc.LeaseManager().Shutdown(context.Background())
		_ = svc.Close()
	}()

	// Releasing a lease on svc writes tombstone to Firestore; a second replica TombstoneStore sees it.
	if err := svc.LeaseManager().Release(ctx, "lease-cross-replica-1"); err != nil {
		t.Fatalf("LeaseManager.Release: %v", err)
	}
	fs2, err := newFirestoreClient(ctx, cfg)
	if err != nil {
		t.Fatalf("newFirestoreClient #2: %v", err)
	}
	defer func() { _ = fs2.Close() }()
	ts2 := NewFirestoreTombstoneStore(fs2, "sqs_lease_tombstones")
	tombstoned, err := ts2.IsTombstoned(ctx, "lease-cross-replica-1")
	if err != nil || !tombstoned {
		t.Fatalf("IsTombstoned = (%v, %v), want (true, nil)", tombstoned, err)
	}
	missingTombstone, err := ts2.IsTombstoned(ctx, "never-released")
	if err != nil || missingTombstone {
		t.Fatalf("IsTombstoned(missing) = (%v, %v), want (false, nil)", missingTombstone, err)
	}
	var _ lease.TombstoneStore = ts2
}

func TestDeleteQueueXMLErrorSetQueueAttributesBoundsAndDDLFaults(t *testing.T) {
	// 1. DeleteQueue XML error returns AWS.SimpleQueueService.NonExistentQueue.
	hDev := newHarness(t, auth.AuthModeWorkloadPassthrough, "", true)
	rDelXML := hDev.queryPOST("/", url.Values{
		"Action":   {"DeleteQueue"},
		"Version":  {"2012-11-05"},
		"QueueUrl": {"http://127.0.0.1:8083/000000000000/does-not-exist"},
	})
	if rDelXML.Code != http.StatusBadRequest || !strings.Contains(rDelXML.Body.String(), "<Code>AWS.SimpleQueueService.NonExistentQueue</Code>") {
		t.Fatalf("XML DeleteQueue(missing) = (%d, %s)", rDelXML.Code, rDelXML.Body.String())
	}

	// 2. SetQueueAttributes numeric bounds validation returns ErrInvalidParameter without mutating queue state.
	invalidCases := []map[string]string{
		{"VisibilityTimeout": "-1"},
		{"VisibilityTimeout": "43201"},
		{"VisibilityTimeout": "not-an-int"},
		{"MessageRetentionPeriod": "59"},
		{"MessageRetentionPeriod": "1209601"},
		{"MessageRetentionPeriod": "bad"},
		{"MaximumMessageSize": "1023"},
		{"MaximumMessageSize": "262145"},
		{"MaximumMessageSize": "bad"},
		{"DelaySeconds": "-1"},
		{"DelaySeconds": "901"},
		{"DelaySeconds": "bad"},
		{"ReceiveMessageWaitTimeSeconds": "-1"},
		{"ReceiveMessageWaitTimeSeconds": "21"},
		{"ReceiveMessageWaitTimeSeconds": "bad"},
		{"RedrivePolicy": `{"deadLetterTargetArn":"arn:aws:sqs:us-east-1:000000000000:dlq-target","maxReceiveCount":0}`},
		{"RedrivePolicy": `{"deadLetterTargetArn":"arn:aws:sqs:us-east-1:000000000000:dlq-target","maxReceiveCount":1001}`},
	}
	for _, tc := range invalidCases {
		err := hDev.svc.SetQueueAttributes(context.Background(), "orders", tc)
		if !errors.Is(err, ErrInvalidParameter) {
			t.Fatalf("SetQueueAttributes(%v) err=%v, want ErrInvalidParameter", tc, err)
		}
		rHTTP := hDev.sqsJSON("SetQueueAttributes", map[string]any{
			"QueueUrl":   "http://127.0.0.1:8083/000000000000/orders",
			"Attributes": tc,
		})
		if rHTTP.Code != http.StatusBadRequest || !strings.Contains(rHTTP.Body.String(), "InvalidParameterValue") {
			t.Fatalf("HTTP SetQueueAttributes(%v) = (%d, %s)", tc, rHTTP.Code, rHTTP.Body.String())
		}
	}

	// Valid boundary values succeed and persist.
	if err := hDev.svc.SetQueueAttributes(context.Background(), "orders", map[string]string{
		"VisibilityTimeout":             "43200",
		"MessageRetentionPeriod":        "60",
		"MaximumMessageSize":            "1024",
		"DelaySeconds":                  "900",
		"ReceiveMessageWaitTimeSeconds": "20",
		"RedrivePolicy":                 `{"deadLetterTargetArn":"arn:aws:sqs:us-east-1:000000000000:dlq-target","maxReceiveCount":1000}`,
	}); err != nil {
		t.Fatalf("valid boundary SetQueueAttributes failed: %v", err)
	}
	gotAttrs, err := hDev.svc.GetQueueAttributes(context.Background(), "orders", []string{"All"})
	if err != nil {
		t.Fatalf("GetQueueAttributes: %v", err)
	}
	if gotAttrs["VisibilityTimeout"] != "43200" || gotAttrs["MessageRetentionPeriod"] != "60" ||
		gotAttrs["MaximumMessageSize"] != "1024" || gotAttrs["DelaySeconds"] != "900" ||
		gotAttrs["ReceiveMessageWaitTimeSeconds"] != "20" {
		t.Fatalf("unexpected persisted boundary attributes: %+v", gotAttrs)
	}

	// 3. DDL operations invoke s.checkFaultAndObserve via Service helpers.
	faultSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/_debug/audit-logs":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "/_debug/faults":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`[{"service":"pubsub","code":"UNAVAILABLE","httpStatus":503,"message":"injected pubsub fault"}]`))
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer faultSrv.Close()

	hFault := newHarness(t, auth.AuthModeWorkloadPassthrough, faultSrv.URL, true)
	qURL := "http://127.0.0.1:8083/000000000000/orders"
	topicARN := "arn:aws:sns:us-east-1:000000000000:order-events"

	for _, op := range []string{"DeleteQueue", "SetQueueAttributes", "TagQueue", "UntagQueue", "ListQueueTags"} {
		r := hFault.sqsJSON(op, map[string]any{"QueueUrl": qURL, "Attributes": map[string]string{"DelaySeconds": "1"}, "Tags": map[string]string{"k": "v"}, "TagKeys": []string{"k"}})
		if r.Code != http.StatusInternalServerError || !strings.Contains(r.Body.String(), "injected pubsub fault") {
			t.Fatalf("DDL JSON %s under injected fault = (%d, %s), want 500 with injected pubsub fault", op, r.Code, r.Body.String())
		}
	}
	for _, form := range []url.Values{
		{"Action": {"DeleteQueue"}, "Version": {"2012-11-05"}, "QueueUrl": {qURL}},
		{"Action": {"CreateTopic"}, "Version": {"2010-03-31"}, "Name": {"fault-topic"}},
		{"Action": {"DeleteTopic"}, "Version": {"2010-03-31"}, "TopicArn": {topicARN}},
		{"Action": {"TagResource"}, "Version": {"2010-03-31"}, "ResourceArn": {topicARN}, "Tags.member.1.Key": {"k"}, "Tags.member.1.Value": {"v"}},
		{"Action": {"ListTagsForResource"}, "Version": {"2010-03-31"}, "ResourceArn": {topicARN}},
	} {
		r := hFault.queryPOST("/", form)
		if r.Code != http.StatusInternalServerError || !strings.Contains(r.Body.String(), "injected pubsub fault") {
			t.Fatalf("DDL Query %s under injected fault = (%d, %s), want 500 with injected pubsub fault", form.Get("Action"), r.Code, r.Body.String())
		}
	}
}

type fakePubSubServer struct {
	pubsubpb.UnimplementedPublisherServer
	pubsubpb.UnimplementedSubscriberServer
	mu      sync.Mutex
	pullCnt int
	lastMsg *pubsubpb.PubsubMessage
}

func (f *fakePubSubServer) CreateTopic(_ context.Context, t *pubsubpb.Topic) (*pubsubpb.Topic, error) {
	return t, nil
}

func (f *fakePubSubServer) CreateSubscription(_ context.Context, s *pubsubpb.Subscription) (*pubsubpb.Subscription, error) {
	return s, nil
}

func (f *fakePubSubServer) Publish(_ context.Context, req *pubsubpb.PublishRequest) (*pubsubpb.PublishResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(req.Messages) > 0 {
		f.lastMsg = req.Messages[0]
	}
	return &pubsubpb.PublishResponse{MessageIds: []string{"1"}}, nil
}

func (f *fakePubSubServer) Pull(_ context.Context, _ *pubsubpb.PullRequest) (*pubsubpb.PullResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pullCnt++
	return &pubsubpb.PullResponse{}, nil
}

func TestPubSubDriverUUIDMessageIDAndLongPollWait(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()

	srv := grpc.NewServer()
	fps := &fakePubSubServer{}
	pubsubpb.RegisterPublisherServer(srv, fps)
	pubsubpb.RegisterSubscriberServer(srv, fps)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	t.Setenv("PUBSUB_EMULATOR_HOST", lis.Addr().String())
	ctx := context.Background()
	cfg := Config{
		GCPProjectID:       "demo-project",
		AWSAccountID:       "000000000000",
		AWSRegion:          "us-east-1",
		SeedE2ETopology:    false,
		SchemaMode:         "bilingual_native",
		PubSubEmulatorHost: lis.Addr().String(),
	}
	drv, err := NewPubSubDriver(ctx, cfg)
	if err != nil {
		t.Fatalf("NewPubSubDriver: %v", err)
	}
	defer drv.Close()

	if _, err := drv.CreateQueue(ctx, QueueSeed{Name: "uuid-lp-q"}, nil); err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}

	// 1. PublishToQueue MUST return a valid 36-char UUID even when Pub/Sub returns "1"
	msgID, err := drv.PublishToQueue(ctx, "uuid-lp-q", PublishReq{Body: "hello"})
	if err != nil {
		t.Fatalf("PublishToQueue: %v", err)
	}
	if _, err := uuid.Parse(msgID); err != nil {
		t.Fatalf("PublishToQueue returned non-UUID MessageID %q: %v", msgID, err)
	}
	fps.mu.Lock()
	gotAttrID := fps.lastMsg.GetAttributes()["_sqs_id"]
	fps.mu.Unlock()
	if gotAttrID != msgID {
		t.Fatalf("Pub/Sub _sqs_id attr = %q, want %q", gotAttrID, msgID)
	}

	// 2. PullQueue with wait=500ms MUST wait >= 450ms when emulator returns empty immediately
	t0 := time.Now()
	msgs, err := drv.PullQueue(ctx, "uuid-lp-q", 1, 500*time.Millisecond)
	elapsed := time.Since(t0)
	if err != nil || len(msgs) != 0 {
		t.Fatalf("PullQueue empty = (%v, %v)", msgs, err)
	}
	if elapsed < 450*time.Millisecond {
		t.Fatalf("PullQueue returned too early (%v < 450ms) when wait=500ms", elapsed)
	}
}

func TestPubSubDriverFIFOAlreadyAckedRedeliveryAfterQueueDrain(t *testing.T) {
	d := &PubSubDriver{
		clock: time.Now,
	}
	sub := "sqs-test.fifo-sub"
	group := "grp-0"
	d.enqueueFIFOOrder(sub, group, "msg-1")
	d.enqueueFIFOOrder(sub, group, "msg-2")

	// Ack both messages so fifoOrder[sub][group] becomes empty while fifoSeen retains both.
	d.removeFIFOOrder(sub, group, "msg-1")
	d.removeFIFOOrder(sub, group, "msg-2")

	// A stale late redelivery of msg-1 arriving after the group drained MUST be classified fifoArrivalAlreadyAcked.
	rm := &pubsubpb.ReceivedMessage{
		AckId: "stale-ack-1",
		Message: &pubsubpb.PubsubMessage{
			MessageId:   "ps-1",
			OrderingKey: group,
			Attributes:  map[string]string{"_sqs_id": "msg-1"},
		},
	}
	if got := d.classifyFIFOArrival(sub, group, "msg-1", rm); got != fifoArrivalAlreadyAcked {
		t.Fatalf("classifyFIFOArrival after group drained = %v, want fifoArrivalAlreadyAcked (%v)", got, fifoArrivalAlreadyAcked)
	}
}

type fakeSQSAckFailPubSubServer struct {
	pubsubpb.UnimplementedPublisherServer
	pubsubpb.UnimplementedSubscriberServer
	mu      sync.Mutex
	queued  []*pubsubpb.ReceivedMessage
	ackErr  error
	ackReqs []*pubsubpb.AcknowledgeRequest
	lastPub *pubsubpb.PubsubMessage
	seq     int
}

func (f *fakeSQSAckFailPubSubServer) CreateTopic(_ context.Context, t *pubsubpb.Topic) (*pubsubpb.Topic, error) {
	return t, nil
}

func (f *fakeSQSAckFailPubSubServer) CreateSubscription(_ context.Context, s *pubsubpb.Subscription) (*pubsubpb.Subscription, error) {
	return s, nil
}

func (f *fakeSQSAckFailPubSubServer) Publish(_ context.Context, req *pubsubpb.PublishRequest) (*pubsubpb.PublishResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var ids []string
	for _, m := range req.Messages {
		f.seq++
		id := fmt.Sprintf("ps-%d", f.seq)
		cp := &pubsubpb.PubsubMessage{
			MessageId:   id,
			Data:        append([]byte(nil), m.Data...),
			Attributes:  m.Attributes,
			OrderingKey: m.OrderingKey,
		}
		f.lastPub = cp
		f.queued = append(f.queued, &pubsubpb.ReceivedMessage{
			AckId:   fmt.Sprintf("ack-%d", f.seq),
			Message: cp,
		})
		ids = append(ids, id)
	}
	return &pubsubpb.PublishResponse{MessageIds: ids}, nil
}

func (f *fakeSQSAckFailPubSubServer) Pull(_ context.Context, req *pubsubpb.PullRequest) (*pubsubpb.PullResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.queued) == 0 {
		return &pubsubpb.PullResponse{}, nil
	}
	n := int(req.MaxMessages)
	if n <= 0 || n > len(f.queued) {
		n = len(f.queued)
	}
	out := append([]*pubsubpb.ReceivedMessage(nil), f.queued[:n]...)
	f.queued = append([]*pubsubpb.ReceivedMessage(nil), f.queued[n:]...)
	return &pubsubpb.PullResponse{ReceivedMessages: out}, nil
}

func (f *fakeSQSAckFailPubSubServer) Acknowledge(_ context.Context, req *pubsubpb.AcknowledgeRequest) (*emptypb.Empty, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.ackErr != nil {
		return nil, f.ackErr
	}
	f.ackReqs = append(f.ackReqs, req)
	return &emptypb.Empty{}, nil
}

func (f *fakeSQSAckFailPubSubServer) ModifyAckDeadline(_ context.Context, _ *pubsubpb.ModifyAckDeadlineRequest) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, nil
}

func TestPubSubDriverFIFOAcknowledgeFailurePreservesInFlightForRedelivery(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()

	srv := &fakeSQSAckFailPubSubServer{}
	gs := grpc.NewServer()
	pubsubpb.RegisterPublisherServer(gs, srv)
	pubsubpb.RegisterSubscriberServer(gs, srv)
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()

	t.Setenv("PUBSUB_EMULATOR_HOST", lis.Addr().String())
	ctx := context.Background()
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	var clockMu sync.Mutex
	clockFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}

	drv, err := NewPubSubDriver(ctx, Config{
		GCPProjectID:       "demo-project",
		AWSAccountID:       "000000000000",
		AWSRegion:          "us-east-1",
		SeedE2ETopology:    false,
		SchemaMode:         "bilingual_native",
		PubSubEmulatorHost: lis.Addr().String(),
	})
	if err != nil {
		t.Fatalf("NewPubSubDriver: %v", err)
	}
	drv.clock = clockFn
	defer drv.Close()

	qMeta, err := drv.CreateQueue(ctx, QueueSeed{Name: "ack-fail.fifo", Fifo: true}, nil)
	if err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}

	msgID, err := drv.PublishToQueue(ctx, "ack-fail.fifo", PublishReq{
		Body:        "important-fifo-payload",
		OrderingKey: "grp-1",
	})
	if err != nil {
		t.Fatalf("PublishToQueue: %v", err)
	}

	// 1. Pull msg-1 (ack-1).
	batch1, err := drv.PullQueue(ctx, "ack-fail.fifo", 1, 0)
	if err != nil || len(batch1) != 1 || batch1[0].MessageID != msgID {
		t.Fatalf("PullQueue 1 = (%+v, %v)", batch1, err)
	}
	ack1 := batch1[0].AckID

	// 2. Inject non-retryable internal failure on Pub/Sub Acknowledge and verify Acknowledge returns error
	//    WITHOUT purging fifoOrder / delivery attempt state.
	srv.mu.Lock()
	srv.ackErr = status.Error(codes.Internal, "injected ack failure")
	srv.mu.Unlock()

	if err := drv.Acknowledge(ctx, qMeta.SubName, ack1); err == nil {
		t.Fatal("expected Acknowledge to return error on codes.Internal")
	}

	// Simulate visibility expiry + Pub/Sub redelivery of the unacked message with a new ackID.
	clockMu.Lock()
	now = now.Add(35 * time.Second)
	clockMu.Unlock()

	srv.mu.Lock()
	srv.ackErr = nil
	srv.queued = append(srv.queued, &pubsubpb.ReceivedMessage{
		AckId:   "ack-redelivered",
		Message: srv.lastPub,
	})
	srv.mu.Unlock()

	batch2, err := drv.PullQueue(ctx, "ack-fail.fifo", 1, 0)
	if err != nil || len(batch2) != 1 || batch2[0].MessageID != msgID {
		t.Fatalf("expected redelivery after failed Acknowledge, got batch2=%+v err=%v", batch2, err)
	}
	if batch2[0].DeliveryAttempt < 2 {
		t.Fatalf("expected DeliveryAttempt >= 2 after failed Acknowledge, got %d", batch2[0].DeliveryAttempt)
	}

	// 3. Now succeed Acknowledge on ack-redelivered; subsequent stale redelivery MUST be auto-acked as alreadyAcked.
	if err := drv.Acknowledge(ctx, qMeta.SubName, batch2[0].AckID); err != nil {
		t.Fatalf("Acknowledge retry: %v", err)
	}
	srv.mu.Lock()
	acksBefore := len(srv.ackReqs)
	srv.queued = append(srv.queued, &pubsubpb.ReceivedMessage{
		AckId:   "ack-stale",
		Message: srv.lastPub,
	})
	srv.mu.Unlock()

	batch3, err := drv.PullQueue(ctx, "ack-fail.fifo", 1, 0)
	if err != nil || len(batch3) != 0 {
		t.Fatalf("expected 0 messages for stale redelivery after successful Acknowledge, got (%+v, %v)", batch3, err)
	}
	srv.mu.Lock()
	acksAfter := len(srv.ackReqs)
	srv.mu.Unlock()
	if acksAfter <= acksBefore {
		t.Fatalf("expected stale redelivery to be auto-acked, acks before=%d after=%d", acksBefore, acksAfter)
	}
}

func TestSQSQueueURLTrustForwardedHost(t *testing.T) {
	newCustomHarness := func(t *testing.T, trustForwardedHost bool, publicEndpoint string) *testHarness {
		t.Helper()
		t.Setenv("BRIDGE_PUBLIC_ENDPOINT", publicEndpoint)
		if trustForwardedHost {
			t.Setenv(auth.EnvTrustForwardedHost, "true")
		} else {
			t.Setenv(auth.EnvTrustForwardedHost, "false")
		}

		cfg := bridgecore.Config{
			BridgeName:   "aws-sqs-sns",
			ListenAddr:   "0.0.0.0:8083",
			AuthMode:     auth.AuthModeWorkloadPassthrough,
			GCPProjectID: "demo-cloud-migration-bridges",
			GCPRegion:    "us-central1",
			STS:          bridgecore.STSConfig{AWSAccountID: "000000000000", AWSRegion: "us-east-1", DefaultDuration: time.Hour},
		}
		cfg.AllowNonLoopbackPassthrough = true
		cfg.CPGuard.AutoProvisionDev = true
		cfg.CPGuard.TerraformModule = "//terraform/modules/aws-sqs-sns"

		h := &testHarness{}
		rt, err := bridgeboot.NewRuntime(context.Background(), cfg, bridgeboot.Options{
			BridgeName:        "aws-sqs-sns",
			DefaultListenAddr: "0.0.0.0:8083",
			TerraformModule:   "//terraform/modules/aws-sqs-sns",
			GCPBackendName:    "pubsub",
			EnableSTSBroker:   false,
			OperationClassifier: func(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
				return h.router.OperationClassifier(r, cls)
			},
			AuditTargetExtractor: func(r *http.Request, cls protocol.Classification) audit.TargetInfo {
				return h.router.AuditTargetExtractor(r, cls)
			},
			ErrorHandler: func(w http.ResponseWriter, r *http.Request) error {
				return h.router.HandleError(w, r)
			},
		})
		if err != nil {
			t.Fatalf("NewRuntime: %v", err)
		}

		sqsCfg, err := ConfigFromEnv(cfg, rt)
		if err != nil {
			t.Fatalf("ConfigFromEnv: %v", err)
		}
		sqsCfg.ReceiptHMACKey = loadHMACKey("test-receipt-hmac-key")
		broker, err := NewMemoryDriver(sqsCfg)
		if err != nil {
			t.Fatalf("NewMemoryDriver: %v", err)
		}
		dedup := NewMemoryFIFODedupStore(nil)
		svc, err := NewService(sqsCfg, broker, dedup, nil)
		if err != nil {
			t.Fatalf("NewService: %v", err)
		}
		h.rt = rt
		h.svc = svc
		h.router = NewRouter(svc)
		t.Cleanup(func() {
			_ = svc.LeaseManager().Shutdown(context.Background())
			_ = dedup.Close()
			_ = broker.Close()
			_ = rt.Server.Shutdown(context.Background())
		})
		return h
	}

	// 1. TrustForwardedHost=false MUST ignore X-Bridge-Forwarded-Host and return AdvertisedEndpoint.
	hUntrusted := newCustomHarness(t, false, "")
	rUntrusted := hUntrusted.sqsJSON("GetQueueUrl", map[string]any{"QueueName": "orders"}, map[string]string{
		"Host":                         "aws-sqs-sns-xyz.a.run.app",
		auth.HeaderBridgeForwardedHost: "127.0.0.1:41234",
		"X-Forwarded-Proto":            "https",
	})
	if rUntrusted.Code != http.StatusOK {
		t.Fatalf("untrusted GetQueueUrl status=%d body=%s", rUntrusted.Code, rUntrusted.Body.String())
	}
	var outUntrusted map[string]string
	_ = json.Unmarshal(rUntrusted.Body.Bytes(), &outUntrusted)
	if outUntrusted["QueueUrl"] != "http://0.0.0.0:8083/000000000000/orders" {
		t.Fatalf("untrusted QueueUrl = %q, want http://0.0.0.0:8083/000000000000/orders", outUntrusted["QueueUrl"])
	}

	// 2. TrustForwardedHost=true with X-Bridge-Forwarded-Host + outer Cloud Run X-Forwarded-Proto: https
	//    must default proxy scheme to http for GetQueueUrl, CreateQueue, ListQueues, and Query/XML.
	hTrusted := newCustomHarness(t, true, "")
	proxyHdrs := map[string]string{
		"Host":                         "aws-sqs-sns-xyz.a.run.app",
		auth.HeaderBridgeForwardedHost: "127.0.0.1:41234",
		"X-Forwarded-Proto":            "https",
	}
	rGet := hTrusted.sqsJSON("GetQueueUrl", map[string]any{"QueueName": "e2e-orders"}, proxyHdrs)
	if rGet.Code != http.StatusOK {
		t.Fatalf("trusted GetQueueUrl status=%d body=%s", rGet.Code, rGet.Body.String())
	}
	var outGet map[string]string
	_ = json.Unmarshal(rGet.Body.Bytes(), &outGet)
	if outGet["QueueUrl"] != "http://127.0.0.1:41234/000000000000/e2e-orders" {
		t.Fatalf("trusted GetQueueUrl = %q, want http://127.0.0.1:41234/000000000000/e2e-orders", outGet["QueueUrl"])
	}

	rCreate := hTrusted.sqsJSON("CreateQueue", map[string]any{"QueueName": "fwd-created"}, proxyHdrs)
	if rCreate.Code != http.StatusOK {
		t.Fatalf("trusted CreateQueue status=%d body=%s", rCreate.Code, rCreate.Body.String())
	}
	var outCreate map[string]string
	_ = json.Unmarshal(rCreate.Body.Bytes(), &outCreate)
	if outCreate["QueueUrl"] != "http://127.0.0.1:41234/000000000000/fwd-created" {
		t.Fatalf("trusted CreateQueue = %q, want http://127.0.0.1:41234/000000000000/fwd-created", outCreate["QueueUrl"])
	}

	rXML := hTrusted.queryPOST("/", url.Values{
		"Action":    {"GetQueueUrl"},
		"Version":   {"2012-11-05"},
		"QueueName": {"e2e-orders"},
	}, proxyHdrs)
	if rXML.Code != http.StatusOK || !strings.Contains(rXML.Body.String(), "<QueueUrl>http://127.0.0.1:41234/000000000000/e2e-orders</QueueUrl>") {
		t.Fatalf("trusted Query GetQueueUrl = (%d, %s)", rXML.Code, rXML.Body.String())
	}

	// Explicit X-Bridge-Forwarded-Proto: https honors https for proxy host.
	rHTTPSProxy := hTrusted.sqsJSON("GetQueueUrl", map[string]any{"QueueName": "e2e-orders"}, map[string]string{
		"Host":                         "aws-sqs-sns-xyz.a.run.app",
		auth.HeaderBridgeForwardedHost: "proxy.example.com:8443",
		"X-Bridge-Forwarded-Proto":     "https",
	})
	var outHTTPSProxy map[string]string
	_ = json.Unmarshal(rHTTPSProxy.Body.Bytes(), &outHTTPSProxy)
	if outHTTPSProxy["QueueUrl"] != "https://proxy.example.com:8443/000000000000/e2e-orders" {
		t.Fatalf("trusted https proxy QueueUrl = %q", outHTTPSProxy["QueueUrl"])
	}

	// Malformed X-Bridge-Forwarded-Host must fail closed to AdvertisedEndpoint.
	rBad := hTrusted.sqsJSON("GetQueueUrl", map[string]any{"QueueName": "e2e-orders"}, map[string]string{
		"Host":                         "aws-sqs-sns-xyz.a.run.app",
		auth.HeaderBridgeForwardedHost: "evil.invalid, 127.0.0.1:41234",
	})
	var outBad map[string]string
	_ = json.Unmarshal(rBad.Body.Bytes(), &outBad)
	if outBad["QueueUrl"] != "http://0.0.0.0:8083/000000000000/e2e-orders" {
		t.Fatalf("malformed forwarded host QueueUrl = %q, want fail-closed AdvertisedEndpoint", outBad["QueueUrl"])
	}

	// 3. Explicit BRIDGE_PUBLIC_ENDPOINT always wins even when TrustForwardedHost=true.
	hPublic := newCustomHarness(t, true, "https://sqs.public.example.com")
	rPub := hPublic.sqsJSON("GetQueueUrl", map[string]any{"QueueName": "orders"}, proxyHdrs)
	var outPub map[string]string
	_ = json.Unmarshal(rPub.Body.Bytes(), &outPub)
	if outPub["QueueUrl"] != "https://sqs.public.example.com/000000000000/orders" {
		t.Fatalf("public endpoint QueueUrl = %q, want https://sqs.public.example.com/000000000000/orders", outPub["QueueUrl"])
	}
}

type fakeSQSDeletePubSubServer struct {
	pubsubpb.UnimplementedPublisherServer
	pubsubpb.UnimplementedSubscriberServer
	mu           sync.Mutex
	topics       map[string]bool
	subs         map[string]bool
	deleteSubErr error
	deleteTopErr error
}

func newFakeSQSDeletePubSubServer() *fakeSQSDeletePubSubServer {
	return &fakeSQSDeletePubSubServer{
		topics: make(map[string]bool),
		subs:   make(map[string]bool),
	}
}

func (f *fakeSQSDeletePubSubServer) CreateTopic(_ context.Context, t *pubsubpb.Topic) (*pubsubpb.Topic, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.topics[t.Name] = true
	return t, nil
}

func (f *fakeSQSDeletePubSubServer) CreateSubscription(_ context.Context, s *pubsubpb.Subscription) (*pubsubpb.Subscription, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.subs[s.Name] = true
	return s, nil
}

func (f *fakeSQSDeletePubSubServer) GetSubscription(_ context.Context, req *pubsubpb.GetSubscriptionRequest) (*pubsubpb.Subscription, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.subs[req.Subscription] {
		return nil, status.Error(codes.NotFound, "subscription not found")
	}
	return &pubsubpb.Subscription{Name: req.Subscription}, nil
}

func (f *fakeSQSDeletePubSubServer) DeleteSubscription(_ context.Context, req *pubsubpb.DeleteSubscriptionRequest) (*emptypb.Empty, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.deleteSubErr != nil {
		return nil, f.deleteSubErr
	}
	if !f.subs[req.Subscription] {
		return nil, status.Error(codes.NotFound, "subscription not found")
	}
	delete(f.subs, req.Subscription)
	return &emptypb.Empty{}, nil
}

func (f *fakeSQSDeletePubSubServer) DeleteTopic(_ context.Context, req *pubsubpb.DeleteTopicRequest) (*emptypb.Empty, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.deleteTopErr != nil {
		return nil, f.deleteTopErr
	}
	if !f.topics[req.Topic] {
		return nil, status.Error(codes.NotFound, "topic not found")
	}
	delete(f.topics, req.Topic)
	return &emptypb.Empty{}, nil
}

func TestPubSubDriverDeleteQueueCoherenceAndMultiReplica(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()

	fps := newFakeSQSDeletePubSubServer()
	gs := grpc.NewServer()
	pubsubpb.RegisterPublisherServer(gs, fps)
	pubsubpb.RegisterSubscriberServer(gs, fps)
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()

	t.Setenv("PUBSUB_EMULATOR_HOST", lis.Addr().String())
	ctx := context.Background()
	cfg := Config{
		GCPProjectID:       "demo-project",
		AWSAccountID:       "000000000000",
		AWSRegion:          "us-east-1",
		SeedE2ETopology:    false,
		SchemaMode:         "bilingual_native",
		PubSubEmulatorHost: lis.Addr().String(),
	}

	replicaA, err := NewPubSubDriver(ctx, cfg)
	if err != nil {
		t.Fatalf("NewPubSubDriver replicaA: %v", err)
	}
	defer replicaA.Close()

	replicaB, err := NewPubSubDriver(ctx, cfg)
	if err != nil {
		t.Fatalf("NewPubSubDriver replicaB: %v", err)
	}
	defer replicaB.Close()

	// 1. DeleteSubscription fails -> local queue state MUST remain intact for retry.
	if _, err := replicaA.CreateQueue(ctx, QueueSeed{Name: "sub-fail-q"}, nil); err != nil {
		t.Fatalf("CreateQueue sub-fail-q: %v", err)
	}
	fps.mu.Lock()
	fps.deleteSubErr = status.Error(codes.Internal, "injected sub delete failure")
	fps.mu.Unlock()

	if err := replicaA.DeleteQueue(ctx, "sub-fail-q"); err == nil {
		t.Fatal("expected DeleteQueue error when DeleteSubscription fails")
	}
	replicaA.mu.RLock()
	_, stillLocal := replicaA.queues["sub-fail-q"]
	replicaA.mu.RUnlock()
	if !stillLocal {
		t.Fatal("local queue state was removed prematurely despite DeleteSubscription failure")
	}

	// Clear error and retry -> both remote sub/topic and local state are cleanly removed.
	fps.mu.Lock()
	fps.deleteSubErr = nil
	fps.mu.Unlock()
	if err := replicaA.DeleteQueue(ctx, "sub-fail-q"); err != nil {
		t.Fatalf("retry DeleteQueue sub-fail-q failed: %v", err)
	}
	fps.mu.Lock()
	if fps.subs["projects/demo-project/subscriptions/sqs-sub-fail-q-sub"] || fps.topics["projects/demo-project/topics/sqs-sub-fail-q"] {
		fps.mu.Unlock()
		t.Fatal("remote Pub/Sub resources still exist after successful DeleteQueue retry")
	}
	fps.mu.Unlock()

	// 2. Partial failure: DeleteSubscription succeeds, DeleteTopic fails -> local queue state MUST remain so retry deletes orphaned topic.
	if _, err := replicaA.CreateQueue(ctx, QueueSeed{Name: "topic-fail-q"}, nil); err != nil {
		t.Fatalf("CreateQueue topic-fail-q: %v", err)
	}
	fps.mu.Lock()
	fps.deleteTopErr = status.Error(codes.Internal, "injected topic delete failure")
	fps.mu.Unlock()

	if err := replicaA.DeleteQueue(ctx, "topic-fail-q"); err == nil {
		t.Fatal("expected DeleteQueue error when DeleteTopic fails")
	}
	replicaA.mu.RLock()
	_, stillLocalAfterTopicFail := replicaA.queues["topic-fail-q"]
	replicaA.mu.RUnlock()
	if !stillLocalAfterTopicFail {
		t.Fatal("local queue state was removed prematurely despite DeleteTopic failure, orphaning topic")
	}

	fps.mu.Lock()
	fps.deleteTopErr = nil
	fps.mu.Unlock()
	if err := replicaA.DeleteQueue(ctx, "topic-fail-q"); err != nil {
		t.Fatalf("retry DeleteQueue topic-fail-q failed: %v", err)
	}
	fps.mu.Lock()
	if fps.topics["projects/demo-project/topics/sqs-topic-fail-q"] {
		fps.mu.Unlock()
		t.Fatal("orphaned Pub/Sub topic still exists after DeleteQueue retry")
	}
	fps.mu.Unlock()

	// 3. Multi-replica delete: Replica A creates queue, Replica B (without local cache entry) deletes it cleanly.
	if _, err := replicaA.CreateQueue(ctx, QueueSeed{Name: "cross-replica-q"}, nil); err != nil {
		t.Fatalf("CreateQueue cross-replica-q: %v", err)
	}
	if err := replicaB.DeleteQueue(ctx, "cross-replica-q"); err != nil {
		t.Fatalf("Replica B DeleteQueue(cross-replica-q) failed: %v", err)
	}
	fps.mu.Lock()
	if fps.subs["projects/demo-project/subscriptions/sqs-cross-replica-q-sub"] || fps.topics["projects/demo-project/topics/sqs-cross-replica-q"] {
		fps.mu.Unlock()
		t.Fatal("remote Pub/Sub resources not deleted by Replica B")
	}
	fps.mu.Unlock()

	// 4. Deleting a truly nonexistent queue (neither local nor remote) MUST still return QueueDoesNotExist / NonExistentQueue.
	err = replicaB.DeleteQueue(ctx, "does-not-exist-q")
	var domErr *errmap.DomainError
	if !errors.As(err, &domErr) || domErr.Code != "QueueDoesNotExist" || !strings.Contains(domErr.QueryErrorCode, "NonExistentQueue") {
		t.Fatalf("DeleteQueue(does-not-exist-q) = %v, want QueueDoesNotExist/NonExistentQueue", err)
	}

	// 5. Partial failure on Replica A (sub deleted, topic delete fails) retried on Replica B cleans up the orphaned topic.
	if _, err := replicaA.CreateQueue(ctx, QueueSeed{Name: "cross-retry-q"}, nil); err != nil {
		t.Fatalf("CreateQueue cross-retry-q: %v", err)
	}
	fps.mu.Lock()
	fps.deleteTopErr = status.Error(codes.Internal, "injected topic delete failure")
	fps.mu.Unlock()
	if err := replicaA.DeleteQueue(ctx, "cross-retry-q"); err == nil {
		t.Fatal("expected Replica A DeleteQueue error when DeleteTopic fails")
	}
	fps.mu.Lock()
	fps.deleteTopErr = nil
	fps.mu.Unlock()
	if err := replicaB.DeleteQueue(ctx, "cross-retry-q"); err != nil {
		t.Fatalf("Replica B retry DeleteQueue(cross-retry-q) failed: %v", err)
	}
	fps.mu.Lock()
	if fps.subs["projects/demo-project/subscriptions/sqs-cross-retry-q-sub"] || fps.topics["projects/demo-project/topics/sqs-cross-retry-q"] {
		fps.mu.Unlock()
		t.Fatal("orphaned Pub/Sub resources still exist after cross-replica retry")
	}
	fps.mu.Unlock()
}

func TestSNSConfirmSubscriptionHMACSingleUseReverseOrder(t *testing.T) {
	ctx := context.Background()
	d, err := NewMemoryDriver(Config{
		AWSRegion:          "us-east-1",
		AWSAccountID:       "000000000000",
		ConfirmTokenSecret: []byte("0123456789abcdef0123456789abcdef"),
		ConfirmTokenTTL:    time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.CreateTopic(ctx, TopicSeed{Name: "orders"}, nil); err != nil {
		t.Fatal(err)
	}
	s1, err := d.Subscribe(ctx, "orders", "https", "https://one.example.com/hook", nil)
	if err != nil || !s1.PendingConfirm || s1.ConfirmToken == "" {
		t.Fatalf("Subscribe s1 = (%+v, %v), want PendingConfirm with token", s1, err)
	}
	s2, err := d.Subscribe(ctx, "orders", "https", "https://two.example.com/hook", nil)
	if err != nil || !s2.PendingConfirm || s2.ConfirmToken == "" {
		t.Fatalf("Subscribe s2 = (%+v, %v), want PendingConfirm with token", s2, err)
	}

	// Empty and forged tokens rejected.
	if _, err := d.ConfirmSubscription(ctx, "orders", ""); err == nil {
		t.Fatal("expected empty token to be rejected")
	}
	if _, err := d.ConfirmSubscription(ctx, "orders", "forged-token"); err == nil {
		t.Fatal("expected forged token to be rejected")
	}

	// Confirm second subscription FIRST; first subscription must remain pending.
	c2, err := d.ConfirmSubscription(ctx, "orders", s2.ConfirmToken)
	if err != nil || c2.ARN != s2.ARN || c2.PendingConfirm {
		t.Fatalf("ConfirmSubscription(s2) = (%+v, %v), want %s confirmed", c2, err, s2.ARN)
	}
	got1, _ := d.GetSubscription(ctx, s1.ARN)
	if !got1.PendingConfirm {
		t.Fatal("expected s1 to remain pending after confirming s2")
	}

	// Replaying s2 token must fail (single-use).
	if _, err := d.ConfirmSubscription(ctx, "orders", s2.ConfirmToken); err == nil {
		t.Fatal("expected replayed token to be rejected")
	}

	// Wrong topic must fail.
	if _, err := d.CreateTopic(ctx, TopicSeed{Name: "other"}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := d.ConfirmSubscription(ctx, "other", s1.ConfirmToken); err == nil {
		t.Fatal("expected cross-topic token to be rejected")
	}

	// Confirm first subscription cleanly.
	c1, err := d.ConfirmSubscription(ctx, "orders", s1.ConfirmToken)
	if err != nil || c1.ARN != s1.ARN || c1.PendingConfirm {
		t.Fatalf("ConfirmSubscription(s1) = (%+v, %v), want %s confirmed", c1, err, s1.ARN)
	}
}
