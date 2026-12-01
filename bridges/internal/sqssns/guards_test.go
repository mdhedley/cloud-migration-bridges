package sqssns

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/semantics"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

func newSemanticsHarness(t *testing.T, semCfg semantics.Config) *testHarness {
	t.Helper()
	ctx := context.Background()

	cfg := bridgecore.Config{
		BridgeName:   "aws-sqs-sns",
		ListenAddr:   "127.0.0.1:0",
		AuthMode:     auth.AuthModeWorkloadPassthrough,
		GCPProjectID: "demo-cloud-migration-bridges",
		GCPRegion:    "us-central1",
		STS:          bridgecore.STSConfig{AWSAccountID: "000000000000", AWSRegion: "us-east-1", DefaultDuration: time.Hour},
		Semantics:    semCfg,
	}
	cfg.CPGuard.AutoProvisionDev = true
	cfg.CPGuard.AllowDestructiveDev = true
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

func scrapeSQSCounter(t *testing.T, m *telemetry.Metrics, name string, labels ...string) float64 {
	t.Helper()
	mfs, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, metric := range mf.GetMetric() {
			matched := true
			for i := 0; i+1 < len(labels); i += 2 {
				k, v := labels[i], labels[i+1]
				found := false
				for _, lp := range metric.GetLabel() {
					if lp.GetName() == k && lp.GetValue() == v {
						found = true
						break
					}
				}
				if !found {
					matched = false
					break
				}
			}
			if matched {
				return metric.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func TestSQSVisibilityExceedsMaxHeartbeatStrictAndRelaxed(t *testing.T) {
	const qURL = "http://127.0.0.1:8083/000000000000/orders"

	// 1. Strict mode with BRIDGE_MAX_LEASE_DURATION=1h (3600s).
	hStrict := newSemanticsHarness(t, semantics.Config{
		Mode:             semantics.ModeStrict,
		MaxLeaseDuration: time.Hour,
	})
	if r := hStrict.sqsJSON("SendMessage", map[string]any{"QueueUrl": qURL, "MessageBody": "msg-1"}); r.Code != http.StatusOK {
		t.Fatalf("SendMessage = %d %s", r.Code, r.Body.String())
	}
	// ReceiveMessage > 3600s rejected.
	rRecv := hStrict.sqsJSON("ReceiveMessage", map[string]any{"QueueUrl": qURL, "VisibilityTimeout": 3601})
	if rRecv.Code != http.StatusBadRequest || !strings.Contains(rRecv.Body.String(), "InvalidParameterValue") {
		t.Fatalf("strict ReceiveMessage >1h = (%d, %s)", rRecv.Code, rRecv.Body.String())
	}
	if got := rRecv.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeSemanticStrict) {
		t.Fatalf("strict ReceiveMessage origin = %q, want %q", got, errmap.OriginBridgeSemanticStrict)
	}

	// Valid ReceiveMessage to obtain a ReceiptHandle.
	rRecvOK := hStrict.sqsJSON("ReceiveMessage", map[string]any{"QueueUrl": qURL, "VisibilityTimeout": 30})
	if rRecvOK.Code != http.StatusOK {
		t.Fatalf("ReceiveMessage OK = %d %s", rRecvOK.Code, rRecvOK.Body.String())
	}
	var recvOut struct {
		Messages []struct {
			ReceiptHandle string `json:"ReceiptHandle"`
		} `json:"Messages"`
	}
	if err := json.Unmarshal(rRecvOK.Body.Bytes(), &recvOut); err != nil || len(recvOut.Messages) != 1 {
		t.Fatalf("unmarshal ReceiveMessage: %v %+v", err, recvOut)
	}
	rh := recvOut.Messages[0].ReceiptHandle

	// ChangeMessageVisibility & Batch > 3600s rejected strictly.
	rChg := hStrict.sqsJSON("ChangeMessageVisibility", map[string]any{
		"QueueUrl":          qURL,
		"ReceiptHandle":     rh,
		"VisibilityTimeout": 3601,
	})
	if rChg.Code != http.StatusBadRequest || !strings.Contains(rChg.Body.String(), "InvalidParameterValue") {
		t.Fatalf("strict ChangeMessageVisibility = (%d, %s)", rChg.Code, rChg.Body.String())
	}
	if got := rChg.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeSemanticStrict) {
		t.Fatalf("strict ChangeMessageVisibility origin = %q, want %q", got, errmap.OriginBridgeSemanticStrict)
	}

	rBatch := hStrict.sqsJSON("ChangeMessageVisibilityBatch", map[string]any{
		"QueueUrl": qURL,
		"Entries": []map[string]any{
			{"Id": "e1", "ReceiptHandle": rh, "VisibilityTimeout": 3601},
		},
	})
	if rBatch.Code != http.StatusBadRequest || !strings.Contains(rBatch.Body.String(), "InvalidParameterValue") {
		t.Fatalf("strict ChangeMessageVisibilityBatch = (%d, %s)", rBatch.Code, rBatch.Body.String())
	}
	if got := rBatch.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeSemanticStrict) {
		t.Fatalf("strict ChangeMessageVisibilityBatch origin = %q, want %q", got, errmap.OriginBridgeSemanticStrict)
	}

	for _, op := range []string{"ReceiveMessage", "ChangeMessageVisibility", "ChangeMessageVisibilityBatch"} {
		if got := scrapeSQSCounter(t, hStrict.rt.Telemetry.Metrics, telemetry.MetricSemanticRejectionsTotal,
			"source_op", op, "semantic_guard", semantics.GuardSQSVisibilityExceedsMaxHeartbeat, "mode", semantics.MetricModeStrictRejected); got != 1 {
			t.Fatalf("%s strict_rejected metric = %v, want 1", op, got)
		}
	}

	// 2. CPUIdle=true enforces 900s idle ceiling in strict mode.
	hIdle := newSemanticsHarness(t, semantics.Config{
		Mode:             semantics.ModeStrict,
		MaxLeaseDuration: 12 * time.Hour,
		CPUIdle:          true,
	})
	if r := hIdle.sqsJSON("ReceiveMessage", map[string]any{"QueueUrl": qURL, "VisibilityTimeout": 901}); r.Code != http.StatusBadRequest {
		t.Fatalf("CPUIdle ReceiveMessage 901 = %d, want 400", r.Code)
	} else if got := r.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeSemanticStrict) {
		t.Fatalf("CPUIdle ReceiveMessage 901 origin = %q, want %q", got, errmap.OriginBridgeSemanticStrict)
	}
	if r := hIdle.sqsJSON("ReceiveMessage", map[string]any{"QueueUrl": qURL, "VisibilityTimeout": 900}); r.Code != http.StatusOK {
		t.Fatalf("CPUIdle ReceiveMessage 900 = %d, want 200", r.Code)
	}

	// 3. Relaxed mode caps at ceiling (900s under CPUIdle=true) and increments relaxed_allowed + unmapped warning.
	hRelax := newSemanticsHarness(t, semantics.Config{
		Mode:             semantics.ModeStrict,
		AllowRelaxed:     []string{semantics.GuardSQSVisibilityExceedsMaxHeartbeat},
		MaxLeaseDuration: 1800 * time.Second,
		CPUIdle:          true,
	})
	if r := hRelax.sqsJSON("SendMessage", map[string]any{"QueueUrl": qURL, "MessageBody": "msg-relax"}); r.Code != http.StatusOK {
		t.Fatalf("SendMessage relax = %d", r.Code)
	}
	rRelaxRecv := hRelax.sqsJSON("ReceiveMessage", map[string]any{"QueueUrl": qURL, "VisibilityTimeout": 5000})
	if rRelaxRecv.Code != http.StatusOK {
		t.Fatalf("relaxed ReceiveMessage = %d %s", rRelaxRecv.Code, rRelaxRecv.Body.String())
	}
	var relaxOut struct {
		Messages []struct {
			ReceiptHandle string `json:"ReceiptHandle"`
		} `json:"Messages"`
	}
	if err := json.Unmarshal(rRelaxRecv.Body.Bytes(), &relaxOut); err != nil || len(relaxOut.Messages) != 1 {
		t.Fatalf("unmarshal relaxed ReceiveMessage: %v %+v", err, relaxOut)
	}
	rhRelax := relaxOut.Messages[0].ReceiptHandle

	// Verify active lease was capped at 900s (not 5000s).
	qMeta, _ := hRelax.svc.Broker().GetQueue(context.Background(), "orders")
	rp, err := hRelax.svc.receipts.Decode(rhRelax, qMeta.ShortID)
	if err != nil {
		t.Fatalf("Decode receipt: %v", err)
	}
	if leaseInfo, ok := hRelax.svc.LeaseManager().Get(rp.LeaseUUID); !ok || leaseInfo.ExpiresAt.Sub(leaseInfo.AcquiredAt) != 900*time.Second {
		t.Fatalf("expected capped lease duration 900s, got ok=%v dur=%v", ok, leaseInfo.ExpiresAt.Sub(leaseInfo.AcquiredAt))
	}

	if r := hRelax.sqsJSON("ChangeMessageVisibility", map[string]any{
		"QueueUrl":          qURL,
		"ReceiptHandle":     rhRelax,
		"VisibilityTimeout": 5000,
	}); r.Code != http.StatusOK {
		t.Fatalf("relaxed ChangeMessageVisibility = %d %s", r.Code, r.Body.String())
	}
	if r := hRelax.sqsJSON("ChangeMessageVisibilityBatch", map[string]any{
		"QueueUrl": qURL,
		"Entries": []map[string]any{
			{"Id": "e1", "ReceiptHandle": rhRelax, "VisibilityTimeout": 5000},
		},
	}); r.Code != http.StatusOK {
		t.Fatalf("relaxed ChangeMessageVisibilityBatch = %d %s", r.Code, r.Body.String())
	}

	for _, op := range []string{"ReceiveMessage", "ChangeMessageVisibility", "ChangeMessageVisibilityBatch"} {
		if got := scrapeSQSCounter(t, hRelax.rt.Telemetry.Metrics, telemetry.MetricSemanticRejectionsTotal,
			"source_op", op, "semantic_guard", semantics.GuardSQSVisibilityExceedsMaxHeartbeat, "mode", semantics.MetricModeRelaxedAllowed); got != 1 {
			t.Fatalf("%s relaxed_allowed metric = %v, want 1", op, got)
		}
	}
	if got := scrapeSQSCounter(t, hRelax.rt.Telemetry.Metrics, telemetry.MetricUnmappedFeatureWarningsTotal,
		"feature", semantics.GuardSQSVisibilityExceedsMaxHeartbeat); got != 3 {
		t.Fatalf("relaxed unmapped_feature_warnings_total = %v, want 3", got)
	}
}
