package history

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

func testAccounts(n int) []string {
	out := make([]string, n)
	for i := 0; i < n; i++ {
		out[i] = fmt.Sprintf("acct-%02d", i)
	}
	return out
}

func boolPtr(b bool) *bool { return &b }

func TestNoSQLHistory_ValidPasses(t *testing.T) {
	accounts := testAccounts(20)
	h := NewNoSQLHistory(accounts, 1000)
	t0 := time.Now().UTC()

	// Valid snapshot before mutations.
	bal0 := make(map[string]int64, 20)
	ver0 := make(map[string]int64, 20)
	for _, a := range accounts {
		bal0[a] = 1000
		ver0[a] = 1
	}
	h.RecordSnapshot(SnapshotRecord{
		Source:    "TransactGetItems",
		Balances:  bal0,
		Versions:  ver0,
		StartedAt: t0,
		EndedAt:   t0.Add(time.Millisecond),
	})

	// Committed transfer acct-00 -> acct-01 of 50.
	h.RecordTransfer(TransferRecord{
		WorkerID:  1,
		From:      "acct-00",
		To:        "acct-01",
		Delta:     50,
		Committed: true,
		StartedAt: t0.Add(2 * time.Millisecond),
		EndedAt:   t0.Add(3 * time.Millisecond),
	})

	// Valid insufficient-balance cancellation with I-4 positional fidelity.
	h.RecordTransfer(TransferRecord{
		WorkerID:            2,
		From:                "acct-02",
		To:                  "acct-03",
		Delta:               1500,
		Canceled:            true,
		TxItemsLen:          2,
		CancellationReasons: []string{"ConditionalCheckFailed", "None"},
		InsufficientBalance: boolPtr(true),
		StartedAt:           t0.Add(4 * time.Millisecond),
		EndedAt:             t0.Add(5 * time.Millisecond),
	})

	// Contending CAS on (acct-00, version=2): 1 winner, 1 loser.
	h.RecordCAS(CASRecord{
		WorkerID:      1,
		Account:       "acct-00",
		TargetVersion: 2,
		NextVersion:   3,
		Committed:     true,
	})
	h.RecordCAS(CASRecord{
		WorkerID:      2,
		Account:       "acct-00",
		TargetVersion: 2,
		Conflict:      true,
	})

	// Valid final state reflecting committed mutations.
	balFinal := make(map[string]int64, 20)
	verFinal := make(map[string]int64, 20)
	for _, a := range accounts {
		balFinal[a] = 1000
		verFinal[a] = 1
	}
	balFinal["acct-00"] = 950
	verFinal["acct-00"] = 3 // 1 + 1 transfer + 1 CAS
	balFinal["acct-01"] = 1050
	verFinal["acct-01"] = 2 // 1 + 1 transfer

	h.RecordSnapshot(SnapshotRecord{
		Source:    "TransactGetItems",
		Balances:  balFinal,
		Versions:  verFinal,
		StartedAt: t0.Add(6 * time.Millisecond),
		EndedAt:   t0.Add(7 * time.Millisecond),
	})
	h.SetFinalState(balFinal, verFinal)

	if err := h.Verify(); err != nil {
		t.Fatalf("expected valid NoSQL history to pass, got: %v", err)
	}
}

func TestNoSQLHistory_ViolationsFail(t *testing.T) {
	accounts := testAccounts(20)
	baseBalances := func() map[string]int64 {
		m := make(map[string]int64, 20)
		for _, a := range accounts {
			m[a] = 1000
		}
		return m
	}
	baseVersions := func() map[string]int64 {
		m := make(map[string]int64, 20)
		for _, a := range accounts {
			m[a] = 1
		}
		return m
	}

	t.Run("I-1_mass_violation_in_snapshot", func(t *testing.T) {
		h := NewNoSQLHistory(accounts, 1000)
		snapBal := baseBalances()
		snapBal["acct-00"] = 950 // half-applied transfer lost 50
		h.RecordSnapshot(SnapshotRecord{Source: "snap", Balances: snapBal, Versions: baseVersions()})
		h.SetFinalState(baseBalances(), baseVersions())
		err := h.Verify()
		if err == nil || !strings.Contains(err.Error(), "I-1") {
			t.Fatalf("expected I-1 mass violation error, got: %v", err)
		}
	})

	t.Run("I-1_lost_committed_update_in_final_state", func(t *testing.T) {
		h := NewNoSQLHistory(accounts, 1000)
		h.RecordTransfer(TransferRecord{From: "acct-00", To: "acct-01", Delta: 25, Committed: true})
		// Final state still has 1000/1000 (sum=20000, but committed update was lost!).
		h.SetFinalState(baseBalances(), baseVersions())
		err := h.Verify()
		if err == nil || !strings.Contains(err.Error(), "I-1") {
			t.Fatalf("expected I-1 lost update error, got: %v", err)
		}
	})

	t.Run("I-2_negative_balance", func(t *testing.T) {
		h := NewNoSQLHistory(accounts, 1000)
		snapBal := baseBalances()
		snapBal["acct-00"] = -10
		snapBal["acct-01"] = 2010
		h.RecordSnapshot(SnapshotRecord{Source: "snap", Balances: snapBal, Versions: baseVersions()})
		h.SetFinalState(baseBalances(), baseVersions())
		err := h.Verify()
		if err == nil || !strings.Contains(err.Error(), "I-2") {
			t.Fatalf("expected I-2 negative balance error, got: %v", err)
		}
	})

	t.Run("I-3_duplicate_CAS_winner_version", func(t *testing.T) {
		h := NewNoSQLHistory(accounts, 1000)
		h.RecordCAS(CASRecord{WorkerID: 1, Account: "acct-00", TargetVersion: 1, NextVersion: 2, Committed: true})
		h.RecordCAS(CASRecord{WorkerID: 2, Account: "acct-00", TargetVersion: 1, NextVersion: 2, Committed: true})
		v := baseVersions()
		v["acct-00"] = 3
		h.SetFinalState(baseBalances(), v)
		err := h.Verify()
		if err == nil || !strings.Contains(err.Error(), "I-3") {
			t.Fatalf("expected I-3 duplicate CAS winner error, got: %v", err)
		}
	})

	t.Run("I-3_duplicate_CAS_winner_etag", func(t *testing.T) {
		h := NewNoSQLHistory(accounts, 1000)
		h.RecordCAS(CASRecord{WorkerID: 1, Account: "acct-00", TargetETag: `"12345"`, Committed: true})
		h.RecordCAS(CASRecord{WorkerID: 2, Account: "acct-00", TargetETag: `"12345"`, Committed: true})
		v := baseVersions()
		v["acct-00"] = 3
		h.SetFinalState(baseBalances(), v)
		err := h.Verify()
		if err == nil || !strings.Contains(err.Error(), "I-3") {
			t.Fatalf("expected I-3 duplicate ETag CAS winner error, got: %v", err)
		}
	})

	t.Run("I-3_version_regression_across_snapshots", func(t *testing.T) {
		h := NewNoSQLHistory(accounts, 1000)
		t0 := time.Now().UTC()
		v1 := baseVersions()
		v1["acct-00"] = 3
		v2 := baseVersions()
		v2["acct-00"] = 2
		h.RecordSnapshot(SnapshotRecord{Source: "s1", Balances: baseBalances(), Versions: v1, StartedAt: t0, EndedAt: t0.Add(time.Millisecond)})
		h.RecordSnapshot(SnapshotRecord{Source: "s2", Balances: baseBalances(), Versions: v2, StartedAt: t0.Add(2 * time.Millisecond), EndedAt: t0.Add(3 * time.Millisecond)})
		h.SetFinalState(baseBalances(), baseVersions())
		err := h.Verify()
		if err == nil || !strings.Contains(err.Error(), "I-3") {
			t.Fatalf("expected I-3 version regression error, got: %v", err)
		}
	})

	t.Run("I-4_cancellation_reasons_length_mismatch", func(t *testing.T) {
		h := NewNoSQLHistory(accounts, 1000)
		h.RecordTransfer(TransferRecord{
			From:                "acct-00",
			To:                  "acct-01",
			Delta:               10,
			Canceled:            true,
			TxItemsLen:          2,
			CancellationReasons: []string{"ConditionalCheckFailed"},
			InsufficientBalance: boolPtr(true),
		})
		h.SetFinalState(baseBalances(), baseVersions())
		err := h.Verify()
		if err == nil || !strings.Contains(err.Error(), "I-4") {
			t.Fatalf("expected I-4 length mismatch error, got: %v", err)
		}
	})

	t.Run("I-4_cancellation_reason_wrong_index_or_false_positive", func(t *testing.T) {
		h := NewNoSQLHistory(accounts, 1000)
		h.RecordTransfer(TransferRecord{
			From:                "acct-00",
			To:                  "acct-01",
			Delta:               10,
			Canceled:            true,
			TxItemsLen:          2,
			CancellationReasons: []string{"None", "ConditionalCheckFailed"},
			InsufficientBalance: boolPtr(true),
		})
		h.SetFinalState(baseBalances(), baseVersions())
		err := h.Verify()
		if err == nil || !strings.Contains(err.Error(), "I-4") {
			t.Fatalf("expected I-4 positional error, got: %v", err)
		}
	})

	t.Run("I-4_non_none_reason_at_index_1", func(t *testing.T) {
		h := NewNoSQLHistory(accounts, 1000)
		h.RecordTransfer(TransferRecord{
			From:                "acct-00",
			To:                  "acct-01",
			Delta:               10,
			Canceled:            true,
			TxItemsLen:          2,
			CancellationReasons: []string{"ConditionalCheckFailed", "BOGUS_CODE"},
			InsufficientBalance: boolPtr(true),
		})
		h.SetFinalState(baseBalances(), baseVersions())
		err := h.Verify()
		if err == nil || !strings.Contains(err.Error(), "I-4") {
			t.Fatalf("expected I-4 non-None reason error, got: %v", err)
		}
	})
}

func TestMessagingHistory_ValidPasses(t *testing.T) {
	groups := []string{"g-0", "g-1"}
	poisons := []string{"p-0", "p-1"}
	h := NewMessagingHistory(groups, 3, poisons)
	t0 := time.Now().UTC()

	for _, g := range groups {
		for s := 1; s <= 3; s++ {
			id := fmt.Sprintf("%s-%d", g, s)
			h.RecordPublished(g, s, id, false)
			delAt := t0.Add(time.Duration(s*10) * time.Millisecond)
			h.RecordDelivered(g, s, id, 1, delAt)
			if s == 2 {
				// Simulate a crash/redelivery of seq=2 before commit: allowed by M-2!
				h.RecordDelivered(g, s, id, 2, delAt.Add(2*time.Millisecond))
			}
			ackStart := delAt.Add(4 * time.Millisecond)
			ackEnd := delAt.Add(6 * time.Millisecond)
			h.RecordCommitted(g, s, id, ackStart, ackEnd)
		}
	}
	for _, pid := range poisons {
		h.RecordPublished("", 0, pid, true)
		h.RecordDLQ(pid, t0.Add(100*time.Millisecond))
	}
	h.RecordLeaseMetric("aws-sqs-sns", 2, 100*time.Millisecond)
	h.RecordLeaseMetric("aws-sqs-sns", 0, 500*time.Millisecond)
	h.RecordRenewalFaultResult(RenewalFaultResult{Streak2Survived: true, Streak3Evicted: true})

	if err := h.Verify(); err != nil {
		t.Fatalf("expected valid messaging history to pass, got: %v", err)
	}
}

func TestMessagingHistory_ViolationsFail(t *testing.T) {
	groups := []string{"g-0"}
	poisons := []string{"p-0"}
	t0 := time.Now().UTC()

	t.Run("M-1_missing_normal_message", func(t *testing.T) {
		h := NewMessagingHistory(groups, 2, poisons)
		h.RecordDelivered("g-0", 1, "g-0-1", 1, t0)
		h.RecordCommitted("g-0", 1, "g-0-1", t0.Add(time.Millisecond), t0.Add(2*time.Millisecond))
		h.RecordDLQ("p-0", t0)
		h.RecordLeaseMetric("aws-sqs-sns", 0, time.Second)
		err := h.Verify()
		if err == nil || !strings.Contains(err.Error(), "M-1") {
			t.Fatalf("expected M-1 missing normal message error, got: %v", err)
		}
	})

	t.Run("M-1_duplicate_poison_in_DLQ", func(t *testing.T) {
		h := NewMessagingHistory(groups, 1, poisons)
		h.RecordDelivered("g-0", 1, "g-0-1", 1, t0)
		h.RecordCommitted("g-0", 1, "g-0-1", t0.Add(time.Millisecond), t0.Add(2*time.Millisecond))
		h.RecordDLQ("p-0", t0)
		h.RecordDLQ("p-0", t0.Add(time.Millisecond))
		h.RecordLeaseMetric("aws-sqs-sns", 0, time.Second)
		err := h.Verify()
		if err == nil || !strings.Contains(err.Error(), "M-1") {
			t.Fatalf("expected M-1 duplicate DLQ error, got: %v", err)
		}
	})

	t.Run("M-2_out_of_order_delivery_while_prior_uncommitted", func(t *testing.T) {
		h := NewMessagingHistory(groups, 2, poisons)
		// seq=2 delivered BEFORE seq=1 ack even started!
		h.RecordDelivered("g-0", 1, "g-0-1", 1, t0)
		h.RecordDelivered("g-0", 2, "g-0-2", 1, t0.Add(2*time.Millisecond))
		h.RecordCommitted("g-0", 1, "g-0-1", t0.Add(5*time.Millisecond), t0.Add(6*time.Millisecond))
		h.RecordCommitted("g-0", 2, "g-0-2", t0.Add(7*time.Millisecond), t0.Add(8*time.Millisecond))
		h.RecordDLQ("p-0", t0)
		h.RecordLeaseMetric("aws-sqs-sns", 0, time.Second)
		err := h.Verify()
		if err == nil || !strings.Contains(err.Error(), "M-2") {
			t.Fatalf("expected M-2 FIFO violation error, got: %v", err)
		}
	})

	t.Run("M-3_zombie_lease_never_zero", func(t *testing.T) {
		h := NewMessagingHistory(groups, 1, poisons)
		h.RecordDelivered("g-0", 1, "g-0-1", 1, t0)
		h.RecordCommitted("g-0", 1, "g-0-1", t0.Add(time.Millisecond), t0.Add(2*time.Millisecond))
		h.RecordDLQ("p-0", t0)
		h.RecordLeaseMetric("aws-sqs-sns", 1, 500*time.Millisecond)
		h.RecordLeaseMetric("aws-sqs-sns", 1, 3500*time.Millisecond)
		err := h.Verify()
		if err == nil || !strings.Contains(err.Error(), "M-3") {
			t.Fatalf("expected M-3 zombie lease error, got: %v", err)
		}
	})

	t.Run("M-3_zero_only_after_3s_window", func(t *testing.T) {
		h := NewMessagingHistory(groups, 1, poisons)
		h.RecordDelivered("g-0", 1, "g-0-1", 1, t0)
		h.RecordCommitted("g-0", 1, "g-0-1", t0.Add(time.Millisecond), t0.Add(2*time.Millisecond))
		h.RecordDLQ("p-0", t0)
		h.RecordLeaseMetric("aws-sqs-sns", 1, 2500*time.Millisecond)
		h.RecordLeaseMetric("aws-sqs-sns", 0, 3500*time.Millisecond)
		err := h.Verify()
		if err == nil || !strings.Contains(err.Error(), "M-3") {
			t.Fatalf("expected M-3 >3s drain window error, got: %v", err)
		}
	})

	t.Run("M-2_late_redelivery_of_earlier_seq_after_later_seq_delivered", func(t *testing.T) {
		h := NewMessagingHistory(groups, 2, poisons)
		h.RecordDelivered("g-0", 1, "g-0-1", 1, t0)
		h.RecordCommitted("g-0", 1, "g-0-1", t0.Add(time.Millisecond), t0.Add(2*time.Millisecond))
		h.RecordDelivered("g-0", 2, "g-0-2", 1, t0.Add(4*time.Millisecond))
		h.RecordCommitted("g-0", 2, "g-0-2", t0.Add(5*time.Millisecond), t0.Add(6*time.Millisecond))
		// Late out-of-order redelivery of seq=1 after seq=2 already delivered.
		h.RecordDelivered("g-0", 1, "g-0-1", 2, t0.Add(10*time.Millisecond))
		h.RecordDLQ("p-0", t0)
		h.RecordLeaseMetric("aws-sqs-sns", 0, time.Second)
		err := h.Verify()
		if err == nil || !strings.Contains(err.Error(), "M-2") {
			t.Fatalf("expected M-2 late redelivery regression error, got: %v", err)
		}
	})

	t.Run("M-3_early_zero_then_spike_past_drain_window", func(t *testing.T) {
		h := NewMessagingHistory(groups, 1, poisons)
		h.RecordDelivered("g-0", 1, "g-0-1", 1, t0)
		h.RecordCommitted("g-0", 1, "g-0-1", t0.Add(time.Millisecond), t0.Add(2*time.Millisecond))
		h.RecordDLQ("p-0", t0)
		h.RecordLeaseMetric("aws-sqs-sns", 0, 100*time.Millisecond)
		h.RecordLeaseMetric("aws-sqs-sns", 3, 2900*time.Millisecond)
		h.RecordLeaseMetric("aws-sqs-sns", 0, 10*time.Second)
		err := h.Verify()
		if err == nil || !strings.Contains(err.Error(), "M-3") {
			t.Fatalf("expected M-3 early-zero-then-spike error, got: %v", err)
		}
	})

	t.Run("M-3_early_zero_then_spike_within_window", func(t *testing.T) {
		h := NewMessagingHistory(groups, 1, poisons)
		h.RecordDelivered("g-0", 1, "g-0-1", 1, t0)
		h.RecordCommitted("g-0", 1, "g-0-1", t0.Add(time.Millisecond), t0.Add(2*time.Millisecond))
		h.RecordDLQ("p-0", t0)
		h.RecordLeaseMetric("aws-sqs-sns", 0, 100*time.Millisecond)
		h.RecordLeaseMetric("aws-sqs-sns", 1, 1500*time.Millisecond)
		h.RecordLeaseMetric("aws-sqs-sns", 0, 2000*time.Millisecond)
		err := h.Verify()
		if err == nil || !strings.Contains(err.Error(), "M-3") {
			t.Fatalf("expected M-3 spike-after-drain error, got: %v", err)
		}
	})
}

func TestHistoryConcurrencyRaceClean(t *testing.T) {
	accounts := testAccounts(20)
	nh := NewNoSQLHistory(accounts, 1000)
	mh := NewMessagingHistory([]string{"g-0", "g-1"}, 10, []string{"p-0"})

	var wg sync.WaitGroup
	for w := 0; w < 20; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			now := time.Now().UTC()
			nh.RecordTransfer(TransferRecord{WorkerID: id, From: "acct-00", To: "acct-01", Delta: 1, Committed: true, StartedAt: now, EndedAt: now})
			nh.RecordCAS(CASRecord{WorkerID: id, Account: "acct-02", TargetVersion: int64(id + 1), NextVersion: int64(id + 2), Committed: true})
			mh.RecordDelivered("g-0", 1, "g-0-1", 1, now)
			mh.RecordLeaseMetric("aws-sqs-sns", 0, time.Millisecond)
		}(w)
	}
	wg.Wait()
	ct, _, cc, _, _ := nh.Stats()
	if ct != 20 || cc != 20 {
		t.Fatalf("unexpected stats ct=%d cc=%d", ct, cc)
	}
}

func TestParsePrometheusGauge(t *testing.T) {
	raw := `# HELP gcp_bridge_active_leases Current number of active leases.
# TYPE gcp_bridge_active_leases gauge
gcp_bridge_active_leases{bridge="aws-sqs-sns"} 3
gcp_bridge_active_leases{bridge="azure-servicebus-queues"} 0
`
	v1, ok1 := ParsePrometheusGauge(raw, "gcp_bridge_active_leases", "aws-sqs-sns")
	if !ok1 || v1 != 3 {
		t.Fatalf("got (%v, %v), want (3, true)", v1, ok1)
	}
	v2, ok2 := ParsePrometheusGauge(raw, "gcp_bridge_active_leases", "azure-servicebus-queues")
	if !ok2 || v2 != 0 {
		t.Fatalf("got (%v, %v), want (0, true)", v2, ok2)
	}
}
