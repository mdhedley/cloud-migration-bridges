package sbcore

import (
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/batchcodec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
)

func TestSQLFilterMatchingAndEdgeCases(t *testing.T) {
	msg := Message{
		MessageID:   "msg-42",
		ContentType: "application/json",
		Properties: BrokerProperties{
			Label:         "OrderCreated",
			Subject:       "OrderCreated",
			CorrelationId: "corr-99",
			SessionId:     "sess-1",
			To:            "dest-q",
			ReplyTo:       "reply-q",
		},
		AppProperties: map[string]any{
			"region": "eu",
			"total":  750.0,
			"count":  int64(5),
			"name":   "O'Neil",
			"rate":   "100%_ok",
			"tag":    "café",
			"nullv":  nil,
		},
		Attributes: map[string]string{
			"fallback_attr": "present",
		},
	}

	cases := []struct {
		name string
		rule RuleMeta
		want bool
	}{
		{"empty_true_filter", RuleMeta{FilterType: RuleFilterTrue}, true},
		{"false_filter", RuleMeta{FilterType: RuleFilterFalse, SqlFilter: "1=1"}, false},
		{"1_eq_1", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "1=1"}, true},
		{"1_eq_0", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "1=0"}, false},
		{"true_kw", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "TRUE"}, true},
		{"false_kw", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "FALSE"}, false},
		{"paren_1_eq_1", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "((1=1))"}, true},
		{"sys_subject", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "sys.Subject = 'OrderCreated'"}, true},
		{"sys_label", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "sys.Label = 'OrderCreated'"}, true},
		{"sys_msgid", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "sys.MessageId = 'msg-42'"}, true},
		{"sys_corrid", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "sys.CorrelationId = 'corr-99'"}, true},
		{"sys_session", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "sys.SessionId = 'sess-1'"}, true},
		{"sys_to", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "sys.To = 'dest-q'"}, true},
		{"sys_replyto", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "sys.ReplyTo = 'reply-q'"}, true},
		{"sys_ct", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "sys.ContentType = 'application/json'"}, true},
		{"user_prefix", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "user.region = 'eu'"}, true},
		{"attr_fallback", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "fallback_attr = 'present'"}, true},
		{"numeric_cmp_ge", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "total >= 500 AND count > 4"}, true},
		{"numeric_cmp_lt", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "total < 500"}, false},
		{"numeric_cmp_ne", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "count <> 6 AND count != 7"}, true},
		{"string_cmp_le", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "region <= 'eu'"}, true},
		{"in_match", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "region IN ('us', 'eu')"}, true},
		{"in_miss", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "region IN ('us', 'apac')"}, false},
		{"not_in_match", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "region NOT IN ('us', 'apac')"}, true},
		{"not_in_miss", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "region NOT IN ('us', 'eu')"}, false},
		{"not_in_missing_prop", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "missing NOT IN ('a')"}, false},
		{"is_not_null_present", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "region IS NOT NULL"}, true},
		{"is_not_null_nil", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "nullv IS NOT NULL"}, false},
		{"is_null_nil", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "nullv IS NULL"}, true},
		{"is_null_missing", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "missing IS NULL"}, true},
		{"or_branch", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "region = 'us' OR total >= 750"}, true},
		{"not_expr", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "NOT (region = 'us')"}, true},
		{"escaped_single_quote", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "name = 'O''Neil'"}, true},
		{"like_escape_match", RuleMeta{FilterType: RuleFilterSql, SqlFilter: `rate LIKE '100\%\_ok' ESCAPE '\'`}, true},
		{"not_like_escape", RuleMeta{FilterType: RuleFilterSql, SqlFilter: `rate NOT LIKE '200\%' ESCAPE '\'`}, true},
		{"like_unicode_underscore", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "tag LIKE 'caf_'"}, true},
		{"like_unicode_underscore_miss", RuleMeta{FilterType: RuleFilterSql, SqlFilter: "tag LIKE 'caf__'"}, false},
		{"invalid_escape_len", RuleMeta{FilterType: RuleFilterSql, SqlFilter: `rate LIKE '100%' ESCAPE 'ab'`}, false},
		{"trailing_escape", RuleMeta{FilterType: RuleFilterSql, SqlFilter: `rate LIKE '100\' ESCAPE '\'`}, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := MatchesRule(tc.rule, msg); got != tc.want {
				t.Fatalf("MatchesRule(%+v) = %v, want %v", tc.rule, got, tc.want)
			}
		})
	}

	// LIKE escape negative check (escaped %/_ must not act as wildcards).
	if EvalSQLFilter(`rate LIKE '100\%\_ok' ESCAPE '\'`, Message{AppProperties: map[string]any{"rate": "100xxok"}}) {
		t.Fatal("escaped % and _ must not act as wildcards")
	}
}

func TestLikeAdversarialLinearPerformance(t *testing.T) {
	longA := strings.Repeat("a", 100)
	cases := []struct {
		name    string
		pattern string
		want    bool
	}{
		{"25_consecutive_pct_mismatch", strings.Repeat("%", 25) + "X", false},
		{"25_interleaved_pct_mismatch", strings.Repeat("%a", 25) + "%X", false},
		{"25_interleaved_pct_match", strings.Repeat("%a", 25) + "%", true},
		{"50_underscores_pct_mismatch", strings.Repeat("_", 50) + "%X", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			msg := Message{Properties: BrokerProperties{Subject: longA}}
			start := time.Now()
			got := EvalSQLFilter("sys.Subject LIKE '"+tc.pattern+"'", msg)
			elapsed := time.Since(start)
			if got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
			if elapsed > 50*time.Millisecond {
				t.Fatalf("took %v, expected < 50ms", elapsed)
			}
		})
	}
}

func TestApplyRuleActionSetAndRemove(t *testing.T) {
	orig := Message{
		AppProperties: map[string]any{
			"score": int64(10),
			"temp":  "dropme",
		},
		Attributes: map[string]string{
			"temp": "dropme",
		},
	}

	updated, err := ApplyRuleAction(
		`SET tier = 'gold'; SET score = score + 5; SET bonus = score - 3; SET flag = TRUE; SET cleared = NULL; SET sys.Label = 'O''Neil'; SET sys.CorrelationId = 'c-1'; REMOVE temp`,
		orig,
	)
	if err != nil {
		t.Fatalf("ApplyRuleAction: %v", err)
	}
	if updated.AppProperties["tier"] != "gold" {
		t.Fatalf("tier = %v, want gold", updated.AppProperties["tier"])
	}
	if updated.AppProperties["score"] != int64(15) {
		t.Fatalf("score = %#v, want int64(15)", updated.AppProperties["score"])
	}
	if updated.AppProperties["bonus"] != int64(12) {
		t.Fatalf("bonus = %#v, want int64(12)", updated.AppProperties["bonus"])
	}
	if updated.AppProperties["flag"] != true || updated.AppProperties["cleared"] != nil {
		t.Fatalf("unexpected flag/cleared: %+v", updated.AppProperties)
	}
	if updated.Properties.Label != "O'Neil" || updated.Properties.Subject != "O'Neil" || updated.Properties.CorrelationId != "c-1" {
		t.Fatalf("unexpected properties: %+v", updated.Properties)
	}
	if _, ok := updated.AppProperties["temp"]; ok {
		t.Fatal("expected REMOVE temp to delete from AppProperties")
	}
	if _, ok := updated.Attributes["temp"]; ok {
		t.Fatal("expected REMOVE temp to delete from Attributes")
	}
	// Original message must not be mutated.
	if orig.AppProperties["score"] != int64(10) || orig.AppProperties["temp"] != "dropme" {
		t.Fatalf("original message mutated: %+v", orig)
	}

	// Error paths.
	for _, bad := range []string{
		"REMOVE",
		"SET = 1",
		"SET x = ",
		"SET x = 'a' - 'b'",
		"UPSERT x = 1",
	} {
		if _, err := ApplySQLRuleAction(bad, orig); err == nil {
			t.Fatalf("expected error for invalid action %q", bad)
		}
	}
}

func TestCorrelationAndPubSubCompilation(t *testing.T) {
	cf := &CorrelationFilter{
		Subject:       "OrderCreated",
		CorrelationId: "c-1",
		MessageId:     "m-1",
		ContentType:   "application/json",
		ReplyTo:       "r-1",
		To:            "t-1",
		Properties: map[string]any{
			"region": "eu",
		},
	}
	compiled := CompileCorrelationFilter(cf)
	want := `attributes._sb_subject = "OrderCreated" AND attributes."correlation-id" = "c-1" AND attributes._sb_id = "m-1" AND attributes."content-type" = "application/json" AND attributes._sb_reply_to = "r-1" AND attributes._sb_to = "t-1" AND attributes.region = "eu"`
	if compiled != want {
		t.Fatalf("CompileCorrelationFilter = %q, want %q", compiled, want)
	}

	msg := Message{
		MessageID:   "m-1",
		ContentType: "application/json",
		Properties: BrokerProperties{
			Label:         "OrderCreated",
			CorrelationId: "c-1",
			ReplyTo:       "r-1",
			To:            "t-1",
			SessionId:     "s-1",
		},
		AppProperties: map[string]any{"region": "eu"},
	}
	if !MatchesRule(RuleMeta{FilterType: RuleFilterCorrelation, Correlation: cf}, msg) {
		t.Fatal("expected CorrelationFilter match")
	}
	cf.SessionId = "s-2"
	if MatchesRule(RuleMeta{FilterType: RuleFilterCorrelation, Correlation: cf}, msg) {
		t.Fatal("expected CorrelationFilter mismatch on SessionId")
	}

	// Unsafe ident / >256 bytes returns "".
	if got := CompileCorrelationFilter(&CorrelationFilter{Properties: map[string]any{"bad.key": "v"}}); got != "" {
		t.Fatalf("expected empty for unsafe ident, got %q", got)
	}
	if got := CompileCorrelationFilter(&CorrelationFilter{Subject: strings.Repeat("x", 260)}); got != "" {
		t.Fatalf("expected empty for >256 bytes, got %q", got)
	}

	// SQL -> Pub/Sub compilation.
	if got := CompileSQLFilterToPubSub("1=1"); got != "" {
		t.Fatalf("1=1 = %q, want empty", got)
	}
	if got := CompileSQLFilterToPubSub("1=0"); got != `attributes._never_match = "true"` {
		t.Fatalf("1=0 = %q", got)
	}
	if got := CompileSQLFilterToPubSub("sys.Subject = 'OrderCreated' AND region IN ('us', 'eu') AND trace IS NOT NULL"); got != `attributes._sb_subject = "OrderCreated" AND (attributes.region = "us" OR attributes.region = "eu") AND attributes:trace` {
		t.Fatalf("unexpected compiled SQL filter: %q", got)
	}
	if got := CompileSQLFilterToPubSub("user.tag IS NULL"); got != `(NOT attributes:tag OR attributes.tag = "<nil>")` {
		t.Fatalf("unexpected IS NULL compile: %q", got)
	}

	for _, reject := range []string{
		"a = '1' OR b = '2'",
		"(a = 'x')",
		"NOT a = 'x'",
		"a <> 'x'",
		"a != 'x'",
		"a < 'z'",
		"a > 'a'",
		"x = 10",
		"x = '10'",
		"x = '10.0'",
		"a LIKE 'foo%'",
		"_sb_id = '1'",
	} {
		if got := CompileSQLFilterToPubSub(reject); got != "" {
			t.Fatalf("CompileSQLFilterToPubSub(%q) = %q, want empty", reject, got)
		}
	}
}

func TestEvalSQLFilterBatchAndRuleBatch(t *testing.T) {
	msgs := []Message{
		{AppProperties: map[string]any{"region": "us", "total": 100}},
		{AppProperties: map[string]any{"region": "eu", "total": 750}},
		{AppProperties: map[string]any{"region": "apac", "total": 500}},
		{AppProperties: map[string]any{"region": "eu", "total": 600}},
	}
	got := EvalSQLFilterBatch("total >= 500 AND region IN ('eu', 'us')", msgs)
	if len(got) != 2 || got[0] != 1 || got[1] != 3 {
		t.Fatalf("EvalSQLFilterBatch = %v, want [1 3]", got)
	}

	gotRule := EvalRuleBatch(RuleMeta{
		FilterType: RuleFilterCorrelation,
		Correlation: &CorrelationFilter{
			Properties: map[string]any{"region": "apac"},
		},
	}, msgs)
	if len(gotRule) != 1 || gotRule[0] != 2 {
		t.Fatalf("EvalRuleBatch = %v, want [2]", gotRule)
	}
	if empty := EvalSQLFilterBatch("1=1", nil); len(empty) != 0 {
		t.Fatalf("expected empty for nil msgs, got %v", empty)
	}
}

func TestLRUCacheEvictionAndRaceConcurrency(t *testing.T) {
	eng := NewRuleEngine(2)
	if eng.CacheCap() != 2 {
		t.Fatalf("CacheCap = %d, want 2", eng.CacheCap())
	}
	msg := Message{AppProperties: map[string]any{"k": "v1"}}

	// Populate 2 entries: filter1, filter2.
	if !eng.EvalSQLFilter("k = 'v1'", msg) {
		t.Fatal("expected match for k = 'v1'")
	}
	if eng.EvalSQLFilter("k = 'v2'", msg) {
		t.Fatal("expected no match for k = 'v2'")
	}
	if eng.CacheLen() != 2 {
		t.Fatalf("CacheLen = %d, want 2", eng.CacheLen())
	}

	// Touch filter1 so filter2 becomes LRU, then insert action1 -> evicts filter2.
	_ = eng.EvalSQLFilter("k = 'v1'", msg)
	if _, err := eng.ApplySQLRuleAction("SET out = 'ok'", msg); err != nil {
		t.Fatalf("ApplySQLRuleAction: %v", err)
	}
	if eng.CacheLen() != 2 {
		t.Fatalf("CacheLen after eviction = %d, want 2", eng.CacheLen())
	}
	if _, ok := eng.cache.Peek(ruleCacheKey{sqlFilter: "k = 'v1'"}); !ok {
		t.Fatal("expected k = 'v1' to remain in LRU cache")
	}
	if _, ok := eng.cache.Peek(ruleCacheKey{sqlFilter: "k = 'v2'"}); ok {
		t.Fatal("expected k = 'v2' to be evicted from LRU cache")
	}
	if _, ok := eng.cache.Peek(ruleCacheKey{action: "SET out = 'ok'"}); !ok {
		t.Fatal("expected action to remain in LRU cache")
	}

	// EvalRuleWithAction caches keyed by (sqlFilter, action).
	matched, updated, err := eng.EvalRuleWithAction("k = 'v1'", "SET out = 'pair'", msg)
	if err != nil || !matched || updated.AppProperties["out"] != "pair" {
		t.Fatalf("EvalRuleWithAction = (%v, %+v, %v)", matched, updated, err)
	}
	if _, ok := eng.cache.Peek(ruleCacheKey{sqlFilter: "k = 'v1'", action: "SET out = 'pair'"}); !ok {
		t.Fatal("expected (sqlFilter, action) pair in LRU cache")
	}

	eng.ClearCache()
	if eng.CacheLen() != 0 {
		t.Fatalf("CacheLen after Clear = %d, want 0", eng.CacheLen())
	}

	// Goroutine-safe concurrent -race stress across bounded LRU cache (default capacity 512).
	raceEng := NewRuleEngine(0)
	if raceEng.CacheCap() != DefaultRuleCacheCapacity || raceEng.CacheCap() < 256 || raceEng.CacheCap() > 512 {
		t.Fatalf("unexpected default capacity: %d", raceEng.CacheCap())
	}

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				expr := fmt.Sprintf("idx = %d AND region = 'eu'", (gid*7+i)%32)
				act := fmt.Sprintf("SET seen = %d; SET tag = 'g%d'", i, gid%4)
				m := Message{
					AppProperties: map[string]any{
						"idx":    int64((gid*7 + i) % 32),
						"region": "eu",
					},
				}
				if !raceEng.EvalSQLFilter(expr, m) {
					t.Errorf("expected match for %q", expr)
					return
				}
				idxs := raceEng.EvalSQLFilterBatch(expr, []Message{m, {AppProperties: map[string]any{"idx": -1}}})
				if len(idxs) != 1 || idxs[0] != 0 {
					t.Errorf("unexpected batch indices %v", idxs)
					return
				}
				ok, outMsg, err := raceEng.EvalRuleWithAction(expr, act, m)
				if err != nil || !ok || outMsg.AppProperties["seen"] != int64(i) {
					t.Errorf("EvalRuleWithAction failed: ok=%v err=%v out=%+v", ok, err, outMsg)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestHelpersGUIDClampSanitizeHeadersAndBatchCodec(t *testing.T) {
	// GUID round-trip.
	const uuidStr = "00112233-4455-6677-8899-aabbccddeeff"
	raw, err := UUIDStringToDotNetGuidBytes(uuidStr)
	if err != nil {
		t.Fatalf("UUIDStringToDotNetGuidBytes: %v", err)
	}
	if got := hex.EncodeToString(raw); got != "33221100554477668899aabbccddeeff" {
		t.Fatalf("mixed-endian mismatch: got %s", got)
	}
	rtStr, err := DotNetGuidBytesToUUIDString(raw)
	if err != nil || rtStr != uuidStr {
		t.Fatalf("DotNetGuidBytesToUUIDString = (%q, %v), want %q", rtStr, err, uuidStr)
	}
	if _, err := DotNetGuidBytesToUUID([]byte{1, 2, 3}); err == nil {
		t.Fatal("expected error for invalid GUID byte length")
	}
	if _, err := UUIDStringToDotNetGuidBytes("not-a-uuid"); err == nil {
		t.Fatal("expected error for invalid UUID string")
	}

	// ClampAckDeadline.
	if got := ClampAckDeadline(0); got != 10 {
		t.Fatalf("ClampAckDeadline(0) = %d, want 10", got)
	}
	if got := ClampAckDeadline(60); got != 60 {
		t.Fatalf("ClampAckDeadline(60) = %d, want 60", got)
	}
	if got := ClampAckDeadline(1800); got != 600 {
		t.Fatalf("ClampAckDeadline(1800) = %d, want 600", got)
	}

	// SanitizeID.
	if got := SanitizeID(" Orders.Topic/$DeadLetterQueue "); got != "orders-topic--deadletterqueue" {
		t.Fatalf("SanitizeID = %q", got)
	}

	// IsInternalSBAttribute.
	for _, internal := range []string{"_sb_id", "_bridge_envelope", "googclient_deliveryattempt", "x-bridge-actor", "_t.total", "_qs_queue", "ce-id", "ce-subject", "ce-actorsubject", "content-type", "correlation-id"} {
		if !IsInternalSBAttribute(internal) {
			t.Fatalf("expected %q to be internal SB attribute", internal)
		}
	}
	if IsInternalSBAttribute("region") {
		t.Fatal("expected region not to be internal SB attribute")
	}

	// ExtractCustomHeaders.
	hdrs := map[string][]string{
		"Authorization":            {"Bearer secret"},
		"BrokerProperties":         {`{"MessageId":"m1"}`},
		"X-Bridge-Forwarded-Host":  {"127.0.0.1:18084"},
		"X-Bridge-Forwarded-Proto": {"http"},
		"x-amzn-trace-id":          {"1-2-3"},
		"x-amz-request-id":         {"req-1"},
		"X-Order-Priority":         {"42"},
		"X-Region":                 {"eu-west"},
		"X-Empty-Slice-Skip":       {},
	}
	extracted := ExtractCustomHeaders(hdrs)
	if len(extracted) != 2 || extracted["x-order-priority"] != float64(42) || extracted["x-region"] != "eu-west" {
		t.Fatalf("unexpected ExtractCustomHeaders: %+v", extracted)
	}

	// FormatRFC1123UTC & IsStrictEnvelope.
	ts := time.Date(2026, 12, 1, 20, 30, 5, 0, time.FixedZone("EST", -5*3600))
	if got := FormatRFC1123UTC(ts); got != "Wed, 02 Dec 2026 01:30:05 GMT" {
		t.Fatalf("FormatRFC1123UTC = %q", got)
	}
	if IsStrictEnvelope(coretypes.SchemaModeBilingualNative) || !IsStrictEnvelope(coretypes.SchemaModeStrictEnvelope) {
		t.Fatal("unexpected IsStrictEnvelope result")
	}

	// batchcodec Message & CorrelationFilter round-trip (preserving >2^53 int64 via KindRawJSON).
	rawVal := batchcodec.RawJSONValue([]byte(`{"messageId":"m-bc","properties":{"Label":"Shipped"},"appProperties":{"big":9007199254740993,"region":"eu"},"attributes":{"k":"v"}}`))
	msg, err := MessageFromBatchValue(rawVal)
	if err != nil {
		t.Fatalf("MessageFromBatchValue: %v", err)
	}
	if msg.AppProperties["big"] != int64(9007199254740993) {
		t.Fatalf("big int precision lost: %#v", msg.AppProperties["big"])
	}
	if !EvalSQLFilter("sys.Subject = 'Shipped' AND region = 'eu'", msg) {
		t.Fatal("expected EvalSQLFilter match on batchcodec decoded message")
	}
	encoded, err := MessageToBatchValue(msg)
	if err != nil {
		t.Fatalf("MessageToBatchValue: %v", err)
	}
	msg2, err := MessageFromBatchValue(encoded)
	if err != nil || msg2.MessageID != "m-bc" || msg2.AppProperties["big"] != int64(9007199254740993) {
		t.Fatalf("MessageToBatchValue round-trip failed: (%+v, %v)", msg2, err)
	}
}

func TestSQL92ThreeValuedLogicAndLeftAssociativeActions(t *testing.T) {
	// NOT(expr) without space between NOT and '('
	if !EvalSQLFilter("NOT(a = 1)", Message{AppProperties: map[string]any{"a": int64(2)}}) {
		t.Fatal("expected NOT(a = 1) to match when a = 2")
	}
	if EvalSQLFilter("NOT(a = 1)", Message{AppProperties: map[string]any{"a": int64(1)}}) {
		t.Fatal("expected NOT(a = 1) not to match when a = 1")
	}
	// SQL-92 3-valued logic: NOT(UNKNOWN) == UNKNOWN -> false
	if EvalSQLFilter("NOT a = 1", Message{AppProperties: map[string]any{}}) {
		t.Fatal("expected NOT a = 1 on missing property to evaluate to UNKNOWN (false)")
	}
	if EvalSQLFilter("NOT(a = 1)", Message{AppProperties: map[string]any{}}) {
		t.Fatal("expected NOT(a = 1) on missing property to evaluate to UNKNOWN (false)")
	}
	// Left-associative subtraction in SET actions: 10 - 3 - 2 == 5 (not 9)
	updated, err := ApplyRuleAction("SET x = 10 - 3 - 2; SET y = 10 - 3 + 2", Message{AppProperties: map[string]any{}})
	if err != nil {
		t.Fatalf("ApplyRuleAction: %v", err)
	}
	if updated.AppProperties["x"] != int64(5) {
		t.Fatalf("x = %#v, want int64(5)", updated.AppProperties["x"])
	}
	if updated.AppProperties["y"] != int64(9) {
		t.Fatalf("y = %#v, want int64(9)", updated.AppProperties["y"])
	}
}
