package snscore

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/batchcodec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
)

func TestFilterPolicyOperatorsAndPrecision(t *testing.T) {
	// 1. >2^53 integer precision (9007199254740993 vs 9007199254740992)
	bigPolicy := `{"id":[9007199254740993],"num":[{"numeric":[">",9007199254740992,"<=",9007199254740995]}]}`
	fp, err := ParseFilterPolicy(bigPolicy, "MessageAttributes")
	if err != nil {
		t.Fatalf("ParseFilterPolicy >2^53: %v", err)
	}
	if !fp.Match("", map[string]MessageAttribute{
		"id":  {DataType: "Number", StringValue: "9007199254740993"},
		"num": {DataType: "Number", StringValue: "9007199254740993"},
	}) {
		t.Fatal("expected exact >2^53 match for 9007199254740993")
	}
	if fp.Match("", map[string]MessageAttribute{
		"id":  {DataType: "Number", StringValue: "9007199254740992"},
		"num": {DataType: "Number", StringValue: "9007199254740993"},
	}) {
		t.Fatal("9007199254740992 must NOT match 9007199254740993")
	}
	if fp.Match("", map[string]MessageAttribute{
		"id":  {DataType: "Number", StringValue: "9007199254740993"},
		"num": {DataType: "Number", StringValue: "9007199254740992"},
	}) {
		t.Fatal("9007199254740992 must NOT satisfy > 9007199254740992")
	}

	// MessageBody >2^53 precision
	if !MatchesFilterPolicy(
		`{"id":[9007199254740993]}`,
		nil,
		`{"id":9007199254740993}`,
		"MessageBody",
	) {
		t.Fatal("expected MessageBody >2^53 exact match")
	}
	if MatchesFilterPolicy(
		`{"id":[9007199254740993]}`,
		nil,
		`{"id":9007199254740992}`,
		"MessageBody",
	) {
		t.Fatal("MessageBody 9007199254740992 must NOT match 9007199254740993")
	}

	// 2. Full operator suite: CIDR (v4/v6), prefix/suffix (+ equals-ignore-case), wildcard (incl. escaped \*), anything-but, exists, String.Array, $or
	complexPol := `{
		"ip4": [{"cidr": "10.0.0.0/8"}],
		"ip6": [{"cidr": "2001:db8::/32"}],
		"pfx": [{"prefix": "ord-"}, {"prefix": {"equals-ignore-case": "SYS-"}}],
		"sfx": [{"suffix": {"equals-ignore-case": ".JSON"}}],
		"wc":  [{"wildcard": "*\\**"}],
		"ab":  [{"anything-but": {"prefix": "tmp-"}}],
		"abn": [{"anything-but": 9007199254740992}],
		"req": [{"exists": true}],
		"abs": [{"exists": false}],
		"arr": ["vip"],
		"$or": [{"tier": ["gold"]}, {"vip": [true]}]
	}`
	attrs := map[string]MessageAttribute{
		"ip4": {DataType: "String", StringValue: "10.20.30.40"},
		"ip6": {DataType: "String", StringValue: "2001:db8::42"},
		"pfx": {DataType: "String", StringValue: "sys-init"},
		"sfx": {DataType: "String", StringValue: "data.json"},
		"wc":  {DataType: "String", StringValue: "a*b"},
		"ab":  {DataType: "String", StringValue: "prod-1"},
		"abn": {DataType: "Number", StringValue: "9007199254740993"},
		"req": {DataType: "String", StringValue: ""},
		"arr": {DataType: "String.Array", StringValue: `["std","vip"]`},
		"vip": {DataType: "String", StringValue: "true"},
	}
	matched, err := EvalFilterPolicy(complexPol, "MessageAttributes", "", attrs)
	if err != nil || !matched {
		t.Fatalf("expected complex policy match, got (%v, %v)", matched, err)
	}

	// Negative checks
	bad := CloneMessageAttributes(attrs)
	bad["abn"] = MessageAttribute{DataType: "Number", StringValue: "9007199254740992"}
	if MatchesFilterPolicy(complexPol, bad, "", "MessageAttributes") {
		t.Fatal("expected anything-but 9007199254740992 to reject exact 9007199254740992")
	}
	bad2 := CloneMessageAttributes(attrs)
	bad2["wc"] = MessageAttribute{DataType: "String", StringValue: "ab"}
	if MatchesFilterPolicy(complexPol, bad2, "", "MessageAttributes") {
		t.Fatal("expected escaped wildcard *\\** to reject 'ab'")
	}

	// 3. Invalid JSON / null / array / scope -> *coretypes.QueryError
	for _, tc := range []struct {
		policy string
		scope  string
	}{
		{"null", "MessageAttributes"},
		{"[1]", "MessageAttributes"},
		{"{bad", "MessageAttributes"},
		{`{"a":["1"]}{} `, "MessageAttributes"},
		{`{"a":["1"]}`, "InvalidScope"},
	} {
		_, err := ParseFilterPolicy(tc.policy, tc.scope)
		var qe *coretypes.QueryError
		if !errors.As(err, &qe) || qe.HTTPStatus != 400 || qe.Code != "InvalidParameterValue" {
			t.Fatalf("ParseFilterPolicy(%q, %q) err = %v, want 400 InvalidParameterValue *coretypes.QueryError", tc.policy, tc.scope, err)
		}
	}

	// Empty policy matches everything, invalid MessageBody "null" fails non-empty policy
	if !MatchesFilterPolicy("", nil, "", "MessageAttributes") {
		t.Fatal("empty policy should match everything")
	}
	if !MatchesFilterPolicy("{}", nil, "null", "MessageBody") {
		t.Fatal("empty {} policy should match")
	}
	if MatchesFilterPolicy(`{"a":[{"exists":false}]}`, nil, "null", "MessageBody") {
		t.Fatal("null MessageBody must not match even with exists:false")
	}
	if !MatchesFilterPolicy(`{"a":[{"exists":false}]}`, nil, "{}", "MessageBody") {
		t.Fatal("empty {} MessageBody should match exists:false")
	}
}

func TestFilterCacheEvictionAndConcurrency(t *testing.T) {
	fc := NewFilterCache(3)
	if fc.Cap() != 3 {
		t.Fatalf("Cap() = %d, want 3", fc.Cap())
	}

	p1 := `{"k":["v1"]}`
	p2 := `{"k":["v2"]}`
	p3 := `{"k":["v3"]}`
	p4 := `{"k":["v4"]}`

	for _, p := range []string{p1, p2, p3} {
		if _, err := fc.ParseFilterPolicy(p, "MessageAttributes"); err != nil {
			t.Fatalf("ParseFilterPolicy(%s): %v", p, err)
		}
		if _, ok := fc.CompilePubSubFilterWithScope(p, "MessageAttributes"); !ok {
			t.Fatalf("CompilePubSubFilterWithScope(%s) failed", p)
		}
	}
	if fc.ParsedLen() != 3 || fc.CompiledLen() != 3 {
		t.Fatalf("cache lens = (%d, %d), want (3, 3)", fc.ParsedLen(), fc.CompiledLen())
	}

	// Touch p1 so p2 becomes LRU
	if _, err := fc.ParseFilterPolicy(p1, "MessageAttributes"); err != nil {
		t.Fatal(err)
	}
	if _, ok := fc.CompilePubSubFilterWithScope(p1, "MessageAttributes"); !ok {
		t.Fatal("expected compile hit")
	}

	// Inserting p4 must evict p2, retaining p1, p3, p4
	if _, err := fc.ParseFilterPolicy(p4, "MessageAttributes"); err != nil {
		t.Fatal(err)
	}
	if _, ok := fc.CompilePubSubFilterWithScope(p4, "MessageAttributes"); !ok {
		t.Fatal("expected compile ok")
	}
	if fc.ParsedLen() != 3 || fc.CompiledLen() != 3 {
		t.Fatalf("after eviction lens = (%d, %d), want (3, 3)", fc.ParsedLen(), fc.CompiledLen())
	}
	if _, ok := fc.parsed.Peek(filterCacheKey{policyJSON: p2, scope: "MessageAttributes"}); ok {
		t.Fatal("expected p2 to be evicted from parsed LRU")
	}
	if _, ok := fc.parsed.Peek(filterCacheKey{policyJSON: p1, scope: "MessageAttributes"}); !ok {
		t.Fatal("expected p1 to remain in parsed LRU")
	}
	if _, ok := fc.compiled.Peek(filterCacheKey{policyJSON: p2, scope: "MessageAttributes"}); ok {
		t.Fatal("expected p2 to be evicted from compiled LRU")
	}

	// 16-goroutine -race stress test on package-level cache
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				pol := fmt.Sprintf(`{"g%d":["v%d"]}`, gid%4, i%40)
				attrs := map[string]MessageAttribute{
					fmt.Sprintf("g%d", gid%4): {DataType: "String", StringValue: fmt.Sprintf("v%d", i%40)},
				}
				ok, err := EvalFilterPolicy(pol, "MessageAttributes", "", attrs)
				if err != nil || !ok {
					t.Errorf("EvalFilterPolicy(%s): (%v, %v)", pol, ok, err)
				}
				if expr, cok := CompilePubSubFilterWithScope(pol, "MessageAttributes"); !cok || expr == "" {
					t.Errorf("CompilePubSubFilterWithScope(%s): (%q, %v)", pol, expr, cok)
				}
			}
		}(g)
	}
	wg.Wait()
	if defaultFilterCache.ParsedLen() > DefaultFilterCacheCapacity {
		t.Fatalf("defaultFilterCache exceeded capacity: %d", defaultFilterCache.ParsedLen())
	}
}

func TestEvalFilterPolicyBatchAndValues(t *testing.T) {
	msgs := []FilterMessage{
		{Attributes: map[string]MessageAttribute{"env": {DataType: "String", StringValue: "dev"}}},
		{Attributes: map[string]MessageAttribute{"env": {DataType: "String", StringValue: "prod"}}},
		{Attributes: map[string]MessageAttribute{"env": {DataType: "String", StringValue: "staging"}}},
		{Attributes: map[string]MessageAttribute{"env": {DataType: "String", StringValue: "prod"}}},
	}
	idx, err := EvalFilterPolicyBatch(`{"env":["prod"]}`, "MessageAttributes", msgs)
	if err != nil {
		t.Fatalf("EvalFilterPolicyBatch: %v", err)
	}
	if !reflect.DeepEqual(idx, []int32{1, 3}) {
		t.Fatalf("matched indices = %v, want [1 3]", idx)
	}

	// batchcodec.Value batch (including KindRawJSON >2^53 preservation)
	docs := []batchcodec.Value{
		batchcodec.ObjectValue([]batchcodec.Field{
			{Key: "body", Value: batchcodec.RawJSONValue([]byte(`{"id":9007199254740992}`))},
		}),
		batchcodec.ObjectValue([]batchcodec.Field{
			{Key: "body", Value: batchcodec.RawJSONValue([]byte(`{"id":9007199254740993}`))},
		}),
	}
	bodyIdx, err := EvalFilterPolicyBatchValues(`{"id":[9007199254740993]}`, "MessageBody", docs)
	if err != nil {
		t.Fatalf("EvalFilterPolicyBatchValues MessageBody: %v", err)
	}
	if !reflect.DeepEqual(bodyIdx, []int32{1}) {
		t.Fatalf("MessageBody matched indices = %v, want [1]", bodyIdx)
	}

	attrDocs := []batchcodec.Value{
		batchcodec.ObjectValue([]batchcodec.Field{
			{Key: "attributes", Value: batchcodec.ObjectValue([]batchcodec.Field{
				{Key: "tier", Value: batchcodec.ObjectValue([]batchcodec.Field{
					{Key: "DataType", Value: batchcodec.StringValue("String")},
					{Key: "StringValue", Value: batchcodec.StringValue("gold")},
				})},
			})},
		}),
		batchcodec.ObjectValue([]batchcodec.Field{
			{Key: "attributes", Value: batchcodec.ObjectValue([]batchcodec.Field{
				{Key: "tier", Value: batchcodec.StringValue("silver")},
			})},
		}),
	}
	attrIdx, err := EvalFilterPolicyBatchValues(`{"tier":["gold"]}`, "MessageAttributes", attrDocs)
	if err != nil {
		t.Fatalf("EvalFilterPolicyBatchValues MessageAttributes: %v", err)
	}
	if !reflect.DeepEqual(attrIdx, []int32{0}) {
		t.Fatalf("MessageAttributes matched indices = %v, want [0]", attrIdx)
	}
}

func TestBothReceiptCodecs(t *testing.T) {
	payload := ReceiptPayload{
		SubShortID:     "orders-q",
		LeaseUUID:      "lease-123",
		ExpiresEpochMs: 1700000000123,
		AckID:          "ack-xyz",
	}

	// Stage 1 PipeReceiptCodec
	pipe := NewPipeReceiptCodec([]byte("stage1-secret"))
	pipeHandle := pipe.Encode(payload)
	if !strings.HasPrefix(pipeHandle, ReceiptHandlePrefix) {
		t.Fatalf("bad pipe handle: %s", pipeHandle)
	}
	gotPipe, err := pipe.Decode(pipeHandle, "orders-q")
	if err != nil || gotPipe != payload {
		t.Fatalf("PipeReceiptCodec.Decode = (%+v, %v), want %+v", gotPipe, err, payload)
	}
	for _, bad := range []string{"", "bad", pipeHandle + "x", ReceiptHandlePrefix + "abc.0000000000000000"} {
		_, derr := pipe.Decode(bad, "orders-q")
		var qe *coretypes.QueryError
		if !errors.As(derr, &qe) || qe.Code != "ReceiptHandleIsInvalid" || qe.HTTPStatus != 400 {
			t.Fatalf("PipeReceiptCodec.Decode(%q) = %v, want ReceiptHandleIsInvalid", bad, derr)
		}
	}
	if _, err := pipe.Decode(pipeHandle, "wrong-q"); err == nil {
		t.Fatal("expected wrong subscription error on PipeReceiptCodec")
	}

	// Stage 2 JSONReceiptCodec
	if _, err := NewJSONReceiptCodec(nil); err == nil {
		t.Fatal("expected empty secret error from NewJSONReceiptCodec")
	}
	jcodec, err := NewJSONReceiptCodec([]byte("stage2-secret"))
	if err != nil {
		t.Fatalf("NewJSONReceiptCodec: %v", err)
	}
	jsonHandle := jcodec.Encode(payload)
	if !strings.HasPrefix(jsonHandle, ReceiptHandlePrefix) || jsonHandle == pipeHandle {
		t.Fatalf("unexpected json handle: %s", jsonHandle)
	}
	gotJSON, err := jcodec.Decode(jsonHandle, "orders-q")
	if err != nil || gotJSON != payload {
		t.Fatalf("JSONReceiptCodec.Decode = (%+v, %v), want %+v", gotJSON, err, payload)
	}
	if _, err := jcodec.Decode(jsonHandle, "wrong-q"); err == nil {
		t.Fatal("expected wrong subscription error on JSONReceiptCodec")
	}
	// Cross-codec handles must reject cleanly
	if _, err := jcodec.Decode(pipeHandle, "orders-q"); err == nil {
		t.Fatal("JSONReceiptCodec must reject PipeReceiptCodec handle")
	}
	if _, err := pipe.Decode(jsonHandle, "orders-q"); err == nil {
		t.Fatal("PipeReceiptCodec must reject JSONReceiptCodec handle")
	}
}

func TestMD5AttributesAndQueryParams(t *testing.T) {
	if got := ComputeBodyMD5(`{"hello":"bridge"}`); got != "8358e80787dd878645224d2af88c8423" {
		t.Fatalf("ComputeBodyMD5 = %q", got)
	}

	attrs := map[string]MessageAttribute{
		"env":             {DataType: "String", StringValue: "ci"},
		"_bridge_types":   {DataType: "String", StringValue: "ignored"},
		"ce-actorsubject": {DataType: "String", StringValue: "ignored"},
		"X-Bridge-Trace":  {DataType: "String", StringValue: "ignored"},
		"googclient_seq":  {DataType: "Number", StringValue: "1"},
		"_t.env":          {DataType: "String", StringValue: "String"},
		"_sqs_id":         {DataType: "String", StringValue: "ignored"},
		"_dedup_id":       {DataType: "String", StringValue: "ignored"},
		"_dlq_attempt":    {DataType: "String", StringValue: "ignored"},
	}
	if got := ComputeMessageAttributesMD5(attrs); got != "f10dda4726058489b97ca26e2fb9d0e1" {
		t.Fatalf("ComputeMessageAttributesMD5 = %q, want f10dda4726058489b97ca26e2fb9d0e1", got)
	}
	if stripped := StripInternalAttributes(attrs); len(stripped) != 1 || stripped["env"].StringValue != "ci" {
		t.Fatalf("StripInternalAttributes = %+v", stripped)
	}
	if filtered := FilterUserAttributes(map[string]MessageAttribute{"_sqs_x": {DataType: "String", StringValue: "1"}}); filtered != nil {
		t.Fatalf("expected nil FilterUserAttributes, got %+v", filtered)
	}

	// Encode / Decode PubSub attributes round-trip (String, Number, Binary)
	userAttrs := map[string]MessageAttribute{
		"env":   {DataType: "String", StringValue: "prod"},
		"count": {DataType: "Number.int", StringValue: "42"},
		"raw":   {DataType: "Binary", BinaryValue: []byte{1, 2, 3}},
	}
	encoded := EncodePubSubAttributes(userAttrs)
	if _, hasStrTypeHint := encoded["_t.env"]; hasStrTypeHint {
		t.Fatalf("plain String attribute should not emit _t.env: %+v", encoded)
	}
	if encoded["_t.count"] != "Number.int" || encoded["_t.raw"] != "Binary" {
		t.Fatalf("missing type hints in encoded attrs: %+v", encoded)
	}
	decoded := DecodePubSubAttributes(encoded)
	if !reflect.DeepEqual(decoded, userAttrs) {
		t.Fatalf("DecodePubSubAttributes = %+v, want %+v", decoded, userAttrs)
	}
	cloned := CloneMessageAttributes(userAttrs)
	cloned["raw"].BinaryValue[0] = 99
	if userAttrs["raw"].BinaryValue[0] != 1 {
		t.Fatal("CloneMessageAttributes shared backing slice")
	}

	// Pure url.Values helpers
	vals := url.Values{
		"AttributeName.10":                     {"Ten"},
		"AttributeName.2":                      {"Two"},
		"Attribute.1.Name":                     {"VisibilityTimeout"},
		"Attribute.1.Value":                    {"45"},
		"MessageAttribute.2.Name":              {"bin"},
		"MessageAttribute.2.Value.DataType":    {"Binary"},
		"MessageAttribute.2.Value.BinaryValue": {base64.StdEncoding.EncodeToString([]byte{9, 8})},
		"MessageAttribute.1.Name":              {"env"},
		"MessageAttribute.1.Value.DataType":    {"String"},
		"MessageAttribute.1.Value.StringValue": {"prod"},
		"SendMessageBatchRequestEntry.10.Id":   {"b10"},
		"SendMessageBatchRequestEntry.2.Id":    {"b2"},
	}
	if names := ParseIndexedNames(vals, "AttributeName."); !reflect.DeepEqual(names, []string{"Two", "Ten"}) {
		t.Fatalf("ParseIndexedNames = %v", names)
	}
	if kv := ParseIndexedKV(vals, "Attribute.", "Name", "Value"); kv["VisibilityTimeout"] != "45" {
		t.Fatalf("ParseIndexedKV = %v", kv)
	}
	if indices := CollectSortedIndices(vals, "SendMessageBatchRequestEntry."); !reflect.DeepEqual(indices, []string{"2", "10"}) {
		t.Fatalf("CollectSortedIndices = %v", indices)
	}
	parsedAttrs := ParseQueryMessageAttributes(vals, "MessageAttribute.")
	if parsedAttrs["env"].StringValue != "prod" || !reflect.DeepEqual(parsedAttrs["bin"].BinaryValue, []byte{9, 8}) {
		t.Fatalf("ParseQueryMessageAttributes = %+v", parsedAttrs)
	}
}

func TestGoldenSNSEventBridgePatternVectors(t *testing.T) {
	p := filepath.Join("..", "..", "..", "..", "conformance", "vectors", "queries", "sns-eventbridge-pattern.golden.json")
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	var vf struct {
		SchemaVersion string `json:"schemaVersion"`
		Vectors       []struct {
			ID       string         `json:"id"`
			SubMode  string         `json:"subMode"`
			Input    map[string]any `json:"input"`
			Expected struct {
				Status  int   `json:"status"`
				Matched *bool `json:"matched"`
			} `json:"expected"`
		} `json:"vectors"`
	}
	if err := json.Unmarshal(raw, &vf); err != nil {
		t.Fatalf("unmarshal %s: %v", p, err)
	}
	if len(vf.Vectors) == 0 {
		t.Fatal("expected non-empty golden vectors")
	}

	snsExecuted, ebExecuted := 0, 0
	for _, vec := range vf.Vectors {
		switch vec.SubMode {
		case "sns-filter":
			snsExecuted++
			t.Run(vec.ID, func(t *testing.T) {
				policyStr := toJSONString(vec.Input["policy"])
				if policyStr == "" {
					policyStr = toJSONString(vec.Input["filterPolicy"])
				}
				scope, _ := vec.Input["scope"].(string)
				if scope == "" {
					scope, _ = vec.Input["filterPolicyScope"].(string)
				}
				if scope == "" {
					scope = "MessageAttributes"
				}
				bodyStr := toJSONString(vec.Input["messageBody"])
				if bodyStr == "" {
					bodyStr = toJSONString(vec.Input["body"])
				}

				attrs := map[string]MessageAttribute{}
				attrSrc := vec.Input["messageAttributes"]
				if attrSrc == nil {
					attrSrc = vec.Input["attributes"]
				}
				if rawAttrs, ok := attrSrc.(map[string]any); ok {
					for k, v := range rawAttrs {
						switch tv := v.(type) {
						case map[string]any:
							dt, _ := tv["DataType"].(string)
							if dt == "" {
								dt, _ = tv["Type"].(string)
							}
							if dt == "" {
								dt = "String"
							}
							sv, _ := tv["StringValue"].(string)
							if sv == "" && tv["Value"] != nil {
								sv = fmt.Sprint(tv["Value"])
							}
							attrs[k] = MessageAttribute{DataType: dt, StringValue: sv}
						case string:
							attrs[k] = MessageAttribute{DataType: "String", StringValue: tv}
						default:
							attrs[k] = MessageAttribute{DataType: "Number", StringValue: fmt.Sprint(tv)}
						}
					}
				}

				got, err := EvalFilterPolicy(policyStr, scope, bodyStr, attrs)
				if vec.Expected.Status >= 400 {
					if err == nil {
						t.Fatalf("expected error for status %d", vec.Expected.Status)
					}
					return
				}
				if err != nil {
					t.Fatalf("EvalFilterPolicy: %v", err)
				}
				if vec.Expected.Matched != nil && got != *vec.Expected.Matched {
					t.Fatalf("EvalFilterPolicy = %v, want %v", got, *vec.Expected.Matched)
				}
				if compiled, ok := CompilePubSubFilterWithScope(policyStr, scope); ok {
					if len(compiled) > MaxPubSubFilterBytes {
						t.Fatalf("compiled filter exceeded %d bytes: %d", MaxPubSubFilterBytes, len(compiled))
					}
				}
			})

		case "eb-pattern":
			if vec.Expected.Status >= 400 {
				continue
			}
			ebExecuted++
			t.Run(vec.ID, func(t *testing.T) {
				patStr := toJSONString(vec.Input["pattern"])
				evStr := toJSONString(vec.Input["event"])
				got, err := EvalFilterPolicy(patStr, "MessageBody", evStr, nil)
				if err != nil {
					t.Fatalf("EvalFilterPolicy(MessageBody): %v", err)
				}
				if vec.Expected.Matched != nil && got != *vec.Expected.Matched {
					t.Fatalf("MessageBody match = %v, want %v (pat=%s ev=%s)", got, *vec.Expected.Matched, patStr, evStr)
				}
			})
		}
	}
	if snsExecuted != 100 || ebExecuted == 0 {
		t.Fatalf("unexpected executed counts: sns=%d, eb=%d", snsExecuted, ebExecuted)
	}
}

func toJSONString(v any) string {
	if v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	b, _ := json.Marshal(v)
	return string(b)
}
