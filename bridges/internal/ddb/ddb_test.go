package ddb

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

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newTestPipeline(t *testing.T, schemaMode codec.SchemaMode, strictLimit bool) (*bridgecore.Pipeline, nosqlstore.Store, *Handler) {
	t.Helper()
	store := nosqlstore.NewMemoryStore()
	t.Cleanup(func() { _ = store.Close() })

	tel, err := telemetry.Init(context.Background(), telemetry.Config{
		ServiceName: "aws-dynamodb-test",
		BridgeName:  "aws-dynamodb",
	})
	if err != nil {
		t.Fatalf("telemetry.Init: %v", err)
	}
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })

	cfg := bridgecore.Config{
		BridgeName:     "aws-dynamodb",
		ServiceVersion: "test",
		ListenAddr:     "127.0.0.1:0",
		AuthMode:       auth.AuthModeWorkloadPassthrough,
		GCPProjectID:   "test-project",
		SchemaMode:     schemaMode,
		CPGuard: cpguard.Config{
			AutoProvisionDev:    true,
			AllowDestructiveDev: true,
			BridgeName:          "aws-dynamodb",
			TerraformModule:     "//terraform/modules/aws-dynamodb",
		},
	}

	emitter, err := audit.NewEmitter(audit.Config{
		Sink: audit.NewJSONWriterSink(io.Discard),
	})
	if err != nil {
		t.Fatalf("audit.NewEmitter: %v", err)
	}

	handler := NewHandler(store, NewDefaultCatalog(), Config{
		BridgeName:         "aws-dynamodb",
		TerraformModule:    "//terraform/modules/aws-dynamodb",
		SchemaMode:         schemaMode,
		StrictItemLimit:    strictLimit,
		AdvertisedEndpoint: "127.0.0.1:8081",
		Metrics:            tel.Metrics,
	})

	p, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config:               cfg,
		Telemetry:            tel,
		AuditEmitter:         emitter,
		OperationClassifier:  handler.OperationClassifier,
		AuditTargetExtractor: handler.AuditTargetExtractor,
		GCPBackendName:       "firestore",
		ErrorHandler:         handler.HandleError,
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	return p, store, handler
}

func doJSONOp(t *testing.T, p *bridgecore.Pipeline, op string, body any) *httptest.ResponseRecorder {
	t.Helper()
	return doServiceJSONOp(t, p, "DynamoDB_20120810", op, body)
}

func doServiceJSONOp(t *testing.T, p *bridgecore.Pipeline, targetPrefix, op string, body any) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", targetPrefix+"."+op)
	rr := httptest.NewRecorder()
	p.ServeHTTP(rr, req)
	return rr
}

func doCBOROp(t *testing.T, p *bridgecore.Pipeline, op string, body any) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := protocol.MarshalCBOR(protocol.CBORModeSmithyRPCv2, toCBORWire(body))
	if err != nil {
		t.Fatalf("MarshalCBOR: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/service/DynamoDB_20120810/operation/"+op, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/cbor")
	req.Header.Set("Smithy-Protocol", "rpc-v2-cbor")
	rr := httptest.NewRecorder()
	p.ServeHTTP(rr, req)
	return rr
}

func TestAllTenAttributeValuesJSONAndCBOR(t *testing.T) {
	p, _, _ := newTestPipeline(t, codec.SchemaModeBilingualNative, true)

	item := Item{
		"PK":   StringAV("TEN-1"),
		"SK":   StringAV("META"),
		"s":    StringAV("hello"),
		"n":    NumAV("-42.5"),
		"b":    BytesAV([]byte{0xde, 0xad, 0xbe, 0xef}),
		"flag": BoolAV(true),
		"nilv": NullAV(),
		"list": ListAV([]AttributeValue{StringAV("a"), NumAV("1"), MapAV(map[string]AttributeValue{"k": BoolAV(false)})}),
		"map":  MapAV(map[string]AttributeValue{"nested": BytesAV([]byte("hi"))}),
		"ss":   SSAV([]string{"b", "a", "a"}),
		"ns":   NSAV([]string{"10", "2", "10"}),
		"bs":   BSAV([][]byte{[]byte("z"), []byte("x"), []byte("z")}),
	}

	rr := doJSONOp(t, p, "PutItem", map[string]any{
		"TableName": "Orders",
		"Item":      item,
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("PutItem JSON status=%d body=%s", rr.Code, rr.Body.String())
	}

	rrGet := doJSONOp(t, p, "GetItem", map[string]any{
		"TableName": "Orders",
		"Key":       Item{"PK": StringAV("TEN-1"), "SK": StringAV("META")},
	})
	if rrGet.Code != http.StatusOK {
		t.Fatalf("GetItem JSON status=%d body=%s", rrGet.Code, rrGet.Body.String())
	}
	var outJSON struct {
		Item Item `json:"Item"`
	}
	if err := json.Unmarshal(rrGet.Body.Bytes(), &outJSON); err != nil {
		t.Fatalf("unmarshal JSON GetItem: %v", err)
	}
	if outJSON.Item["s"].S == nil || *outJSON.Item["s"].S != "hello" {
		t.Fatalf("unexpected S value: %+v", outJSON.Item["s"])
	}
	if outJSON.Item["n"].N == nil || *outJSON.Item["n"].N != "-42.5" {
		t.Fatalf("unexpected N value: %+v", outJSON.Item["n"])
	}
	if !bytes.Equal(outJSON.Item["b"].B, []byte{0xde, 0xad, 0xbe, 0xef}) {
		t.Fatalf("unexpected B value: %+v", outJSON.Item["b"])
	}
	if len(outJSON.Item["ss"].SS) != 2 || len(outJSON.Item["ns"].NS) != 2 || len(outJSON.Item["bs"].BS) != 2 {
		t.Fatalf("expected deduplicated sets, got ss=%v ns=%v bs=%v", outJSON.Item["ss"].SS, outJSON.Item["ns"].NS, outJSON.Item["bs"].BS)
	}

	// Now read the same item back via Smithy rpc-v2-cbor.
	rrCBOR := doCBOROp(t, p, "GetItem", map[string]any{
		"TableName": "Orders",
		"Key":       Item{"PK": StringAV("TEN-1"), "SK": StringAV("META")},
	})
	if rrCBOR.Code != http.StatusOK {
		t.Fatalf("GetItem CBOR status=%d body=%x", rrCBOR.Code, rrCBOR.Body.Bytes())
	}
	if got := rrCBOR.Header().Get("Smithy-Protocol"); got != "rpc-v2-cbor" {
		t.Fatalf("missing Smithy-Protocol header, got %q", got)
	}
	if rrCBOR.Header().Get("X-Amz-Crc32") == "" {
		t.Fatalf("missing X-Amz-Crc32 on CBOR response")
	}
	var outCBOR struct {
		Item WireItem `cbor:"Item"`
	}
	if err := protocol.UnmarshalCBOR(protocol.CBORModeSmithyRPCv2, rrCBOR.Body.Bytes(), &outCBOR); err != nil {
		t.Fatalf("UnmarshalCBOR: %v", err)
	}
	if outCBOR.Item["flag"].BOOL == nil || !*outCBOR.Item["flag"].BOOL {
		t.Fatalf("unexpected CBOR BOOL: %+v", outCBOR.Item["flag"])
	}
	if outCBOR.Item["nilv"].NULL == nil || !*outCBOR.Item["nilv"].NULL {
		t.Fatalf("unexpected CBOR NULL: %+v", outCBOR.Item["nilv"])
	}
}

func TestValidationRejectsEmptySetsAndFalseNullAndItemLimit(t *testing.T) {
	p, _, _ := newTestPipeline(t, codec.SchemaModeBilingualNative, true)

	cases := []struct {
		name string
		item map[string]any
	}{
		{
			name: "empty SS",
			item: map[string]any{"PK": map[string]any{"S": "1"}, "SK": map[string]any{"S": "1"}, "bad": map[string]any{"SS": []string{}}},
		},
		{
			name: "empty NS",
			item: map[string]any{"PK": map[string]any{"S": "1"}, "SK": map[string]any{"S": "1"}, "bad": map[string]any{"NS": []string{}}},
		},
		{
			name: "empty BS",
			item: map[string]any{"PK": map[string]any{"S": "1"}, "SK": map[string]any{"S": "1"}, "bad": map[string]any{"BS": []string{}}},
		},
		{
			name: "NULL false",
			item: map[string]any{"PK": map[string]any{"S": "1"}, "SK": map[string]any{"S": "1"}, "bad": map[string]any{"NULL": false}},
		},
		{
			name: "over 400 KiB limit",
			item: map[string]any{"PK": map[string]any{"S": "1"}, "SK": map[string]any{"S": "1"}, "big": map[string]any{"S": strings.Repeat("x", 410*1024)}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rr := doJSONOp(t, p, "PutItem", map[string]any{
				"TableName": "Orders",
				"Item":      tc.item,
			})
			if rr.Code != http.StatusBadRequest {
				t.Fatalf("expected 400 Bad Request, got %d body=%s", rr.Code, rr.Body.String())
			}
		})
	}
}

func TestELENQueryOrderingAndPagination(t *testing.T) {
	p, _, _ := newTestPipeline(t, codec.SchemaModeBilingualNative, true)

	nums := []string{"100.5", "-20", "0", "-0.5", "9", "10000000000000000000000000000000000000", "10000000000000000000000000000000000001"}
	for _, n := range nums {
		rr := doJSONOp(t, p, "PutItem", map[string]any{
			"TableName": "LedgerNumSK",
			"Item": Item{
				"PK":  StringAV("ACCT#1"),
				"SK":  NumAV(n),
				"amt": NumAV(n),
			},
		})
		if rr.Code != http.StatusOK {
			t.Fatalf("PutItem(%s) status=%d body=%s", n, rr.Code, rr.Body.String())
		}
	}

	// Ascending Query with FilterExpression & Limit=4 -> pre-filter pagination must return <=4 scanned items + LastEvaluatedKey.
	rrQ := doJSONOp(t, p, "Query", map[string]any{
		"TableName":                 "LedgerNumSK",
		"KeyConditionExpression":    "PK = :pk",
		"ExpressionAttributeValues": Item{":pk": StringAV("ACCT#1")},
		"ScanIndexForward":          true,
		"Limit":                     4,
	})
	if rrQ.Code != http.StatusOK {
		t.Fatalf("Query status=%d body=%s", rrQ.Code, rrQ.Body.String())
	}
	var page1 struct {
		Items            []Item `json:"Items"`
		LastEvaluatedKey Item   `json:"LastEvaluatedKey"`
	}
	if err := json.Unmarshal(rrQ.Body.Bytes(), &page1); err != nil {
		t.Fatalf("unmarshal Query page1: %v", err)
	}
	got1 := make([]string, len(page1.Items))
	for i, it := range page1.Items {
		got1[i] = *it["SK"].N
	}
	want1 := []string{"-20", "-0.5", "0", "9"}
	if strings.Join(got1, ",") != strings.Join(want1, ",") {
		t.Fatalf("ELEN Query page1 = %v, want %v", got1, want1)
	}
	if len(page1.LastEvaluatedKey) == 0 {
		t.Fatalf("expected non-empty LastEvaluatedKey")
	}

	rrQ2 := doJSONOp(t, p, "Query", map[string]any{
		"TableName":                 "LedgerNumSK",
		"KeyConditionExpression":    "PK = :pk",
		"ExpressionAttributeValues": Item{":pk": StringAV("ACCT#1")},
		"ExclusiveStartKey":         page1.LastEvaluatedKey,
		"ScanIndexForward":          true,
	})
	if rrQ2.Code != http.StatusOK {
		t.Fatalf("Query page2 status=%d body=%s", rrQ2.Code, rrQ2.Body.String())
	}
	var page2 struct {
		Items            []Item `json:"Items"`
		LastEvaluatedKey Item   `json:"LastEvaluatedKey"`
	}
	if err := json.Unmarshal(rrQ2.Body.Bytes(), &page2); err != nil {
		t.Fatalf("unmarshal Query page2: %v", err)
	}
	got2 := make([]string, len(page2.Items))
	for i, it := range page2.Items {
		got2[i] = *it["SK"].N
	}
	want2 := []string{"100.5", "10000000000000000000000000000000000000", "10000000000000000000000000000000000001"}
	if strings.Join(got2, ",") != strings.Join(want2, ",") {
		t.Fatalf("ELEN Query page2 = %v, want %v", got2, want2)
	}
}

func TestTransactWriteItemsIdempotencyAndCancellationReasons(t *testing.T) {
	p, _, _ := newTestPipeline(t, codec.SchemaModeBilingualNative, true)

	// Seed source account.
	rrSeed := doJSONOp(t, p, "PutItem", map[string]any{
		"TableName": "Orders",
		"Item": Item{
			"PK":     StringAV("TX#SRC"),
			"SK":     StringAV("BAL"),
			"bal":    NumAV("100"),
			"status": StringAV("OPEN"),
		},
	})
	if rrSeed.Code != http.StatusOK {
		t.Fatalf("seed PutItem: %d %s", rrSeed.Code, rrSeed.Body.String())
	}

	txReq := map[string]any{
		"ClientRequestToken": "tok-abc-123",
		"TransactItems": []map[string]any{
			{
				"Update": map[string]any{
					"TableName":                 "Orders",
					"Key":                       Item{"PK": StringAV("TX#SRC"), "SK": StringAV("BAL")},
					"UpdateExpression":          "SET bal = bal - :d",
					"ConditionExpression":       "bal >= :d",
					"ExpressionAttributeValues": Item{":d": NumAV("30")},
				},
			},
			{
				"Put": map[string]any{
					"TableName":           "Orders",
					"Item":                Item{"PK": StringAV("TX#DST"), "SK": StringAV("BAL"), "bal": NumAV("30")},
					"ConditionExpression": "attribute_not_exists(PK)",
				},
			},
		},
	}

	rr1 := doJSONOp(t, p, "TransactWriteItems", txReq)
	if rr1.Code != http.StatusOK {
		t.Fatalf("TransactWriteItems 1 status=%d body=%s", rr1.Code, rr1.Body.String())
	}
	// Replay with identical ClientRequestToken + payload -> idempotent no-op (bal stays 70).
	rr2 := doJSONOp(t, p, "TransactWriteItems", txReq)
	if rr2.Code != http.StatusOK {
		t.Fatalf("TransactWriteItems replay status=%d body=%s", rr2.Code, rr2.Body.String())
	}

	rrGet := doJSONOp(t, p, "GetItem", map[string]any{
		"TableName": "Orders",
		"Key":       Item{"PK": StringAV("TX#SRC"), "SK": StringAV("BAL")},
	})
	var gotSrc struct {
		Item Item `json:"Item"`
	}
	_ = json.Unmarshal(rrGet.Body.Bytes(), &gotSrc)
	if gotSrc.Item["bal"].N == nil || *gotSrc.Item["bal"].N != "70" {
		t.Fatalf("expected bal=70 after idempotent replay, got %+v", gotSrc.Item["bal"])
	}

	// Now trigger a failed ConditionCheck on item 1 while item 0 modifies TX#SRC -> must roll back AND return CancellationReasons with Item.
	rrFail := doJSONOp(t, p, "TransactWriteItems", map[string]any{
		"TransactItems": []map[string]any{
			{
				"Update": map[string]any{
					"TableName":                 "Orders",
					"Key":                       Item{"PK": StringAV("TX#SRC"), "SK": StringAV("BAL")},
					"UpdateExpression":          "SET bal = bal - :d",
					"ExpressionAttributeValues": Item{":d": NumAV("10")},
				},
			},
			{
				"ConditionCheck": map[string]any{
					"TableName":                           "Orders",
					"Key":                                 Item{"PK": StringAV("TX#DST"), "SK": StringAV("BAL")},
					"ConditionExpression":                 "bal >= :min",
					"ExpressionAttributeValues":           Item{":min": NumAV("999")},
					"ReturnValuesOnConditionCheckFailure": "ALL_OLD",
				},
			},
		},
	})
	if rrFail.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 TransactionCanceledException, got %d %s", rrFail.Code, rrFail.Body.String())
	}
	var txErr struct {
		Type                string `json:"__type"`
		CancellationReasons []struct {
			Code string `json:"Code"`
			Item Item   `json:"Item"`
		} `json:"CancellationReasons"`
	}
	if err := json.Unmarshal(rrFail.Body.Bytes(), &txErr); err != nil {
		t.Fatalf("unmarshal txErr: %v", err)
	}
	if !strings.Contains(txErr.Type, "TransactionCanceledException") {
		t.Fatalf("unexpected __type=%q body=%s", txErr.Type, rrFail.Body.String())
	}
	if len(txErr.CancellationReasons) != 2 || txErr.CancellationReasons[1].Code != "ConditionalCheckFailed" {
		t.Fatalf("unexpected CancellationReasons: %+v", txErr.CancellationReasons)
	}
	if txErr.CancellationReasons[1].Item["bal"].N == nil || *txErr.CancellationReasons[1].Item["bal"].N != "30" {
		t.Fatalf("expected Item.bal=30 in CancellationReasons[1], got %+v", txErr.CancellationReasons[1].Item)
	}

	// Verify TX#SRC was NOT decremented by item 0.
	rrVerify := doJSONOp(t, p, "GetItem", map[string]any{
		"TableName": "Orders",
		"Key":       Item{"PK": StringAV("TX#SRC"), "SK": StringAV("BAL")},
	})
	var afterRollback struct {
		Item Item `json:"Item"`
	}
	_ = json.Unmarshal(rrVerify.Body.Bytes(), &afterRollback)
	if afterRollback.Item["bal"].N == nil || *afterRollback.Item["bal"].N != "70" {
		t.Fatalf("expected atomic rollback keeping bal=70, got %+v", afterRollback.Item["bal"])
	}
}

func TestPartiQLAndStreamsAndBilingualNativeStorage(t *testing.T) {
	pNative, storeNative, _ := newTestPipeline(t, codec.SchemaModeBilingualNative, true)

	// PartiQL INSERT -> UPDATE -> SELECT -> DELETE
	rrIns := doJSONOp(t, pNative, "ExecuteStatement", map[string]any{
		"Statement": "INSERT INTO \"Orders\" VALUE {'PK': 'PQL#1', 'SK': 'ITEM#1', 'qty': 5}",
	})
	if rrIns.Code != http.StatusOK {
		t.Fatalf("PartiQL INSERT status=%d body=%s", rrIns.Code, rrIns.Body.String())
	}

	// Inspect raw store in BILINGUAL_NATIVE mode: clean native fields, no _ddb_raw envelope.
	docID, err := DocIDForKey(NewDefaultCatalog().tables["Orders"], Item{"PK": StringAV("PQL#1"), "SK": StringAV("ITEM#1")})
	if err != nil {
		t.Fatalf("DocIDForKey: %v", err)
	}
	doc, err := storeNative.Get(context.Background(), "Orders", docID)
	if err != nil {
		t.Fatalf("storeNative.Get: %v", err)
	}
	if _, hasRaw := doc.Fields[strictRawFieldName]; hasRaw {
		t.Fatalf("did not expect %s in BILINGUAL_NATIVE mode", strictRawFieldName)
	}
	if doc.Fields["PK"] != "PQL#1" {
		t.Fatalf("expected clean native PK='PQL#1', got %#v", doc.Fields["PK"])
	}

	rrUpd := doJSONOp(t, pNative, "ExecuteStatement", map[string]any{
		"Statement":  "UPDATE \"Orders\" SET qty = ? WHERE PK = ? AND SK = ?",
		"Parameters": []AttributeValue{NumAV("8"), StringAV("PQL#1"), StringAV("ITEM#1")},
	})
	if rrUpd.Code != http.StatusOK {
		t.Fatalf("PartiQL UPDATE status=%d body=%s", rrUpd.Code, rrUpd.Body.String())
	}

	rrSel := doJSONOp(t, pNative, "ExecuteStatement", map[string]any{
		"Statement":  "SELECT qty FROM \"Orders\" WHERE PK = ?",
		"Parameters": []AttributeValue{StringAV("PQL#1")},
	})
	if rrSel.Code != http.StatusOK {
		t.Fatalf("PartiQL SELECT status=%d body=%s", rrSel.Code, rrSel.Body.String())
	}
	var selOut struct {
		Items []Item `json:"Items"`
	}
	_ = json.Unmarshal(rrSel.Body.Bytes(), &selOut)
	if len(selOut.Items) != 1 || selOut.Items[0]["qty"].N == nil || *selOut.Items[0]["qty"].N != "8" {
		t.Fatalf("unexpected PartiQL SELECT result: %+v", selOut.Items)
	}

	// Verify Streams CDC captured INSERT and MODIFY events.
	rrLS := doServiceJSONOp(t, pNative, "DynamoDBStreams_20120810", "ListStreams", map[string]any{
		"TableName": "Orders",
	})
	if rrLS.Code != http.StatusOK {
		t.Fatalf("ListStreams status=%d body=%s", rrLS.Code, rrLS.Body.String())
	}
	var lsOut struct {
		Streams []struct {
			StreamArn string `json:"StreamArn"`
		} `json:"Streams"`
	}
	_ = json.Unmarshal(rrLS.Body.Bytes(), &lsOut)
	if len(lsOut.Streams) == 0 {
		t.Fatalf("expected at least 1 stream for Orders")
	}

	rrDS := doServiceJSONOp(t, pNative, "DynamoDBStreams_20120810", "DescribeStream", map[string]any{
		"StreamArn": lsOut.Streams[0].StreamArn,
	})
	if rrDS.Code != http.StatusOK {
		t.Fatalf("DescribeStream status=%d body=%s", rrDS.Code, rrDS.Body.String())
	}
	var dsOut struct {
		StreamDescription struct {
			Shards []struct {
				ShardId string `json:"ShardId"`
			} `json:"Shards"`
		} `json:"StreamDescription"`
	}
	_ = json.Unmarshal(rrDS.Body.Bytes(), &dsOut)
	if len(dsOut.StreamDescription.Shards) == 0 {
		t.Fatalf("expected shards in DescribeStream")
	}

	var allRecords []struct {
		EventName string `json:"eventName"`
	}
	for _, sh := range dsOut.StreamDescription.Shards {
		rrGSI := doServiceJSONOp(t, pNative, "DynamoDBStreams_20120810", "GetShardIterator", map[string]any{
			"StreamArn":         lsOut.Streams[0].StreamArn,
			"ShardId":           sh.ShardId,
			"ShardIteratorType": "TRIM_HORIZON",
		})
		if rrGSI.Code != http.StatusOK {
			t.Fatalf("GetShardIterator(%s) status=%d body=%s", sh.ShardId, rrGSI.Code, rrGSI.Body.String())
		}
		var gsiOut struct {
			ShardIterator string `json:"ShardIterator"`
		}
		_ = json.Unmarshal(rrGSI.Body.Bytes(), &gsiOut)

		rrRec := doServiceJSONOp(t, pNative, "DynamoDBStreams_20120810", "GetRecords", map[string]any{
			"ShardIterator": gsiOut.ShardIterator,
		})
		if rrRec.Code != http.StatusOK {
			t.Fatalf("GetRecords(%s) status=%d body=%s", sh.ShardId, rrRec.Code, rrRec.Body.String())
		}
		var recOut struct {
			Records []struct {
				EventName string `json:"eventName"`
			} `json:"Records"`
		}
		_ = json.Unmarshal(rrRec.Body.Bytes(), &recOut)
		allRecords = append(allRecords, recOut.Records...)
	}
	if len(allRecords) < 2 {
		t.Fatalf("expected >= 2 stream records (INSERT + MODIFY), got %+v", allRecords)
	}

	// Verify STRICT_ENVELOPE mode stores _ddb_raw envelope while returning identical items.
	pStrict, storeStrict, _ := newTestPipeline(t, codec.SchemaModeStrictEnvelope, true)
	rrSPut := doJSONOp(t, pStrict, "PutItem", map[string]any{
		"TableName": "Orders",
		"Item":      Item{"PK": StringAV("PQL#1"), "SK": StringAV("ITEM#1"), "emptyB": BytesAV([]byte{})},
	})
	if rrSPut.Code != http.StatusOK {
		t.Fatalf("STRICT_ENVELOPE PutItem status=%d body=%s", rrSPut.Code, rrSPut.Body.String())
	}
	docStrict, err := storeStrict.Get(context.Background(), "Orders", docID)
	if err != nil {
		t.Fatalf("storeStrict.Get: %v", err)
	}
	if _, hasRaw := docStrict.Fields[strictRawFieldName]; !hasRaw {
		t.Fatalf("expected %s in STRICT_ENVELOPE mode", strictRawFieldName)
	}
}

func TestExecuteTransactionDeadlockFreeAndAtomicRollback(t *testing.T) {
	p, _, _ := newTestPipeline(t, codec.SchemaModeBilingualNative, true)

	// Multi-statement ExecuteTransaction: INSERT + INSERT + UPDATE + SELECT (reads own staged writes)
	rrOK := doJSONOp(t, p, "ExecuteTransaction", map[string]any{
		"TransactStatements": []map[string]any{
			{"Statement": `INSERT INTO "Orders" VALUE {'PK': 'ETX#1', 'SK': 'A', 'qty': 1}`},
			{"Statement": `INSERT INTO "Orders" VALUE {'PK': 'ETX#1', 'SK': 'B', 'qty': 2}`},
			{
				"Statement":  `UPDATE "Orders" SET qty = ? WHERE PK = ? AND SK = ?`,
				"Parameters": []AttributeValue{NumAV("9"), StringAV("ETX#1"), StringAV("A")},
			},
			{
				"Statement":  `SELECT SK, qty FROM "Orders" WHERE PK = ?`,
				"Parameters": []AttributeValue{StringAV("ETX#1")},
			},
		},
	})
	if rrOK.Code != http.StatusOK {
		t.Fatalf("ExecuteTransaction commit status=%d body=%s", rrOK.Code, rrOK.Body.String())
	}
	var okOut struct {
		Responses []struct {
			Item Item `json:"Item"`
		} `json:"Responses"`
	}
	if err := json.Unmarshal(rrOK.Body.Bytes(), &okOut); err != nil {
		t.Fatalf("unmarshal ExecuteTransaction ok: %v", err)
	}
	if len(okOut.Responses) != 2 {
		t.Fatalf("expected 2 selected items, got %d (%s)", len(okOut.Responses), rrOK.Body.String())
	}

	// Verify subsequent request is not deadlocked.
	rrGet := doJSONOp(t, p, "GetItem", map[string]any{
		"TableName": "Orders",
		"Key":       Item{"PK": StringAV("ETX#1"), "SK": StringAV("A")},
	})
	if rrGet.Code != http.StatusOK || !strings.Contains(rrGet.Body.String(), `"9"`) {
		t.Fatalf("GetItem after ExecuteTransaction failed: %d %s", rrGet.Code, rrGet.Body.String())
	}

	// Atomic rollback: statement 0 inserts ETX#ROLLBACK, statement 1 fails with DuplicateItemException -> ETX#ROLLBACK must NOT persist.
	rrRollback := doJSONOp(t, p, "ExecuteTransaction", map[string]any{
		"TransactStatements": []map[string]any{
			{"Statement": `INSERT INTO "Orders" VALUE {'PK': 'ETX#ROLLBACK', 'SK': '1', 'qty': 5}`},
			{"Statement": `INSERT INTO "Orders" VALUE {'PK': 'ETX#1', 'SK': 'A', 'qty': 99}`},
		},
	})
	if rrRollback.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on duplicate key inside ExecuteTransaction, got %d %s", rrRollback.Code, rrRollback.Body.String())
	}
	rrCheck := doJSONOp(t, p, "GetItem", map[string]any{
		"TableName": "Orders",
		"Key":       Item{"PK": StringAV("ETX#ROLLBACK"), "SK": StringAV("1")},
	})
	if rrCheck.Code != http.StatusOK || strings.Contains(rrCheck.Body.String(), `"Item"`) {
		t.Fatalf("expected ETX#ROLLBACK to be rolled back, got %d %s", rrCheck.Code, rrCheck.Body.String())
	}
}

func TestPartiQLUpdateEnforces400KiBItemLimit(t *testing.T) {
	p, _, _ := newTestPipeline(t, codec.SchemaModeBilingualNative, true)

	seed := strings.Repeat("a", MaxDynamoDBItemBytes-20)
	rrPut := doJSONOp(t, p, "PutItem", map[string]any{
		"TableName": "Orders",
		"Item":      Item{"PK": StringAV("PQL#LIM"), "SK": StringAV("1"), "pad": StringAV(seed)},
	})
	if rrPut.Code != http.StatusOK {
		t.Fatalf("seed PutItem failed: %d %s", rrPut.Code, rrPut.Body.String())
	}

	rrUpd := doJSONOp(t, p, "ExecuteStatement", map[string]any{
		"Statement":  `UPDATE "Orders" SET extra = ? WHERE PK = ? AND SK = ?`,
		"Parameters": []AttributeValue{StringAV(strings.Repeat("b", 1024)), StringAV("PQL#LIM"), StringAV("1")},
	})
	if rrUpd.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 ValidationException on oversized PartiQL UPDATE, got %d %s", rrUpd.Code, rrUpd.Body.String())
	}
	if !strings.Contains(rrUpd.Body.String(), "ValidationException") {
		t.Fatalf("expected ValidationException, got %s", rrUpd.Body.String())
	}
}

func TestLargeBodyOver1MiBNotTruncatedInPeekMiddleware(t *testing.T) {
	p, _, _ := newTestPipeline(t, codec.SchemaModeBilingualNative, true)

	// Construct a ~1.5 MiB BatchWriteItem request (6 items x ~256 KiB each).
	reqs := make([]map[string]any, 6)
	payload := strings.Repeat("z", 256*1024)
	for i := range reqs {
		reqs[i] = map[string]any{
			"PutRequest": map[string]any{
				"Item": Item{
					"PK":  StringAV("BIG#1"),
					"SK":  StringAV(string(rune('A' + i))),
					"dat": StringAV(payload),
				},
			},
		}
	}
	rr := doJSONOp(t, p, "BatchWriteItem", map[string]any{
		"RequestItems": map[string]any{
			"Orders": reqs,
		},
	})
	if rr.Code != http.StatusOK {
		t.Fatalf(">1 MiB BatchWriteItem failed (possible peekRequestBody truncation): %d %s", rr.Code, rr.Body.String())
	}

	// Verify the 6th item (well past 1 MiB offset) was decoded and stored intact.
	rrGet := doJSONOp(t, p, "GetItem", map[string]any{
		"TableName": "Orders",
		"Key":       Item{"PK": StringAV("BIG#1"), "SK": StringAV("F")},
	})
	if rrGet.Code != http.StatusOK || !strings.Contains(rrGet.Body.String(), `"BIG#1"`) {
		t.Fatalf("GetItem for 6th item failed: %d %s", rrGet.Code, rrGet.Body.String())
	}
}

func TestTagsPersistenceAndCreateTableDuplicateResourceInUse(t *testing.T) {
	p, _, _ := newTestPipeline(t, codec.SchemaModeBilingualNative, true)

	// Duplicate CreateTable under AUTO_PROVISION_DEV=true must return ResourceInUseException.
	rrDup := doJSONOp(t, p, "CreateTable", map[string]any{
		"TableName": "Orders",
	})
	if rrDup.Code != http.StatusBadRequest || !strings.Contains(rrDup.Body.String(), "ResourceInUseException") {
		t.Fatalf("expected 400 ResourceInUseException on duplicate CreateTable, got %d %s", rrDup.Code, rrDup.Body.String())
	}

	// TagResource -> ListTagsOfResource -> UntagResource (JSON + CBOR TagResource)
	arn := "arn:aws:dynamodb:us-east-1:000000000000:table/Orders"
	rrTag := doCBOROp(t, p, "TagResource", map[string]any{
		"ResourceArn": arn,
		"Tags": []map[string]string{
			{"Key": "env", "Value": "prod"},
			{"Key": "team", "Value": "core"},
		},
	})
	if rrTag.Code != http.StatusOK {
		t.Fatalf("CBOR TagResource status=%d body=%s", rrTag.Code, rrTag.Body.String())
	}

	rrList := doJSONOp(t, p, "ListTagsOfResource", map[string]any{
		"ResourceArn": arn,
	})
	if rrList.Code != http.StatusOK {
		t.Fatalf("ListTagsOfResource status=%d body=%s", rrList.Code, rrList.Body.String())
	}
	if !strings.Contains(rrList.Body.String(), `"env"`) || !strings.Contains(rrList.Body.String(), `"core"`) {
		t.Fatalf("expected persisted tags, got %s", rrList.Body.String())
	}

	rrUntag := doJSONOp(t, p, "UntagResource", map[string]any{
		"ResourceArn": arn,
		"TagKeys":     []string{"env"},
	})
	if rrUntag.Code != http.StatusOK {
		t.Fatalf("UntagResource status=%d body=%s", rrUntag.Code, rrUntag.Body.String())
	}

	rrList2 := doJSONOp(t, p, "ListTagsOfResource", map[string]any{
		"ResourceArn": arn,
	})
	if strings.Contains(rrList2.Body.String(), `"env"`) || !strings.Contains(rrList2.Body.String(), `"team"`) {
		t.Fatalf("expected env untagged and team kept, got %s", rrList2.Body.String())
	}
}

type batchFaultStore struct {
	nosqlstore.Store
	nextErr error
}

func (s *batchFaultStore) Get(ctx context.Context, collection, id string) (*nosqlstore.Document, error) {
	if s.nextErr != nil {
		return nil, s.nextErr
	}
	return s.Store.Get(ctx, collection, id)
}

func (s *batchFaultStore) ScanRange(ctx context.Context, q nosqlstore.KeyRange) ([]*nosqlstore.Document, bool, error) {
	if s.nextErr != nil {
		return nil, false, s.nextErr
	}
	return s.Store.ScanRange(ctx, q)
}

func TestBatchExecuteStatementNormalizesBackendFaults(t *testing.T) {
	mem := nosqlstore.NewMemoryStore()
	t.Cleanup(func() { _ = mem.Close() })
	fstore := &batchFaultStore{Store: mem}

	tel, err := telemetry.Init(context.Background(), telemetry.Config{
		ServiceName: "aws-dynamodb-test",
		BridgeName:  "aws-dynamodb",
	})
	if err != nil {
		t.Fatalf("telemetry.Init: %v", err)
	}
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })

	emitter, err := audit.NewEmitter(audit.Config{
		Sink: audit.NewJSONWriterSink(io.Discard),
	})
	if err != nil {
		t.Fatalf("audit.NewEmitter: %v", err)
	}

	handler := NewHandler(fstore, NewDefaultCatalog(), Config{
		BridgeName:         "aws-dynamodb",
		TerraformModule:    "//terraform/modules/aws-dynamodb",
		SchemaMode:         codec.SchemaModeBilingualNative,
		StrictItemLimit:    true,
		AdvertisedEndpoint: "127.0.0.1:8081",
		Metrics:            tel.Metrics,
	})
	p, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config: bridgecore.Config{
			BridgeName:     "aws-dynamodb",
			ServiceVersion: "test",
			ListenAddr:     "127.0.0.1:0",
			AuthMode:       auth.AuthModeWorkloadPassthrough,
			GCPProjectID:   "test-project",
			SchemaMode:     codec.SchemaModeBilingualNative,
			CPGuard: cpguard.Config{
				AutoProvisionDev: true,
				BridgeName:       "aws-dynamodb",
				TerraformModule:  "//terraform/modules/aws-dynamodb",
			},
		},
		Telemetry:            tel,
		AuditEmitter:         emitter,
		OperationClassifier:  handler.OperationClassifier,
		AuditTargetExtractor: handler.AuditTargetExtractor,
		GCPBackendName:       "firestore",
		ErrorHandler:         handler.HandleError,
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}

	reqBody := map[string]any{
		"Statements": []map[string]any{
			{
				"Statement":  `SELECT * FROM "Orders" WHERE PK = ? AND SK = ?`,
				"Parameters": []AttributeValue{StringAV("X"), StringAV("Y")},
			},
		},
	}

	// JSON 1.0 with gRPC Unavailable containing both "rpc error: code =" and "goroutine ".
	fstore.nextErr = status.Error(codes.Unavailable, "rpc error: code = Unavailable desc = backend overloaded\ngoroutine 42 [running]:\nruntime/debug.Stack()")
	rrJSON := doJSONOp(t, p, "BatchExecuteStatement", reqBody)
	if rrJSON.Code != http.StatusOK {
		t.Fatalf("JSON BatchExecuteStatement status=%d body=%s", rrJSON.Code, rrJSON.Body.String())
	}
	if strings.Contains(rrJSON.Body.String(), "goroutine ") || strings.Contains(rrJSON.Body.String(), "rpc error: code =") {
		t.Fatalf("JSON BatchExecuteStatement leaked internal fault text: %s", rrJSON.Body.String())
	}
	var jsonOut struct {
		Responses []struct {
			Error *struct {
				Code    string `json:"Code"`
				Message string `json:"Message"`
			} `json:"Error"`
		} `json:"Responses"`
	}
	if err := json.Unmarshal(rrJSON.Body.Bytes(), &jsonOut); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if len(jsonOut.Responses) != 1 || jsonOut.Responses[0].Error == nil {
		t.Fatalf("expected 1 error response, got %+v", jsonOut)
	}
	if jsonOut.Responses[0].Error.Code != "InternalServerError" {
		t.Fatalf("Code = %q, want InternalServerError", jsonOut.Responses[0].Error.Code)
	}
	if jsonOut.Responses[0].Error.Message == "" {
		t.Fatal("expected non-empty sanitized Error.Message")
	}

	// CBOR rpc-v2-cbor with gRPC ResourceExhausted containing "goroutine ".
	fstore.nextErr = status.Error(codes.ResourceExhausted, "goroutine 77 [running]:\nruntime/debug.Stack()\nsecret-leak")
	rrCBOR := doCBOROp(t, p, "BatchExecuteStatement", reqBody)
	if rrCBOR.Code != http.StatusOK {
		t.Fatalf("CBOR BatchExecuteStatement status=%d body=%x", rrCBOR.Code, rrCBOR.Body.Bytes())
	}
	var cborOut struct {
		Responses []struct {
			Error *struct {
				Code    string `cbor:"Code"`
				Message string `cbor:"Message"`
			} `cbor:"Error"`
		} `cbor:"Responses"`
	}
	if err := protocol.UnmarshalCBOR(protocol.CBORModeSmithyRPCv2, rrCBOR.Body.Bytes(), &cborOut); err != nil {
		t.Fatalf("UnmarshalCBOR: %v", err)
	}
	if len(cborOut.Responses) != 1 || cborOut.Responses[0].Error == nil {
		t.Fatalf("expected 1 CBOR error response, got %+v", cborOut)
	}
	if cborOut.Responses[0].Error.Code != "ProvisionedThroughputExceededException" {
		t.Fatalf("CBOR Code = %q, want ProvisionedThroughputExceededException", cborOut.Responses[0].Error.Code)
	}
	if strings.Contains(cborOut.Responses[0].Error.Message, "goroutine ") || strings.Contains(cborOut.Responses[0].Error.Message, "rpc error: code =") {
		t.Fatalf("CBOR BatchExecuteStatement leaked internal fault text: %q", cborOut.Responses[0].Error.Message)
	}
}

func TestBilingualNativeTimeAndScientificFloatRoundTrip(t *testing.T) {
	p, store, handler := newTestPipeline(t, codec.SchemaModeBilingualNative, true)
	ctx := context.Background()

	tsSchema, ok := handler.Catalog().Get("Orders")
	if !ok {
		t.Fatal("missing Orders table")
	}
	docID, err := DocIDForKey(tsSchema, Item{"PK": StringAV("NAT#1"), "SK": StringAV("V1")})
	if err != nil {
		t.Fatalf("DocIDForKey: %v", err)
	}

	// 1. Stage 3 inserts native record with time.Time (no _ddb_meta).
	auditTS := time.Date(2026, 11, 30, 12, 34, 56, 789000000, time.UTC)
	nestedTS := time.Date(2026, 11, 29, 8, 0, 0, 0, time.UTC)
	if _, err := store.Put(ctx, &nosqlstore.Document{
		Collection: "Orders",
		ID:         docID,
		Fields: map[string]any{
			"PK":                  "NAT#1",
			"SK":                  "V1",
			"qty":                 int64(5),
			"native_vector_score": float64(0.98),
			"native_audit_ts":     auditTS,
			"native_extra_map":    map[string]any{"ts": nestedTS, "note": "keep"},
		},
	}, nosqlstore.Precondition{}); err != nil {
		t.Fatalf("native Put: %v", err)
	}

	// GetItem returns RFC3339Nano, never Go Time.String().
	rrGet := doJSONOp(t, p, "GetItem", map[string]any{
		"TableName": "Orders",
		"Key":       Item{"PK": StringAV("NAT#1"), "SK": StringAV("V1")},
	})
	if rrGet.Code != http.StatusOK {
		t.Fatalf("GetItem status=%d body=%s", rrGet.Code, rrGet.Body.String())
	}
	var gotGet struct {
		Item Item `json:"Item"`
	}
	if err := json.Unmarshal(rrGet.Body.Bytes(), &gotGet); err != nil {
		t.Fatalf("Unmarshal GetItem: %v", err)
	}
	wantTS := auditTS.UTC().Format(time.RFC3339Nano)
	if gotGet.Item["native_audit_ts"].S == nil || *gotGet.Item["native_audit_ts"].S != wantTS {
		t.Fatalf("native_audit_ts = %v, want %q", gotGet.Item["native_audit_ts"].S, wantTS)
	}

	// 2. Partial UpdateItem must preserve native_audit_ts and nested time.Time in store!
	rrUpd := doJSONOp(t, p, "UpdateItem", map[string]any{
		"TableName":                 "Orders",
		"Key":                       Item{"PK": StringAV("NAT#1"), "SK": StringAV("V1")},
		"UpdateExpression":          "SET qty = qty + :d",
		"ExpressionAttributeValues": Item{":d": NumAV("3")},
	})
	if rrUpd.Code != http.StatusOK {
		t.Fatalf("UpdateItem status=%d body=%s", rrUpd.Code, rrUpd.Body.String())
	}
	storedAfterUpd, err := store.Get(ctx, "Orders", docID)
	if err != nil {
		t.Fatalf("store.Get after UpdateItem: %v", err)
	}
	if storedAfterUpd.Fields["qty"] != int64(8) {
		t.Fatalf("qty after UpdateItem = %#v, want int64(8)", storedAfterUpd.Fields["qty"])
	}
	gotAuditTS, ok := storedAfterUpd.Fields["native_audit_ts"].(time.Time)
	if !ok || !gotAuditTS.Equal(auditTS) {
		t.Fatalf("native_audit_ts after UpdateItem = %#v (%T), want time.Time %v", storedAfterUpd.Fields["native_audit_ts"], storedAfterUpd.Fields["native_audit_ts"], auditTS)
	}
	gotExtra, _ := storedAfterUpd.Fields["native_extra_map"].(map[string]any)
	if gotNested, ok := gotExtra["ts"].(time.Time); !ok || !gotNested.Equal(nestedTS) {
		t.Fatalf("nested time after UpdateItem = %#v (%T), want time.Time %v", gotExtra["ts"], gotExtra["ts"], nestedTS)
	}

	// 3. TransactWriteItems update must also preserve native_audit_ts as time.Time.
	rrTx := doJSONOp(t, p, "TransactWriteItems", map[string]any{
		"TransactItems": []map[string]any{
			{
				"Update": map[string]any{
					"TableName":                 "Orders",
					"Key":                       Item{"PK": StringAV("NAT#1"), "SK": StringAV("V1")},
					"UpdateExpression":          "SET qty = qty + :d",
					"ExpressionAttributeValues": Item{":d": NumAV("2")},
				},
			},
		},
	})
	if rrTx.Code != http.StatusOK {
		t.Fatalf("TransactWriteItems status=%d body=%s", rrTx.Code, rrTx.Body.String())
	}
	storedAfterTx, _ := store.Get(ctx, "Orders", docID)
	if gotAuditTS2, ok := storedAfterTx.Fields["native_audit_ts"].(time.Time); !ok || !gotAuditTS2.Equal(auditTS) {
		t.Fatalf("native_audit_ts after TransactWriteItems = %#v (%T), want time.Time", storedAfterTx.Fields["native_audit_ts"], storedAfterTx.Fields["native_audit_ts"])
	}

	// 4. Scientific-notation and >15-char IEEE-754 floats stay float64 (not bigNums strings).
	docID2, _ := DocIDForKey(tsSchema, Item{"PK": StringAV("FLT#1"), "SK": StringAV("V1")})
	rrPut := doJSONOp(t, p, "PutItem", map[string]any{
		"TableName": "Orders",
		"Item": Item{
			"PK":     StringAV("FLT#1"),
			"SK":     StringAV("V1"),
			"sci":    NumAV("1e-06"),
			"pi":     NumAV("3.141592653589793"),
			"bigInt": NumAV("10000000000000000000000000000000000000"),
		},
	})
	if rrPut.Code != http.StatusOK {
		t.Fatalf("PutItem floats status=%d body=%s", rrPut.Code, rrPut.Body.String())
	}
	fltDoc, err := store.Get(ctx, "Orders", docID2)
	if err != nil {
		t.Fatalf("store.Get FLT#1: %v", err)
	}
	if v, ok := fltDoc.Fields["sci"].(float64); !ok || v != 1e-6 {
		t.Fatalf("sci = %#v (%T), want float64(1e-6)", fltDoc.Fields["sci"], fltDoc.Fields["sci"])
	}
	if v, ok := fltDoc.Fields["pi"].(float64); !ok || v != 3.141592653589793 {
		t.Fatalf("pi = %#v (%T), want float64(3.141592653589793)", fltDoc.Fields["pi"], fltDoc.Fields["pi"])
	}
	if v, ok := fltDoc.Fields["bigInt"].(string); !ok || v != "10000000000000000000000000000000000000" {
		t.Fatalf("bigInt = %#v (%T), want exact big_nums string", fltDoc.Fields["bigInt"], fltDoc.Fields["bigInt"])
	}
}

func TestTransactWriteItemsPositionalCancellationReasonsIndex0(t *testing.T) {
	p, _, _ := newTestPipeline(t, codec.SchemaModeBilingualNative, true)

	for _, acct := range []struct {
		pk  string
		bal string
	}{
		{"acct-00", "10"},
		{"acct-01", "100"},
	} {
		rr := doJSONOp(t, p, "PutItem", map[string]any{
			"TableName": "Orders",
			"Item":      Item{"PK": StringAV(acct.pk), "SK": StringAV("ACCT"), "balance": NumAV(acct.bal)},
		})
		if rr.Code != http.StatusOK {
			t.Fatalf("seed %s: %d %s", acct.pk, rr.Code, rr.Body.String())
		}
	}

	rrFail := doJSONOp(t, p, "TransactWriteItems", map[string]any{
		"TransactItems": []map[string]any{
			{
				"Update": map[string]any{
					"TableName":                 "Orders",
					"Key":                       Item{"PK": StringAV("acct-00"), "SK": StringAV("ACCT")},
					"UpdateExpression":          "SET balance = balance - :d",
					"ConditionExpression":       "balance >= :d",
					"ExpressionAttributeValues": Item{":d": NumAV("50")},
				},
			},
			{
				"Update": map[string]any{
					"TableName":                 "Orders",
					"Key":                       Item{"PK": StringAV("acct-01"), "SK": StringAV("ACCT")},
					"UpdateExpression":          "SET balance = balance + :d",
					"ExpressionAttributeValues": Item{":d": NumAV("50")},
				},
			},
		},
	})
	if rrFail.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 TransactionCanceledException, got %d %s", rrFail.Code, rrFail.Body.String())
	}
	var txErr struct {
		Type                string `json:"__type"`
		CancellationReasons []struct {
			Code string `json:"Code"`
		} `json:"CancellationReasons"`
	}
	if err := json.Unmarshal(rrFail.Body.Bytes(), &txErr); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	if len(txErr.CancellationReasons) != 2 {
		t.Fatalf("len(CancellationReasons) = %d, want 2", len(txErr.CancellationReasons))
	}
	if txErr.CancellationReasons[0].Code != "ConditionalCheckFailed" || txErr.CancellationReasons[1].Code != "None" {
		t.Fatalf("CancellationReasons = %+v, want [ConditionalCheckFailed, None]", txErr.CancellationReasons)
	}
}

func TestBilingualNativeDotPathNoCollision(t *testing.T) {
	item := Item{
		"PK":  StringAV("DOT#1"),
		"SK":  StringAV("V1"),
		"a.b": StringAV("not-a-number"),
		"a": MapAV(map[string]AttributeValue{
			"b": NumAV("10000000000000000000000000000000000000"),
		}),
		"x[0]": StringAV("literal-bracket"),
		"x":    ListAV([]AttributeValue{NumAV("1.230")}),
		"t~1":  StringAV("tilde-key"),
	}
	fields, err := ItemToDocumentFields(item, codec.SchemaModeBilingualNative)
	if err != nil {
		t.Fatalf("ItemToDocumentFields: %v", err)
	}
	roundTripped, err := DocumentFieldsToItem(fields, codec.SchemaModeBilingualNative)
	if err != nil {
		t.Fatalf("DocumentFieldsToItem: %v", err)
	}
	if roundTripped["a.b"].S == nil || *roundTripped["a.b"].S != "not-a-number" || roundTripped["a.b"].N != nil {
		t.Fatalf("a.b collided with nested a.b: got %+v, want S(\"not-a-number\")", roundTripped["a.b"])
	}
	if roundTripped["a"].M["b"].N == nil || *roundTripped["a"].M["b"].N != "10000000000000000000000000000000000000" {
		t.Fatalf("nested a.b mismatch: got %+v", roundTripped["a"].M["b"])
	}
	if roundTripped["x[0]"].S == nil || *roundTripped["x[0]"].S != "literal-bracket" {
		t.Fatalf("x[0] collided with list x[0]: got %+v", roundTripped["x[0]"])
	}
	if roundTripped["x"].L[0].N == nil || *roundTripped["x"].L[0].N != "1.230" {
		t.Fatalf("list x[0] mismatch: got %+v", roundTripped["x"].L[0])
	}
	if roundTripped["t~1"].S == nil || *roundTripped["t~1"].S != "tilde-key" {
		t.Fatalf("t~1 mismatch: got %+v", roundTripped["t~1"])
	}
}

func TestNewDefaultCatalogSeedsFromBridgeDDBTablesJSONAndIgnoresE2EDDBTable(t *testing.T) {
	t.Setenv("E2E_DDB_TABLE", "ignored_e2e_table")
	t.Setenv("BRIDGE_DDB_TABLES_JSON", `[{"name":"cohort_orders_gh_123_1","pk":{"name":"PK","type":"S"},"sk":{"name":"SK","type":"S"},"gsis":{"GSI1":{"name":"GSI1","isGsi":true,"pk":{"name":"GSI1PK","type":"S"},"sk":{"name":"GSI1SK","type":"S"},"projectionType":"ALL"}},"streamEnabled":true}]`)
	cat := NewDefaultCatalog()

	if _, ok := cat.Get("ignored_e2e_table"); ok {
		t.Fatal("expected E2E_DDB_TABLE to be ignored by NewDefaultCatalog")
	}

	ts, ok := cat.Get("cohort_orders_gh_123_1")
	if !ok {
		t.Fatal("expected BRIDGE_DDB_TABLES_JSON table to be seeded in NewDefaultCatalog")
	}
	if ts.PK.Name != "PK" || ts.PK.Type != "S" {
		t.Fatalf("unexpected PK schema: %+v", ts.PK)
	}
	if ts.SK == nil || ts.SK.Name != "SK" || ts.SK.Type != "S" {
		t.Fatalf("unexpected SK schema: %+v", ts.SK)
	}
	gsi, ok := ts.GSIs["GSI1"]
	if !ok || !gsi.IsGSI || gsi.PK.Name != "GSI1PK" || gsi.PK.Type != "S" || gsi.SK == nil || gsi.SK.Name != "GSI1SK" || gsi.SK.Type != "S" || gsi.ProjectionType != "ALL" {
		t.Fatalf("unexpected GSI1 schema: %+v (ok=%v)", gsi, ok)
	}
	if !ts.StreamEnabled || ts.StreamARN == "" {
		t.Fatalf("expected StreamEnabled=true and non-empty StreamARN, got enabled=%v arn=%q", ts.StreamEnabled, ts.StreamARN)
	}
	if _, ok := cat.Get("Orders"); !ok {
		t.Fatal("expected default Orders table to remain seeded")
	}

	// Default LedgerNumSK remains seeded with numeric SK when BRIDGE_DDB_TABLES_JSON does not override it.
	ledger, ok := cat.Get("LedgerNumSK")
	if !ok || ledger.SK == nil || ledger.SK.Type != "N" {
		t.Fatalf("expected existing LedgerNumSK numeric SK to be preserved, got %+v (ok=%v)", ledger, ok)
	}
}
