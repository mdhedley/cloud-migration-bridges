package kinesis

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func buildTestKPLBlob(records []struct {
	pk   string
	data []byte
}) []byte {
	var pkTable []string
	pkIdx := map[string]int{}
	var proto []byte
	for _, r := range records {
		if _, ok := pkIdx[r.pk]; !ok {
			pkIdx[r.pk] = len(pkTable)
			pkTable = append(pkTable, r.pk)
			proto = protowire.AppendTag(proto, 1, protowire.BytesType)
			proto = protowire.AppendString(proto, r.pk)
		}
	}
	for _, r := range records {
		var inner []byte
		inner = protowire.AppendTag(inner, 1, protowire.VarintType)
		inner = protowire.AppendVarint(inner, uint64(pkIdx[r.pk]))
		inner = protowire.AppendTag(inner, 3, protowire.BytesType)
		inner = protowire.AppendBytes(inner, r.data)
		proto = protowire.AppendTag(proto, 3, protowire.BytesType)
		proto = protowire.AppendBytes(proto, inner)
	}
	sum := md5.Sum(proto)
	out := make([]byte, 0, 4+len(proto)+16)
	out = append(out, kplMagic...)
	out = append(out, proto...)
	out = append(out, sum[:]...)
	return out
}

func newTestPipeline(t *testing.T, autoProvision bool, schemaMode codec.SchemaMode, authMode auth.AuthMode) (*bridgecore.Pipeline, *Handler) {
	t.Helper()
	cfg := Config{
		BridgeName:        "aws-kinesis",
		TerraformModule:   "//terraform/modules/aws-kinesis",
		ListenAddr:        "127.0.0.1:8087",
		GCPProjectID:      "test-proj",
		GCPRegion:         "us-central1",
		AWSRegion:         "us-east-1",
		AWSAccountID:      "000000000000",
		SchemaMode:        schemaMode,
		KPLDeaggregate:    schemaMode != codec.SchemaModeStrictEnvelope,
		VirtualShardCount: 4,
		MaxRecordBytes:    DefaultMaxRecordBytes,
		SeedE2ETopology:   true,
		IteratorHMACKey:   []byte("0123456789abcdef0123456789abcdef"),
		SeedStreams:       DefaultE2ESeedTopology(4),
	}
	backend := NewMemoryBackend(cfg, nil)
	handler := NewHandler(cfg, backend, nil)

	p, err := bridgecore.NewPipeline(t.Context(), bridgecore.PipelineOptions{
		Config: bridgecore.Config{
			BridgeName: "aws-kinesis",
			ListenAddr: "127.0.0.1:8087",
			AuthMode:   authMode,
			SchemaMode: schemaMode,
			CPGuard: cpguard.Config{
				AutoProvisionDev:    autoProvision,
				AllowDestructiveDev: autoProvision,
				TerraformModule:     "//terraform/modules/aws-kinesis",
			},
		},
		STSBroker: func() *auth.STSBroker {
			sealer, _ := auth.NewSoftwareAEADSealer("test-k1", nil)
			b, _ := auth.NewSTSBroker(auth.STSBrokerConfig{
				Mode:      authMode,
				AccountID: "000000000000",
				Sealer:    sealer,
			})
			return b
		}(),
		OperationClassifier:  handler.OperationClassifier,
		AuditTargetExtractor: handler.AuditTargetExtractor,
		DefaultProtocol:      protocol.ProtocolAWSJSON11,
		DefaultService:       "kinesis",
		ErrorHandler:         handler.HandleError,
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	t.Cleanup(func() { _ = p.Telemetry.Shutdown(context.Background()) })
	return p, handler
}

func TestShardRingAndSequenceNumber(t *testing.T) {
	ring := NewShardRing(4)
	if len(ring.Shards()) != 4 {
		t.Fatalf("shards len = %d, want 4", len(ring.Shards()))
	}
	seen := map[string]bool{}
	for i := 0; i < 100; i++ {
		idx, id, err := ring.Route(string(rune('a'+i)), "")
		if err != nil {
			t.Fatalf("Route: %v", err)
		}
		if idx < 0 || idx >= 4 || !strings.HasPrefix(id, "shardId-") {
			t.Fatalf("unexpected shard (%d, %s)", idx, id)
		}
		seen[id] = true
	}
	if len(seen) < 2 {
		t.Fatalf("expected distribution across multiple shards, got %v", seen)
	}

	// ExplicitHashKey = 0 -> shard 0; ExplicitHashKey = 2^128 - 1 -> shard 3.
	idx0, _, err := ring.Route("pk", "0")
	if err != nil || idx0 != 0 {
		t.Fatalf("ExplicitHashKey=0 -> idx=%d err=%v", idx0, err)
	}
	idx3, _, err := ring.Route("pk", maxUint128.String())
	if err != nil || idx3 != 3 {
		t.Fatalf("ExplicitHashKey=max -> idx=%d err=%v", idx3, err)
	}
	if _, _, err := ring.Route("pk", "not-a-number"); err == nil {
		t.Fatalf("expected error on invalid ExplicitHashKey")
	}

	seq := FormatSequenceNumber(2, 1764266500123, 42)
	if len(seq) != 56 || !IsValidNumericSequence(seq) {
		t.Fatalf("invalid sequence %q (len=%d)", seq, len(seq))
	}
	sh, ms, n, ok := ParseSequenceNumber(seq)
	if !ok || sh != 2 || ms != 1764266500123 || n != 42 {
		t.Fatalf("ParseSequenceNumber(%q) = (%d,%d,%d,%v)", seq, sh, ms, n, ok)
	}
}

func TestKPLDeaggregationAndErrors(t *testing.T) {
	blob := buildTestKPLBlob([]struct {
		pk   string
		data []byte
	}{
		{pk: "pk-a", data: []byte(`{"n":1}`)},
		{pk: "pk-b", data: []byte(`{"n":2}`)},
	})
	recs, err := DeaggregateKPL(blob)
	if err != nil {
		t.Fatalf("DeaggregateKPL: %v", err)
	}
	if len(recs) != 2 || recs[0].PartitionKey != "pk-a" || string(recs[1].Data) != `{"n":2}` {
		t.Fatalf("unexpected KPL records: %+v", recs)
	}

	// Corrupted MD5
	badMD5 := append([]byte(nil), blob...)
	badMD5[len(badMD5)-1] ^= 0xFF
	if _, err := DeaggregateKPL(badMD5); err == nil {
		t.Fatalf("expected error on corrupted MD5")
	}

	// Truncated protobuf
	trunc := append(append([]byte{}, kplMagic...), []byte{0x0A, 0x50, 'b', 'a', 'd'}...)
	trunc = append(trunc, make([]byte, 16)...)
	if _, err := DeaggregateKPL(trunc); err == nil {
		t.Fatalf("expected error on truncated protobuf")
	}

	// Too short
	if _, err := DeaggregateKPL(append([]byte{}, kplMagic...)); err == nil {
		t.Fatalf("expected error on short frame")
	}
}

func TestDualProtocolCBORAndJSONDataPlane(t *testing.T) {
	p, _ := newTestPipeline(t, false, codec.SchemaModeBilingualNative, auth.AuthModeWorkloadPassthrough)

	// 1. CBOR ListStreams + Corrupted CBOR -> 400
	cborReqBody, _ := protocol.MarshalCBOR(protocol.CBORModeAWS11, map[string]any{})
	reqLS := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(cborReqBody))
	reqLS.Header.Set("Content-Type", protocol.ContentTypeAWSCBOR11)
	reqLS.Header.Set("X-Amz-Target", "Kinesis_20131202.ListStreams")
	rrLS := httptest.NewRecorder()
	p.ServeHTTP(rrLS, reqLS)
	if rrLS.Code != http.StatusOK || !strings.Contains(rrLS.Header().Get("Content-Type"), "cbor") {
		t.Fatalf("CBOR ListStreams: code=%d ct=%q body=%x", rrLS.Code, rrLS.Header().Get("Content-Type"), rrLS.Body.Bytes())
	}
	var lsResp ListStreamsResponse
	if err := protocol.UnmarshalCBOR(protocol.CBORModeAWS11, rrLS.Body.Bytes(), &lsResp); err != nil {
		t.Fatalf("UnmarshalCBOR ListStreams: %v", err)
	}
	if len(lsResp.StreamNames) == 0 || lsResp.StreamNames[0] != DefaultE2EStreamName {
		t.Fatalf("expected seeded stream e2e-stream, got %v", lsResp.StreamNames)
	}

	reqBadCBOR := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader([]byte{0xff, 0xfe, 0xfd}))
	reqBadCBOR.Header.Set("Content-Type", protocol.ContentTypeAWSCBOR11)
	reqBadCBOR.Header.Set("X-Amz-Target", "Kinesis_20131202.ListStreams")
	rrBadCBOR := httptest.NewRecorder()
	p.ServeHTTP(rrBadCBOR, reqBadCBOR)
	if rrBadCBOR.Code != http.StatusBadRequest {
		t.Fatalf("Corrupted CBOR status = %d, want 400", rrBadCBOR.Code)
	}

	// 2. CBOR PutRecord with KPL aggregate -> JSON GetShardIterator -> JSON GetRecords (de-aggregated + ack-on-advance)
	kplBlob := buildTestKPLBlob([]struct {
		pk   string
		data []byte
	}{
		{pk: "pk-kpl", data: []byte("item-1")},
		{pk: "pk-kpl", data: []byte("item-2")},
	})
	putCBOR, _ := protocol.MarshalCBOR(protocol.CBORModeAWS11, map[string]any{
		"StreamName":   DefaultE2EStreamName,
		"PartitionKey": "pk-kpl",
		"Data":         kplBlob,
	})
	reqPut := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(putCBOR))
	reqPut.Header.Set("Content-Type", protocol.ContentTypeAWSCBOR11)
	reqPut.Header.Set("X-Amz-Target", "Kinesis_20131202.PutRecord")
	rrPut := httptest.NewRecorder()
	p.ServeHTTP(rrPut, reqPut)
	if rrPut.Code != http.StatusOK {
		t.Fatalf("CBOR PutRecord KPL status=%d body=%x", rrPut.Code, rrPut.Body.Bytes())
	}
	var putResp PutRecordResponse
	if err := protocol.UnmarshalCBOR(protocol.CBORModeAWS11, rrPut.Body.Bytes(), &putResp); err != nil {
		t.Fatalf("UnmarshalCBOR PutRecord: %v", err)
	}

	// GetShardIterator (AT_SEQUENCE_NUMBER)
	itReqBody, _ := json.Marshal(GetShardIteratorRequest{
		StreamName:             DefaultE2EStreamName,
		ShardId:                putResp.ShardId,
		ShardIteratorType:      IteratorAtSequenceNumber,
		StartingSequenceNumber: putResp.SequenceNumber,
	})
	reqIt := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(itReqBody))
	reqIt.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
	reqIt.Header.Set("X-Amz-Target", "Kinesis_20131202.GetShardIterator")
	rrIt := httptest.NewRecorder()
	p.ServeHTTP(rrIt, reqIt)
	if rrIt.Code != http.StatusOK {
		t.Fatalf("GetShardIterator status=%d body=%s", rrIt.Code, rrIt.Body.String())
	}
	var itResp GetShardIteratorResponse
	_ = json.Unmarshal(rrIt.Body.Bytes(), &itResp)

	// GetRecords #1 returns both unpacked KPL records
	grBody1, _ := json.Marshal(GetRecordsRequest{ShardIterator: itResp.ShardIterator, Limit: 10})
	reqGR1 := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(grBody1))
	reqGR1.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
	reqGR1.Header.Set("X-Amz-Target", "Kinesis_20131202.GetRecords")
	rrGR1 := httptest.NewRecorder()
	p.ServeHTTP(rrGR1, reqGR1)
	if rrGR1.Code != http.StatusOK {
		t.Fatalf("GetRecords #1 status=%d body=%s", rrGR1.Code, rrGR1.Body.String())
	}
	var gr1 GetRecordsResponse
	_ = json.Unmarshal(rrGR1.Body.Bytes(), &gr1)
	if len(gr1.Records) != 2 || string(gr1.Records[0].Data) != "item-1" || string(gr1.Records[1].Data) != "item-2" {
		t.Fatalf("expected 2 unpacked KPL records, got %+v", gr1.Records)
	}

	// GetRecords #2 with NextShardIterator must NOT redeliver
	grBody2, _ := json.Marshal(GetRecordsRequest{ShardIterator: gr1.NextShardIterator, Limit: 10})
	reqGR2 := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(grBody2))
	reqGR2.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
	reqGR2.Header.Set("X-Amz-Target", "Kinesis_20131202.GetRecords")
	rrGR2 := httptest.NewRecorder()
	p.ServeHTTP(rrGR2, reqGR2)
	if rrGR2.Code != http.StatusOK {
		t.Fatalf("GetRecords #2 status=%d body=%s", rrGR2.Code, rrGR2.Body.String())
	}
	var gr2 GetRecordsResponse
	_ = json.Unmarshal(rrGR2.Body.Bytes(), &gr2)
	if len(gr2.Records) != 0 {
		t.Fatalf("expected 0 records on ack-on-advance #2, got %d", len(gr2.Records))
	}

	// 3. Tampered iterator -> 400 InvalidArgumentException
	badItBody, _ := json.Marshal(GetRecordsRequest{ShardIterator: "tampered-xyz"})
	reqBadIt := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(badItBody))
	reqBadIt.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
	reqBadIt.Header.Set("X-Amz-Target", "Kinesis_20131202.GetRecords")
	rrBadIt := httptest.NewRecorder()
	p.ServeHTTP(rrBadIt, reqBadIt)
	if rrBadIt.Code != http.StatusBadRequest || !strings.Contains(rrBadIt.Body.String(), "InvalidArgumentException") {
		t.Fatalf("tampered iterator got %d: %s", rrBadIt.Code, rrBadIt.Body.String())
	}

	// 4. CPGuard denies DeleteStream under AUTO_PROVISION_DEV=false with CBOR AccessDeniedException
	delBody, _ := protocol.MarshalCBOR(protocol.CBORModeAWS11, map[string]any{"StreamName": DefaultE2EStreamName})
	reqDel := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(delBody))
	reqDel.Header.Set("Content-Type", protocol.ContentTypeAWSCBOR11)
	reqDel.Header.Set("X-Amz-Target", "Kinesis_20131202.DeleteStream")
	rrDel := httptest.NewRecorder()
	p.ServeHTTP(rrDel, reqDel)
	if rrDel.Code != http.StatusBadRequest {
		t.Fatalf("DeleteStream under AUTO_PROVISION_DEV=false got %d", rrDel.Code)
	}
	var delErr map[string]any
	_ = protocol.UnmarshalCBOR(protocol.CBORModeAWS11, rrDel.Body.Bytes(), &delErr)
	if delErr["__type"] != "AccessDeniedException" {
		t.Fatalf("DeleteStream CBOR __type = %v, want AccessDeniedException", delErr["__type"])
	}
}

func TestSubscribeToShardHTTP1AndH2CEventStream(t *testing.T) {
	p, _ := newTestPipeline(t, false, codec.SchemaModeBilingualNative, auth.AuthModeWorkloadPassthrough)
	srv, err := bridgecore.NewServer(bridgecore.ServerOptions{Pipeline: p})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	go func() { _ = srv.Serve(ln) }()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	baseURL := "http://" + ln.Addr().String() + "/"
	http1 := &http.Client{Timeout: 5 * time.Second}

	// DescribeStreamSummary -> ListStreamConsumers -> PutRecord -> SubscribeToShard
	reqDS, _ := http.NewRequest(http.MethodPost, baseURL, strings.NewReader(`{"StreamName":"e2e-stream"}`))
	reqDS.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
	reqDS.Header.Set("X-Amz-Target", "Kinesis_20131202.DescribeStreamSummary")
	respDS, err := http1.Do(reqDS)
	if err != nil || respDS.StatusCode != 200 {
		t.Fatalf("DescribeStreamSummary err=%v resp=%v", err, respDS)
	}
	var ds DescribeStreamSummaryResponse
	_ = json.NewDecoder(respDS.Body).Decode(&ds)
	_ = respDS.Body.Close()

	lcBody, _ := json.Marshal(ListStreamConsumersRequest{StreamARN: ds.StreamDescriptionSummary.StreamARN})
	reqLC, _ := http.NewRequest(http.MethodPost, baseURL, bytes.NewReader(lcBody))
	reqLC.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
	reqLC.Header.Set("X-Amz-Target", "Kinesis_20131202.ListStreamConsumers")
	respLC, err := http1.Do(reqLC)
	if err != nil || respLC.StatusCode != 200 {
		t.Fatalf("ListStreamConsumers err=%v", err)
	}
	var lc ListStreamConsumersResponse
	_ = json.NewDecoder(respLC.Body).Decode(&lc)
	_ = respLC.Body.Close()
	if len(lc.Consumers) == 0 {
		t.Fatalf("expected seeded default EFO consumer")
	}

	putBody := `{"StreamName":"e2e-stream","PartitionKey":"efo-pk","Data":"` + base64.StdEncoding.EncodeToString([]byte("efo-hello")) + `"}`
	reqPut, _ := http.NewRequest(http.MethodPost, baseURL, strings.NewReader(putBody))
	reqPut.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
	reqPut.Header.Set("X-Amz-Target", "Kinesis_20131202.PutRecord")
	respPut, err := http1.Do(reqPut)
	if err != nil || respPut.StatusCode != 200 {
		t.Fatalf("PutRecord err=%v", err)
	}
	var pr PutRecordResponse
	_ = json.NewDecoder(respPut.Body).Decode(&pr)
	_ = respPut.Body.Close()

	runSubscribe := func(name string, client *http.Client) {
		t.Helper()
		subCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		subPayload, _ := json.Marshal(SubscribeToShardRequest{
			ConsumerARN: lc.Consumers[0].ConsumerARN,
			ShardId:     pr.ShardId,
			StartingPosition: StartingPosition{
				Type:           IteratorAtSequenceNumber,
				SequenceNumber: pr.SequenceNumber,
			},
		})
		reqSub, _ := http.NewRequestWithContext(subCtx, http.MethodPost, baseURL, bytes.NewReader(subPayload))
		reqSub.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
		reqSub.Header.Set("Accept", protocol.ContentTypeEventStream)
		reqSub.Header.Set("X-Amz-Target", "Kinesis_20131202.SubscribeToShard")
		respSub, err := client.Do(reqSub)
		if err != nil {
			t.Fatalf("%s SubscribeToShard err: %v", name, err)
		}
		defer respSub.Body.Close()
		if respSub.StatusCode != 200 || !strings.Contains(respSub.Header.Get("Content-Type"), protocol.ContentTypeEventStream) {
			t.Fatalf("%s bad SubscribeToShard response: %d ct=%q", name, respSub.StatusCode, respSub.Header.Get("Content-Type"))
		}
		// Read first EventStream frame without waiting for stream close
		var prelude [12]byte
		if _, err := io.ReadFull(respSub.Body, prelude[:]); err != nil {
			t.Fatalf("%s ReadFull prelude: %v", name, err)
		}
		totalLen := binary.BigEndian.Uint32(prelude[:4])
		rest := make([]byte, totalLen-12)
		if _, err := io.ReadFull(respSub.Body, rest); err != nil {
			t.Fatalf("%s ReadFull frame: %v", name, err)
		}
		fullFrame := append(prelude[:], rest...)
		msg, err := protocol.DecodeEventStreamMessage(bytes.NewReader(fullFrame), 0)
		if err != nil {
			t.Fatalf("%s DecodeEventStreamMessage: %v", name, err)
		}
		evType, _ := msg.StringHeader(":event-type")
		if evType != "SubscribeToShardEvent" {
			t.Fatalf("%s event-type = %q, want SubscribeToShardEvent", name, evType)
		}
		var ev SubscribeToShardEvent
		if err := json.Unmarshal(msg.Payload, &ev); err != nil {
			t.Fatalf("%s unmarshal event payload: %v", name, err)
		}
		if len(ev.Records) == 0 || string(ev.Records[0].Data) != "efo-hello" {
			t.Fatalf("%s unexpected event records: %+v", name, ev.Records)
		}
	}

	runSubscribe("http1", http1)

	protos := new(http.Protocols)
	protos.SetUnencryptedHTTP2(true)
	h2cClient := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			Protocols:       protos,
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		},
	}
	runSubscribe("h2c", h2cClient)
}

func TestCloudWatchSinkAndAuthFailClosed(t *testing.T) {
	p, _ := newTestPipeline(t, false, codec.SchemaModeStrictEnvelope, auth.AuthModeFederatedPrincipal)

	// Unauthenticated PutRecord under FEDERATED_PRINCIPAL -> 400 InvalidSignatureException/MissingAuthenticationToken
	reqUnauth := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"StreamName":"e2e-stream","PartitionKey":"p","Data":"YQ=="}`))
	reqUnauth.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
	reqUnauth.Header.Set("X-Amz-Target", "Kinesis_20131202.PutRecord")
	rrUnauth := httptest.NewRecorder()
	p.ServeHTTP(rrUnauth, reqUnauth)
	if rrUnauth.Code != http.StatusBadRequest {
		t.Fatalf("unauthenticated Kinesis got %d, want 400 (%s)", rrUnauth.Code, rrUnauth.Body.String())
	}

	// Unsigned STS AssumeRole -> 403 fail-closed
	stsForm := url.Values{"Action": {"AssumeRole"}, "Version": {"2011-06-15"}, "RoleArn": {"arn:aws:iam::000000000000:role/r"}, "RoleSessionName": {"s"}}.Encode()
	reqSTS := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(stsForm))
	reqSTS.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rrSTS := httptest.NewRecorder()
	p.ServeHTTP(rrSTS, reqSTS)
	if rrSTS.Code != http.StatusForbidden {
		t.Fatalf("unsigned STS AssumeRole got %d, want 403", rrSTS.Code)
	}

	// CloudWatch Query/XML & JSON 1.0 under passthrough pipeline
	pPass, _ := newTestPipeline(t, false, codec.SchemaModeStrictEnvelope, auth.AuthModeWorkloadPassthrough)
	cwForm := url.Values{
		"Action":                         {"PutMetricData"},
		"Version":                        {"2010-08-01"},
		"Namespace":                      {"KCL-Test"},
		"MetricData.member.1.MetricName": {"MillisBehindLatest"},
		"MetricData.member.1.Value":      {"12"},
	}.Encode()
	reqCWXML := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(cwForm))
	reqCWXML.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rrCWXML := httptest.NewRecorder()
	pPass.ServeHTTP(rrCWXML, reqCWXML)
	if rrCWXML.Code != 200 || !strings.Contains(rrCWXML.Body.String(), "PutMetricDataResponse") {
		t.Fatalf("CloudWatch XML got %d: %s", rrCWXML.Code, rrCWXML.Body.String())
	}

	reqCWJSON := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"Namespace":"KCL-Test","MetricData":[{"MetricName":"Records","Value":5}]}`))
	reqCWJSON.Header.Set("Content-Type", protocol.ContentTypeAWSJSON10)
	reqCWJSON.Header.Set("X-Amz-Target", "GraniteServiceVersion20100801.PutMetricData")
	rrCWJSON := httptest.NewRecorder()
	pPass.ServeHTTP(rrCWJSON, reqCWJSON)
	if rrCWJSON.Code != 200 {
		t.Fatalf("CloudWatch JSON got %d: %s", rrCWJSON.Code, rrCWJSON.Body.String())
	}

	// STRICT_ENVELOPE preserves KPL blob intact without unpacking
	kplBlob := buildTestKPLBlob([]struct {
		pk   string
		data []byte
	}{{pk: "pk-s", data: []byte("inner-1")}, {pk: "pk-s", data: []byte("inner-2")}})
	putBody, _ := protocol.MarshalCBOR(protocol.CBORModeAWS11, map[string]any{
		"StreamName":   DefaultE2EStreamName,
		"PartitionKey": "pk-s",
		"Data":         kplBlob,
	})
	reqPut := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(putBody))
	reqPut.Header.Set("Content-Type", protocol.ContentTypeAWSCBOR11)
	reqPut.Header.Set("X-Amz-Target", "Kinesis_20131202.PutRecord")
	rrPut := httptest.NewRecorder()
	pPass.ServeHTTP(rrPut, reqPut)
	if rrPut.Code != 200 {
		t.Fatalf("STRICT_ENVELOPE PutRecord got %d", rrPut.Code)
	}
	var pr PutRecordResponse
	_ = protocol.UnmarshalCBOR(protocol.CBORModeAWS11, rrPut.Body.Bytes(), &pr)
	itReq, _ := json.Marshal(GetShardIteratorRequest{StreamName: DefaultE2EStreamName, ShardId: pr.ShardId, ShardIteratorType: IteratorAtSequenceNumber, StartingSequenceNumber: pr.SequenceNumber})
	reqIt := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(itReq))
	reqIt.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
	reqIt.Header.Set("X-Amz-Target", "Kinesis_20131202.GetShardIterator")
	rrIt := httptest.NewRecorder()
	pPass.ServeHTTP(rrIt, reqIt)
	var itResp GetShardIteratorResponse
	_ = json.Unmarshal(rrIt.Body.Bytes(), &itResp)

	grReq, _ := json.Marshal(GetRecordsRequest{ShardIterator: itResp.ShardIterator, Limit: 10})
	reqGR := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(grReq))
	reqGR.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
	reqGR.Header.Set("X-Amz-Target", "Kinesis_20131202.GetRecords")
	rrGR := httptest.NewRecorder()
	pPass.ServeHTTP(rrGR, reqGR)
	var gr GetRecordsResponse
	_ = json.Unmarshal(rrGR.Body.Bytes(), &gr)
	if len(gr.Records) != 1 || !IsKPLAggregated(gr.Records[0].Data) {
		t.Fatalf("STRICT_ENVELOPE must preserve KPL blob intact, got %+v", gr.Records)
	}

	if !isSelfAddress("127.0.0.1:8087", "127.0.0.1:8087") || !isSelfAddress("localhost:8087", "127.0.0.1:8087") || isSelfAddress("127.0.0.1:8085", "127.0.0.1:8087") {
		t.Fatalf("isSelfAddress check failed")
	}
}

func TestConcurrentPutRecordAndUpdateShardCountRace(t *testing.T) {
	p, _ := newTestPipeline(t, true, codec.SchemaModeBilingualNative, auth.AuthModeWorkloadPassthrough)

	var wg sync.WaitGroup
	errs := make(chan error, 300)

	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				body, _ := json.Marshal(PutRecordRequest{
					StreamName:   DefaultE2EStreamName,
					PartitionKey: fmt.Sprintf("pk-%d-%d", gid, i),
					Data:         []byte(fmt.Sprintf("val-%d-%d", gid, i)),
				})
				req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(body))
				req.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
				req.Header.Set("X-Amz-Target", "Kinesis_20131202.PutRecord")
				rr := httptest.NewRecorder()
				p.ServeHTTP(rr, req)
				if rr.Code != http.StatusOK {
					errs <- fmt.Errorf("PutRecord code=%d body=%s", rr.Code, rr.Body.String())
					return
				}
			}
		}(g)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for _, targetCount := range []int{8, 16} {
			body, _ := json.Marshal(UpdateShardCountRequest{
				StreamName:       DefaultE2EStreamName,
				TargetShardCount: targetCount,
				ScalingType:      "UNIFORM_SCALING",
			})
			req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(body))
			req.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
			req.Header.Set("X-Amz-Target", "Kinesis_20131202.UpdateShardCount")
			rr := httptest.NewRecorder()
			p.ServeHTTP(rr, req)
			if rr.Code != http.StatusOK {
				errs <- fmt.Errorf("UpdateShardCount(%d) code=%d body=%s", targetCount, rr.Code, rr.Body.String())
				return
			}
		}
	}()

	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent race test error: %v", err)
	}
}

func TestConcurrentPutRecordSubscribeToShardNoDataLoss(t *testing.T) {
	p, _ := newTestPipeline(t, false, codec.SchemaModeBilingualNative, auth.AuthModeWorkloadPassthrough)
	srv, err := bridgecore.NewServer(bridgecore.ServerOptions{Pipeline: p})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	go func() { _ = srv.Serve(ln) }()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	baseURL := "http://" + ln.Addr().String() + "/"
	http1 := &http.Client{Timeout: 5 * time.Second}

	reqDS, _ := http.NewRequest(http.MethodPost, baseURL, strings.NewReader(`{"StreamName":"e2e-stream"}`))
	reqDS.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
	reqDS.Header.Set("X-Amz-Target", "Kinesis_20131202.DescribeStreamSummary")
	respDS, err := http1.Do(reqDS)
	if err != nil || respDS.StatusCode != 200 {
		t.Fatalf("DescribeStreamSummary err=%v resp=%v", err, respDS)
	}
	var ds DescribeStreamSummaryResponse
	_ = json.NewDecoder(respDS.Body).Decode(&ds)
	_ = respDS.Body.Close()

	lcBody, _ := json.Marshal(ListStreamConsumersRequest{StreamARN: ds.StreamDescriptionSummary.StreamARN})
	reqLC, _ := http.NewRequest(http.MethodPost, baseURL, bytes.NewReader(lcBody))
	reqLC.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
	reqLC.Header.Set("X-Amz-Target", "Kinesis_20131202.ListStreamConsumers")
	respLC, err := http1.Do(reqLC)
	if err != nil || respLC.StatusCode != 200 {
		t.Fatalf("ListStreamConsumers err=%v", err)
	}
	var lc ListStreamConsumersResponse
	_ = json.NewDecoder(respLC.Body).Decode(&lc)
	_ = respLC.Body.Close()
	if len(lc.Consumers) == 0 {
		t.Fatalf("expected seeded EFO consumer")
	}

	protos := new(http.Protocols)
	protos.SetUnencryptedHTTP2(true)
	h2cClient := &http.Client{
		Timeout: 15 * time.Second,
		Transport: &http.Transport{
			Protocols:       protos,
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		},
	}

	subCtx, cancelSub := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelSub()
	subPayload, _ := json.Marshal(SubscribeToShardRequest{
		ConsumerARN: lc.Consumers[0].ConsumerARN,
		ShardId:     ShardID(0),
		StartingPosition: StartingPosition{
			Type:           IteratorAfterSequenceNumber,
			SequenceNumber: FormatSequenceNumber(0, 1, 0),
		},
	})
	reqSub, _ := http.NewRequestWithContext(subCtx, http.MethodPost, baseURL, bytes.NewReader(subPayload))
	reqSub.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
	reqSub.Header.Set("Accept", protocol.ContentTypeEventStream)
	reqSub.Header.Set("X-Amz-Target", "Kinesis_20131202.SubscribeToShard")
	respSub, err := h2cClient.Do(reqSub)
	if err != nil {
		t.Fatalf("h2c SubscribeToShard: %v", err)
	}
	defer respSub.Body.Close()
	if respSub.StatusCode != http.StatusOK {
		t.Fatalf("SubscribeToShard status = %d", respSub.StatusCode)
	}

	const workers = 8
	const perWorker = 50
	const totalRecords = workers * perWorker

	var pubWG sync.WaitGroup
	pubErrs := make(chan error, totalRecords)
	for g := 0; g < workers; g++ {
		pubWG.Add(1)
		go func(gid int) {
			defer pubWG.Done()
			cli := &http.Client{Timeout: 5 * time.Second}
			for r := 0; r < perWorker; r++ {
				payload, _ := json.Marshal(PutRecordRequest{
					StreamName:      DefaultE2EStreamName,
					PartitionKey:    fmt.Sprintf("pk-%d", gid),
					ExplicitHashKey: "0",
					Data:            []byte(fmt.Sprintf("g-%d-r-%d", gid, r)),
				})
				req, _ := http.NewRequest(http.MethodPost, baseURL, bytes.NewReader(payload))
				req.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
				req.Header.Set("X-Amz-Target", "Kinesis_20131202.PutRecord")
				resp, err := cli.Do(req)
				if err != nil {
					pubErrs <- err
					return
				}
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					pubErrs <- fmt.Errorf("PutRecord status=%d", resp.StatusCode)
					return
				}
			}
		}(g)
	}

	seen := make(map[string]struct{}, totalRecords)
	for len(seen) < totalRecords {
		var prelude [12]byte
		if _, err := io.ReadFull(respSub.Body, prelude[:]); err != nil {
			t.Fatalf("ReadFull prelude after %d/%d records: %v", len(seen), totalRecords, err)
		}
		totalLen := binary.BigEndian.Uint32(prelude[:4])
		rest := make([]byte, totalLen-12)
		if _, err := io.ReadFull(respSub.Body, rest); err != nil {
			t.Fatalf("ReadFull frame after %d/%d records: %v", len(seen), totalRecords, err)
		}
		fullFrame := append(prelude[:], rest...)
		msg, err := protocol.DecodeEventStreamMessage(bytes.NewReader(fullFrame), 0)
		if err != nil {
			t.Fatalf("DecodeEventStreamMessage: %v", err)
		}
		evType, _ := msg.StringHeader(":event-type")
		if evType != "SubscribeToShardEvent" {
			t.Fatalf("unexpected event-type %q", evType)
		}
		var ev SubscribeToShardEvent
		if err := json.Unmarshal(msg.Payload, &ev); err != nil {
			t.Fatalf("unmarshal event: %v", err)
		}
		for _, rec := range ev.Records {
			seen[string(rec.Data)] = struct{}{}
		}
	}

	pubWG.Wait()
	close(pubErrs)
	for err := range pubErrs {
		t.Fatalf("publisher error: %v", err)
	}
	if len(seen) != totalRecords {
		t.Fatalf("delivered %d/%d unique records", len(seen), totalRecords)
	}
}

func TestMemoryBackendReplayAfterAckOnAdvance(t *testing.T) {
	cfg := Config{
		AWSRegion:         "us-east-1",
		AWSAccountID:      "000000000000",
		VirtualShardCount: 4,
		MaxRecordBytes:    DefaultMaxRecordBytes,
		IteratorHMACKey:   []byte("0123456789abcdef0123456789abcdef"),
		SeedStreams:       DefaultE2ESeedTopology(4),
	}
	b := NewMemoryBackend(cfg, nil)
	ctx := context.Background()

	putResp, err := b.PutRecord(ctx, PutRecordRequest{
		StreamName:   DefaultE2EStreamName,
		PartitionKey: "replay-pk",
		Data:         []byte("replay-payload"),
	})
	if err != nil {
		t.Fatalf("PutRecord: %v", err)
	}

	it1, err := b.GetShardIterator(ctx, GetShardIteratorRequest{
		StreamName:             DefaultE2EStreamName,
		ShardId:                putResp.ShardId,
		ShardIteratorType:      IteratorAtSequenceNumber,
		StartingSequenceNumber: putResp.SequenceNumber,
	})
	if err != nil {
		t.Fatalf("GetShardIterator #1: %v", err)
	}

	gr1, err := b.GetRecords(ctx, GetRecordsRequest{ShardIterator: it1.ShardIterator, Limit: 10})
	if err != nil || len(gr1.Records) != 1 || string(gr1.Records[0].Data) != "replay-payload" {
		t.Fatalf("GetRecords #1 err=%v recs=%+v", err, gr1.Records)
	}

	// Advance within the same chain: acknowledges batch 1 and returns 0 records.
	gr2, err := b.GetRecords(ctx, GetRecordsRequest{ShardIterator: gr1.NextShardIterator, Limit: 10})
	if err != nil || len(gr2.Records) != 0 {
		t.Fatalf("GetRecords #2 (ack-on-advance) err=%v recs=%d", err, len(gr2.Records))
	}

	// Fresh iterator chains MUST still replay retained records.
	for _, itType := range []string{IteratorAtSequenceNumber, IteratorTrimHorizon} {
		reqIt := GetShardIteratorRequest{
			StreamName:        DefaultE2EStreamName,
			ShardId:           putResp.ShardId,
			ShardIteratorType: itType,
		}
		if itType == IteratorAtSequenceNumber {
			reqIt.StartingSequenceNumber = putResp.SequenceNumber
		}
		freshIt, err := b.GetShardIterator(ctx, reqIt)
		if err != nil {
			t.Fatalf("GetShardIterator(%s): %v", itType, err)
		}
		replayGR, err := b.GetRecords(ctx, GetRecordsRequest{ShardIterator: freshIt.ShardIterator, Limit: 10})
		if err != nil || len(replayGR.Records) != 1 || string(replayGR.Records[0].Data) != "replay-payload" {
			t.Fatalf("replay GetRecords(%s) err=%v recs=%+v", itType, err, replayGR.Records)
		}
	}
}

func TestSubscribeToShardLatestFlushesHeadersImmediately(t *testing.T) {
	p, _ := newTestPipeline(t, false, codec.SchemaModeBilingualNative, auth.AuthModeWorkloadPassthrough)
	srv, err := bridgecore.NewServer(bridgecore.ServerOptions{Pipeline: p})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	go func() { _ = srv.Serve(ln) }()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	baseURL := "http://" + ln.Addr().String() + "/"
	http1 := &http.Client{Timeout: 5 * time.Second}

	reqDS, _ := http.NewRequest(http.MethodPost, baseURL, strings.NewReader(`{"StreamName":"e2e-stream"}`))
	reqDS.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
	reqDS.Header.Set("X-Amz-Target", "Kinesis_20131202.DescribeStreamSummary")
	respDS, err := http1.Do(reqDS)
	if err != nil || respDS.StatusCode != 200 {
		t.Fatalf("DescribeStreamSummary err=%v", err)
	}
	var ds DescribeStreamSummaryResponse
	_ = json.NewDecoder(respDS.Body).Decode(&ds)
	_ = respDS.Body.Close()

	lcBody, _ := json.Marshal(ListStreamConsumersRequest{StreamARN: ds.StreamDescriptionSummary.StreamARN})
	reqLC, _ := http.NewRequest(http.MethodPost, baseURL, bytes.NewReader(lcBody))
	reqLC.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
	reqLC.Header.Set("X-Amz-Target", "Kinesis_20131202.ListStreamConsumers")
	respLC, err := http1.Do(reqLC)
	if err != nil || respLC.StatusCode != 200 {
		t.Fatalf("ListStreamConsumers err=%v", err)
	}
	var lc ListStreamConsumersResponse
	_ = json.NewDecoder(respLC.Body).Decode(&lc)
	_ = respLC.Body.Close()
	if len(lc.Consumers) == 0 {
		t.Fatalf("expected seeded EFO consumer")
	}

	protos := new(http.Protocols)
	protos.SetUnencryptedHTTP2(true)
	h2cClient := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			Protocols:       protos,
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		},
	}

	for _, tc := range []struct {
		name   string
		client *http.Client
	}{
		{name: "http1", client: http1},
		{name: "h2c", client: h2cClient},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			subPayload, _ := json.Marshal(SubscribeToShardRequest{
				ConsumerARN: lc.Consumers[0].ConsumerARN,
				ShardId:     ShardID(0),
				StartingPosition: StartingPosition{
					Type: IteratorLatest,
				},
			})
			reqSub, _ := http.NewRequestWithContext(ctx, http.MethodPost, baseURL, bytes.NewReader(subPayload))
			reqSub.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
			reqSub.Header.Set("Accept", protocol.ContentTypeEventStream)
			reqSub.Header.Set("X-Amz-Target", "Kinesis_20131202.SubscribeToShard")

			start := time.Now()
			respSub, err := tc.client.Do(reqSub)
			elapsed := time.Since(start)
			if err != nil {
				t.Fatalf("%s SubscribeToShard(LATEST) err: %v", tc.name, err)
			}
			_ = respSub.Body.Close()
			if respSub.StatusCode != http.StatusOK || !strings.Contains(respSub.Header.Get("Content-Type"), protocol.ContentTypeEventStream) {
				t.Fatalf("%s unexpected response: status=%d ct=%q", tc.name, respSub.StatusCode, respSub.Header.Get("Content-Type"))
			}
			if elapsed >= 500*time.Millisecond {
				t.Fatalf("%s SubscribeToShard(LATEST) took %v to flush headers (want < 500ms)", tc.name, elapsed)
			}
		})
	}
}

func TestKinesisErrorOrigins(t *testing.T) {
	p, _ := newTestPipeline(t, false, codec.SchemaModeBilingualNative, auth.AuthModeWorkloadPassthrough)

	// 1. Unsupported op -> 400 bridge-unsupported
	reqUnsup := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{}`))
	reqUnsup.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
	reqUnsup.Header.Set("X-Amz-Target", "Kinesis_20131202.UnsupportedOp")
	rrUnsup := httptest.NewRecorder()
	p.ServeHTTP(rrUnsup, reqUnsup)
	if rrUnsup.Code != http.StatusBadRequest || rrUnsup.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeUnsupported) {
		t.Fatalf("UnsupportedOp = %d origin=%q, want 400 bridge-unsupported", rrUnsup.Code, rrUnsup.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	// 2. Missing stream -> 400 gcp-backend
	reqMiss := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"StreamName":"missing-stream"}`))
	reqMiss.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
	reqMiss.Header.Set("X-Amz-Target", "Kinesis_20131202.DescribeStreamSummary")
	rrMiss := httptest.NewRecorder()
	p.ServeHTTP(rrMiss, reqMiss)
	if rrMiss.Code != http.StatusBadRequest || rrMiss.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginGCPBackend) {
		t.Fatalf("DescribeStreamSummary missing = %d origin=%q, want 400 gcp-backend", rrMiss.Code, rrMiss.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	// 3. Invalid PartitionKey -> 400 bridge-validation
	reqBad := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"StreamName":"e2e-stream","PartitionKey":"","Data":"aGk="}`))
	reqBad.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
	reqBad.Header.Set("X-Amz-Target", "Kinesis_20131202.PutRecord")
	rrBad := httptest.NewRecorder()
	p.ServeHTTP(rrBad, reqBad)
	if rrBad.Code != http.StatusBadRequest || rrBad.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeValidation) {
		t.Fatalf("PutRecord empty pk = %d origin=%q, want 400 bridge-validation", rrBad.Code, rrBad.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}
}
