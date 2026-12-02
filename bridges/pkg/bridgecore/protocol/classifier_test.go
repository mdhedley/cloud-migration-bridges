package protocol

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestClassifyAll11Tiers(t *testing.T) {
	tests := []struct {
		name         string
		req          func() *http.Request
		wantProto    Protocol
		wantService  string
		wantOp       string
		wantVersion  string
		wantEventStr bool
		wantChunked  bool
		wantSurface  string
		wantBucket   string
		wantKey      string
		wantSubres   string
	}{
		{
			name: "1_amqp_websocket_subprotocol",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "https://sb.local/$servicebus/websocket", nil)
				r.Header.Set("Upgrade", "websocket")
				r.Header.Set("Connection", "keep-alive, Upgrade")
				r.Header.Set("Sec-WebSocket-Protocol", "AMQPWSB10")
				return r
			},
			wantProto:   ProtocolAMQPWebSocket,
			wantService: "servicebus",
		},
		{
			name: "2_aws_eventstream_inbound",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodPost, "http://localhost/", nil)
				r.Header.Set("Content-Type", "application/vnd.amazon.eventstream")
				r.Header.Set("X-Amz-Target", "Kinesis_20131202.SubscribeToShard")
				return r
			},
			wantProto:    ProtocolAWSEventStream,
			wantService:  "kinesis",
			wantOp:       "SubscribeToShard",
			wantEventStr: true,
		},
		{
			name: "3_smithy_rpc_v2_cbor_header",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodPost, "http://localhost/service/DynamoDB_20120810/operation/GetItem", nil)
				r.Header.Set("Smithy-Protocol", "rpc-v2-cbor")
				r.Header.Set("Content-Type", "application/cbor")
				return r
			},
			wantProto:   ProtocolSmithyRPCv2CBOR,
			wantService: "dynamodb",
			wantOp:      "GetItem",
		},
		{
			name: "3_smithy_rpc_v2_cbor_path_only",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodPost, "http://localhost/service/CloudWatch/operation/PutMetricData", nil)
				r.Header.Set("Content-Type", "application/cbor; charset=utf-8")
				return r
			},
			wantProto:   ProtocolSmithyRPCv2CBOR,
			wantService: "cloudwatch",
			wantOp:      "PutMetricData",
		},
		{
			name: "4_aws_cbor_1_1_kinesis_subscribe",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodPost, "http://localhost/", nil)
				r.Header.Set("Content-Type", "application/x-amz-cbor-1.1")
				r.Header.Set("X-Amz-Target", "Kinesis_20131202.SubscribeToShard")
				r.Header.Set("Accept", "application/vnd.amazon.eventstream")
				return r
			},
			wantProto:    ProtocolAWSCBOR11,
			wantService:  "kinesis",
			wantOp:       "SubscribeToShard",
			wantEventStr: true,
		},
		{
			name: "5_aws_json_1_0_dynamodb_with_charset",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodPost, "http://localhost/", strings.NewReader(`{}`))
				r.Header.Set("Content-Type", "application/x-amz-json-1.0; charset=utf-8")
				r.Header.Set("X-Amz-Target", "DynamoDB_20120810.PutItem")
				return r
			},
			wantProto:   ProtocolAWSJSON10,
			wantService: "dynamodb",
			wantOp:      "PutItem",
		},
		{
			name: "6_aws_json_1_1_eventbridge",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodPost, "http://localhost/", strings.NewReader(`{}`))
				r.Header.Set("Content-Type", "application/x-amz-json-1.1")
				r.Header.Set("X-Amz-Target", "AWSEvents.PutEvents")
				return r
			},
			wantProto:   ProtocolAWSJSON11,
			wantService: "events",
			wantOp:      "PutEvents",
		},
		{
			name: "7_aws_json_generic_target_fallback",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodPost, "http://localhost/", strings.NewReader(`{}`))
				r.Header.Set("Content-Type", "application/json")
				r.Header.Set("X-Amz-Target", "TrentService.Encrypt")
				return r
			},
			wantProto:   ProtocolAWSJSONGeneric,
			wantService: "kms",
			wantOp:      "Encrypt",
		},
		{
			name: "8_aws_query_post_form_sts",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodPost, "http://localhost/", strings.NewReader("Action=GetCallerIdentity&Version=2011-06-15"))
				r.Header.Set("Content-Type", "application/x-www-form-urlencoded; charset=utf-8")
				return r
			},
			wantProto:   ProtocolAWSQuery,
			wantService: "sts",
			wantOp:      "GetCallerIdentity",
			wantVersion: "2011-06-15",
		},
		{
			name: "8_aws_query_get_sns",
			req: func() *http.Request {
				return httptest.NewRequest(http.MethodGet, "http://localhost/?Action=Publish&Version=2010-03-31", nil)
			},
			wantProto:   ProtocolAWSQuery,
			wantService: "sns",
			wantOp:      "Publish",
			wantVersion: "2010-03-31",
		},
		{
			name: "8_aws_query_post_queue_path_purge",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodPost, "http://localhost/000000000000/orders", strings.NewReader("Action=PurgeQueue&Version=2012-11-05"))
				r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				return r
			},
			wantProto:   ProtocolAWSQuery,
			wantService: "sqs",
			wantOp:      "PurgeQueue",
			wantVersion: "2012-11-05",
		},
		{
			name: "8_aws_query_post_queue_path_list_dlq",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodPost, "http://localhost/000000000000/dlq-target", strings.NewReader("Action=ListDeadLetterSourceQueues"))
				r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				return r
			},
			wantProto:   ProtocolAWSQuery,
			wantService: "sqs",
			wantOp:      "ListDeadLetterSourceQueues",
		},
		{
			name: "9_azure_rest_blob_versioned",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodPut, "http://localhost/mycontainer/hello.txt", nil)
				r.Header.Set("x-ms-version", "2026-10-06")
				r.Header.Set("x-ms-blob-type", "BlockBlob")
				return r
			},
			wantProto:   ProtocolAzureREST,
			wantService: "azure-blob",
			wantVersion: "2026-10-06",
			wantSurface: "blob",
		},
		{
			name: "9_azure_rest_cosmos",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "http://localhost/dbs/mydb/colls/mycoll/docs/doc1", nil)
				r.Header.Set("x-ms-version", "2018-12-31")
				r.Header.Set("x-ms-documentdb-partitionkey", `["pk1"]`)
				return r
			},
			wantProto:   ProtocolAzureREST,
			wantService: "azure-cosmos",
			wantVersion: "2018-12-31",
			wantSurface: "cosmos",
		},
		{
			name: "9_azure_rest_table_odata",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodPost, "http://localhost/Tables", nil)
				r.Header.Set("x-ms-version", "2019-02-02")
				r.Header.Set("Accept", "application/json;odata=minimalmetadata")
				return r
			},
			wantProto:   ProtocolAzureREST,
			wantService: "azure-table",
			wantVersion: "2019-02-02",
			wantSurface: "table",
		},
		{
			name: "10_aws_s3_rest_xml_chunked",
			req: func() *http.Request {
				r := httptest.NewRequest(http.MethodPut, "http://localhost/my-bucket/dir/object.bin?partNumber=1&uploadId=u1", nil)
				r.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=AKIA/20261127/us-east-2/s3/aws4_request, SignedHeaders=host, Signature=abc")
				r.Header.Set("x-amz-content-sha256", ContentSHA256StreamingHMACTrailer)
				r.Header.Set("Content-Encoding", "aws-chunked")
				return r
			},
			wantProto:   ProtocolAWSS3RESTXML,
			wantService: "s3",
			wantChunked: true,
			wantBucket:  "my-bucket",
			wantKey:     "dir/object.bin",
			wantSubres:  "partNumber",
		},
		{
			name: "11_unknown_healthz",
			req: func() *http.Request {
				return httptest.NewRequest(http.MethodGet, "http://localhost/healthz/ready", nil)
			},
			wantProto: ProtocolUnknown,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Classify(tc.req())
			if err != nil {
				t.Fatalf("Classify() unexpected error: %v", err)
			}
			if got.Protocol != tc.wantProto {
				t.Errorf("Protocol = %q, want %q", got.Protocol, tc.wantProto)
			}
			if tc.wantService != "" && got.Service != tc.wantService {
				t.Errorf("Service = %q, want %q", got.Service, tc.wantService)
			}
			if tc.wantOp != "" && got.Operation != tc.wantOp {
				t.Errorf("Operation = %q, want %q", got.Operation, tc.wantOp)
			}
			if tc.wantVersion != "" && got.APIVersion != tc.wantVersion {
				t.Errorf("APIVersion = %q, want %q", got.APIVersion, tc.wantVersion)
			}
			if got.ExpectsEventStream != tc.wantEventStr {
				t.Errorf("ExpectsEventStream = %v, want %v", got.ExpectsEventStream, tc.wantEventStr)
			}
			if got.IsAWSChunked != tc.wantChunked {
				t.Errorf("IsAWSChunked = %v, want %v", got.IsAWSChunked, tc.wantChunked)
			}
			if tc.wantSurface != "" && got.AzureSurface != tc.wantSurface {
				t.Errorf("AzureSurface = %q, want %q", got.AzureSurface, tc.wantSurface)
			}
			if tc.wantBucket != "" && got.Bucket != tc.wantBucket {
				t.Errorf("Bucket = %q, want %q", got.Bucket, tc.wantBucket)
			}
			if tc.wantKey != "" && got.Key != tc.wantKey {
				t.Errorf("Key = %q, want %q", got.Key, tc.wantKey)
			}
			if tc.wantSubres != "" && got.Subresource != tc.wantSubres {
				t.Errorf("Subresource = %q, want %q", got.Subresource, tc.wantSubres)
			}
		})
	}
}

func TestClassifyS3SubresourceDeterminism(t *testing.T) {
	req := httptest.NewRequest(http.MethodPut, "http://example/my-bucket/my-key?partNumber=1&uploadId=abc123", nil)
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=AKIA/20261127/us-east-2/s3/aws4_request, SignedHeaders=host, Signature=abc")

	for i := 0; i < 100; i++ {
		got, err := Classify(req)
		if err != nil {
			t.Fatalf("iteration %d: Classify() err = %v", i, err)
		}
		if got.Protocol != ProtocolAWSS3RESTXML || got.Subresource != "partNumber" {
			t.Fatalf("iteration %d: got (%s, %q), want (aws_s3_rest_xml, %q)", i, got.Protocol, got.Subresource, "partNumber")
		}
	}

	// uploadId alone should still classify as uploadId.
	uploadOnly := httptest.NewRequest(http.MethodPost, "http://example/my-bucket/my-key?uploadId=abc123", nil)
	uploadOnly.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=AKIA/20261127/us-east-2/s3/aws4_request, SignedHeaders=host, Signature=abc")
	got, err := Classify(uploadOnly)
	if err != nil || got.Subresource != "uploadId" {
		t.Fatalf("uploadId-only classification = (%+v, %v), want Subresource=uploadId", got, err)
	}
}

type trackingReadCloser struct {
	io.Reader
	closed bool
}

func (trc *trackingReadCloser) Close() error {
	trc.closed = true
	return nil
}

func TestClassifyHardening(t *testing.T) {
	// Nil URL must not panic in Classify or IsAMQPWebSocketUpgrade.
	nilURLReq := &http.Request{Method: http.MethodPost, Header: make(http.Header)}
	if IsAMQPWebSocketUpgrade(nilURLReq) {
		t.Fatalf("IsAMQPWebSocketUpgrade(nil URL) = true, want false")
	}
	c, err := Classify(nilURLReq)
	if err != nil || c.Protocol != ProtocolUnknown {
		t.Fatalf("Classify(nil URL) = (%+v, %v), want (unknown, nil)", c, err)
	}

	// URL-encoded Cosmos DB Authorization headers on root GET / (GetDatabaseAccount).
	for _, auth := range []string{
		"type%3dmaster%26ver%3d1.0%26sig%3dabcdef",
		"type%3daad%26ver%3d1.0%26sig%3dabcdef",
	} {
		req := httptest.NewRequest(http.MethodGet, "http://localhost/", nil)
		req.Header.Set("Authorization", auth)
		req.Header.Set("x-ms-version", "2018-12-31")
		got, err := Classify(req)
		if err != nil {
			t.Fatalf("Classify(%q) err = %v", auth, err)
		}
		if got.Protocol != ProtocolAzureREST || got.AzureSurface != "cosmos" || got.Service != "azure-cosmos" {
			t.Fatalf("Classify(%q) = %+v, want azure-cosmos", auth, got)
		}
	}

	// Oversized query form restores exact bytes AND preserves origBody.Close().
	oversized := bytes.Repeat([]byte("z"), MaxQueryFormBytes+32)
	trc := &trackingReadCloser{Reader: bytes.NewReader(oversized)}
	req := httptest.NewRequest(http.MethodPost, "http://localhost/", nil)
	req.Body = trc
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if _, err := Classify(req); err != ErrQueryFormTooLarge {
		t.Fatalf("Classify(oversized) err = %v, want ErrQueryFormTooLarge", err)
	}
	gotBytes, err := io.ReadAll(req.Body)
	if err != nil || !bytes.Equal(gotBytes, oversized) {
		t.Fatalf("restored oversized body len=%d err=%v, want %d", len(gotBytes), err, len(oversized))
	}
	if err := req.Body.Close(); err != nil {
		t.Fatalf("Close() err = %v", err)
	}
	if !trc.closed {
		t.Fatalf("origBody.Close() was not propagated on ErrQueryFormTooLarge")
	}
}

func TestClassifyAWSQueryPreservesExactBodyAndRejectsOversized(t *testing.T) {
	rawForm := "Action=Publish&Message=hello+world%21&TopicArn=arn%3Aaws%3Asns%3Aus-east-2%3A123%3At&Version=2010-03-31"
	req := httptest.NewRequest(http.MethodPost, "http://localhost/", strings.NewReader(rawForm))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	c, err := Classify(req)
	if err != nil {
		t.Fatalf("Classify() err = %v", err)
	}
	if c.Protocol != ProtocolAWSQuery || c.Operation != "Publish" || c.Service != "sns" {
		t.Fatalf("unexpected classification: %+v", c)
	}

	gotBody, err := io.ReadAll(req.Body)
	if err != nil {
		t.Fatalf("reading restored body: %v", err)
	}
	if string(gotBody) != rawForm {
		t.Fatalf("restored body mismatch: got %q, want %q", string(gotBody), rawForm)
	}

	rc2, err := req.GetBody()
	if err != nil {
		t.Fatalf("GetBody() err = %v", err)
	}
	defer rc2.Close()
	gotBody2, _ := io.ReadAll(rc2)
	if string(gotBody2) != rawForm {
		t.Fatalf("GetBody() content mismatch")
	}

	// Oversized form body MUST fail bounded read with ErrQueryFormTooLarge.
	oversized := bytes.Repeat([]byte("a"), MaxQueryFormBytes+16)
	bigReq := httptest.NewRequest(http.MethodPost, "http://localhost/", bytes.NewReader(oversized))
	bigReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	_, err = Classify(bigReq)
	if err != ErrQueryFormTooLarge {
		t.Fatalf("oversized query form err = %v, want %v", err, ErrQueryFormTooLarge)
	}
}

func TestDemuxerRoutingAndConcurrency(t *testing.T) {
	d := NewDemuxer()
	d.Handle(ProtocolAWSJSON10, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, ok := ClassificationFromContext(r.Context())
		if !ok || c.Operation != "GetItem" {
			t.Errorf("missing classification in context: %+v", c)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ddb"))
	}))
	d.Handle(ProtocolAzureREST, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, ok := ClassificationFromContext(r.Context())
		if !ok || c.APIVersion != "2026-10-06" {
			t.Errorf("unexpected azure classification: %+v", c)
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("azure"))
	}))
	d.Default(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("fallback"))
	}))

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			var req *http.Request
			var wantCode int
			var wantBody string
			switch idx % 3 {
			case 0:
				req = httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{}`))
				req.Header.Set("Content-Type", ContentTypeAWSJSON10)
				req.Header.Set("X-Amz-Target", "DynamoDB_20120810.GetItem")
				wantCode, wantBody = http.StatusOK, "ddb"
			case 1:
				req = httptest.NewRequest(http.MethodPut, "/c/b", nil)
				req.Header.Set("x-ms-version", "2026-10-06")
				wantCode, wantBody = http.StatusCreated, "azure"
			default:
				req = httptest.NewRequest(http.MethodGet, "/healthz/live", nil)
				wantCode, wantBody = http.StatusAccepted, "fallback"
			}
			rec := httptest.NewRecorder()
			d.ServeHTTP(rec, req)
			if rec.Code != wantCode || rec.Body.String() != wantBody {
				t.Errorf("goroutine %d: got (%d, %q), want (%d, %q)", idx, rec.Code, rec.Body.String(), wantCode, wantBody)
			}
		}(i)
	}
	wg.Wait()
}

func TestClassifyAWSQueryConflictingActionAndVersion(t *testing.T) {
	conflictCases := []struct {
		name        string
		method      string
		url         string
		contentType string
		body        string
	}{
		{
			name:        "query_vs_form_action_form_urlencoded",
			method:      http.MethodPost,
			url:         "http://sts.local/?Action=AssumeRoleWithWebIdentity&Version=2011-06-15",
			contentType: "application/x-www-form-urlencoded",
			body:        "Action=GetSessionToken&Version=2011-06-15",
		},
		{
			name:        "query_vs_form_action_empty_content_type",
			method:      http.MethodPost,
			url:         "http://sts.local/?Action=AssumeRoleWithWebIdentity&Version=2011-06-15",
			contentType: "",
			body:        "Action=AssumeRole&Version=2011-06-15",
		},
		{
			name:        "query_vs_form_version_mismatch",
			method:      http.MethodPost,
			url:         "http://sts.local/?Action=GetCallerIdentity&Version=2011-06-15",
			contentType: "application/x-www-form-urlencoded",
			body:        "Action=GetCallerIdentity&Version=2010-03-31",
		},
		{
			name:   "duplicate_conflicting_query_action",
			method: http.MethodGet,
			url:    "http://sts.local/?Action=AssumeRoleWithWebIdentity&Action=GetSessionToken&Version=2011-06-15",
		},
		{
			name:   "duplicate_conflicting_query_version",
			method: http.MethodGet,
			url:    "http://sts.local/?Action=GetCallerIdentity&Version=2011-06-15&Version=2012-11-05",
		},
		{
			name:        "duplicate_conflicting_form_action",
			method:      http.MethodPost,
			url:         "http://sts.local/",
			contentType: "application/x-www-form-urlencoded",
			body:        "Action=AssumeRoleWithWebIdentity&Action=GetSessionToken&Version=2011-06-15",
		},
		{
			name:        "duplicate_conflicting_form_version",
			method:      http.MethodPost,
			url:         "http://sts.local/",
			contentType: "application/x-www-form-urlencoded",
			body:        "Action=GetCallerIdentity&Version=2011-06-15&Version=2010-03-31",
		},
	}

	for _, tc := range conflictCases {
		t.Run(tc.name, func(t *testing.T) {
			var body io.Reader
			if tc.body != "" {
				body = strings.NewReader(tc.body)
			}
			req := httptest.NewRequest(tc.method, tc.url, body)
			if tc.contentType != "" {
				req.Header.Set("Content-Type", tc.contentType)
			}
			_, err := Classify(req)
			if !errors.Is(err, ErrConflictingQueryParams) {
				t.Fatalf("Classify(%s) err = %v, want ErrConflictingQueryParams", tc.name, err)
			}
		})
	}

	// Control: identical Action and Version in both query and POST form body MUST succeed
	// and preserve exact r.Body + r.GetBody bytes for downstream SigV4/STS handlers.
	t.Run("identical_query_and_form_succeeds", func(t *testing.T) {
		rawBody := "Action=GetCallerIdentity&Version=2011-06-15"
		req := httptest.NewRequest(http.MethodPost, "http://sts.local/?Action=GetCallerIdentity&Version=2011-06-15", strings.NewReader(rawBody))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

		cls, err := Classify(req)
		if err != nil {
			t.Fatalf("Classify(identical query+form) err = %v", err)
		}
		if cls.Protocol != ProtocolAWSQuery || cls.Service != "sts" || cls.Operation != "GetCallerIdentity" || cls.APIVersion != "2011-06-15" {
			t.Fatalf("unexpected classification: %+v", cls)
		}
		got, err := io.ReadAll(req.Body)
		if err != nil || string(got) != rawBody {
			t.Fatalf("restored body = %q (err=%v), want %q", string(got), err, rawBody)
		}
		rc, err := req.GetBody()
		if err != nil {
			t.Fatalf("GetBody() err = %v", err)
		}
		defer rc.Close()
		got2, _ := io.ReadAll(rc)
		if string(got2) != rawBody {
			t.Fatalf("GetBody() = %q, want %q", string(got2), rawBody)
		}
	})
}

func TestDetectAzureSurfaceCosmosAndTable(t *testing.T) {
	cases := []struct {
		name        string
		method      string
		url         string
		contentType string
		wantSurface string
	}{
		{"cosmos_root_get", http.MethodGet, "http://localhost/", "application/json", "cosmos"},
		{"cosmos_addresses", http.MethodPost, "http://localhost/addresses", "application/json", "cosmos"},
		{"table_batch", http.MethodPost, "http://localhost/$batch", "multipart/mixed; boundary=batch_1", "table"},
		{"table_bridge_batch", http.MethodPost, "http://localhost/bridge/$batch", "multipart/mixed; boundary=batch_1", "table"},
		{"table_bridge_tables", http.MethodGet, "http://localhost/bridge/Tables", "application/json", "table"},
		{"table_bridge_entity", http.MethodPost, "http://localhost/bridge/vectable", "application/json", "table"},
		{"table_query_parens", http.MethodGet, "http://localhost/vectable()", "application/json", "table"},
		{"table_entity_pk_rk", http.MethodPatch, "http://localhost/vectable(PartitionKey='pk1',RowKey='rk1')", "application/json", "table"},
		{"eventgrid_topic_api_events", http.MethodPost, "http://localhost/topics/orders-topic/api/events?api-version=2018-01-01", "application/json", "eventgrid"},
		{"eventgrid_domain_api_events", http.MethodPost, "http://localhost/domains/orders-domain/api/events?api-version=2018-01-01", "application/json", "eventgrid"},
		{"eventgrid_bare_api_events", http.MethodPost, "http://localhost/api/events?api-version=2018-01-01", "application/json", "eventgrid"},
		{"eventgrid_ns_publish", http.MethodPost, "http://localhost/topics/orders-ns:publish?api-version=2024-06-01", "application/cloudevents-batch+json", "eventgrid"},
		{"eventgrid_ns_ack", http.MethodPost, "http://localhost/topics/orders-ns/eventsubscriptions/sub1:acknowledge?api-version=2024-06-01", "application/json", "eventgrid"},
		{"eventgrid_ns_release", http.MethodPost, "http://localhost/topics/orders-ns/eventsubscriptions/sub1:release?api-version=2024-06-01", "application/json", "eventgrid"},
		{"eventgrid_ns_reject", http.MethodPost, "http://localhost/topics/orders-ns/eventsubscriptions/sub1:reject?api-version=2024-06-01", "application/json", "eventgrid"},
		{"eventgrid_ns_renew", http.MethodPost, "http://localhost/topics/orders-ns/eventsubscriptions/sub1:renewLock?api-version=2024-06-01", "application/json", "eventgrid"},
		{"eventgrid_webhook_post", http.MethodPost, "http://localhost/_shim/webhook", "application/json", "eventgrid"},
		{"eventgrid_webhook_options", http.MethodOptions, "http://localhost/_shim/webhook", "", "eventgrid"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.url, nil)
			if tc.wantSurface != "eventgrid" {
				req.Header.Set("x-ms-version", "2020-07-15")
			}
			if tc.contentType != "" {
				req.Header.Set("Content-Type", tc.contentType)
			}
			got, err := Classify(req)
			if err != nil {
				t.Fatalf("Classify() err = %v", err)
			}
			if got.Protocol != ProtocolAzureREST || got.AzureSurface != tc.wantSurface {
				t.Errorf("Classify() = (%s, %q), want (%s, %q)", got.Protocol, got.AzureSurface, ProtocolAzureREST, tc.wantSurface)
			}
		})
	}
}

func TestDetectAzureSurfaceBlobExclusionGuardOnEventGridPaths(t *testing.T) {
	blobBlockReq := httptest.NewRequest(http.MethodPut, "http://localhost/container/api/events?comp=block", nil)
	blobBlockReq.Header.Set("X-Ms-Blob-Type", "BlockBlob")
	blobBlockReq.Header.Set("x-ms-version", "2026-10-06")
	gotBlock, err := Classify(blobBlockReq)
	if err != nil {
		t.Fatalf("Classify(blobBlockReq) err = %v", err)
	}
	if gotBlock.Protocol != ProtocolAzureREST || gotBlock.AzureSurface != "blob" {
		t.Fatalf("Classify(blobBlockReq) = (%s, %q), want (azure_rest, blob)", gotBlock.Protocol, gotBlock.AzureSurface)
	}

	blobRestypeReq := httptest.NewRequest(http.MethodPut, "http://localhost/container/topics/foo:publish?restype=container", nil)
	blobRestypeReq.Header.Set("x-ms-version", "2026-10-06")
	gotRestype, err := Classify(blobRestypeReq)
	if err != nil {
		t.Fatalf("Classify(blobRestypeReq) err = %v", err)
	}
	if gotRestype.Protocol != ProtocolAzureREST || gotRestype.AzureSurface != "blob" {
		t.Fatalf("Classify(blobRestypeReq) = (%s, %q), want (azure_rest, blob)", gotRestype.Protocol, gotRestype.AzureSurface)
	}

	whReq := httptest.NewRequest(http.MethodPost, "http://localhost/_shim/webhook", nil)
	gotWH, err := Classify(whReq)
	if err != nil {
		t.Fatalf("Classify(whReq) err = %v", err)
	}
	if gotWH.Protocol != ProtocolAzureREST || gotWH.AzureSurface != "eventgrid" {
		t.Fatalf("Classify(whReq) = (%s, %q), want (azure_rest, eventgrid)", gotWH.Protocol, gotWH.AzureSurface)
	}

	egReq := httptest.NewRequest(http.MethodPost, "http://localhost/topics/orders-topic/api/events?api-version=2018-01-01", nil)
	gotEG, err := Classify(egReq)
	if err != nil {
		t.Fatalf("Classify(egReq) err = %v", err)
	}
	if gotEG.Protocol != ProtocolAzureREST || gotEG.AzureSurface != "eventgrid" {
		t.Fatalf("Classify(egReq) = (%s, %q), want (azure_rest, eventgrid)", gotEG.Protocol, gotEG.AzureSurface)
	}
}

func TestClassifyBedrockAndAzureOpenAI(t *testing.T) {
	// 1. Bedrock SigV4 Converse MUST classify as bedrock JSON, NEVER S3 REST-XML (even with x-amz-content-sha256).
	brSigV4 := httptest.NewRequest(http.MethodPost, "http://localhost/model/us.anthropic.claude-sonnet-4/converse", strings.NewReader(`{"messages":[]}`))
	brSigV4.Header.Set("Content-Type", "application/json")
	brSigV4.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=ASIA123/20261129/us-east-1/bedrock/aws4_request, SignedHeaders=host;x-amz-date, Signature=deadbeef")
	brSigV4.Header.Set("X-Amz-Content-Sha256", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")
	got, err := Classify(brSigV4)
	if err != nil {
		t.Fatalf("Classify(brSigV4) err = %v", err)
	}
	if got.Protocol != ProtocolAWSJSONGeneric || got.Service != "bedrock" || got.Operation != "Converse" || got.ExpectsEventStream {
		t.Fatalf("Classify(brSigV4) = %+v, want (aws_json_generic, bedrock, Converse, stream=false)", got)
	}

	// 2. Bedrock ConverseStream with Bearer JWT + Accept EventStream -> bedrock + ExpectsEventStream=true.
	brStream := httptest.NewRequest(http.MethodPost, "http://localhost/model/anthropic.claude-sonnet-4-20250514-v1%3A0/converse-stream", strings.NewReader(`{}`))
	brStream.Header.Set("Content-Type", "application/json")
	brStream.Header.Set("Accept", ContentTypeEventStream)
	brStream.Header.Set("Authorization", "Bearer tok")
	gotStream, err := Classify(brStream)
	if err != nil {
		t.Fatalf("Classify(brStream) err = %v", err)
	}
	if gotStream.Protocol != ProtocolAWSJSONGeneric || gotStream.Service != "bedrock" || gotStream.Operation != "ConverseStream" || !gotStream.ExpectsEventStream {
		t.Fatalf("Classify(brStream) = %+v, want (aws_json_generic, bedrock, ConverseStream, stream=true)", gotStream)
	}

	// 3. Bedrock ApplyGuardrail -> bedrock ApplyGuardrail.
	brGuard := httptest.NewRequest(http.MethodPost, "http://localhost/guardrail/e2e-armor/version/DRAFT/apply", strings.NewReader(`{}`))
	brGuard.Header.Set("Content-Type", "application/json")
	gotGuard, err := Classify(brGuard)
	if err != nil {
		t.Fatalf("Classify(brGuard) err = %v", err)
	}
	if gotGuard.Protocol != ProtocolAWSJSONGeneric || gotGuard.Service != "bedrock" || gotGuard.Operation != "ApplyGuardrail" {
		t.Fatalf("Classify(brGuard) = %+v, want (aws_json_generic, bedrock, ApplyGuardrail)", gotGuard)
	}

	// 4. S3 request targeting a bucket named "model" with /s3/aws4_request MUST still classify as S3!
	s3ModelBucket := httptest.NewRequest(http.MethodPut, "http://localhost/model/foo/invoke", strings.NewReader("data"))
	s3ModelBucket.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=AKIA123/20261129/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abc")
	gotS3, err := Classify(s3ModelBucket)
	if err != nil {
		t.Fatalf("Classify(s3ModelBucket) err = %v", err)
	}
	if gotS3.Protocol != ProtocolAWSS3RESTXML || gotS3.Service != "s3" {
		t.Fatalf("Classify(s3ModelBucket) = %+v, want S3", gotS3)
	}

	// 5. Azure OpenAI /openai/deployments/...?api-version=... MUST classify as surface "openai" (NOT "blob").
	aoaiReq := httptest.NewRequest(http.MethodPost, "http://localhost/openai/deployments/gpt-4o/chat/completions?api-version=2024-10-21", strings.NewReader(`{}`))
	aoaiReq.Header.Set("Content-Type", "application/json")
	gotAOAI, err := Classify(aoaiReq)
	if err != nil {
		t.Fatalf("Classify(aoaiReq) err = %v", err)
	}
	if gotAOAI.Protocol != ProtocolAzureREST || gotAOAI.AzureSurface != "openai" || gotAOAI.Service != "azure-openai" {
		t.Fatalf("Classify(aoaiReq) = %+v, want (azure_rest, azure-openai, openai)", gotAOAI)
	}

	// 6. Azure OpenAI with api-key header and no ?api-version= MUST also classify as azure-openai.
	aoaiKeyReq := httptest.NewRequest(http.MethodPost, "http://localhost/openai/deployments/gpt-4o/embeddings", strings.NewReader(`{}`))
	aoaiKeyReq.Header.Set("api-key", "secret-key")
	gotAOAIKey, err := Classify(aoaiKeyReq)
	if err != nil {
		t.Fatalf("Classify(aoaiKeyReq) err = %v", err)
	}
	if gotAOAIKey.Protocol != ProtocolAzureREST || gotAOAIKey.AzureSurface != "openai" || gotAOAIKey.Service != "azure-openai" {
		t.Fatalf("Classify(aoaiKeyReq) = %+v, want (azure_rest, azure-openai, openai)", gotAOAIKey)
	}

	// 7. S3 PUT targeting a bucket named "openai" with /s3/aws4_request MUST classify as S3, not azure-openai.
	s3OpenAIBucket := httptest.NewRequest(http.MethodPut, "http://localhost/openai/obj", strings.NewReader("data"))
	s3OpenAIBucket.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=AKIA123/20261129/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abc")
	gotS3OpenAI, err := Classify(s3OpenAIBucket)
	if err != nil {
		t.Fatalf("Classify(s3OpenAIBucket) err = %v", err)
	}
	if gotS3OpenAI.Protocol != ProtocolAWSS3RESTXML || gotS3OpenAI.Service != "s3" {
		t.Fatalf("Classify(s3OpenAIBucket) = %+v, want (aws_s3_rest_xml, s3)", gotS3OpenAI)
	}

	// 8. OpenAI v1 & Azure OpenAI v1 routes (/v1/responses, /v1/chat/completions, /v1/embeddings, /openai/v1/responses)
	// MUST classify as azure_rest / azure-openai when not AWS SigV4.
	for _, p := range []string{
		"/v1/responses",
		"/v1/chat/completions",
		"/v1/embeddings",
		"/openai/v1/responses",
		"/openai/v1/chat/completions",
		"/openai/v1/embeddings",
	} {
		req := httptest.NewRequest(http.MethodPost, "http://localhost"+p, strings.NewReader(`{"model":"gpt-6-luna"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer test-jwt")
		got, err := Classify(req)
		if err != nil {
			t.Fatalf("Classify(%s) err = %v", p, err)
		}
		if got.Protocol != ProtocolAzureREST || got.AzureSurface != "openai" || got.Service != "azure-openai" {
			t.Fatalf("Classify(%s) = %+v, want (azure_rest, azure-openai, openai)", p, got)
		}
	}

	// 9. S3 SigV4 targeting bucket "v1" key "responses" MUST still classify as S3.
	s3V1 := httptest.NewRequest(http.MethodPut, "http://localhost/v1/responses", strings.NewReader("data"))
	s3V1.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=AKIA123/20261202/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abc")
	gotS3V1, err := Classify(s3V1)
	if err != nil {
		t.Fatalf("Classify(s3V1) err = %v", err)
	}
	if gotS3V1.Protocol != ProtocolAWSS3RESTXML || gotS3V1.Service != "s3" {
		t.Fatalf("Classify(s3V1) = %+v, want (aws_s3_rest_xml, s3)", gotS3V1)
	}
}

func TestClassifyStepFunctionsAndAzureLogicApps(t *testing.T) {
	// 1. Both AWSStepFunctions and AmazonStatesService classify as ProtocolAWSJSON10, Service "states".
	for _, target := range []string{"AWSStepFunctions.StartExecution", "AmazonStatesService.DescribeExecution"} {
		req := httptest.NewRequest(http.MethodPost, "http://localhost/", strings.NewReader(`{}`))
		req.Header.Set("Content-Type", ContentTypeAWSJSON10)
		req.Header.Set("X-Amz-Target", target)
		got, err := Classify(req)
		if err != nil {
			t.Fatalf("Classify(%s) err = %v", target, err)
		}
		if got.Protocol != ProtocolAWSJSON10 || got.Service != "states" {
			t.Fatalf("Classify(%s) = %+v, want (aws_json_1_0, states)", target, got)
		}
	}

	// 2. Azure Logic Apps trigger & Durable Functions webhook classify as azure-logicapps (NOT blob).
	for _, path := range []string{
		"http://localhost/workflows/order-wf/triggers/manual/paths/invoke?api-version=2016-06-01",
		"http://localhost/runtime/webhooks/durabletask/orchestrators/OrderSaga",
	} {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{}`))
		req.Header.Set("Content-Type", "application/json")
		got, err := Classify(req)
		if err != nil {
			t.Fatalf("Classify(%s) err = %v", path, err)
		}
		if got.Protocol != ProtocolAzureREST || got.Service != "azure-logicapps" || got.AzureSurface != "logicapps" {
			t.Fatalf("Classify(%s) = %+v, want (azure_rest, azure-logicapps, logicapps)", path, got)
		}
	}

	// 3. S3 bucket named "workflows" with S3 SigV4 MUST still classify as S3.
	s3Req := httptest.NewRequest(http.MethodPut, "http://localhost/workflows/order-wf/triggers/manual", strings.NewReader("data"))
	s3Req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=AKIA123/20261129/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abc")
	gotS3, err := Classify(s3Req)
	if err != nil {
		t.Fatalf("Classify(s3Req) err = %v", err)
	}
	if gotS3.Protocol != ProtocolAWSS3RESTXML || gotS3.Service != "s3" {
		t.Fatalf("Classify(s3Req) = %+v, want S3", gotS3)
	}
}

func TestClassifyCognitoEntraAndS3CollisionSafety(t *testing.T) {
	// 1. Cognito IDP & Cognito Identity JSON 1.1 / Generic.
	cogIDP := httptest.NewRequest(http.MethodPost, "http://localhost/", strings.NewReader(`{}`))
	cogIDP.Header.Set("Content-Type", ContentTypeAWSJSON11)
	cogIDP.Header.Set("X-Amz-Target", "AWSCognitoIdentityProviderService.InitiateAuth")
	gotIDP, err := Classify(cogIDP)
	if err != nil {
		t.Fatalf("Classify(CognitoIDP) err = %v", err)
	}
	if gotIDP.Protocol != ProtocolAWSJSON11 || gotIDP.Service != "cognito-idp" || gotIDP.Operation != "InitiateAuth" {
		t.Fatalf("Classify(CognitoIDP) = %+v, want (aws_json_1_1, cognito-idp, InitiateAuth)", gotIDP)
	}

	cogIdentity := httptest.NewRequest(http.MethodPost, "http://localhost/", strings.NewReader(`{}`))
	cogIdentity.Header.Set("Content-Type", "application/json")
	cogIdentity.Header.Set("X-Amz-Target", "AWSCognitoIdentityService.GetId")
	gotIdentity, err := Classify(cogIdentity)
	if err != nil {
		t.Fatalf("Classify(CognitoIdentity) err = %v", err)
	}
	if gotIdentity.Protocol != ProtocolAWSJSONGeneric || gotIdentity.Service != "cognito-identity" || gotIdentity.Operation != "GetId" {
		t.Fatalf("Classify(CognitoIdentity) = %+v, want (aws_json_generic, cognito-identity, GetId)", gotIdentity)
	}

	// 2. Entra OIDC / JWKS / OAuth2 with ?api-version= or x-ms-date MUST classify as "entra", NOT "blob".
	entraPaths := []string{
		"/.well-known/openid-configuration?api-version=1.0",
		"/contoso.onmicrosoft.com/B2C_1_susi/v2.0/.well-known/openid-configuration?api-version=2020-01-01",
		"/jwks.json?api-version=1.0",
		"/contoso.onmicrosoft.com/B2C_1_susi/discovery/v2.0/keys?api-version=1.0",
		"/oauth2/token?api-version=1.0",
		"/oauth2/userInfo?api-version=1.0",
		"/_blocking/beforeSignIn?api-version=1.0",
	}
	for _, p := range entraPaths {
		req := httptest.NewRequest(http.MethodGet, "http://localhost"+p, nil)
		got, err := Classify(req)
		if err != nil {
			t.Fatalf("Classify(%s) err = %v", p, err)
		}
		if got.Protocol != ProtocolAzureREST || got.AzureSurface != "entra" || got.Service != "azure-entra" {
			t.Fatalf("Classify(%s) = %+v, want (azure_rest, azure-entra, entra)", p, got)
		}
	}

	// 3. Microsoft Graph /v1.0/ and /beta/ classify as "entra" even without ?api-version=.
	for _, gp := range []string{"/v1.0/users", "/beta/users/alice"} {
		req := httptest.NewRequest(http.MethodGet, "http://localhost"+gp, nil)
		got, err := Classify(req)
		if err != nil {
			t.Fatalf("Classify(%s) err = %v", gp, err)
		}
		if got.Protocol != ProtocolAzureREST || got.AzureSurface != "entra" || got.Service != "azure-entra" {
			t.Fatalf("Classify(%s) = %+v, want (azure_rest, azure-entra, entra)", gp, got)
		}
	}

	// 4. S3 requests to buckets named v1.0, oauth2, jwks.json, .well-known MUST classify as S3, NOT entra.
	for _, s3p := range []string{"/v1.0/object", "/oauth2/token", "/jwks.json", "/.well-known/openid-configuration"} {
		s3Req := httptest.NewRequest(http.MethodPut, "http://localhost"+s3p, strings.NewReader("payload"))
		s3Req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=AKIA123/20261129/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abc")
		s3Req.Header.Set("x-amz-content-sha256", "UNSIGNED-PAYLOAD")
		gotS3, err := Classify(s3Req)
		if err != nil {
			t.Fatalf("Classify(s3 %s) err = %v", s3p, err)
		}
		if gotS3.Protocol != ProtocolAWSS3RESTXML || gotS3.Service != "s3" {
			t.Fatalf("Classify(s3 %s) = %+v, want S3", s3p, gotS3)
		}
	}

	// 5. POST /oauth2/token form-urlencoded without Action= must NOT match AWSQuery and must preserve body.
	formBody := "grant_type=authorization_code&code=abc123&client_id=c1"
	tokReq := httptest.NewRequest(http.MethodPost, "http://localhost/oauth2/token", strings.NewReader(formBody))
	tokReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	gotTok, err := Classify(tokReq)
	if err != nil {
		t.Fatalf("Classify(/oauth2/token) err = %v", err)
	}
	if gotTok.Protocol != ProtocolUnknown {
		t.Fatalf("Classify(/oauth2/token) = %+v, want ProtocolUnknown", gotTok)
	}
	restored, _ := io.ReadAll(tokReq.Body)
	if string(restored) != formBody {
		t.Fatalf("restored /oauth2/token body = %q, want %q", string(restored), formBody)
	}
}

func TestClassifyCosmosReorderedAADAndMultiAuthHeader(t *testing.T) {
	for _, hdr := range []string{
		"ver=1.0&type=aad&sig=forged.bad.jwt",
		"ver%3D1.0%26type%3Daad%26sig%3Dforged.bad.jwt",
		"ver=1.0&type%3daad&sig=forged%ZZ",
		"ver%3D1.0%26type%3Daad%26sig%3Dforged%ZZ",
		"type=aad&ver=1.0&sig=forged.bad.jwt&type=master",
		"sig=abc&ver=1.0&type=master",
	} {
		req := httptest.NewRequest(http.MethodGet, "http://localhost/dbs", nil)
		req.Header.Set("Authorization", hdr)
		cls, err := Classify(req)
		if err != nil {
			t.Fatalf("Classify(%q) err = %v", hdr, err)
		}
		if cls.Protocol != ProtocolAzureREST || cls.AzureSurface != "cosmos" {
			t.Fatalf("Classify(%q) = %+v, want (azure_rest, cosmos)", hdr, cls)
		}
	}

	reqDual := httptest.NewRequest(http.MethodGet, "http://localhost/mycontainer/myblob", nil)
	reqDual.Header.Add("Authorization", "Custom dummy")
	reqDual.Header.Add("Authorization", "SharedKey acct:sig")
	clsDual, err := Classify(reqDual)
	if err != nil {
		t.Fatalf("Classify(dual) err = %v", err)
	}
	if clsDual.Protocol != ProtocolAzureREST {
		t.Fatalf("Classify(dual) = %+v, want ProtocolAzureREST", clsDual)
	}

	// Bearer and Bearer<HTAB> prefixes must NOT be misclassified as Cosmos auth headers even if payload contains type=aad/master.
	for _, bearerHdr := range []string{
		"Bearer",
		"Bearer\t",
		"Bearer\tver=1.0&type=aad&sig=tok",
		"bEaReR\tver=1.0&type=master&sig=tok",
		"Bearer ver=1.0&type=aad&sig=tok",
	} {
		if isCosmosAuthHeader(bearerHdr) {
			t.Fatalf("isCosmosAuthHeader(%q) = true, want false", bearerHdr)
		}
		reqBearer := httptest.NewRequest(http.MethodGet, "http://localhost/dbs", nil)
		reqBearer.Header.Set("Authorization", bearerHdr)
		clsBearer, err := Classify(reqBearer)
		if err != nil {
			t.Fatalf("Classify(%q) err = %v", bearerHdr, err)
		}
		if clsBearer.Protocol != ProtocolUnknown {
			t.Fatalf("Classify(%q) = %+v, want ProtocolUnknown", bearerHdr, clsBearer)
		}
	}
}
