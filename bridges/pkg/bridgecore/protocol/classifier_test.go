package protocol

import (
	"bytes"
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
			wantService: "DynamoDB_20120810",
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
			wantService: "CloudWatch",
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
		})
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
