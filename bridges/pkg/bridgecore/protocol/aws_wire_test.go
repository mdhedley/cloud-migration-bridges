package protocol

import (
	"encoding/json"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestAWSJSONWritersAndCRC32Middleware(t *testing.T) {
	rec := httptest.NewRecorder()
	err := WriteAWSJSONResponse(rec, http.StatusOK, map[string]any{"Item": map[string]any{"pk": map[string]string{"S": "v1"}}}, AWSJSONResponseOptions{
		Version:      "1.0",
		IncludeCRC32: true,
	})
	if err != nil {
		t.Fatalf("WriteAWSJSONResponse err: %v", err)
	}
	if rec.Header().Get("Content-Type") != ContentTypeAWSJSON10 {
		t.Errorf("Content-Type = %q", rec.Header().Get("Content-Type"))
	}
	if rec.Header().Get("X-Amzn-RequestId") == "" {
		t.Errorf("missing X-Amzn-RequestId")
	}
	wantCRC := FormatAWSCrc32Header(CRC32IEEE(rec.Body.Bytes()))
	if got := rec.Header().Get("X-Amz-Crc32"); got != wantCRC {
		t.Errorf("X-Amz-Crc32 = %q, want %q", got, wantCRC)
	}

	// Middleware WithAWSCRC32
	wrapped := WithAWSCRC32(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", ContentTypeAWSJSON10)
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"__type":"ConditionalCheckFailedException","message":"failed"}`))
	}))
	mwRec := httptest.NewRecorder()
	wrapped.ServeHTTP(mwRec, httptest.NewRequest(http.MethodPost, "/", nil))
	if mwRec.Code != http.StatusBadRequest {
		t.Errorf("mw status = %d, want 400", mwRec.Code)
	}
	if got := mwRec.Header().Get("X-Amz-Crc32"); got != FormatAWSCrc32Header(CRC32IEEE(mwRec.Body.Bytes())) {
		t.Errorf("mw X-Amz-Crc32 = %q, mismatch", got)
	}

	// Query mode header detection & WriteAWSJSONError
	qReq := httptest.NewRequest(http.MethodPost, "/", nil)
	qReq.Header.Set("x-amzn-query-mode", "true")
	if !IsAWSQueryMode(qReq) {
		t.Errorf("IsAWSQueryMode = false, want true")
	}
	errRec := httptest.NewRecorder()
	_ = WriteAWSJSONError(errRec, http.StatusBadRequest, "com.amazonaws.sqs#QueueDoesNotExist", "missing", AWSJSONResponseOptions{
		Version:    "1.0",
		QueryError: "AWS.SimpleQueueService.NonExistentQueue;Sender",
	})
	if errRec.Header().Get("X-Amzn-Query-Error") != "AWS.SimpleQueueService.NonExistentQueue;Sender" {
		t.Errorf("X-Amzn-Query-Error = %q", errRec.Header().Get("X-Amzn-Query-Error"))
	}
	var body map[string]string
	if err := json.Unmarshal(errRec.Body.Bytes(), &body); err != nil {
		t.Fatalf("unmarshal json error: %v", err)
	}
	if body["__type"] != "com.amazonaws.sqs#QueueDoesNotExist" || body["message"] != "missing" {
		t.Errorf("json error body = %+v", body)
	}
}

func TestAWSQueryXMLAndS3XMLWriters(t *testing.T) {
	// AWS Query XML Error
	qRec := httptest.NewRecorder()
	if err := WriteAWSQueryXMLError(qRec, http.StatusNotFound, "http://sns.amazonaws.com/doc/2010-03-31/", "NotFound", "Topic <missing> & gone", "req-123"); err != nil {
		t.Fatalf("WriteAWSQueryXMLError err: %v", err)
	}
	if qRec.Header().Get("Content-Type") != ContentTypeAWSXML {
		t.Errorf("Content-Type = %q", qRec.Header().Get("Content-Type"))
	}
	var env AWSQueryErrorEnvelope
	if err := xml.Unmarshal(qRec.Body.Bytes(), &env); err != nil {
		t.Fatalf("unmarshal query xml: %v", err)
	}
	if env.Error.Type != "Sender" || env.Error.Code != "NotFound" || env.Error.Message != "Topic <missing> & gone" || env.RequestID != "req-123" {
		t.Errorf("decoded query xml = %+v", env)
	}

	// S3 Error XML on GET and HEAD
	s3Rec := httptest.NewRecorder()
	if err := WriteS3ErrorXML(s3Rec, http.StatusNotFound, S3ErrorEnvelope{
		Code:       "NoSuchBucket",
		Message:    "The specified bucket does not exist",
		BucketName: "my-bucket",
	}, false); err != nil {
		t.Fatalf("WriteS3ErrorXML err: %v", err)
	}
	if s3Rec.Header().Get("X-Amz-Request-Id") == "" || s3Rec.Header().Get("X-Amz-Id-2") == "" {
		t.Errorf("missing S3 request/host ID headers")
	}
	var s3Env S3ErrorEnvelope
	if err := xml.Unmarshal(s3Rec.Body.Bytes(), &s3Env); err != nil {
		t.Fatalf("unmarshal s3 xml: %v", err)
	}
	if s3Env.Code != "NoSuchBucket" || s3Env.BucketName != "my-bucket" || s3Env.RequestID != s3Rec.Header().Get("X-Amz-Request-Id") {
		t.Errorf("s3 xml mismatch: %+v", s3Env)
	}

	headRec := httptest.NewRecorder()
	if err := WriteS3ErrorXML(headRec, http.StatusNotFound, S3ErrorEnvelope{Code: "NoSuchKey"}, true); err != nil {
		t.Fatalf("WriteS3ErrorXML HEAD err: %v", err)
	}
	if headRec.Body.Len() != 0 {
		t.Errorf("HEAD body length = %d, want 0", headRec.Body.Len())
	}
	if headRec.Header().Get("X-Amz-Request-Id") == "" {
		t.Errorf("HEAD missing X-Amz-Request-Id")
	}

	if got := FormatS3ETag("d41d8cd98f00b204e9800998ecf8427e"); got != `"d41d8cd98f00b204e9800998ecf8427e"` {
		t.Errorf("FormatS3ETag = %q", got)
	}
}
