package errmap

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func TestFromErrorAndGRPCStatus(t *testing.T) {
	if FromError(nil) != nil {
		t.Fatalf("FromError(nil) != nil")
	}
	if FromGRPCStatus(status.New(codes.OK, "ok")) != nil {
		t.Fatalf("FromGRPCStatus(OK) != nil")
	}

	grpcCases := []struct {
		code     codes.Code
		wantKind ErrorKind
	}{
		{codes.NotFound, KindNotFound},
		{codes.AlreadyExists, KindAlreadyExists},
		{codes.FailedPrecondition, KindConditionalCheckFailed},
		{codes.Aborted, KindAborted},
		{codes.ResourceExhausted, KindThrottled},
		{codes.InvalidArgument, KindInvalidArgument},
		{codes.OutOfRange, KindInvalidArgument},
		{codes.PermissionDenied, KindPermissionDenied},
		{codes.Unauthenticated, KindUnauthenticated},
		{codes.DeadlineExceeded, KindDeadlineExceeded},
		{codes.Unavailable, KindUnavailable},
		{codes.Internal, KindInternal},
		{codes.Unknown, KindInternal},
		{codes.DataLoss, KindInternal},
		{codes.Canceled, KindInternal},
		{codes.Unimplemented, KindInternal},
	}
	for _, tc := range grpcCases {
		de := FromError(status.Error(tc.code, "msg-"+tc.code.String()))
		if de.Kind != tc.wantKind {
			t.Errorf("gRPC %s -> Kind=%q, want %q", tc.code, de.Kind, tc.wantKind)
		}
	}

	// cpguard.DeniedError -> KindPermissionDenied
	g := cpguard.New(cpguard.Config{})
	_, cpErr := g.Evaluate(context.Background(), cpguard.EvalRequest{
		Operation: "DeleteTable",
		Class:     cpguard.ClassControlDestructive,
		Resource:  "Orders",
	})
	de := FromError(cpErr)
	if de.Kind != KindPermissionDenied || !errors.Is(de, cpguard.ErrControlPlaneDenied) {
		t.Fatalf("cpguard error mapped to %+v", de)
	}

	// context.DeadlineExceeded / Canceled
	if FromError(context.DeadlineExceeded).Kind != KindDeadlineExceeded {
		t.Errorf("DeadlineExceeded kind mismatch")
	}
	if FromError(context.Canceled).Kind != KindInternal {
		t.Errorf("Canceled kind mismatch")
	}
}

func TestAWSJSONFormatting(t *testing.T) {
	// DynamoDB ConditionalCheckFailedException with Item + CRC32
	ddbErr := &DomainError{
		Kind:    KindConditionalCheckFailed,
		Message: "The conditional request failed",
		Item:    map[string]any{"pk": map[string]any{"S": "v1"}},
	}
	rec := httptest.NewRecorder()
	if err := WriteAWSJSON(rec, ddbErr, AWSJSONOptions{Service: AWSJSONDynamoDB}); err != nil {
		t.Fatalf("WriteAWSJSON err: %v", err)
	}
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != protocol.ContentTypeAWSJSON10 {
		t.Errorf("Content-Type = %q", ct)
	}
	wantCRC := protocol.FormatAWSCrc32Header(protocol.CRC32IEEE(rec.Body.Bytes()))
	if got := rec.Header().Get("X-Amz-Crc32"); got != wantCRC {
		t.Errorf("X-Amz-Crc32 = %q, want %q", got, wantCRC)
	}
	var parsed map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &parsed); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if parsed["__type"] != "com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException" {
		t.Errorf("__type = %v", parsed["__type"])
	}
	if parsed["message"] != "The conditional request failed" {
		t.Errorf("message = %v", parsed["message"])
	}
	if parsed["Item"] == nil {
		t.Errorf("expected Item to be emitted")
	}

	// DynamoDB TransactionCanceledException preserving ordered 3-element CancellationReasons
	txErr := &DomainError{
		Kind:    KindTransactionCanceled,
		Message: "Transaction cancelled, please refer cancellation reasons for specific reasons [None, ConditionalCheckFailed, None]",
		CancellationReasons: []CancellationReason{
			{Code: "None"},
			{Code: "ConditionalCheckFailed", Message: "item exists", Item: map[string]any{"pk": map[string]any{"S": "k2"}}},
			{Code: "None"},
		},
	}
	txWR := FormatAWSJSON(txErr, AWSJSONOptions{Service: AWSJSONDynamoDB})
	var txBody struct {
		Type                string               `json:"__type"`
		CancellationReasons []CancellationReason `json:"CancellationReasons"`
	}
	if err := json.Unmarshal(txWR.Body, &txBody); err != nil {
		t.Fatalf("unmarshal tx: %v", err)
	}
	if len(txBody.CancellationReasons) != 3 ||
		txBody.CancellationReasons[0].Code != "None" ||
		txBody.CancellationReasons[1].Code != "ConditionalCheckFailed" ||
		txBody.CancellationReasons[2].Code != "None" {
		t.Fatalf("CancellationReasons order/content mismatch: %+v", txBody.CancellationReasons)
	}

	// SQS JSON 1.0 emits x-amzn-query-error and NO x-amz-crc32
	sqsWR := FormatAWSJSON(&DomainError{Kind: KindContainerNotFound, Message: "missing queue"}, AWSJSONOptions{Service: AWSJSONSQS})
	if sqsWR.Headers.Get("X-Amz-Crc32") != "" {
		t.Errorf("SQS should not emit x-amz-crc32")
	}
	if got := sqsWR.Headers.Get("X-Amzn-Query-Error"); got != "AWS.SimpleQueueService.NonExistentQueue;Sender" {
		t.Errorf("SQS x-amzn-query-error = %q", got)
	}

	// JSON 1.1 services omit x-amz-crc32
	for _, svc := range []AWSJSONService{AWSJSONEventBridge, AWSJSONKinesis, AWSJSONSecretsManager, AWSJSONSSM, AWSJSONKMS} {
		wr := FormatAWSJSON(&DomainError{Kind: KindThrottled, Message: "rate limit"}, AWSJSONOptions{Service: svc})
		if wr.Headers.Get("Content-Type") != protocol.ContentTypeAWSJSON11 {
			t.Errorf("%s Content-Type = %q, want 1.1", svc, wr.Headers.Get("Content-Type"))
		}
		if wr.Headers.Get("X-Amz-Crc32") != "" {
			t.Errorf("%s must not emit x-amz-crc32", svc)
		}
	}
}

func TestAWSQueryXMLAndS3XMLFormatting(t *testing.T) {
	// Query XML escaping and Receiver type on 5xx
	qWR := FormatAWSQueryXML(&DomainError{Kind: KindInternal, Message: `bad <xml> & "quote"`}, AWSQueryXMLOptions{
		Xmlns: "http://sns.amazonaws.com/doc/2010-03-31/",
	})
	var qEnv protocol.AWSQueryErrorEnvelope
	if err := xml.Unmarshal(qWR.Body, &qEnv); err != nil {
		t.Fatalf("unmarshal query xml: %v", err)
	}
	if qWR.StatusCode != 500 || qEnv.Error.Type != "Receiver" || qEnv.Error.Message != `bad <xml> & "quote"` {
		t.Fatalf("unexpected query xml: status=%d env=%+v", qWR.StatusCode, qEnv)
	}

	// S3 REST-XML error mappings
	s3Cases := []struct {
		kind       ErrorKind
		wantStatus int
		wantCode   string
	}{
		{KindContainerNotFound, 404, "NoSuchBucket"},
		{KindNotFound, 404, "NoSuchKey"},
		{KindUploadNotFound, 404, "NoSuchUpload"},
		{KindThrottled, 503, "SlowDown"},
		{KindConditionalCheckFailed, 412, "PreconditionFailed"},
		{KindChecksumMismatch, 400, "BadDigest"},
		{KindPermissionDenied, 403, "AccessDenied"},
		{KindUnauthenticated, 403, "SignatureDoesNotMatch"},
	}
	for _, tc := range s3Cases {
		wr := FormatAWSS3XML(&DomainError{Kind: tc.kind, BucketName: "b1", Key: "k1"})
		if wr.StatusCode != tc.wantStatus {
			t.Errorf("S3 %s status = %d, want %d", tc.kind, wr.StatusCode, tc.wantStatus)
		}
		if wr.Headers.Get("X-Amz-Request-Id") == "" || wr.Headers.Get("X-Amz-Id-2") == "" {
			t.Errorf("S3 %s missing request/host headers", tc.kind)
		}
		var env protocol.S3ErrorEnvelope
		if err := xml.Unmarshal(wr.Body, &env); err != nil {
			t.Fatalf("S3 %s unmarshal: %v", tc.kind, err)
		}
		if env.Code != tc.wantCode {
			t.Errorf("S3 %s code = %q, want %q", tc.kind, env.Code, tc.wantCode)
		}
	}

	// S3 HEAD request -> empty body, headers preserved
	headReq := httptest.NewRequest(http.MethodHead, "/b1/k1", nil)
	headRec := httptest.NewRecorder()
	if err := WriteAWSS3XML(headRec, headReq, &DomainError{Kind: KindNotFound}, false); err != nil {
		t.Fatalf("WriteAWSS3XML HEAD err: %v", err)
	}
	if headRec.Code != 404 || headRec.Body.Len() != 0 || headRec.Header().Get("X-Amz-Request-Id") == "" {
		t.Fatalf("S3 HEAD mismatch: code=%d bodyLen=%d", headRec.Code, headRec.Body.Len())
	}
}

func TestAzureRESTAndAMQPFormatting(t *testing.T) {
	// Cosmos DB 404 document (substatus=0) vs container (substatus=1003)
	doc404 := FormatAzureREST(&DomainError{Kind: KindNotFound, Message: "doc missing"}, AzureRESTOptions{Flavor: AzureFlavorCosmos})
	if doc404.StatusCode != 404 || doc404.Headers.Get("X-Ms-Substatus") != "0" {
		t.Fatalf("Cosmos doc 404 = status %d substatus %q", doc404.StatusCode, doc404.Headers.Get("X-Ms-Substatus"))
	}

	coll404 := FormatAzureREST(&DomainError{Kind: KindContainerNotFound, Message: "container missing"}, AzureRESTOptions{Flavor: AzureFlavorCosmos})
	if coll404.StatusCode != 404 || coll404.Headers.Get("X-Ms-Substatus") != "1003" {
		t.Fatalf("Cosmos container 404 = status %d substatus %q", coll404.StatusCode, coll404.Headers.Get("X-Ms-Substatus"))
	}

	// Cosmos 429 RequestRateTooLarge + substatus 3200 + x-ms-retry-after-ms
	rate429 := FormatAzureREST(&DomainError{Kind: KindThrottled, RetryAfter: 350 * time.Millisecond}, AzureRESTOptions{Flavor: AzureFlavorCosmos})
	if rate429.StatusCode != 429 ||
		rate429.Headers.Get("X-Ms-Substatus") != "3200" ||
		rate429.Headers.Get("X-Ms-Error-Code") != "RequestRateTooLarge" ||
		rate429.Headers.Get("X-Ms-Retry-After-Ms") != "350" {
		t.Fatalf("Cosmos 429 mismatch: status=%d headers=%v", rate429.StatusCode, rate429.Headers)
	}

	// Cosmos 449 RetryWith
	retry449 := FormatAzureREST(&DomainError{Kind: KindTransactionConflict}, AzureRESTOptions{Flavor: AzureFlavorCosmos})
	if retry449.StatusCode != 449 || retry449.Headers.Get("X-Ms-Error-Code") != "RetryWith" {
		t.Fatalf("Cosmos 449 mismatch: status=%d code=%q", retry449.StatusCode, retry449.Headers.Get("X-Ms-Error-Code"))
	}

	// Storage XML + Retry-After + HEAD empty body
	req := httptest.NewRequest(http.MethodHead, "/c/b", nil)
	req.Header.Set("x-ms-version", "2026-10-06")
	rec := httptest.NewRecorder()
	if err := WriteAzureREST(rec, req, &DomainError{Kind: KindThrottled, RetryAfter: 1500 * time.Millisecond}, AzureRESTOptions{Flavor: AzureFlavorStorageXML}); err != nil {
		t.Fatalf("WriteAzureREST HEAD err: %v", err)
	}
	if rec.Code != 503 ||
		rec.Body.Len() != 0 ||
		rec.Header().Get("X-Ms-Error-Code") != "ServerBusy" ||
		rec.Header().Get("Retry-After") != "2" ||
		rec.Header().Get("X-Ms-Version") != "2026-10-06" {
		t.Fatalf("Storage XML HEAD mismatch: status=%d bodyLen=%d headers=%v", rec.Code, rec.Body.Len(), rec.Header())
	}

	// Azure JSON flavor
	aj := FormatAzureREST(&DomainError{Kind: KindPermissionDenied, Message: "forbidden"}, AzureRESTOptions{Flavor: AzureFlavorJSON})
	if aj.StatusCode != 403 || !strings.Contains(string(aj.Body), `"code":"Forbidden"`) {
		t.Fatalf("Azure JSON mismatch: status=%d body=%s", aj.StatusCode, string(aj.Body))
	}

	// Azure Table OData flavor
	tbl := FormatAzureREST(&DomainError{Kind: KindAlreadyExists, Message: "entity exists"}, AzureRESTOptions{Flavor: AzureFlavorTable, Version: "2019-02-02"})
	if tbl.StatusCode != 409 ||
		tbl.Headers.Get("Content-Type") != protocol.ContentTypeAzureODataMinimal ||
		tbl.Headers.Get("X-Ms-Error-Code") != "EntityAlreadyExists" ||
		!strings.Contains(string(tbl.Body), `"odata.error"`) {
		t.Fatalf("Azure Table mismatch: status=%d headers=%v body=%s", tbl.StatusCode, tbl.Headers, string(tbl.Body))
	}

	// AMQP condition symbols
	amqpCases := map[ErrorKind]string{
		KindThrottled:             AMQPConditionServerBusy,
		KindLinkStolen:            AMQPConditionLinkStolen,
		KindNotFound:              AMQPConditionNotFound,
		KindLockLost:              AMQPConditionMessageLockLost,
		KindSessionCannotBeLocked: AMQPConditionSessionCannotBeLocked,
		KindPayloadTooLarge:       AMQPConditionMessageSizeExceeded,
		KindInvalidArgument:       AMQPConditionInvalidField,
		KindPermissionDenied:      AMQPConditionUnauthorizedAccess,
		KindInternal:              AMQPConditionInternalError,
	}
	for kind, wantCond := range amqpCases {
		ae := ToAMQPError(&DomainError{Kind: kind, Message: "m"})
		if ae.Condition != wantCond {
			t.Errorf("AMQP %s -> %q, want %q", kind, ae.Condition, wantCond)
		}
	}
}

type okGRPCStatusErr struct{}

func (okGRPCStatusErr) Error() string { return "wrapped ok status" }
func (okGRPCStatusErr) GRPCStatus() *status.Status {
	return status.New(codes.OK, "ok")
}

func TestNilTypedDomainErrorAndGRPCStatusOKNoPanic(t *testing.T) {
	var typedNil *DomainError
	inputs := []struct {
		name string
		err  error
	}{
		{"typed_nil_domain_error", typedNil},
		{"non_nil_grpc_status_ok", okGRPCStatusErr{}},
	}

	for _, tc := range inputs {
		t.Run(tc.name, func(t *testing.T) {
			if wr := FormatAWSJSON(tc.err, AWSJSONOptions{Service: AWSJSONDynamoDB}); wr.StatusCode != http.StatusInternalServerError {
				t.Errorf("FormatAWSJSON status = %d, want 500", wr.StatusCode)
			}
			if wr := FormatAWSQueryXML(tc.err, AWSQueryXMLOptions{}); wr.StatusCode != http.StatusInternalServerError {
				t.Errorf("FormatAWSQueryXML status = %d, want 500", wr.StatusCode)
			}
			if wr := FormatAWSS3XML(tc.err); wr.StatusCode != http.StatusInternalServerError {
				t.Errorf("FormatAWSS3XML status = %d, want 500", wr.StatusCode)
			}
			if wr := FormatAzureREST(tc.err, AzureRESTOptions{Flavor: AzureFlavorCosmos}); wr.StatusCode != http.StatusInternalServerError {
				t.Errorf("FormatAzureREST status = %d, want 500", wr.StatusCode)
			}
			if ae := ToAMQPError(tc.err); ae.Condition != AMQPConditionInternalError {
				t.Errorf("ToAMQPError condition = %q, want %q", ae.Condition, AMQPConditionInternalError)
			}
		})
	}
}

func TestFormatAzureRESTHeadOnlyAndHardening(t *testing.T) {
	// FormatAzureREST must honor AzureRESTOptions.HeadOnly across all 3 flavors.
	for _, flavor := range []AzureFlavor{AzureFlavorCosmos, AzureFlavorStorageXML, AzureFlavorJSON} {
		wr := FormatAzureREST(&DomainError{Kind: KindNotFound, Message: "missing"}, AzureRESTOptions{
			Flavor:   flavor,
			Version:  "2026-10-06",
			HeadOnly: true,
		})
		if len(wr.Body) != 0 {
			t.Errorf("FormatAzureREST(%s, HeadOnly=true) body len = %d, want 0", flavor, len(wr.Body))
		}
		if cl := wr.Headers.Get("Content-Length"); cl != "" {
			t.Errorf("FormatAzureREST(%s, HeadOnly=true) Content-Length = %q, want empty", flavor, cl)
		}
		if wr.Headers.Get("X-Ms-Error-Code") == "" || wr.Headers.Get("X-Ms-Request-Id") == "" {
			t.Errorf("FormatAzureREST(%s, HeadOnly=true) missing x-ms-* error/request headers: %v", flavor, wr.Headers)
		}
	}

	// WriteAzureREST validates malformed x-ms-version and falls back to DefaultAzureStorageVersion.
	req := httptest.NewRequest(http.MethodGet, "/c/b", nil)
	req.Header["X-Ms-Version"] = []string{"2026-10-06\r\nX-Injected: 1"}
	rec := httptest.NewRecorder()
	if err := WriteAzureREST(rec, req, &DomainError{Kind: KindNotFound}, AzureRESTOptions{Flavor: AzureFlavorStorageXML}); err != nil {
		t.Fatalf("WriteAzureREST err: %v", err)
	}
	if got := rec.Header().Get("X-Ms-Version"); got != protocol.DefaultAzureStorageVersion {
		t.Errorf("WriteAzureREST invalid version echoed %q, want fallback %q", got, protocol.DefaultAzureStorageVersion)
	}

	// FormatAzureREST called directly must also validate opts.Version and fall back on malformed/CRLF input.
	for _, badVer := range []string{"2026-10-06\r\nEvil: 1", "2026-13-45", "../etc/passwd"} {
		directWR := FormatAzureREST(&DomainError{Kind: KindNotFound}, AzureRESTOptions{
			Flavor:  AzureFlavorStorageXML,
			Version: badVer,
		})
		if got := directWR.Headers.Get("X-Ms-Version"); got != protocol.DefaultAzureStorageVersion {
			t.Errorf("FormatAzureREST(Version=%q) set X-Ms-Version=%q, want fallback %q", badVer, got, protocol.DefaultAzureStorageVersion)
		}
	}

	// FormatAWSJSON defensive fallback when Item contains an unmarshalable value.
	badItemErr := &DomainError{
		Kind:    KindConditionalCheckFailed,
		Message: "conditional failed",
		Item:    map[string]any{"bad": func() {}},
	}
	wr := FormatAWSJSON(badItemErr, AWSJSONOptions{Service: AWSJSONDynamoDB})
	var parsed map[string]any
	if err := json.Unmarshal(wr.Body, &parsed); err != nil {
		t.Fatalf("FormatAWSJSON fallback produced invalid JSON: %v (raw=%q)", err, string(wr.Body))
	}
	if parsed["__type"] != "com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException" || parsed["message"] != "conditional failed" {
		t.Errorf("unexpected fallback payload: %+v", parsed)
	}
	wantCRC := protocol.FormatAWSCrc32Header(protocol.CRC32IEEE(wr.Body))
	if got := wr.Headers.Get("X-Amz-Crc32"); got != wantCRC {
		t.Errorf("X-Amz-Crc32 = %q, want %q", got, wantCRC)
	}
}

func TestSanitizeWireErrorMessages(t *testing.T) {
	leakErr := errors.New("rpc error: code = Unavailable desc = firestore unreachable\ngoroutine 42 [running]:\nmain.foo()")
	wr := FormatAWSJSON(leakErr, AWSJSONOptions{Service: AWSJSONDynamoDB})
	txt := string(wr.Body)
	if strings.Contains(txt, "goroutine ") || strings.Contains(txt, "rpc error: code =") {
		t.Fatalf("wire error leaked internal detail: %s", txt)
	}
	if !strings.Contains(txt, "firestore unreachable") {
		t.Errorf("expected sanitized description in wire error, got: %s", txt)
	}
}

func TestErrorOriginMappingAndWireHeaders(t *testing.T) {
	grpcOriginCases := []struct {
		code       codes.Code
		wantOrigin ErrorOrigin
	}{
		{codes.PermissionDenied, OriginGCPIAM},
		{codes.Unauthenticated, OriginGCPIAM},
		{codes.ResourceExhausted, OriginGCPQuota},
		{codes.Aborted, OriginGCPQuota},
		{codes.NotFound, OriginGCPBackend},
		{codes.AlreadyExists, OriginGCPBackend},
		{codes.FailedPrecondition, OriginGCPBackend},
		{codes.Unavailable, OriginGCPBackend},
		{codes.DeadlineExceeded, OriginGCPBackend},
		{codes.Internal, OriginGCPBackend},
		{codes.Unknown, OriginGCPBackend},
		{codes.DataLoss, OriginGCPBackend},
		{codes.Canceled, OriginGCPBackend},
		{codes.Unimplemented, OriginBridgeUnsupported},
		{codes.InvalidArgument, OriginBridgeValidation},
		{codes.OutOfRange, OriginBridgeValidation},
	}
	for _, tc := range grpcOriginCases {
		de := FromGRPCStatus(status.New(tc.code, "err"))
		if de.Origin != tc.wantOrigin {
			t.Errorf("FromGRPCStatus(%s).Origin = %q, want %q", tc.code, de.Origin, tc.wantOrigin)
		}
		wr := FormatAWSJSON(de, AWSJSONOptions{Service: AWSJSONDynamoDB})
		if got := wr.Headers.Get(HeaderBridgeErrorOrigin); got != string(tc.wantOrigin) {
			t.Errorf("FormatAWSJSON(%s) %s = %q, want %q", tc.code, HeaderBridgeErrorOrigin, got, tc.wantOrigin)
		}
	}

	// cpguard error -> bridge-cpguard
	g := cpguard.New(cpguard.Config{})
	_, cpErr := g.Evaluate(context.Background(), cpguard.EvalRequest{
		Operation: "DeleteTable",
		Class:     cpguard.ClassControlDestructive,
		Resource:  "Orders",
	})
	cpWR := FormatAWSJSON(cpErr, AWSJSONOptions{Service: AWSJSONDynamoDB})
	if got := cpWR.Headers.Get(HeaderBridgeErrorOrigin); got != string(OriginBridgeCPGuard) {
		t.Errorf("cpguard %s = %q, want %q", HeaderBridgeErrorOrigin, got, OriginBridgeCPGuard)
	}

	// Explicit DomainError.Origin overrides Kind-derived origin across all wire formatters.
	strictErr := &DomainError{
		Kind:       KindInvalidArgument,
		Origin:     OriginBridgeSemanticStrict,
		HTTPStatus: http.StatusBadRequest,
		Code:       "ValidationException",
		Message:    "strict guard rejected",
	}
	if got := FormatAWSJSON(strictErr, AWSJSONOptions{Service: AWSJSONDynamoDB}).Headers.Get(HeaderBridgeErrorOrigin); got != string(OriginBridgeSemanticStrict) {
		t.Errorf("FormatAWSJSON origin = %q", got)
	}
	if got := FormatAWSQueryXML(strictErr, AWSQueryXMLOptions{}).Headers.Get(HeaderBridgeErrorOrigin); got != string(OriginBridgeSemanticStrict) {
		t.Errorf("FormatAWSQueryXML origin = %q", got)
	}
	if got := FormatAWSS3XML(strictErr).Headers.Get(HeaderBridgeErrorOrigin); got != string(OriginBridgeSemanticStrict) {
		t.Errorf("FormatAWSS3XML origin = %q", got)
	}
	for _, flavor := range []AzureFlavor{AzureFlavorCosmos, AzureFlavorTable, AzureFlavorStorageXML, AzureFlavorJSON} {
		if got := FormatAzureREST(strictErr, AzureRESTOptions{Flavor: flavor}).Headers.Get(HeaderBridgeErrorOrigin); got != string(OriginBridgeSemanticStrict) {
			t.Errorf("FormatAzureREST(%s) origin = %q", flavor, got)
		}
	}

	// ToAMQPError populates Origin and Info["x-bridge-error-origin"].
	ae := ToAMQPError(status.Error(codes.ResourceExhausted, "quota exceeded"))
	if ae.Origin != OriginGCPQuota {
		t.Errorf("ToAMQPError.Origin = %q, want %q", ae.Origin, OriginGCPQuota)
	}
	if ae.Info == nil || ae.Info["x-bridge-error-origin"] != string(OriginGCPQuota) {
		t.Errorf("ToAMQPError.Info = %+v, want x-bridge-error-origin=%q", ae.Info, OriginGCPQuota)
	}

	// StatusFallbackOrigin covers 4xx/5xx cleanly.
	if got := StatusFallbackOrigin(http.StatusUnauthorized); got != OriginBridgeAuth {
		t.Errorf("StatusFallbackOrigin(401) = %q", got)
	}
	if got := StatusFallbackOrigin(http.StatusTooManyRequests); got != OriginGCPQuota {
		t.Errorf("StatusFallbackOrigin(429) = %q", got)
	}
	if got := StatusFallbackOrigin(http.StatusNotImplemented); got != OriginBridgeUnsupported {
		t.Errorf("StatusFallbackOrigin(501) = %q", got)
	}
	if got := StatusFallbackOrigin(http.StatusBadRequest); got != OriginBridgeValidation {
		t.Errorf("StatusFallbackOrigin(400) = %q", got)
	}
	if got := StatusFallbackOrigin(http.StatusInternalServerError); got != OriginBridgeInternal {
		t.Errorf("StatusFallbackOrigin(500) = %q", got)
	}
}
