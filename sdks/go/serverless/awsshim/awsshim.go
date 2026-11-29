package awsshim

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/mdhedley/gcp-migration-bridges/sdks/go/core"
	"github.com/mdhedley/gcp-migration-bridges/sdks/go/serverless"
)

const strictMaxSyncBytes = 6 * 1024 * 1024

// HandlerOptions configures Stage 2 AWS Lambda adapter behavior.
type HandlerOptions struct {
	SchemaMode      core.SchemaMode
	BoundAuditActor *core.AuditActor
	AWSRegion       string
	AWSAccountID    string
}

// NativeHTTPRequest exposes the underlying *http.Request from ctx (Stage 2 .native escape hatch).
func NativeHTTPRequest(ctx context.Context) *http.Request {
	return serverless.NativeHTTPRequest(ctx)
}

// EncodeS3ObjectKey URL-encodes S3 object key segments preserving '/' so '+' becomes '%2B'.
func EncodeS3ObjectKey(key string) string {
	parts := strings.Split(key, "/")
	for i, p := range parts {
		parts[i] = url.QueryEscape(p)
	}
	return strings.Join(parts, "/")
}

// APIGatewayV2Request mirrors the AWS Lambda APIGW v2 HTTP payload.
type APIGatewayV2Request struct {
	Version               string            `json:"version"`
	RouteKey              string            `json:"routeKey"`
	RawPath               string            `json:"rawPath"`
	RawQueryString        string            `json:"rawQueryString"`
	Cookies               []string          `json:"cookies"`
	Headers               map[string]string `json:"headers"`
	QueryStringParameters map[string]string `json:"queryStringParameters,omitempty"`
	Body                  string            `json:"body"`
	IsBase64Encoded       bool              `json:"isBase64Encoded"`
}

// APIGatewayV2Response mirrors the AWS Lambda APIGW v2 response payload.
type APIGatewayV2Response struct {
	StatusCode      int               `json:"statusCode"`
	Headers         map[string]string `json:"headers,omitempty"`
	Cookies         []string          `json:"cookies,omitempty"`
	Body            string            `json:"body,omitempty"`
	IsBase64Encoded bool              `json:"isBase64Encoded,omitempty"`
}

// APIGatewayV1Request mirrors the AWS Lambda APIGW v1 / ALB HTTP payload.
type APIGatewayV1Request struct {
	Resource                        string              `json:"resource"`
	Path                            string              `json:"path"`
	HTTPMethod                      string              `json:"httpMethod"`
	Headers                         map[string]string   `json:"headers"`
	MultiValueHeaders               map[string][]string `json:"multiValueHeaders"`
	QueryStringParameters           map[string]string   `json:"queryStringParameters,omitempty"`
	MultiValueQueryStringParameters map[string][]string `json:"multiValueQueryStringParameters,omitempty"`
	Body                            string              `json:"body"`
	IsBase64Encoded                 bool                `json:"isBase64Encoded"`
}

// APIGatewayV1Response mirrors the AWS Lambda APIGW v1 / ALB response payload.
type APIGatewayV1Response struct {
	StatusCode        int                 `json:"statusCode"`
	Headers           map[string]string   `json:"headers,omitempty"`
	MultiValueHeaders map[string][]string `json:"multiValueHeaders,omitempty"`
	Body              string              `json:"body,omitempty"`
	IsBase64Encoded   bool                `json:"isBase64Encoded,omitempty"`
}

// SQSBatchResponse captures partial batch item failures.
type SQSBatchResponse struct {
	BatchItemFailures []map[string]string `json:"batchItemFailures"`
}

// APIGatewayV2Handler adapts an AWS Lambda APIGW v2 handler onto net/http.Handler.
func APIGatewayV2Handler(fn func(context.Context, APIGatewayV2Request) (APIGatewayV2Response, error)) http.Handler {
	return APIGatewayV2HandlerWithOptions(fn, HandlerOptions{})
}

// APIGatewayV2HandlerWithOptions adapts an AWS Lambda APIGW v2 handler with explicit options.
func APIGatewayV2HandlerWithOptions(
	fn func(context.Context, APIGatewayV2Request) (APIGatewayV2Response, error),
	opts HandlerOptions,
) http.Handler {
	mode, bound, _, _ := resolveOptions(opts)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := applyActor(r.Context(), r, bound)
		body, err := io.ReadAll(io.LimitReader(r.Body, strictMaxSyncBytes+1))
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "read body failed")
			return
		}
		if mode == core.StrictEnvelope && len(body) > strictMaxSyncBytes {
			writeJSONError(w, http.StatusRequestEntityTooLarge, "request payload exceeds 6 MiB strict envelope limit")
			return
		}
		if len(body) > strictMaxSyncBytes {
			writeJSONError(w, http.StatusRequestEntityTooLarge, "payload too large")
			return
		}

		hdrs := make(map[string]string, len(r.Header))
		for k, vals := range r.Header {
			hdrs[strings.ToLower(k)] = strings.Join(vals, ",")
		}
		var cookies []string
		for _, c := range r.Header.Values("Cookie") {
			for _, part := range strings.Split(c, ";") {
				if trimmed := strings.TrimSpace(part); trimmed != "" {
					cookies = append(cookies, trimmed)
				}
			}
		}
		if cookies == nil {
			cookies = []string{}
		}

		qs := map[string]string{}
		if r.URL != nil {
			for k, vals := range r.URL.Query() {
				qs[k] = strings.Join(vals, ",")
			}
		}

		isBin := isBinaryPayload(r.Header.Get("Content-Type"), body)
		bodyStr := string(body)
		if isBin {
			bodyStr = base64.StdEncoding.EncodeToString(body)
		}

		rawPath := "/"
		rawQuery := ""
		if r.URL != nil {
			if r.URL.Path != "" {
				rawPath = r.URL.Path
			}
			rawQuery = r.URL.RawQuery
		}

		ev := APIGatewayV2Request{
			Version:               "2.0",
			RouteKey:              "$default",
			RawPath:               rawPath,
			RawQueryString:        rawQuery,
			Cookies:               cookies,
			Headers:               hdrs,
			QueryStringParameters: qs,
			Body:                  bodyStr,
			IsBase64Encoded:       isBin,
		}
		resp, err := fn(ctx, ev)
		if err != nil {
			writeJSONError(w, http.StatusBadGateway, "function invocation failed")
			return
		}
		for k, v := range resp.Headers {
			w.Header().Set(k, v)
		}
		for _, c := range resp.Cookies {
			w.Header().Add("Set-Cookie", c)
		}
		if mode == core.StrictEnvelope {
			applyStrictHTTPHeaders(w.Header(), r)
		}
		status := resp.StatusCode
		if status == 0 {
			status = http.StatusOK
		}
		outBody := []byte(resp.Body)
		if resp.IsBase64Encoded {
			if dec, err := base64.StdEncoding.DecodeString(resp.Body); err == nil {
				outBody = dec
			}
		}
		w.WriteHeader(status)
		_, _ = w.Write(outBody)
	})
}

// APIGatewayV1Handler adapts an AWS Lambda APIGW v1 / ALB handler onto net/http.Handler.
func APIGatewayV1Handler(fn func(context.Context, APIGatewayV1Request) (APIGatewayV1Response, error)) http.Handler {
	return APIGatewayV1HandlerWithOptions(fn, HandlerOptions{})
}

// APIGatewayV1HandlerWithOptions adapts an AWS Lambda APIGW v1 / ALB handler with explicit options.
func APIGatewayV1HandlerWithOptions(
	fn func(context.Context, APIGatewayV1Request) (APIGatewayV1Response, error),
	opts HandlerOptions,
) http.Handler {
	mode, bound, _, _ := resolveOptions(opts)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := applyActor(r.Context(), r, bound)
		body, err := io.ReadAll(io.LimitReader(r.Body, strictMaxSyncBytes+1))
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "read body failed")
			return
		}
		if mode == core.StrictEnvelope && len(body) > strictMaxSyncBytes {
			writeJSONError(w, http.StatusRequestEntityTooLarge, "request payload exceeds 6 MiB strict envelope limit")
			return
		}
		if len(body) > strictMaxSyncBytes {
			writeJSONError(w, http.StatusRequestEntityTooLarge, "payload too large")
			return
		}

		hdrs := make(map[string]string, len(r.Header))
		multiHdrs := make(map[string][]string, len(r.Header))
		for k, vals := range r.Header {
			lk := strings.ToLower(k)
			hdrs[lk] = strings.Join(vals, ",")
			multiHdrs[lk] = append([]string(nil), vals...)
		}

		var qsSingle map[string]string
		var qsMulti map[string][]string
		if r.URL != nil && len(r.URL.Query()) > 0 {
			qsSingle = make(map[string]string)
			qsMulti = make(map[string][]string)
			for k, vals := range r.URL.Query() {
				if len(vals) > 0 {
					qsSingle[k] = vals[0]
					qsMulti[k] = vals
				}
			}
		}

		isBin := isBinaryPayload(r.Header.Get("Content-Type"), body)
		bodyStr := string(body)
		if isBin {
			bodyStr = base64.StdEncoding.EncodeToString(body)
		}

		path := "/"
		if r.URL != nil && r.URL.Path != "" {
			path = r.URL.Path
		}

		ev := APIGatewayV1Request{
			Resource:                        "/{proxy+}",
			Path:                            path,
			HTTPMethod:                      r.Method,
			Headers:                         hdrs,
			MultiValueHeaders:               multiHdrs,
			QueryStringParameters:           qsSingle,
			MultiValueQueryStringParameters: qsMulti,
			Body:                            bodyStr,
			IsBase64Encoded:                 isBin,
		}
		resp, err := fn(ctx, ev)
		if err != nil {
			writeJSONError(w, http.StatusBadGateway, "function invocation failed")
			return
		}
		for k, v := range resp.Headers {
			w.Header().Set(k, v)
		}
		for k, vals := range resp.MultiValueHeaders {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		if mode == core.StrictEnvelope {
			applyStrictHTTPHeaders(w.Header(), r)
		}
		status := resp.StatusCode
		if status == 0 {
			status = http.StatusOK
		}
		outBody := []byte(resp.Body)
		if resp.IsBase64Encoded {
			if dec, err := base64.StdEncoding.DecodeString(resp.Body); err == nil {
				outBody = dec
			}
		}
		w.WriteHeader(status)
		_, _ = w.Write(outBody)
	})
}

// SQSPushHandler adapts a Lambda SQS handler onto Pub/Sub push HTTP delivery.
func SQSPushHandler(fn func(context.Context, map[string]any) (SQSBatchResponse, error)) http.Handler {
	return SQSPushHandlerWithOptions(fn, HandlerOptions{})
}

// SQSPushHandlerWithOptions adapts a Lambda SQS handler with explicit options.
func SQSPushHandlerWithOptions(
	fn func(context.Context, map[string]any) (SQSBatchResponse, error),
	opts HandlerOptions,
) http.Handler {
	mode, bound, region, _ := resolveOptions(opts)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 10*1024*1024))
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "invalid Pub/Sub JSON")
			return
		}
		var raw map[string]json.RawMessage
		if err := json.Unmarshal(body, &raw); err != nil || raw == nil {
			writeJSONError(w, http.StatusBadRequest, "invalid Pub/Sub JSON")
			return
		}
		var msgMap map[string]json.RawMessage
		if rawMsg, ok := raw["message"]; ok && string(bytes.TrimSpace(rawMsg)) != "null" {
			if err := json.Unmarshal(rawMsg, &msgMap); err != nil || msgMap == nil {
				writeJSONError(w, http.StatusBadRequest, "invalid Pub/Sub message")
				return
			}
		}
		var decodedBytes []byte
		if rawData, ok := msgMap["data"]; ok && string(bytes.TrimSpace(rawData)) != "null" {
			var dataStr string
			if err := json.Unmarshal(rawData, &dataStr); err != nil {
				writeJSONError(w, http.StatusBadRequest, "invalid base64 message.data")
				return
			}
			if dataStr != "" {
				if strings.ContainsAny(dataStr, "\r\n") {
					writeJSONError(w, http.StatusBadRequest, "invalid base64 message.data")
					return
				}
				dec, err := base64.StdEncoding.DecodeString(dataStr)
				if err != nil || !utf8.Valid(dec) {
					writeJSONError(w, http.StatusBadRequest, "invalid base64 message.data")
					return
				}
				decodedBytes = dec
			}
		}
		if rawAttrs, ok := msgMap["attributes"]; ok && string(bytes.TrimSpace(rawAttrs)) != "null" {
			var msgAttrs map[string]any
			if err := json.Unmarshal(rawAttrs, &msgAttrs); err != nil || msgAttrs == nil {
				writeJSONError(w, http.StatusBadRequest, "invalid Pub/Sub attributes")
				return
			}
		}
		attempt := 1
		if rawAttempt, ok := raw["deliveryAttempt"]; ok && string(bytes.TrimSpace(rawAttempt)) != "null" {
			var parsedAttempt int
			if err := json.Unmarshal(rawAttempt, &parsedAttempt); err != nil {
				writeJSONError(w, http.StatusBadRequest, "invalid Pub/Sub deliveryAttempt")
				return
			}
			attempt = parsedAttempt
		}
		var msgID string
		if rawID, ok := msgMap["messageId"]; ok && string(bytes.TrimSpace(rawID)) != "null" {
			_ = json.Unmarshal(rawID, &msgID)
		}
		if msgID == "" {
			msgID = serverless.NewUUID()
		}
		var orderingKey string
		if rawOrd, ok := msgMap["orderingKey"]; ok && string(bytes.TrimSpace(rawOrd)) != "null" {
			_ = json.Unmarshal(rawOrd, &orderingKey)
		}
		decoded := string(decodedBytes)
		attrs := map[string]string{
			"ApproximateReceiveCount": strconv.Itoa(attempt),
		}
		if orderingKey != "" {
			attrs["MessageGroupId"] = orderingKey
		}
		if mode == core.StrictEnvelope {
			attrs["MessageEnvelopeMode"] = "STRICT_ENVELOPE"
		} else {
			var inner map[string]any
			if err := json.Unmarshal(decodedBytes, &inner); err == nil {
				if t, _ := inner["Type"].(string); t == "Notification" {
					if m, ok := inner["Message"].(string); ok {
						decoded = m
					}
				}
			}
		}
		ev := map[string]any{
			"Records": []map[string]any{
				{
					"messageId":     msgID,
					"receiptHandle": "pubsub-push-" + msgID,
					"body":          decoded,
					"attributes":    attrs,
					"eventSource":   "aws:sqs",
					"awsRegion":     region,
				},
			},
		}
		ctx := applyActor(r.Context(), r, bound)
		res, err := fn(ctx, ev)
		if err != nil || len(res.BatchItemFailures) > 0 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(res)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(res)
	})
}

// S3CloudEventHandler adapts an AWS Lambda S3 handler onto Eventarc GCS CloudEvents (%2B key safe).
func S3CloudEventHandler(fn func(context.Context, map[string]any) error) http.Handler {
	return S3CloudEventHandlerWithOptions(fn, HandlerOptions{})
}

// S3CloudEventHandlerWithOptions adapts an AWS Lambda S3 handler with explicit options.
func S3CloudEventHandlerWithOptions(
	fn func(context.Context, map[string]any) error,
	opts HandlerOptions,
) http.Handler {
	mode, bound, region, _ := resolveOptions(opts)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 10*1024*1024))
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "read body failed")
			return
		}
		var obj map[string]any
		if err := json.Unmarshal(body, &obj); err != nil {
			writeJSONError(w, http.StatusBadRequest, "invalid CloudEvent JSON")
			return
		}
		if mode == core.StrictEnvelope {
			if evStr, _ := obj["Event"].(string); evStr == "s3:TestEvent" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"event":"s3:TestEvent"}`))
				return
			}
		}

		bucket, _ := obj["bucket"].(string)
		name, _ := obj["name"].(string)
		generation := fmt.Sprintf("%v", obj["generation"])
		if obj["generation"] == nil {
			generation = ""
		}
		var size int64
		switch s := obj["size"].(type) {
		case float64:
			size = int64(s)
		case string:
			size, _ = strconv.ParseInt(s, 10, 64)
		}

		ceType := strings.TrimSpace(r.Header.Get("ce-type"))
		evName := "ObjectCreated:Put"
		if strings.HasSuffix(ceType, ".deleted") {
			evName = "ObjectRemoved:Delete"
		}
		s3Block := map[string]any{
			"s3SchemaVersion": "1.0",
			"bucket": map[string]any{
				"name": bucket,
				"arn":  "arn:aws:s3:::" + bucket,
			},
			"object": map[string]any{
				"key":       EncodeS3ObjectKey(name),
				"size":      size,
				"versionId": generation,
			},
		}
		if mode == core.StrictEnvelope {
			s3Block["configurationId"] = "strict-envelope"
		}
		ev := map[string]any{
			"Records": []map[string]any{
				{
					"eventVersion": "2.1",
					"eventSource":  "aws:s3",
					"awsRegion":    region,
					"eventName":    evName,
					"s3":           s3Block,
				},
			},
		}
		ctx := applyActor(r.Context(), r, bound)
		if fn != nil {
			if err := fn(ctx, ev); err != nil {
				writeJSONError(w, http.StatusInternalServerError, "s3 handler failed")
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	})
}

// FirestoreFieldsToDdb converts Firestore document fields into DynamoDB AttributeValue JSON.
func FirestoreFieldsToDdb(fields map[string]any) map[string]any {
	out := make(map[string]any, len(fields))
	for k, raw := range fields {
		if m, ok := raw.(map[string]any); ok {
			if conv := firestoreValueToDdb(m); conv != nil {
				out[k] = conv
			}
		}
	}
	return out
}

func firestoreValueToDdb(val map[string]any) map[string]any {
	_, hasNull := val["nullValue"]
	switch {
	case val["stringValue"] != nil:
		return map[string]any{"S": fmt.Sprintf("%v", val["stringValue"])}
	case val["integerValue"] != nil:
		return map[string]any{"N": fmt.Sprintf("%v", val["integerValue"])}
	case val["doubleValue"] != nil:
		if f, ok := val["doubleValue"].(float64); ok {
			return map[string]any{"N": strconv.FormatFloat(f, 'f', -1, 64)}
		}
		return map[string]any{"N": fmt.Sprintf("%v", val["doubleValue"])}
	case val["booleanValue"] != nil:
		b, _ := val["booleanValue"].(bool)
		return map[string]any{"BOOL": b}
	case hasNull:
		return map[string]any{"NULL": true}
	case val["bytesValue"] != nil:
		return map[string]any{"B": fmt.Sprintf("%v", val["bytesValue"])}
	case val["timestampValue"] != nil:
		return map[string]any{"S": fmt.Sprintf("%v", val["timestampValue"])}
	case val["referenceValue"] != nil:
		return map[string]any{"S": fmt.Sprintf("%v", val["referenceValue"])}
	case val["arrayValue"] != nil:
		var list []any
		if arrMap, ok := val["arrayValue"].(map[string]any); ok {
			if vals, ok := arrMap["values"].([]any); ok {
				for _, item := range vals {
					if im, ok := item.(map[string]any); ok {
						if conv := firestoreValueToDdb(im); conv != nil {
							list = append(list, conv)
						}
					}
				}
			}
		}
		if list == nil {
			list = []any{}
		}
		return map[string]any{"L": list}
	case val["mapValue"] != nil:
		if mapObj, ok := val["mapValue"].(map[string]any); ok {
			if subFields, ok := mapObj["fields"].(map[string]any); ok {
				return map[string]any{"M": FirestoreFieldsToDdb(subFields)}
			}
		}
		return map[string]any{"M": map[string]any{}}
	default:
		return nil
	}
}

// DynamoDBCloudEventHandler adapts an AWS Lambda DynamoDB Streams handler onto Firestore CloudEvents.
func DynamoDBCloudEventHandler(fn func(context.Context, map[string]any) error) http.Handler {
	return DynamoDBCloudEventHandlerWithOptions(fn, HandlerOptions{})
}

// DynamoDBCloudEventHandlerWithOptions adapts a DynamoDB Streams handler with explicit options.
func DynamoDBCloudEventHandlerWithOptions(
	fn func(context.Context, map[string]any) error,
	opts HandlerOptions,
) http.Handler {
	_, bound, region, _ := resolveOptions(opts)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 10*1024*1024))
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "read body failed")
			return
		}
		var docEv struct {
			Value *struct {
				Fields map[string]any `json:"fields"`
			} `json:"value"`
			OldValue *struct {
				Fields map[string]any `json:"fields"`
			} `json:"oldValue"`
		}
		if err := json.Unmarshal(body, &docEv); err != nil {
			writeJSONError(w, http.StatusBadRequest, "invalid CloudEvent JSON")
			return
		}
		var newImg, oldImg map[string]any
		if docEv.Value != nil && len(docEv.Value.Fields) > 0 {
			newImg = FirestoreFieldsToDdb(docEv.Value.Fields)
		}
		if docEv.OldValue != nil && len(docEv.OldValue.Fields) > 0 {
			oldImg = FirestoreFieldsToDdb(docEv.OldValue.Fields)
		}
		evName := "MODIFY"
		if newImg != nil && oldImg == nil {
			evName = "INSERT"
		} else if oldImg != nil && newImg == nil {
			evName = "REMOVE"
		}
		ddbRec := map[string]any{
			"StreamViewType": "NEW_AND_OLD_IMAGES",
		}
		if newImg != nil {
			ddbRec["NewImage"] = newImg
		}
		if oldImg != nil {
			ddbRec["OldImage"] = oldImg
		}
		ev := map[string]any{
			"Records": []map[string]any{
				{
					"eventID":      resolveRequestID(r),
					"eventName":    evName,
					"eventVersion": "1.1",
					"eventSource":  "aws:dynamodb",
					"awsRegion":    region,
					"dynamodb":     ddbRec,
				},
			},
		}
		ctx := applyActor(r.Context(), r, bound)
		if fn != nil {
			if err := fn(ctx, ev); err != nil {
				writeJSONError(w, http.StatusInternalServerError, "dynamodb handler failed")
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	})
}

// EventBridgeHandler adapts an AWS Lambda EventBridge handler onto custom Eventarc / Scheduler CloudEvents.
func EventBridgeHandler(fn func(context.Context, map[string]any) error) http.Handler {
	return EventBridgeHandlerWithOptions(fn, HandlerOptions{})
}

// EventBridgeHandlerWithOptions adapts an EventBridge handler with explicit options.
func EventBridgeHandlerWithOptions(
	fn func(context.Context, map[string]any) error,
	opts HandlerOptions,
) http.Handler {
	_, bound, region, acct := resolveOptions(opts)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 10*1024*1024))
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "read body failed")
			return
		}
		var detail any = map[string]any{}
		if len(bytes.TrimSpace(body)) > 0 {
			if err := json.Unmarshal(body, &detail); err != nil {
				writeJSONError(w, http.StatusBadRequest, "invalid CloudEvent JSON")
				return
			}
		}
		detailType := strings.TrimSpace(r.Header.Get("ce-type"))
		if detailType == "" {
			detailType = "Scheduled Event"
		}
		source := strings.TrimSpace(r.Header.Get("ce-source"))
		if source == "" {
			source = "aws.events"
		}
		ev := map[string]any{
			"version":     "0",
			"id":          resolveRequestID(r),
			"detail-type": detailType,
			"source":      source,
			"account":     acct,
			"region":      region,
			"detail":      detail,
		}
		ctx := applyActor(r.Context(), r, bound)
		if fn != nil {
			if err := fn(ctx, ev); err != nil {
				writeJSONError(w, http.StatusInternalServerError, "eventbridge handler failed")
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	})
}

func resolveOptions(opts HandlerOptions) (core.SchemaMode, *core.AuditActor, string, string) {
	mode := opts.SchemaMode
	if mode == "" {
		if m, err := core.SchemaModeFromEnv(); err == nil {
			mode = m
		} else {
			mode = core.BilingualNative
		}
	}
	region := opts.AWSRegion
	if region == "" {
		region = "us-east-1"
	}
	acct := opts.AWSAccountID
	if acct == "" {
		acct = "000000000000"
	}
	return mode, opts.BoundAuditActor, region, acct
}

func applyActor(ctx context.Context, r *http.Request, bound *core.AuditActor) context.Context {
	ctx = serverless.WithNativeHTTPRequest(ctx, r)
	if sub := strings.TrimSpace(r.Header.Get("ce-actorsubject")); sub != "" {
		return core.WithAuditActor(ctx, core.AuditActor{Actor: sub})
	}
	if bound != nil {
		return core.WithAuditActor(ctx, *bound)
	}
	return ctx
}

func resolveRequestID(r *http.Request) string {
	if ceID := strings.TrimSpace(r.Header.Get("ce-id")); ceID != "" {
		return ceID
	}
	return serverless.NewUUID()
}

func applyStrictHTTPHeaders(h http.Header, r *http.Request) {
	if h.Get("x-amzn-requestid") == "" {
		h.Set("x-amzn-requestid", resolveRequestID(r))
	}
	if h.Get("x-amzn-trace-id") == "" {
		if trace := resolveXRayTrace(r); trace != "" {
			h.Set("x-amzn-trace-id", trace)
		}
	}
}

func resolveXRayTrace(r *http.Request) string {
	if tp := strings.TrimSpace(r.Header.Get("traceparent")); tp != "" {
		if tc, err := core.ParseW3CTraceparent(tp); err == nil {
			if formatted, err := core.FormatXRayTraceID(tc); err == nil {
				return formatted
			}
		}
	}
	if ct := strings.TrimSpace(r.Header.Get("X-Cloud-Trace-Context")); ct != "" {
		if tc, err := core.ParseCloudTraceContext(ct); err == nil {
			if formatted, err := core.FormatXRayTraceID(tc); err == nil {
				return formatted
			}
		}
	}
	return strings.TrimSpace(r.Header.Get("X-Amzn-Trace-Id"))
}

func isBinaryPayload(contentType string, body []byte) bool {
	ct := strings.ToLower(strings.TrimSpace(contentType))
	if strings.HasPrefix(ct, "application/octet-stream") ||
		strings.HasPrefix(ct, "image/") ||
		strings.HasPrefix(ct, "audio/") ||
		strings.HasPrefix(ct, "video/") ||
		strings.HasPrefix(ct, "application/protobuf") ||
		strings.HasPrefix(ct, "application/x-protobuf") ||
		strings.HasPrefix(ct, "multipart/form-data") ||
		strings.HasPrefix(ct, "application/pdf") ||
		strings.HasPrefix(ct, "application/zip") {
		return true
	}
	return len(body) > 0 && !utf8.Valid(body)
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
