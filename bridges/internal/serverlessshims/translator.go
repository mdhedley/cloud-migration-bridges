package serverlessshims

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

var streamingPreludeDelimiter = []byte{0, 0, 0, 0, 0, 0, 0, 0}

// Handler translates inbound :8080 HTTP / Pub/Sub / Eventarc / Azure trigger
// requests onto the internal :9001 Lambda Runtime API or Azure shim handlers.
type Handler struct {
	cfg          Config
	dispatcher   *Dispatcher
	faultChecker *bridgeboot.FaultChecker
	httpClient   *http.Client
}

// NewHandler constructs a Handler wired to cfg and dispatcher.
func NewHandler(cfg Config, dispatcher *Dispatcher, faultChecker *bridgeboot.FaultChecker) *Handler {
	return &Handler{
		cfg:          cfg,
		dispatcher:   dispatcher,
		faultChecker: faultChecker,
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

// SkipAuth permits unauthenticated Event Grid webhook validation handshakes ONLY
// on /_shim/azure/webhook when no caller auth headers are present.
func (h *Handler) SkipAuth(r *http.Request, _ protocol.Classification) bool {
	if r == nil || r.URL == nil {
		return false
	}
	if r.URL.Path != "/_shim/azure/webhook" {
		return false
	}
	if r.Method != http.MethodPost && r.Method != http.MethodOptions {
		return false
	}
	for _, v := range r.Header.Values("Authorization") {
		if strings.TrimSpace(v) != "" {
			return false
		}
	}
	for _, v := range r.Header.Values(auth.HeaderBridgeActorToken) {
		if strings.TrimSpace(v) != "" {
			return false
		}
	}
	if len(r.Header.Values("aeg-sas-key")) > 0 ||
		len(r.Header.Values("aeg-sas-token")) > 0 {
		return false
	}
	if r.Method == http.MethodOptions {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(r.Header.Get("aeg-event-type")), "SubscriptionValidation")
}

// OperationClassifier classifies all shim invocations as data-plane operations for CPGuard.
func (h *Handler) OperationClassifier(r *http.Request, _ protocol.Classification) (cpguard.EvalRequest, bool) {
	op := "InvokeHTTP"
	if r != nil && r.URL != nil {
		switch {
		case strings.HasPrefix(r.URL.Path, "/_shim/azure/"):
			op = "InvokeAzureShim"
		case r.Header.Get("ce-type") != "" || strings.Contains(strings.ToLower(r.Header.Get("Content-Type")), "cloudevents"):
			op = "InvokeEventarc"
		case r.Header.Get("X-Shim-Pubsub-Target") != "":
			op = "InvokePubSubPush"
		}
	}
	return cpguard.EvalRequest{
		Class:     cpguard.ClassData,
		Operation: op,
	}, true
}

// AuditTargetExtractor supplies Layer 4 audit metadata for bridge.audit.v1 records.
func (h *Handler) AuditTargetExtractor(r *http.Request, _ protocol.Classification) audit.TargetInfo {
	svc := "lambda"
	action := "Invoke"
	path := "/"
	if r != nil && r.URL != nil {
		path = r.URL.Path
		action = r.Method + " " + path
		if strings.HasPrefix(path, "/_shim/azure/") || h.cfg.SourceRuntime == SourceRuntimeAzureFunctions {
			svc = "azure-functions"
		}
	}
	return audit.TargetInfo{
		Category:    audit.CategoryDataWrite,
		Resource:    path,
		GCPService:  "run.googleapis.com",
		GCPResource: h.cfg.FunctionName,
		RawKey:      svc + ":" + action,
	}
}

// HandleError implements bridgecore.ErrorHandler.
func (h *Handler) HandleError(w http.ResponseWriter, r *http.Request) error {
	if h.faultChecker != nil && h.faultChecker.Enabled() {
		if ferr := h.faultChecker.Check(r.Context(), "run", "eventarc", "pubsub"); ferr != nil {
			return errmap.FromError(ferr)
		}
	}

	path := "/"
	if r.URL != nil {
		path = r.URL.Path
	}

	// Azure Functions shim endpoints.
	if strings.HasPrefix(path, "/_shim/azure/") || path == "/_shim/cosmos-trigger" ||
		(h.cfg.SourceRuntime == SourceRuntimeAzureFunctions && strings.HasPrefix(path, "/api/")) {
		h.handleAzureShim(w, r, path)
		return nil
	}

	isCE := isCloudEventRequest(r)
	isPubSubHeader := strings.TrimSpace(r.Header.Get("X-Shim-Pubsub-Target")) != ""
	ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	canSniffPubSub := !isCE && !isPubSubHeader && r.Method == http.MethodPost && (ct == "" || strings.Contains(ct, "json"))

	maxBytes := h.cfg.MaxSyncBodyBytes
	if isCE || isPubSubHeader || (canSniffPubSub && h.cfg.MaxAsyncBodyBytes > maxBytes) {
		maxBytes = h.cfg.MaxAsyncBodyBytes
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, int64(maxBytes+1)))
	if err != nil {
		h.writeCleanJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read request body"})
		return nil
	}

	// Check if an un-headered POST JSON body is actually a Pub/Sub push message.
	isPubSubBody := !isCE && !isPubSubHeader && looksLikePubSubPush(r, body)
	isAsync := isCE || isPubSubHeader || isPubSubBody

	if !isAsync && len(body) > h.cfg.MaxSyncBodyBytes {
		h.writeCleanJSON(w, http.StatusRequestEntityTooLarge, map[string]string{
			"error": fmt.Sprintf("request payload exceeds maximum sync size of %d bytes", h.cfg.MaxSyncBodyBytes),
		})
		return nil
	}
	if isAsync && len(body) > h.cfg.MaxAsyncBodyBytes {
		h.writeCleanJSON(w, http.StatusRequestEntityTooLarge, map[string]string{
			"error": fmt.Sprintf("request payload exceeds maximum async size of %d bytes", h.cfg.MaxAsyncBodyBytes),
		})
		return nil
	}

	eventJSON, reqID, err := h.translateInbound(r, body, isCE, isPubSubHeader || isPubSubBody)
	if err != nil {
		h.writeCleanJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return nil
	}

	timeout := h.resolveTimeout(r)
	now := time.Now()
	deadlineMs := now.Add(timeout).UnixMilli() - int64(h.cfg.DeadlineMarginMs)
	if deadlineMs <= now.UnixMilli() {
		deadlineMs = now.UnixMilli() + 1
	}

	invCtx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()

	inv := &Invocation{
		RequestID:   reqID,
		EventJSON:   eventJSON,
		DeadlineMs:  deadlineMs,
		FunctionARN: h.cfg.FunctionARN(),
		XRayTraceID: resolveXRayTraceID(r),
		IsAsync:     isAsync,
	}

	res, err := h.dispatcher.Invoke(invCtx, inv)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			h.writeCleanJSON(w, http.StatusGatewayTimeout, map[string]string{
				"error": "invocation deadline exceeded",
			})
			return nil
		}
		h.writeCleanJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error": "invocation interrupted",
		})
		return nil
	}

	if res.IsError {
		status := http.StatusBadGateway
		if isAsync {
			status = http.StatusInternalServerError
		}
		errType := res.ErrorType
		if errType == "" {
			errType = "InvocationError"
		}
		h.writeCleanJSON(w, status, map[string]string{
			"error":     "function invocation failed",
			"errorType": errType,
		})
		return nil
	}

	if isAsync {
		h.writeAsyncResponse(w, res.Payload)
		return nil
	}
	h.writeSyncHTTPResponse(w, res)
	return nil
}

func (h *Handler) resolveTimeout(r *http.Request) time.Duration {
	secs := float64(h.cfg.TimeoutSeconds)
	if raw := strings.TrimSpace(r.Header.Get("X-Serverless-Timeout")); raw != "" {
		if v, err := strconv.ParseFloat(raw, 64); err == nil && v > 0 {
			secs = v
		}
	}
	if secs <= 0 {
		secs = float64(DefaultTimeoutSeconds)
	}
	return time.Duration(secs * float64(time.Second))
}

func (h *Handler) translateInbound(r *http.Request, body []byte, isCE, isPubSub bool) ([]byte, string, error) {
	if isCE {
		return h.translateCloudEvent(r, body)
	}
	if isPubSub {
		return h.translatePubSubPush(r, body, strings.TrimSpace(r.Header.Get("ce-id")))
	}

	reqID := uuid.NewString()
	format := h.cfg.HTTPFormat
	if hdrFmt := strings.TrimSpace(r.Header.Get("X-Shim-Http-Format")); hdrFmt != "" {
		parsed, err := ParseHTTPFormat(hdrFmt)
		if err != nil {
			return nil, "", err
		}
		format = parsed
	}

	var ev any
	switch format {
	case HTTPFormatAPIGWV1, HTTPFormatALB:
		ev = buildAPIGWV1Event(r, body, reqID, h.cfg)
	default:
		ev = buildAPIGWV2Event(r, body, reqID, h.cfg)
	}
	raw, err := json.Marshal(ev)
	return raw, reqID, err
}

func (h *Handler) translateCloudEvent(r *http.Request, body []byte) ([]byte, string, error) {
	ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	ceType := strings.TrimSpace(r.Header.Get("ce-type"))
	ceID := strings.TrimSpace(r.Header.Get("ce-id"))
	ceSource := strings.TrimSpace(r.Header.Get("ce-source"))
	ceTime := strings.TrimSpace(r.Header.Get("ce-time"))
	ceSubject := strings.TrimSpace(r.Header.Get("ce-subject"))
	dataBytes := body

	if strings.Contains(ct, "cloudevents+json") || strings.Contains(ct, "cloudevents-batch+json") {
		var ceEnv map[string]any
		if err := json.Unmarshal(body, &ceEnv); err != nil {
			return nil, "", errors.New("malformed CloudEvent JSON")
		}
		if v, ok := ceEnv["type"].(string); ok && v != "" {
			ceType = v
		}
		if v, ok := ceEnv["id"].(string); ok && v != "" {
			ceID = v
		}
		if v, ok := ceEnv["source"].(string); ok && v != "" {
			ceSource = v
		}
		if v, ok := ceEnv["time"].(string); ok && v != "" {
			ceTime = v
		}
		if v, ok := ceEnv["subject"].(string); ok && v != "" {
			ceSubject = v
		}
		if d, ok := ceEnv["data"]; ok && d != nil {
			b, err := json.Marshal(d)
			if err != nil {
				return nil, "", errors.New("invalid CloudEvent data field")
			}
			dataBytes = b
		} else if b64, ok := ceEnv["data_base64"].(string); ok && b64 != "" {
			dec, err := base64.StdEncoding.DecodeString(b64)
			if err != nil {
				return nil, "", errors.New("invalid CloudEvent data_base64 field")
			}
			dataBytes = dec
		}
	} else if len(bytes.TrimSpace(body)) > 0 {
		// Binary mode CloudEvent with JSON body: validate JSON syntax up front.
		var probe any
		if err := json.Unmarshal(body, &probe); err != nil {
			return nil, "", errors.New("malformed CloudEvent JSON payload")
		}
	}

	if ceID == "" {
		ceID = uuid.NewString()
	}
	if ceTime == "" {
		ceTime = time.Now().UTC().Format(time.RFC3339)
	}

	switch {
	case ceType == "google.cloud.pubsub.topic.v1.messagePublished":
		return h.translatePubSubPush(r, dataBytes, ceID)

	case strings.HasPrefix(ceType, "google.cloud.storage.object.v1."):
		return h.translateGCSEvent(ceType, ceID, ceTime, dataBytes)

	case strings.HasPrefix(ceType, "google.cloud.firestore.document.v1."):
		return h.translateFirestoreEvent(ceType, ceID, ceTime, dataBytes)

	default:
		return h.translateEventBridgeEvent(ceType, ceID, ceSource, ceTime, ceSubject, dataBytes)
	}
}

func (h *Handler) translatePubSubPush(r *http.Request, body []byte, fallbackID string) ([]byte, string, error) {
	var push struct {
		Message struct {
			Data           string            `json:"data"`
			MessageID      string            `json:"messageId"`
			MessageIDSnake string            `json:"message_id"`
			PublishTime    string            `json:"publishTime"`
			OrderingKey    string            `json:"orderingKey"`
			Attributes     map[string]string `json:"attributes"`
		} `json:"message"`
		Subscription    string `json:"subscription"`
		DeliveryAttempt int    `json:"deliveryAttempt"`
	}
	if len(bytes.TrimSpace(body)) > 0 {
		if err := json.Unmarshal(body, &push); err != nil {
			return nil, "", errors.New("malformed Pub/Sub push JSON")
		}
	}

	msgID := push.Message.MessageID
	if msgID == "" {
		msgID = push.Message.MessageIDSnake
	}
	if msgID == "" {
		msgID = fallbackID
	}
	if msgID == "" {
		msgID = uuid.NewString()
	}

	decoded := ""
	if push.Message.Data != "" {
		b, err := base64.StdEncoding.DecodeString(push.Message.Data)
		if err != nil {
			return nil, "", errors.New("invalid base64 Pub/Sub message.data")
		}
		decoded = string(b)
	}

	target := h.cfg.PubSubTarget
	if hdrTarget := strings.TrimSpace(r.Header.Get("X-Shim-Pubsub-Target")); hdrTarget != "" {
		parsed, err := ParsePubSubTarget(hdrTarget)
		if err != nil {
			return nil, "", err
		}
		target = parsed
	}

	pubTS := push.Message.PublishTime
	if pubTS == "" {
		pubTS = time.Now().UTC().Format(time.RFC3339)
	}
	sentMillis := strconv.FormatInt(time.Now().UnixMilli(), 10)
	recvCount := "1"
	if push.DeliveryAttempt > 0 {
		recvCount = strconv.Itoa(push.DeliveryAttempt)
	}

	var ev any
	switch target {
	case PubSubTargetSNS:
		msgAttrs := make(map[string]any, len(push.Message.Attributes))
		for k, v := range push.Message.Attributes {
			msgAttrs[k] = map[string]string{"Type": "String", "Value": v}
		}
		ev = map[string]any{
			"Records": []map[string]any{
				{
					"EventSource":          "aws:sns",
					"EventVersion":         "1.0",
					"EventSubscriptionArn": push.Subscription,
					"Sns": map[string]any{
						"Type":              "Notification",
						"MessageId":         msgID,
						"TopicArn":          fmt.Sprintf("arn:aws:sns:%s:%s:topic", h.cfg.AWSRegion, h.cfg.AWSAccountID),
						"Subject":           push.Message.Attributes["subject"],
						"Message":           decoded,
						"Timestamp":         pubTS,
						"SignatureVersion":  "1",
						"MessageAttributes": msgAttrs,
					},
				},
			},
		}

	case PubSubTargetKinesis:
		partKey := push.Message.OrderingKey
		if partKey == "" {
			partKey = msgID
		}
		ev = map[string]any{
			"Records": []map[string]any{
				{
					"eventSource":       "aws:kinesis",
					"eventVersion":      "1.0",
					"eventID":           "shardId-000000000000:" + msgID,
					"eventName":         "aws:kinesis:record",
					"invokeIdentityArn": h.cfg.FunctionARN(),
					"awsRegion":         h.cfg.AWSRegion,
					"kinesis": map[string]any{
						"kinesisSchemaVersion":        "1.0",
						"partitionKey":                partKey,
						"sequenceNumber":              msgID,
						"data":                        push.Message.Data,
						"approximateArrivalTimestamp": float64(time.Now().UnixMilli()) / 1000.0,
					},
				},
			},
		}

	default: // SQS
		attrs := map[string]string{
			"ApproximateReceiveCount": recvCount,
			"SentTimestamp":           sentMillis,
		}
		if push.Message.OrderingKey != "" {
			attrs["MessageGroupId"] = push.Message.OrderingKey
		}
		if h.cfg.Base.SchemaMode.IsStrictEnvelope() {
			attrs["MessageEnvelopeMode"] = "STRICT_ENVELOPE"
		} else if decoded != "" {
			var snsInner map[string]any
			if err := json.Unmarshal([]byte(decoded), &snsInner); err == nil {
				if t, _ := snsInner["Type"].(string); t == "Notification" {
					if m, ok := snsInner["Message"].(string); ok {
						decoded = m
					}
				}
			}
		}
		msgAttrs := make(map[string]any, len(push.Message.Attributes))
		for k, v := range push.Message.Attributes {
			msgAttrs[k] = map[string]string{
				"stringValue": v,
				"dataType":    "String",
			}
		}
		sum := md5.Sum([]byte(decoded))
		ev = map[string]any{
			"Records": []map[string]any{
				{
					"messageId":         msgID,
					"receiptHandle":     "pubsub-push-" + msgID,
					"body":              decoded,
					"attributes":        attrs,
					"messageAttributes": msgAttrs,
					"md5OfBody":         hex.EncodeToString(sum[:]),
					"eventSource":       "aws:sqs",
					"eventSourceARN":    fmt.Sprintf("arn:aws:sqs:%s:%s:queue", h.cfg.AWSRegion, h.cfg.AWSAccountID),
					"awsRegion":         h.cfg.AWSRegion,
				},
			},
		}
	}

	raw, err := json.Marshal(ev)
	return raw, msgID, err
}

func (h *Handler) translateGCSEvent(ceType, ceID, ceTime string, dataBytes []byte) ([]byte, string, error) {
	var obj struct {
		Bucket     string `json:"bucket"`
		Name       string `json:"name"`
		Size       any    `json:"size"`
		Generation string `json:"generation"`
		Md5Hash    string `json:"md5Hash"`
		Etag       string `json:"etag"`
	}
	if err := json.Unmarshal(dataBytes, &obj); err != nil {
		return nil, "", errors.New("malformed GCS CloudEvent JSON")
	}

	eventName := "ObjectCreated:Put"
	switch ceType {
	case "google.cloud.storage.object.v1.deleted":
		eventName = "ObjectRemoved:Delete"
	case "google.cloud.storage.object.v1.archived":
		eventName = "ObjectRemoved:DeleteMarkerCreated"
	}

	var sizeInt int64
	switch s := obj.Size.(type) {
	case float64:
		sizeInt = int64(s)
	case string:
		if parsed, err := strconv.ParseInt(s, 10, 64); err == nil {
			sizeInt = parsed
		}
	}

	etag := obj.Etag
	if etag == "" {
		sum := md5.Sum([]byte(obj.Bucket + "/" + obj.Name + ":" + obj.Generation))
		etag = hex.EncodeToString(sum[:])
	}

	ev := map[string]any{
		"Records": []map[string]any{
			{
				"eventVersion": "2.1",
				"eventSource":  "aws:s3",
				"awsRegion":    h.cfg.AWSRegion,
				"eventTime":    ceTime,
				"eventName":    eventName,
				"s3": map[string]any{
					"s3SchemaVersion": "1.0",
					"configurationId": "eventarc-gcs-trigger",
					"bucket": map[string]any{
						"name": obj.Bucket,
						"arn":  "arn:aws:s3:::" + obj.Bucket,
					},
					"object": map[string]any{
						"key":       encodeS3ObjectKey(obj.Name),
						"size":      sizeInt,
						"eTag":      etag,
						"versionId": obj.Generation,
					},
				},
			},
		},
	}

	raw, err := json.Marshal(ev)
	return raw, ceID, err
}

func (h *Handler) translateFirestoreEvent(ceType, ceID, ceTime string, dataBytes []byte) ([]byte, string, error) {
	var docEv struct {
		Value *struct {
			Name   string         `json:"name"`
			Fields map[string]any `json:"fields"`
		} `json:"value"`
		OldValue *struct {
			Name   string         `json:"name"`
			Fields map[string]any `json:"fields"`
		} `json:"oldValue"`
	}
	if err := json.Unmarshal(dataBytes, &docEv); err != nil {
		return nil, "", errors.New("malformed Firestore CloudEvent JSON")
	}

	var newImg, oldImg map[string]any
	docName := ""
	if docEv.Value != nil {
		docName = docEv.Value.Name
		if len(docEv.Value.Fields) > 0 {
			newImg = convertFirestoreFieldsToDDB(docEv.Value.Fields)
		}
	}
	if docEv.OldValue != nil {
		if docName == "" {
			docName = docEv.OldValue.Name
		}
		if len(docEv.OldValue.Fields) > 0 {
			oldImg = convertFirestoreFieldsToDDB(docEv.OldValue.Fields)
		}
	}

	eventName := "MODIFY"
	switch {
	case strings.HasSuffix(ceType, ".created"):
		eventName = "INSERT"
	case strings.HasSuffix(ceType, ".deleted"):
		eventName = "REMOVE"
	case strings.HasSuffix(ceType, ".updated"):
		eventName = "MODIFY"
	default:
		if len(oldImg) == 0 && len(newImg) > 0 {
			eventName = "INSERT"
		} else if len(newImg) == 0 && len(oldImg) > 0 {
			eventName = "REMOVE"
		}
	}

	keys := make(map[string]any)
	srcImg := newImg
	if len(srcImg) == 0 {
		srcImg = oldImg
	}
	if pk, ok := srcImg["PK"]; ok {
		keys["PK"] = pk
	}
	if sk, ok := srcImg["SK"]; ok {
		keys["SK"] = sk
	}
	if len(keys) == 0 && docName != "" {
		parts := strings.Split(strings.TrimRight(docName, "/"), "/")
		keys["id"] = map[string]any{"S": parts[len(parts)-1]}
	}

	ddbRec := map[string]any{
		"ApproximateCreationDateTime": float64(time.Now().Unix()),
		"Keys":                        keys,
		"SequenceNumber":              ceID,
		"SizeBytes":                   len(dataBytes),
		"StreamViewType":              "NEW_AND_OLD_IMAGES",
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
				"eventID":        ceID,
				"eventName":      eventName,
				"eventVersion":   "1.1",
				"eventSource":    "aws:dynamodb",
				"awsRegion":      h.cfg.AWSRegion,
				"eventSourceARN": fmt.Sprintf("arn:aws:dynamodb:%s:%s:table/%s/stream/%s", h.cfg.AWSRegion, h.cfg.AWSAccountID, h.cfg.FunctionName, ceTime),
				"dynamodb":       ddbRec,
			},
		},
	}

	raw, err := json.Marshal(ev)
	return raw, ceID, err
}

func (h *Handler) translateEventBridgeEvent(ceType, ceID, ceSource, ceTime, ceSubject string, dataBytes []byte) ([]byte, string, error) {
	var detail any = map[string]any{}
	if len(bytes.TrimSpace(dataBytes)) > 0 {
		if err := json.Unmarshal(dataBytes, &detail); err != nil {
			return nil, "", errors.New("malformed CloudEvent JSON detail")
		}
	}
	if ceType == "" {
		ceType = "Scheduled Event"
	}
	if ceSource == "" {
		ceSource = "aws.events"
	}
	resources := []string{}
	if ceSubject != "" {
		resources = append(resources, ceSubject)
	}

	ev := map[string]any{
		"version":     "0",
		"id":          ceID,
		"detail-type": ceType,
		"source":      ceSource,
		"account":     h.cfg.AWSAccountID,
		"time":        ceTime,
		"region":      h.cfg.AWSRegion,
		"resources":   resources,
		"detail":      detail,
	}
	raw, err := json.Marshal(ev)
	return raw, ceID, err
}

func (h *Handler) writeAsyncResponse(w http.ResponseWriter, payload []byte) {
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) > 0 {
		var batchResp struct {
			BatchItemFailures []any `json:"batchItemFailures"`
		}
		if err := json.Unmarshal(trimmed, &batchResp); err == nil && len(batchResp.BatchItemFailures) > 0 {
			h.writeCleanJSON(w, http.StatusInternalServerError, map[string]any{
				"error":             "partial batch item failures",
				"batchItemFailures": batchResp.BatchItemFailures,
			})
			return
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if len(trimmed) > 0 {
		_, _ = w.Write(trimmed)
	} else {
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}
}

func (h *Handler) writeSyncHTTPResponse(w http.ResponseWriter, res InvocationResult) {
	if res.ResponseMode == "streaming" {
		if idx := bytes.Index(res.Payload, streamingPreludeDelimiter); idx >= 0 {
			metaBytes := res.Payload[:idx]
			bodyStream := res.Payload[idx+len(streamingPreludeDelimiter):]
			var meta struct {
				StatusCode        int                 `json:"statusCode"`
				Headers           map[string]string   `json:"headers"`
				MultiValueHeaders map[string][]string `json:"multiValueHeaders"`
				Cookies           []string            `json:"cookies"`
			}
			_ = json.Unmarshal(metaBytes, &meta)
			if meta.StatusCode == 0 {
				meta.StatusCode = http.StatusOK
			}
			for k, v := range meta.Headers {
				w.Header().Set(k, v)
			}
			for k, vals := range meta.MultiValueHeaders {
				for _, v := range vals {
					w.Header().Add(k, v)
				}
			}
			for _, c := range meta.Cookies {
				w.Header().Add("Set-Cookie", c)
			}
			stampTranslatorErrorOrigin(w, meta.StatusCode, h.suppressDiagnosticHeaders())
			w.WriteHeader(meta.StatusCode)
			_, _ = w.Write(bodyStream)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(res.Payload)
		return
	}

	trimmed := bytes.TrimSpace(res.Payload)
	if len(trimmed) == 0 {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("{}"))
		return
	}

	var rawAny any
	if err := json.Unmarshal(trimmed, &rawAny); err == nil {
		if obj, isMap := rawAny.(map[string]any); isMap {
			if _, hasStatus := obj["statusCode"]; hasStatus {
				h.writeStructuredAPIGWResponse(w, obj)
				return
			}
		}
		// APIGW v2 shorthand rule: JSON object without statusCode, or JSON array/primitive -> 200 application/json.
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(trimmed)
		return
	}

	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(res.Payload)
}

func (h *Handler) writeStructuredAPIGWResponse(w http.ResponseWriter, obj map[string]any) {
	statusCode := http.StatusOK
	if scFloat, ok := obj["statusCode"].(float64); ok && scFloat >= 100 && scFloat <= 599 {
		statusCode = int(scFloat)
	}

	hasCT := false
	if hdrs, ok := obj["headers"].(map[string]any); ok {
		for k, v := range hdrs {
			if strings.EqualFold(k, "content-type") {
				hasCT = true
			}
			w.Header().Set(k, fmt.Sprintf("%v", v))
		}
	}
	if mvh, ok := obj["multiValueHeaders"].(map[string]any); ok {
		for k, rawVals := range mvh {
			if strings.EqualFold(k, "content-type") {
				hasCT = true
			}
			if arr, ok := rawVals.([]any); ok {
				for _, v := range arr {
					w.Header().Add(k, fmt.Sprintf("%v", v))
				}
			}
		}
	}
	if cookies, ok := obj["cookies"].([]any); ok {
		for _, c := range cookies {
			w.Header().Add("Set-Cookie", fmt.Sprintf("%v", c))
		}
	}

	var outBody []byte
	if rawBody, ok := obj["body"]; ok && rawBody != nil {
		switch b := rawBody.(type) {
		case string:
			isB64, _ := obj["isBase64Encoded"].(bool)
			if isB64 {
				dec, err := base64.StdEncoding.DecodeString(b)
				if err == nil {
					outBody = dec
				} else {
					outBody = []byte(b)
				}
			} else {
				outBody = []byte(b)
			}
		default:
			if encoded, err := json.Marshal(b); err == nil {
				outBody = encoded
			}
		}
	}

	if !hasCT && len(outBody) > 0 && (outBody[0] == '{' || outBody[0] == '[') {
		w.Header().Set("Content-Type", "application/json")
	}
	stampTranslatorErrorOrigin(w, statusCode, h.suppressDiagnosticHeaders())
	w.WriteHeader(statusCode)
	if len(outBody) > 0 {
		_, _ = w.Write(outBody)
	}
}

func (h *Handler) handleAzureShim(w http.ResponseWriter, r *http.Request, path string) {
	principal, hasPrincipal := auth.PrincipalFromContext(r.Context())
	unauthWebhookBypass := path == "/_shim/azure/webhook" &&
		h.cfg.Base.AuthMode != auth.AuthModeWorkloadPassthrough &&
		(!hasPrincipal || principal == nil || principal.AuthMethod == auth.AuthMethodWorkloadPassthrough)

	if !unauthWebhookBypass && h.cfg.AzureUpstreamURL != "" {
		h.proxyAzureUpstream(w, r, path)
		return
	}

	switch {
	case path == "/_shim/azure/webhook":
		if r.Method == http.MethodOptions {
			origin := strings.TrimSpace(r.Header.Get("WebHook-Request-Origin"))
			if origin == "" {
				origin = "*"
			}
			w.Header().Set("WebHook-Allowed-Origin", origin)
			w.Header().Set("WebHook-Allowed-Rate", "*")
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Method != http.MethodPost {
			h.writeCleanJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, int64(h.cfg.MaxAsyncBodyBytes)))
		if err != nil {
			h.writeCleanJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read webhook payload"})
			return
		}
		var events []map[string]any
		if bytes.HasPrefix(bytes.TrimSpace(body), []byte("[")) {
			if err := json.Unmarshal(body, &events); err != nil {
				h.writeCleanJSON(w, http.StatusBadRequest, map[string]string{"error": "malformed Event Grid webhook JSON array"})
				return
			}
		} else {
			var single map[string]any
			if err := json.Unmarshal(body, &single); err != nil {
				h.writeCleanJSON(w, http.StatusBadRequest, map[string]string{"error": "malformed Event Grid webhook JSON"})
				return
			}
			events = []map[string]any{single}
		}
		for _, ev := range events {
			evType, _ := ev["eventType"].(string)
			isValidationEvent := evType == "Microsoft.EventGrid.SubscriptionValidationEvent" ||
				(!unauthWebhookBypass && strings.EqualFold(strings.TrimSpace(r.Header.Get("aeg-event-type")), "SubscriptionValidation"))
			if isValidationEvent {
				if dataMap, ok := ev["data"].(map[string]any); ok {
					if code, ok := dataMap["validationCode"].(string); ok && code != "" {
						h.writeCleanJSON(w, http.StatusOK, map[string]string{"validationResponse": code})
						return
					}
				}
			}
		}
		if unauthWebhookBypass {
			h.writeCleanJSON(w, http.StatusForbidden, map[string]string{
				"error": "unauthenticated webhook request must contain a valid SubscriptionValidationEvent",
			})
			return
		}
		h.writeCleanJSON(w, http.StatusOK, map[string]any{
			"status": "accepted",
			"count":  len(events),
		})

	case path == "/_shim/azure/cosmos-trigger" || path == "/_shim/cosmos-trigger":
		body, err := io.ReadAll(io.LimitReader(r.Body, int64(h.cfg.MaxAsyncBodyBytes)))
		if err != nil {
			h.writeCleanJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read cosmos trigger payload"})
			return
		}
		trimmed := bytes.TrimSpace(body)
		docCount := 0
		if len(trimmed) > 0 {
			var parsed any
			if err := json.Unmarshal(trimmed, &parsed); err != nil {
				h.writeCleanJSON(w, http.StatusBadRequest, map[string]string{"error": "malformed Cosmos Change Feed JSON"})
				return
			}
			switch v := parsed.(type) {
			case []any:
				docCount = len(v)
			case map[string]any:
				if docs, ok := v["Documents"].([]any); ok {
					docCount = len(docs)
				} else {
					docCount = 1
				}
			}
		}
		h.writeCleanJSON(w, http.StatusOK, map[string]any{
			"status":    "processed",
			"documents": docCount,
		})

	case path == "/_shim/azure/timer-trigger":
		if r.Method != http.MethodPost {
			h.writeCleanJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, int64(h.cfg.MaxAsyncBodyBytes)))
		if err != nil {
			h.writeCleanJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read timer trigger payload"})
			return
		}
		now := time.Now().UTC()
		last := now.Add(-5 * time.Minute).Format(time.RFC3339)
		next := now.Add(5 * time.Minute).Format(time.RFC3339)
		lastUpdated := now.Format(time.RFC3339)
		isPastDue := false
		if trimmed := bytes.TrimSpace(body); len(trimmed) > 0 {
			var timerReq map[string]any
			if err := json.Unmarshal(trimmed, &timerReq); err != nil {
				h.writeCleanJSON(w, http.StatusBadRequest, map[string]string{"error": "malformed timer trigger JSON"})
				return
			}
			if ss, ok := timerReq["ScheduleStatus"].(map[string]any); ok {
				if v, ok := ss["Last"].(string); ok && v != "" {
					last = v
				}
				if v, ok := ss["Next"].(string); ok && v != "" {
					next = v
				}
				if v, ok := ss["LastUpdated"].(string); ok && v != "" {
					lastUpdated = v
				}
			}
			if v, ok := timerReq["last"].(string); ok && v != "" {
				last = v
			}
			if v, ok := timerReq["next"].(string); ok && v != "" {
				next = v
			}
			if v, ok := timerReq["lastUpdated"].(string); ok && v != "" {
				lastUpdated = v
			}
			if v, ok := timerReq["isPastDue"].(bool); ok {
				isPastDue = v
			} else if v, ok := timerReq["IsPastDue"].(bool); ok {
				isPastDue = v
			}
		}
		h.writeCleanJSON(w, http.StatusOK, map[string]any{
			"ScheduleStatus": map[string]any{
				"Last":        last,
				"Next":        next,
				"LastUpdated": lastUpdated,
			},
			"IsPastDue": isPastDue,
		})

	case path == "/_shim/azure/blob-trigger":
		if r.Method != http.MethodPost {
			h.writeCleanJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, int64(h.cfg.MaxAsyncBodyBytes)))
		if err != nil {
			h.writeCleanJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read blob trigger payload"})
			return
		}
		_, _, ceTime, dataBytes, err := unwrapAzureCloudEvent(r, body)
		if err != nil {
			h.writeCleanJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		var obj struct {
			Bucket      string            `json:"bucket"`
			Name        string            `json:"name"`
			Size        any               `json:"size"`
			ContentType string            `json:"contentType"`
			Generation  string            `json:"generation"`
			Etag        string            `json:"etag"`
			TimeCreated string            `json:"timeCreated"`
			Updated     string            `json:"updated"`
			Metadata    map[string]string `json:"metadata"`
		}
		if len(bytes.TrimSpace(dataBytes)) == 0 {
			h.writeCleanJSON(w, http.StatusBadRequest, map[string]string{"error": "empty blob trigger payload"})
			return
		}
		if err := json.Unmarshal(dataBytes, &obj); err != nil {
			h.writeCleanJSON(w, http.StatusBadRequest, map[string]string{"error": "malformed blob trigger JSON"})
			return
		}
		var sizeInt int64
		switch s := obj.Size.(type) {
		case float64:
			sizeInt = int64(s)
		case string:
			if parsed, err := strconv.ParseInt(s, 10, 64); err == nil {
				sizeInt = parsed
			}
		}
		contentType := obj.ContentType
		if contentType == "" {
			contentType = "application/octet-stream"
		}
		etag := obj.Etag
		if etag == "" {
			sum := md5.Sum([]byte(obj.Bucket + "/" + obj.Name + ":" + obj.Generation))
			etag = hex.EncodeToString(sum[:])
		}
		lastMod := obj.Updated
		if lastMod == "" {
			lastMod = obj.TimeCreated
		}
		if lastMod == "" {
			lastMod = ceTime
		}
		if lastMod == "" {
			lastMod = time.Now().UTC().Format(time.RFC3339)
		}
		meta := obj.Metadata
		if meta == nil {
			meta = map[string]string{}
		}
		trimmedName := strings.TrimLeft(obj.Name, "/")
		blobTrigger := trimmedName
		if obj.Bucket != "" {
			blobTrigger = obj.Bucket + "/" + trimmedName
		}
		h.writeCleanJSON(w, http.StatusOK, map[string]any{
			"blobTrigger": blobTrigger,
			"name":        obj.Name,
			"bucket":      obj.Bucket,
			"uri":         fmt.Sprintf("https://storage.googleapis.com/%s/%s", obj.Bucket, trimmedName),
			"properties": map[string]any{
				"contentLength": sizeInt,
				"contentType":   contentType,
				"eTag":          etag,
				"lastModified":  lastMod,
			},
			"metadata": meta,
		})

	case path == "/_shim/azure/servicebus-trigger":
		if r.Method != http.MethodPost {
			h.writeCleanJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, int64(h.cfg.MaxAsyncBodyBytes)))
		if err != nil {
			h.writeCleanJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read servicebus trigger payload"})
			return
		}
		_, ceID, ceTime, dataBytes, err := unwrapAzureCloudEvent(r, body)
		if err != nil {
			h.writeCleanJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		var push struct {
			Message struct {
				Data           string            `json:"data"`
				MessageID      string            `json:"messageId"`
				MessageIDSnake string            `json:"message_id"`
				PublishTime    string            `json:"publishTime"`
				OrderingKey    string            `json:"orderingKey"`
				Attributes     map[string]string `json:"attributes"`
			} `json:"message"`
			Subscription    string `json:"subscription"`
			DeliveryAttempt int    `json:"deliveryAttempt"`
		}
		if len(bytes.TrimSpace(dataBytes)) == 0 {
			h.writeCleanJSON(w, http.StatusBadRequest, map[string]string{"error": "empty servicebus trigger payload"})
			return
		}
		if err := json.Unmarshal(dataBytes, &push); err != nil {
			h.writeCleanJSON(w, http.StatusBadRequest, map[string]string{"error": "malformed servicebus Pub/Sub push JSON"})
			return
		}
		msgID := push.Message.MessageID
		if msgID == "" {
			msgID = push.Message.MessageIDSnake
		}
		if msgID == "" {
			msgID = ceID
		}
		if msgID == "" {
			msgID = uuid.NewString()
		}
		var rawBytes []byte
		if push.Message.Data != "" {
			dec, err := base64.StdEncoding.DecodeString(push.Message.Data)
			if err != nil {
				h.writeCleanJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid base64 servicebus message.data"})
				return
			}
			rawBytes = dec
		}
		bodyB64 := base64.StdEncoding.EncodeToString(rawBytes)
		bodyStr := ""
		if utf8.Valid(rawBytes) {
			bodyStr = string(rawBytes)
		} else {
			bodyStr = bodyB64
		}
		deliveryCount := 1
		if push.DeliveryAttempt > 0 {
			deliveryCount = push.DeliveryAttempt
		}
		enqueuedTime := push.Message.PublishTime
		if enqueuedTime == "" {
			enqueuedTime = ceTime
		}
		if enqueuedTime == "" {
			enqueuedTime = time.Now().UTC().Format(time.RFC3339)
		}
		contentType := ""
		appProps := make(map[string]any, len(push.Message.Attributes))
		for k, v := range push.Message.Attributes {
			if strings.EqualFold(k, "contentType") {
				contentType = v
			} else {
				appProps[k] = v
			}
		}
		if contentType == "" {
			if len(bytes.TrimSpace(rawBytes)) > 0 && json.Valid(rawBytes) {
				contentType = "application/json"
			} else {
				contentType = "text/plain"
			}
		}
		h.writeCleanJSON(w, http.StatusOK, map[string]any{
			"messageId":             msgID,
			"body":                  bodyStr,
			"bodyBase64":            bodyB64,
			"contentType":           contentType,
			"sessionId":             push.Message.OrderingKey,
			"deliveryCount":         deliveryCount,
			"enqueuedTime":          enqueuedTime,
			"sequenceNumber":        int64(1),
			"lockToken":             uuid.NewString(),
			"applicationProperties": appProps,
		})

	default: // /_shim/azure/api/* or /api/*
		body, err := io.ReadAll(io.LimitReader(r.Body, int64(h.cfg.MaxSyncBodyBytes)))
		if err != nil {
			h.writeCleanJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read body"})
			return
		}
		var payload any
		if len(bytes.TrimSpace(body)) > 0 {
			_ = json.Unmarshal(body, &payload)
		}
		h.writeCleanJSON(w, http.StatusOK, map[string]any{
			"status":  "ok",
			"runtime": "azure-functions",
			"method":  r.Method,
			"path":    path,
			"body":    payload,
		})
	}
}

func hopByHopHeaderSet(h http.Header) map[string]struct{} {
	out := map[string]struct{}{
		"connection":          {},
		"keep-alive":          {},
		"proxy-authenticate":  {},
		"proxy-authorization": {},
		"te":                  {},
		"trailer":             {},
		"transfer-encoding":   {},
		"upgrade":             {},
	}
	for _, connVal := range h.Values("Connection") {
		for _, tok := range strings.Split(connVal, ",") {
			if k := strings.ToLower(strings.TrimSpace(tok)); k != "" {
				out[k] = struct{}{}
			}
		}
	}
	return out
}

func isStrippedInboundProxyHeader(lowerKey string, hop map[string]struct{}) bool {
	if _, ok := hop[lowerKey]; ok {
		return true
	}
	switch lowerKey {
	case "authorization", "cookie", "x-bridge-actor-token", "x-forwarded-for", "x-forwarded-proto", "x-forwarded-host":
		return true
	default:
		return false
	}
}

func (h *Handler) proxyAzureUpstream(w http.ResponseWriter, r *http.Request, path string) {
	targetPath := strings.TrimPrefix(path, "/_shim/azure")
	if targetPath == "" {
		targetPath = "/"
	}
	targetURL := h.cfg.AzureUpstreamURL + targetPath
	if r.URL != nil && r.URL.RawQuery != "" {
		targetURL += "?" + r.URL.RawQuery
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, int64(h.cfg.MaxAsyncBodyBytes)))
	if err != nil {
		h.writeCleanJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to read body"})
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, targetURL, bytes.NewReader(body))
	if err != nil {
		h.writeCleanJSON(w, http.StatusBadGateway, map[string]string{"error": "invalid upstream request"})
		return
	}
	inHop := hopByHopHeaderSet(r.Header)
	for k, vals := range r.Header {
		if isStrippedInboundProxyHeader(strings.ToLower(k), inHop) {
			continue
		}
		for _, v := range vals {
			req.Header.Add(k, v)
		}
	}
	resp, err := h.httpClient.Do(req)
	if err != nil {
		h.writeCleanJSON(w, http.StatusBadGateway, map[string]string{"error": "azure upstream unreachable"})
		return
	}
	defer resp.Body.Close()
	outHop := hopByHopHeaderSet(resp.Header)
	for k, vals := range resp.Header {
		if _, skip := outHop[strings.ToLower(k)]; skip {
			continue
		}
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	stampTranslatorErrorOrigin(w, resp.StatusCode, h.suppressDiagnosticHeaders())
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, io.LimitReader(resp.Body, int64(h.cfg.MaxAsyncBodyBytes)))
}

func buildAPIGWV2Event(r *http.Request, body []byte, reqID string, cfg Config) map[string]any {
	rawPath := "/"
	rawQuery := ""
	queryParams := map[string]string{}
	if r.URL != nil {
		if r.URL.Path != "" {
			rawPath = r.URL.Path
		}
		rawQuery = r.URL.RawQuery
		for k, vals := range r.URL.Query() {
			if len(vals) > 0 {
				queryParams[k] = strings.Join(vals, ",")
			}
		}
	}

	headers := make(map[string]string, len(r.Header))
	for k, vals := range r.Header {
		headers[strings.ToLower(k)] = strings.Join(vals, ",")
	}
	cookies := parseCookies(r)

	isB64 := isBinaryPayload(r.Header.Get("Content-Type"), body)
	bodyStr := string(body)
	if isB64 {
		bodyStr = base64.StdEncoding.EncodeToString(body)
	}

	proto := r.Proto
	if proto == "" {
		proto = "HTTP/1.1"
	}
	now := time.Now().UTC()

	ev := map[string]any{
		"version":         "2.0",
		"routeKey":        "$default",
		"rawPath":         rawPath,
		"rawQueryString":  rawQuery,
		"cookies":         cookies,
		"headers":         headers,
		"isBase64Encoded": isB64,
		"body":            bodyStr,
		"requestContext": map[string]any{
			"accountId":  cfg.AWSAccountID,
			"apiId":      "gcp-cloudrun-shim",
			"domainName": r.Host,
			"http": map[string]any{
				"method":    r.Method,
				"path":      rawPath,
				"protocol":  proto,
				"sourceIp":  clientIP(r),
				"userAgent": r.UserAgent(),
			},
			"requestId": reqID,
			"routeKey":  "$default",
			"stage":     "$default",
			"time":      now.Format("02/Jan/2006:15:04:05 -0700"),
			"timeEpoch": now.UnixMilli(),
		},
	}
	if len(queryParams) > 0 {
		ev["queryStringParameters"] = queryParams
	}
	return ev
}

func buildAPIGWV1Event(r *http.Request, body []byte, reqID string, cfg Config) map[string]any {
	path := "/"
	querySingle := map[string]string{}
	queryMulti := map[string][]string{}
	if r.URL != nil {
		if r.URL.Path != "" {
			path = r.URL.Path
		}
		for k, vals := range r.URL.Query() {
			if len(vals) > 0 {
				querySingle[k] = vals[0]
				queryMulti[k] = vals
			}
		}
	}

	headers := make(map[string]string, len(r.Header))
	multiHeaders := make(map[string][]string, len(r.Header))
	for k, vals := range r.Header {
		lk := strings.ToLower(k)
		headers[lk] = strings.Join(vals, ",")
		multiHeaders[lk] = append([]string(nil), vals...)
	}

	isB64 := isBinaryPayload(r.Header.Get("Content-Type"), body)
	bodyStr := string(body)
	if isB64 {
		bodyStr = base64.StdEncoding.EncodeToString(body)
	}

	var qsAny, mqsAny any
	if len(querySingle) > 0 {
		qsAny = querySingle
		mqsAny = queryMulti
	}

	proto := r.Proto
	if proto == "" {
		proto = "HTTP/1.1"
	}

	return map[string]any{
		"resource":                        "/{proxy+}",
		"path":                            path,
		"httpMethod":                      r.Method,
		"headers":                         headers,
		"multiValueHeaders":               multiHeaders,
		"queryStringParameters":           qsAny,
		"multiValueQueryStringParameters": mqsAny,
		"body":                            bodyStr,
		"isBase64Encoded":                 isB64,
		"requestContext": map[string]any{
			"accountId":  cfg.AWSAccountID,
			"resourceId": "proxy",
			"stage":      "$default",
			"requestId":  reqID,
			"httpMethod": r.Method,
			"path":       path,
			"protocol":   proto,
			"identity": map[string]any{
				"sourceIp":  clientIP(r),
				"userAgent": r.UserAgent(),
			},
		},
	}
}

func unwrapAzureCloudEvent(r *http.Request, body []byte) (string, string, string, []byte, error) {
	ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	ceType := strings.TrimSpace(r.Header.Get("ce-type"))
	ceID := strings.TrimSpace(r.Header.Get("ce-id"))
	ceTime := strings.TrimSpace(r.Header.Get("ce-time"))
	dataBytes := body
	if strings.Contains(ct, "cloudevents+json") || strings.Contains(ct, "cloudevents-batch+json") {
		var ceEnv map[string]any
		if err := json.Unmarshal(body, &ceEnv); err != nil {
			return "", "", "", nil, errors.New("malformed CloudEvent JSON")
		}
		if v, ok := ceEnv["type"].(string); ok && v != "" {
			ceType = v
		}
		if v, ok := ceEnv["id"].(string); ok && v != "" {
			ceID = v
		}
		if v, ok := ceEnv["time"].(string); ok && v != "" {
			ceTime = v
		}
		if d, ok := ceEnv["data"]; ok && d != nil {
			b, err := json.Marshal(d)
			if err != nil {
				return "", "", "", nil, errors.New("invalid CloudEvent data field")
			}
			dataBytes = b
		} else if b64, ok := ceEnv["data_base64"].(string); ok && b64 != "" {
			dec, err := base64.StdEncoding.DecodeString(b64)
			if err != nil {
				return "", "", "", nil, errors.New("invalid CloudEvent data_base64 field")
			}
			dataBytes = dec
		}
	}
	return ceType, ceID, ceTime, dataBytes, nil
}

func parseCookies(r *http.Request) []string {
	var out []string
	for _, hdr := range r.Header.Values("Cookie") {
		for _, part := range strings.Split(hdr, ";") {
			trimmed := strings.TrimSpace(part)
			if trimmed != "" {
				out = append(out, trimmed)
			}
		}
	}
	if out == nil {
		return []string{}
	}
	return out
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

func isCloudEventRequest(r *http.Request) bool {
	if r == nil {
		return false
	}
	if strings.TrimSpace(r.Header.Get("ce-type")) != "" ||
		strings.TrimSpace(r.Header.Get("ce-specversion")) != "" {
		return true
	}
	ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	return strings.Contains(ct, "cloudevents")
}

func looksLikePubSubPush(r *http.Request, body []byte) bool {
	if r.Method != http.MethodPost {
		return false
	}
	ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	if !strings.Contains(ct, "json") && ct != "" {
		return false
	}
	var probe struct {
		Message *struct {
			Data      string `json:"data"`
			MessageID string `json:"messageId"`
		} `json:"message"`
		Subscription string `json:"subscription"`
	}
	if err := json.Unmarshal(body, &probe); err != nil {
		return false
	}
	return probe.Message != nil && probe.Subscription != ""
}

// encodeS3ObjectKey percent-encodes each path segment using url.QueryEscape
// while preserving '/' delimiters, ensuring '+' -> '%2B', ' ' -> '+', and
// UTF-8 bytes -> '%XX' so urllib.parse.unquote_plus recovers the exact key.
func encodeS3ObjectKey(key string) string {
	parts := strings.Split(key, "/")
	for i, p := range parts {
		parts[i] = url.QueryEscape(p)
	}
	return strings.Join(parts, "/")
}

func convertFirestoreFieldsToDDB(fields map[string]any) map[string]any {
	out := make(map[string]any, len(fields))
	for k, raw := range fields {
		if m, ok := raw.(map[string]any); ok {
			if conv := convertFirestoreValueToDDB(m); conv != nil {
				out[k] = conv
			}
		}
	}
	return out
}

func convertFirestoreValueToDDB(val map[string]any) map[string]any {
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
						if conv := convertFirestoreValueToDDB(im); conv != nil {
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
				return map[string]any{"M": convertFirestoreFieldsToDDB(subFields)}
			}
		}
		return map[string]any{"M": map[string]any{}}
	default:
		return nil
	}
}

func resolveXRayTraceID(r *http.Request) string {
	if tp := strings.TrimSpace(r.Header.Get(telemetry.HeaderW3CTraceparent)); tp != "" {
		if sc, err := telemetry.ParseW3CTraceparent(tp); err == nil {
			if xr, err := telemetry.FormatXRayTraceID(sc); err == nil {
				return xr
			}
		}
	}
	if ct := strings.TrimSpace(r.Header.Get(telemetry.HeaderGCPCloudTraceCtx)); ct != "" {
		if sc, err := telemetry.ParseCloudTraceContext(ct); err == nil {
			if xr, err := telemetry.FormatXRayTraceID(sc); err == nil {
				return xr
			}
		}
	}
	if xr := strings.TrimSpace(r.Header.Get(telemetry.HeaderAWSXRayTraceID)); xr != "" {
		if sc, err := telemetry.ParseXRayTraceID(xr); err == nil {
			if formatted, err := telemetry.FormatXRayTraceID(sc); err == nil {
				return formatted
			}
		}
	}
	// Synthesize fresh X-Ray Trace ID.
	var randBytes [12]byte
	var spanBytes [8]byte
	_, _ = rand.Read(randBytes[:])
	_, _ = rand.Read(spanBytes[:])
	return fmt.Sprintf("Root=1-%08x-%s;Parent=%s;Sampled=1",
		time.Now().Unix(),
		hex.EncodeToString(randBytes[:]),
		hex.EncodeToString(spanBytes[:]),
	)
}

func clientIP(r *http.Request) string {
	if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
		first, _, _ := strings.Cut(xff, ",")
		if trimmed := strings.TrimSpace(first); trimmed != "" {
			return trimmed
		}
	}
	if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil && host != "" {
		return host
	}
	if r.RemoteAddr != "" {
		return r.RemoteAddr
	}
	return "127.0.0.1"
}

func (h *Handler) suppressDiagnosticHeaders() bool {
	if h != nil && h.cfg.Base.SuppressDiagnosticHeaders {
		return true
	}
	if raw, ok := os.LookupEnv(bridgecore.EnvSuppressDiagnosticHeaders); ok {
		if b, err := strconv.ParseBool(strings.TrimSpace(raw)); err == nil && b {
			return true
		}
	}
	return false
}

func stampTranslatorErrorOrigin(w http.ResponseWriter, status int, suppress bool) {
	if status < http.StatusBadRequest {
		return
	}
	if suppress {
		w.Header().Del(errmap.HeaderBridgeErrorOrigin)
		return
	}
	if w.Header().Get(errmap.HeaderBridgeErrorOrigin) == "" {
		errmap.SetOriginHeader(w.Header(), errmap.StatusFallbackOrigin(status))
	}
}

func (h *Handler) writeCleanJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	stampTranslatorErrorOrigin(w, status, h.suppressDiagnosticHeaders())
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
