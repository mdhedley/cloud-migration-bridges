package kinesis

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

const maxRequestBodyBytes = 12 << 20 // 12 MiB wire limit

// Handler dispatches AWS Kinesis (CBOR 1.1, JSON 1.1, EventStream SubscribeToShard)
// and built-in CloudWatch PutMetricData requests onto StreamBackend.
type Handler struct {
	cfg          Config
	backend      StreamBackend
	metrics      *KinesisMetrics
	faultChecker *bridgeboot.FaultChecker
}

// NewHandler constructs a Kinesis HTTP handler.
func NewHandler(cfg Config, backend StreamBackend, metrics *KinesisMetrics) *Handler {
	return &Handler{
		cfg:          cfg,
		backend:      backend,
		metrics:      metrics,
		faultChecker: cfg.FaultChecker,
	}
}

// OperationClassifier classifies Kinesis & CloudWatch operations for cpguard.
func (h *Handler) OperationClassifier(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
	if cls.Service == "cloudwatch" && cls.Operation == "PutMetricData" {
		return cpguard.EvalRequest{
			Operation: "cloudwatch:PutMetricData",
			Class:     cpguard.ClassData,
		}, true
	}
	op := cls.Operation
	switch op {
	case "PutRecord", "PutRecords", "GetShardIterator", "GetRecords", "SubscribeToShard":
		return cpguard.EvalRequest{
			Operation: op,
			Class:     cpguard.ClassData,
		}, true
	case "DescribeStream", "DescribeStreamSummary", "ListShards", "ListStreams",
		"DescribeLimits", "ListTagsForStream", "DescribeStreamConsumer", "ListStreamConsumers":
		return cpguard.EvalRequest{
			Operation: op,
			Class:     cpguard.ClassControlRead,
		}, true
	case "CreateStream":
		return cpguard.EvalRequest{
			Operation: op,
			Class:     cpguard.ClassControlWrite,
			Resource:  "stream",
			Checker: func(ctx context.Context, _ string) (bool, error) {
				reqBody := peekBodyForClassifier(r)
				var cr CreateStreamRequest
				_ = decodeBytes(cls, reqBody, &cr)
				if cr.StreamName == "" {
					return false, nil
				}
				return h.backend.StreamExists(ctx, cr.StreamName), nil
			},
		}, true
	case "RegisterStreamConsumer":
		return cpguard.EvalRequest{
			Operation: op,
			Class:     cpguard.ClassControlWrite,
			Resource:  "consumer",
			Checker: func(ctx context.Context, _ string) (bool, error) {
				reqBody := peekBodyForClassifier(r)
				var rr RegisterStreamConsumerRequest
				_ = decodeBytes(cls, reqBody, &rr)
				if rr.StreamARN == "" || rr.ConsumerName == "" {
					return false, nil
				}
				return h.backend.ConsumerExists(ctx, rr.StreamARN, rr.ConsumerName), nil
			},
		}, true
	case "UpdateShardCount", "SplitShard", "MergeShards",
		"IncreaseStreamRetentionPeriod", "DecreaseStreamRetentionPeriod",
		"AddTagsToStream", "RemoveTagsFromStream",
		"StartStreamEncryption", "StopStreamEncryption":
		return cpguard.EvalRequest{
			Operation: op,
			Class:     cpguard.ClassControlWrite,
		}, true
	case "DeleteStream", "DeregisterStreamConsumer":
		return cpguard.EvalRequest{
			Operation: op,
			Class:     cpguard.ClassControlDestructive,
		}, true
	default:
		return cpguard.EvalRequest{}, false
	}
}

// AuditTargetExtractor provides resource & GCP target info for Layer 4 audit logs.
func (h *Handler) AuditTargetExtractor(_ *http.Request, cls protocol.Classification) audit.TargetInfo {
	if cls.Service == "cloudwatch" {
		return audit.TargetInfo{
			GCPService: "monitoring.googleapis.com",
		}
	}
	return audit.TargetInfo{
		GCPService: "pubsub.googleapis.com",
	}
}

// HandleError implements bridgecore.ErrorHandler.
func (h *Handler) HandleError(w http.ResponseWriter, r *http.Request) error {
	if h.faultChecker != nil {
		if fErr := h.faultChecker.Check(r.Context(), "pubsub", "kinesis"); fErr != nil {
			return fErr
		}
	}

	cls, _ := protocol.ClassificationFromContext(r.Context())

	if cls.Service == "cloudwatch" && cls.Operation == "PutMetricData" {
		return h.handleCloudWatchPutMetricData(w, r, cls)
	}

	if !isSupportedKinesisProtocol(cls) {
		return &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			Code:       "UnknownOperationException",
			HTTPStatus: http.StatusBadRequest,
			Message:    "Unsupported protocol or target for aws-kinesis.",
		}
	}

	op := cls.Operation
	if op == "" {
		return &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			Code:       "UnknownOperationException",
			HTTPStatus: http.StatusBadRequest,
			Message:    "Missing Kinesis operation in X-Amz-Target.",
		}
	}

	ctx := r.Context()

	switch op {
	case "PutRecord":
		var req PutRecordRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.PutRecord(ctx, req)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "PutRecords":
		var req PutRecordsRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.PutRecords(ctx, req)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "GetShardIterator":
		var req GetShardIteratorRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.GetShardIterator(ctx, req)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "GetRecords":
		var req GetRecordsRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.GetRecords(ctx, req)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "SubscribeToShard":
		var req SubscribeToShardRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		return h.handleSubscribeToShard(w, r, cls, req)

	case "ListStreams":
		var req ListStreamsRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.ListStreams(ctx, req)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "DescribeStream":
		var req DescribeStreamRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.DescribeStream(ctx, req)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "DescribeStreamSummary":
		var req DescribeStreamSummaryRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.DescribeStreamSummary(ctx, req)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "ListShards":
		var req ListShardsRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.ListShards(ctx, req)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "DescribeLimits":
		var req DescribeLimitsRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.DescribeLimits(ctx)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "CreateStream":
		var req CreateStreamRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		if err := h.backend.CreateStream(ctx, req); err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, map[string]any{})

	case "DeleteStream":
		var req DeleteStreamRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		if err := h.backend.DeleteStream(ctx, req); err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, map[string]any{})

	case "UpdateShardCount":
		var req UpdateShardCountRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.UpdateShardCount(ctx, req)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "IncreaseStreamRetentionPeriod":
		var req RetentionRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		if err := h.backend.IncreaseRetention(ctx, req); err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, map[string]any{})

	case "DecreaseStreamRetentionPeriod":
		var req RetentionRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		if err := h.backend.DecreaseRetention(ctx, req); err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, map[string]any{})

	case "ListTagsForStream":
		var req ListTagsForStreamRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.ListTagsForStream(ctx, req)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "AddTagsToStream":
		var req AddTagsToStreamRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		if err := h.backend.AddTagsToStream(ctx, req); err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, map[string]any{})

	case "RemoveTagsFromStream":
		var req RemoveTagsFromStreamRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		if err := h.backend.RemoveTagsFromStream(ctx, req); err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, map[string]any{})

	case "RegisterStreamConsumer":
		var req RegisterStreamConsumerRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.RegisterStreamConsumer(ctx, req)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "DescribeStreamConsumer":
		var req DescribeStreamConsumerRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.DescribeStreamConsumer(ctx, req)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "ListStreamConsumers":
		var req ListStreamConsumersRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.ListStreamConsumers(ctx, req)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "DeregisterStreamConsumer":
		var req DeregisterStreamConsumerRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		if err := h.backend.DeregisterStreamConsumer(ctx, req); err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, map[string]any{})

	default:
		return &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			Origin:     errmap.OriginBridgeUnsupported,
			Code:       "UnknownOperationException",
			HTTPStatus: http.StatusBadRequest,
			Message:    fmt.Sprintf("Unsupported Kinesis operation %q.", op),
		}
	}
}

func (h *Handler) handleSubscribeToShard(w http.ResponseWriter, r *http.Request, cls protocol.Classification, req SubscribeToShardRequest) error {
	useCBOR := cls.Protocol == protocol.ProtocolAWSCBOR11 || cls.Protocol == protocol.ProtocolSmithyRPCv2CBOR
	frameCT := protocol.ContentTypeAWSJSON11
	if useCBOR {
		frameCT = protocol.ContentTypeAWSCBOR11
	}

	headersStarted := false
	rc := http.NewResponseController(w)
	startHeaders := func() {
		if headersStarted {
			return
		}
		w.Header().Set("Content-Type", protocol.ContentTypeEventStream)
		w.Header().Set("X-Amzn-RequestId", uuid.NewString())
		w.WriteHeader(http.StatusOK)
		_ = rc.Flush()
		headersStarted = true
	}

	ctx := withSubscribeReady(r.Context(), startHeaders)
	err := h.backend.SubscribeToShard(ctx, req, func(ev SubscribeToShardEvent) error {
		var (
			payload []byte
			encErr  error
		)
		if useCBOR {
			payload, encErr = protocol.MarshalCBOR(protocol.CBORModeAWS11, ev)
		} else {
			payload, encErr = json.Marshal(ev)
		}
		if encErr != nil {
			return encErr
		}
		startHeaders()
		msg := protocol.NewEventMessage("SubscribeToShardEvent", frameCT, payload)
		if err := protocol.EncodeEventStreamMessage(w, msg); err != nil {
			return err
		}
		return rc.Flush()
	})
	if err != nil {
		if !headersStarted {
			return err
		}
		errFrame := protocol.NewErrorMessage("InternalFailure", errmap.SanitizeWireMessage(err.Error()))
		_ = protocol.EncodeEventStreamMessage(w, errFrame)
		_ = rc.Flush()
		return nil
	}
	startHeaders()
	return nil
}

func isSupportedKinesisProtocol(cls protocol.Classification) bool {
	if cls.Service != "" && cls.Service != "kinesis" {
		return false
	}
	switch cls.Protocol {
	case protocol.ProtocolAWSCBOR11, protocol.ProtocolAWSJSON11, protocol.ProtocolAWSJSON10, protocol.ProtocolAWSJSONGeneric, protocol.ProtocolAWSEventStream:
		return true
	default:
		return false
	}
}

func decodeRequest(r *http.Request, cls protocol.Classification, dst any) error {
	if r.Body == nil {
		return nil
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBodyBytes+1))
	if err != nil {
		return &errmap.DomainError{
			Kind: errmap.KindInvalidArgument, Code: "SerializationException", HTTPStatus: http.StatusBadRequest,
			Message: "Failed to read request body.",
		}
	}
	if len(raw) > maxRequestBodyBytes {
		return &errmap.DomainError{
			Kind: errmap.KindPayloadTooLarge, Code: "RequestEntityTooLarge", HTTPStatus: http.StatusRequestEntityTooLarge,
			Message: "Request body exceeds maximum wire size.",
		}
	}
	if len(raw) == 0 {
		return nil
	}
	return decodeBytes(cls, raw, dst)
}

func decodeBytes(cls protocol.Classification, raw []byte, dst any) error {
	if len(raw) == 0 {
		return nil
	}
	if cls.Protocol == protocol.ProtocolAWSCBOR11 || cls.Protocol == protocol.ProtocolSmithyRPCv2CBOR {
		mode := protocol.CBORModeAWS11
		if cls.Protocol == protocol.ProtocolSmithyRPCv2CBOR {
			mode = protocol.CBORModeSmithyRPCv2
		}
		if err := protocol.UnmarshalCBOR(mode, raw, dst); err != nil {
			return &errmap.DomainError{
				Kind: errmap.KindInvalidArgument, Code: "SerializationException", HTTPStatus: http.StatusBadRequest,
				Message: "Malformed CBOR request payload.", Cause: err,
			}
		}
		return nil
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return &errmap.DomainError{
			Kind: errmap.KindInvalidArgument, Code: "SerializationException", HTTPStatus: http.StatusBadRequest,
			Message: "Malformed JSON request payload.", Cause: err,
		}
	}
	return nil
}

func writeResponse(w http.ResponseWriter, cls protocol.Classification, status int, payload any) error {
	if cls.Protocol == protocol.ProtocolAWSCBOR11 {
		return protocol.WriteCBORResponseWithOptions(w, protocol.CBORModeAWS11, status, payload, protocol.CBORResponseOptions{})
	}
	if cls.Protocol == protocol.ProtocolSmithyRPCv2CBOR {
		return protocol.WriteCBORResponseWithOptions(w, protocol.CBORModeSmithyRPCv2, status, payload, protocol.CBORResponseOptions{})
	}
	ver := "1.1"
	if cls.Protocol == protocol.ProtocolAWSJSON10 {
		ver = "1.0"
	}
	return protocol.WriteAWSJSONResponse(w, status, payload, protocol.AWSJSONResponseOptions{Version: ver})
}

func peekBodyForClassifier(r *http.Request) []byte {
	if r == nil || r.Body == nil {
		return nil
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBodyBytes+1))
	if err != nil {
		return nil
	}
	r.Body = io.NopCloser(bytes.NewReader(raw))
	if len(raw) > maxRequestBodyBytes {
		return nil
	}
	return raw
}
