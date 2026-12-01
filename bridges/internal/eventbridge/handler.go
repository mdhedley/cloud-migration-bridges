package eventbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

const maxRequestBodyBytes = 4 << 20 // 4 MiB wire limit (well above 256 KiB PutEvents limit)

// Handler dispatches AWS EventBridge JSON 1.1 and Smithy rpc-v2-cbor requests
// and implements OperationClassifier and AuditTargetExtractor for bridgecore.Pipeline.
type Handler struct {
	backend *Backend
}

// NewHandler constructs a Handler backed by b.
func NewHandler(b *Backend) *Handler {
	return &Handler{backend: b}
}

// HandleError implements bridgecore.ErrorHandler.
func (h *Handler) HandleError(w http.ResponseWriter, r *http.Request) error {
	cls, _ := protocol.ClassificationFromContext(r.Context())
	if !isSupportedEventBridgeProtocol(cls) {
		return &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			HTTPStatus: http.StatusBadRequest,
			Code:       "ValidationException",
			Message:    "Unsupported protocol or target for aws-eventbridge.",
		}
	}

	op := cls.Operation
	if op == "" {
		return &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			HTTPStatus: http.StatusBadRequest,
			Code:       "ValidationException",
			Message:    "Missing EventBridge operation.",
		}
	}

	ctx := r.Context()
	httpXRay := r.Header.Get("X-Amzn-Trace-Id")
	httpTraceparent := r.Header.Get("traceparent")

	switch op {
	case "PutEvents":
		var req PutEventsRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.PutEvents(ctx, req, httpXRay, httpTraceparent)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "PutPartnerEvents":
		var req PutPartnerEventsRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.PutEvents(ctx, PutEventsRequest{Entries: req.Entries}, httpXRay, httpTraceparent)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, PutPartnerEventsResponse{
			FailedEntryCount: resp.FailedEntryCount,
			Entries:          resp.Entries,
		})

	case "TestEventPattern":
		var req TestEventPatternRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.TestEventPattern(req)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "DescribeEventBus":
		var req DescribeEventBusRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.DescribeEventBus(req.Name)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "ListEventBuses":
		var req ListEventBusesRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp := h.backend.ListEventBuses(req)
		return writeResponse(w, cls, http.StatusOK, resp)

	case "CreateEventBus":
		var req CreateEventBusRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.CreateEventBus(req)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "DeleteEventBus":
		var req DeleteEventBusRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		if err := h.backend.DeleteEventBus(req.Name); err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, map[string]any{})

	case "PutRule":
		var req PutRuleRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.PutRule(req)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "DescribeRule":
		var req DescribeRuleRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.DescribeRule(req.EventBusName, req.Name)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "ListRules":
		var req ListRulesRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.ListRules(req)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "EnableRule":
		var req RuleToggleRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		if err := h.backend.SetRuleState(req.EventBusName, req.Name, "ENABLED"); err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, map[string]any{})

	case "DisableRule":
		var req RuleToggleRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		if err := h.backend.SetRuleState(req.EventBusName, req.Name, "DISABLED"); err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, map[string]any{})

	case "DeleteRule":
		var req RuleToggleRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		if err := h.backend.DeleteRule(req.EventBusName, req.Name); err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, map[string]any{})

	case "PutTargets":
		var req PutTargetsRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.PutTargets(req)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "ListTargetsByRule":
		var req ListTargetsByRuleRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.ListTargetsByRule(req)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "RemoveTargets":
		var req RemoveTargetsRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.RemoveTargets(req)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "ListRuleNamesByTarget":
		var req ListRuleNamesByTargetRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.ListRuleNamesByTarget(req)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "ListTagsForResource":
		var req ListTagsForResourceRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		resp, err := h.backend.ListTagsForResource(req.ResourceARN)
		if err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, resp)

	case "TagResource":
		var req TagResourceRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		if err := h.backend.TagResource(req.ResourceARN, req.Tags); err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, map[string]any{})

	case "UntagResource":
		var req UntagResourceRequest
		if err := decodeRequest(r, cls, &req); err != nil {
			return err
		}
		if err := h.backend.UntagResource(req.ResourceARN, req.TagKeys); err != nil {
			return err
		}
		return writeResponse(w, cls, http.StatusOK, map[string]any{})

	default:
		return &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			Origin:     errmap.OriginBridgeUnsupported,
			HTTPStatus: http.StatusBadRequest,
			Code:       "UnknownOperationException",
			Message:    "Unsupported EventBridge operation: " + op,
		}
	}
}

// OperationClassifier implements bridgecore.OperationClassifier for cpguard.
func (h *Handler) OperationClassifier(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
	if cls.Service == "sts" {
		return cpguard.EvalRequest{}, false
	}
	op := cls.Operation
	if op == "" {
		return cpguard.EvalRequest{}, false
	}

	raw := peekBodyRestore(r)
	switch op {
	case "PutEvents", "PutPartnerEvents", "TestEventPattern":
		return cpguard.EvalRequest{
			Class:     cpguard.ClassData,
			Operation: op,
		}, true

	case "DescribeEventBus", "ListEventBuses", "DescribeRule", "ListRules",
		"ListTargetsByRule", "ListRuleNamesByTarget", "ListTagsForResource":
		return cpguard.EvalRequest{
			Class:     cpguard.ClassControlRead,
			Operation: op,
			Resource:  extractBusFromRaw(raw, cls),
		}, true

	case "CreateEventBus":
		var req CreateEventBusRequest
		_ = decodeRaw(raw, cls, &req)
		return cpguard.EvalRequest{
			Class:     cpguard.ClassControlWrite,
			Operation: op,
			Resource:  req.Name,
			Checker: func(_ context.Context, res string) (bool, error) {
				return h.backend.BusExists(res), nil
			},
		}, true

	case "PutRule":
		var req PutRuleRequest
		_ = decodeRaw(raw, cls, &req)
		return cpguard.EvalRequest{
			Class:     cpguard.ClassControlWrite,
			Operation: op,
			Resource:  req.Name,
			Checker: func(_ context.Context, _ string) (bool, error) {
				return h.backend.RuleMatchesConfig(req.EventBusName, req.Name, req.EventPattern, req.State), nil
			},
		}, true

	case "PutTargets":
		var req PutTargetsRequest
		_ = decodeRaw(raw, cls, &req)
		return cpguard.EvalRequest{
			Class:     cpguard.ClassControlWrite,
			Operation: op,
			Resource:  req.Rule,
			Checker: func(_ context.Context, _ string) (bool, error) {
				return h.backend.TargetsExist(req.EventBusName, req.Rule, req.Targets), nil
			},
		}, true

	case "EnableRule":
		var req RuleToggleRequest
		_ = decodeRaw(raw, cls, &req)
		return cpguard.EvalRequest{
			Class:     cpguard.ClassControlWrite,
			Operation: op,
			Resource:  req.Name,
			Checker: func(_ context.Context, _ string) (bool, error) {
				return h.backend.RuleMatchesConfig(req.EventBusName, req.Name, "", "ENABLED"), nil
			},
		}, true

	case "DisableRule":
		var req RuleToggleRequest
		_ = decodeRaw(raw, cls, &req)
		return cpguard.EvalRequest{
			Class:     cpguard.ClassControlWrite,
			Operation: op,
			Resource:  req.Name,
			Checker: func(_ context.Context, _ string) (bool, error) {
				return h.backend.RuleMatchesConfig(req.EventBusName, req.Name, "", "DISABLED"), nil
			},
		}, true

	case "TagResource":
		var req TagResourceRequest
		_ = decodeRaw(raw, cls, &req)
		return cpguard.EvalRequest{
			Class:     cpguard.ClassControlWrite,
			Operation: op,
			Resource:  req.ResourceARN,
			Checker: func(_ context.Context, _ string) (bool, error) {
				return false, nil
			},
		}, true

	case "DeleteEventBus", "DeleteRule", "RemoveTargets", "UntagResource":
		return cpguard.EvalRequest{
			Class:     cpguard.ClassControlDestructive,
			Operation: op,
			Resource:  extractBusFromRaw(raw, cls),
		}, true

	default:
		return cpguard.EvalRequest{
			Class:     cpguard.ClassData,
			Operation: op,
		}, true
	}
}

// AuditTargetExtractor implements bridgecore.AuditTargetExtractor for Layer 4 audit logs.
func (h *Handler) AuditTargetExtractor(r *http.Request, cls protocol.Classification) audit.TargetInfo {
	op := cls.Operation
	cat := audit.CategoryDataWrite
	switch op {
	case "TestEventPattern":
		cat = audit.CategoryDataRead
	case "DescribeEventBus", "ListEventBuses", "DescribeRule", "ListRules",
		"ListTargetsByRule", "ListRuleNamesByTarget", "ListTagsForResource":
		cat = audit.CategoryAdminRead
	case "CreateEventBus", "DeleteEventBus", "PutRule", "DeleteRule", "EnableRule",
		"DisableRule", "PutTargets", "RemoveTargets", "TagResource", "UntagResource":
		cat = audit.CategoryAdminWrite
	}

	raw := peekBodyRestore(r)
	busName := extractBusFromRaw(raw, cls)
	if busName == "" {
		busName = "default"
	}
	gcpBus := h.backend.resolveGCPMessageBus(busName)
	return audit.TargetInfo{
		Resource:    busName,
		RawKey:      busName,
		Category:    cat,
		GCPService:  "eventarc.googleapis.com",
		GCPResource: "projects/" + h.backend.cfg.GCPProjectID + "/locations/" + h.backend.cfg.GCPRegion + "/messageBuses/" + gcpBus,
	}
}

func isSupportedEventBridgeProtocol(cls protocol.Classification) bool {
	if cls.Service != "" && cls.Service != "events" {
		return false
	}
	switch cls.Protocol {
	case protocol.ProtocolAWSJSON11,
		protocol.ProtocolAWSJSON10,
		protocol.ProtocolAWSJSONGeneric,
		protocol.ProtocolSmithyRPCv2CBOR:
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
		return validationErr("failed to read request body")
	}
	if len(raw) > maxRequestBodyBytes {
		return &errmap.DomainError{
			Kind:       errmap.KindPayloadTooLarge,
			HTTPStatus: http.StatusBadRequest,
			Code:       "ValidationException",
			Message:    "request payload exceeds maximum size",
		}
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	if err := decodeRaw(raw, cls, dst); err != nil {
		return &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			HTTPStatus: http.StatusBadRequest,
			Code:       "SerializationException",
			Message:    "malformed request body",
		}
	}
	return nil
}

func decodeRaw(raw []byte, cls protocol.Classification, dst any) error {
	if len(raw) == 0 {
		return nil
	}
	if cls.Protocol == protocol.ProtocolSmithyRPCv2CBOR {
		return protocol.UnmarshalCBOR(protocol.CBORModeSmithyRPCv2, raw, dst)
	}
	return json.Unmarshal(raw, dst)
}

func writeResponse(w http.ResponseWriter, cls protocol.Classification, statusCode int, v any) error {
	if cls.Protocol == protocol.ProtocolSmithyRPCv2CBOR {
		if v == nil {
			v = map[string]any{}
		}
		return protocol.WriteCBORResponseWithOptions(w, protocol.CBORModeSmithyRPCv2, statusCode, v, protocol.CBORResponseOptions{
			IncludeCRC32: false,
		})
	}
	return protocol.WriteAWSJSONResponse(w, statusCode, v, protocol.AWSJSONResponseOptions{
		Version:      "1.1",
		IncludeCRC32: false,
	})
}

func peekBodyRestore(r *http.Request) []byte {
	if r == nil || r.Body == nil {
		return nil
	}
	const peekLimit = 2 << 20
	origBody := r.Body
	raw, _ := io.ReadAll(io.LimitReader(origBody, peekLimit+1))
	if int64(len(raw)) > peekLimit {
		r.Body = struct {
			io.Reader
			io.Closer
		}{
			Reader: io.MultiReader(bytes.NewReader(raw), origBody),
			Closer: origBody,
		}
		return raw
	}
	_ = origBody.Close()
	r.Body = io.NopCloser(bytes.NewReader(raw))
	r.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(raw)), nil
	}
	return raw
}

func extractBusFromRaw(raw []byte, cls protocol.Classification) string {
	if len(raw) == 0 {
		return "default"
	}
	var peek struct {
		Name         string `json:"Name" cbor:"Name"`
		EventBusName string `json:"EventBusName" cbor:"EventBusName"`
		Entries      []struct {
			EventBusName string `json:"EventBusName" cbor:"EventBusName"`
		} `json:"Entries" cbor:"Entries"`
	}
	if err := decodeRaw(raw, cls, &peek); err != nil {
		return "default"
	}
	if strings.TrimSpace(peek.EventBusName) != "" {
		return NormalizeBusName(peek.EventBusName)
	}
	if len(peek.Entries) > 0 && strings.TrimSpace(peek.Entries[0].EventBusName) != "" {
		return NormalizeBusName(peek.Entries[0].EventBusName)
	}
	if strings.TrimSpace(peek.Name) != "" {
		return NormalizeBusName(peek.Name)
	}
	return "default"
}
