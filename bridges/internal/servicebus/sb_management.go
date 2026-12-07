package servicebus

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

// ManagementResult is the unified response for both AMQP $management and HTTP $management.
type ManagementResult struct {
	StatusCode        int32
	StatusDescription string
	ErrorCondition    string
	Body              map[string]any
}

func (rt *Router) handleManagementHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeServiceBusHTTPError(w, &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			HTTPStatus: http.StatusMethodNotAllowed,
			Message:    "$management requires POST",
		})
		return
	}
	path := strings.Trim(r.URL.Path, "/")
	entity := strings.TrimSuffix(path, "/$management")
	entity = strings.TrimSuffix(entity, "/$MANAGEMENT")
	entity = strings.Trim(entity, "/")

	var reqMap map[string]any
	if err := decodeJSONBody(r, &reqMap); err != nil || reqMap == nil {
		writeServiceBusHTTPError(w, &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			HTTPStatus: http.StatusBadRequest,
			Message:    "Invalid $management JSON payload",
		})
		return
	}
	op, _ := reqMap["operation"].(string)
	owner := r.Header.Get("X-Client-Id")
	res := rt.svc.ExecuteManagement(r.Context(), entity, op, reqMap, owner)

	payload := make(map[string]any, len(res.Body)+3)
	for k, v := range res.Body {
		payload[k] = v
	}
	payload["statusCode"] = res.StatusCode
	payload["statusDescription"] = res.StatusDescription
	if res.ErrorCondition != "" {
		payload["errorCondition"] = res.ErrorCondition
	}

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("x-ms-request-id", uuid.NewString())
	httpStatus := http.StatusOK
	if res.StatusCode >= 400 && op != protocol.AMQPOpRenewLock && op != protocol.AMQPOpCancelScheduledMessage {
		httpStatus = int(res.StatusCode)
	}
	raw, _ := json.Marshal(payload)
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	if httpStatus >= http.StatusBadRequest {
		errmap.SetOriginHeader(w.Header(), managementErrorOrigin(res.ErrorCondition, httpStatus))
	}
	w.WriteHeader(httpStatus)
	_, _ = w.Write(raw)
}

func managementErrorOrigin(cond string, status int) errmap.ErrorOrigin {
	switch cond {
	case errmap.AMQPConditionUnauthorizedAccess:
		return errmap.OriginBridgeAuth
	case errmap.AMQPConditionNotFound:
		return errmap.OriginGCPBackend
	case errmap.AMQPConditionServerBusy:
		return errmap.OriginGCPQuota
	case errmap.AMQPConditionInvalidField, errmap.AMQPConditionMessageLockLost,
		errmap.AMQPConditionSessionCannotBeLocked, errmap.AMQPConditionMessageSizeExceeded:
		return errmap.OriginBridgeValidation
	default:
		return errmap.StatusFallbackOrigin(status)
	}
}

// ExecuteManagement runs a Service Bus $management RPC operation (called from both HTTP and AMQP).
func (s *Service) ExecuteManagement(ctx context.Context, entity, op string, body map[string]any, owner string) ManagementResult {
	target := ParseEntityTarget(entity)
	switch op {
	case protocol.AMQPOpScheduleMessage:
		return s.mgmtScheduleMessage(ctx, target, body)
	case protocol.AMQPOpCancelScheduledMessage:
		return s.mgmtCancelScheduledMessage(ctx, target, body)
	case protocol.AMQPOpRenewLock:
		return s.mgmtRenewLock(ctx, body)
	case "com.microsoft:defer":
		return s.mgmtDefer(ctx, target, body)
	case protocol.AMQPOpReceiveBySequenceNumber:
		return s.mgmtReceiveBySeq(ctx, target, body)
	case protocol.AMQPOpPeekMessage:
		return s.mgmtPeekMessage(ctx, target, body)
	case protocol.AMQPOpUpdateDisposition:
		return s.mgmtUpdateDisposition(ctx, target, body)
	case protocol.AMQPOpRenewSessionLock:
		return s.mgmtRenewSessionLock(ctx, target, body, owner)
	case protocol.AMQPOpGetSessionState:
		return s.mgmtGetSessionState(ctx, target, body)
	case protocol.AMQPOpSetSessionState:
		return s.mgmtSetSessionState(ctx, target, body)
	case protocol.AMQPOpGetRules:
		return s.mgmtGetRules(ctx, target)
	case protocol.AMQPOpAddRule:
		return s.mgmtAddRule(ctx, target, body)
	case protocol.AMQPOpRemoveRule:
		return s.mgmtRemoveRule(ctx, target, body)
	default:
		return ManagementResult{
			StatusCode:        400,
			StatusDescription: fmt.Sprintf("Unsupported $management operation: %s", op),
			ErrorCondition:    errmap.AMQPConditionInvalidField,
		}
	}
}

func (s *Service) mgmtScheduleMessage(ctx context.Context, target SubTarget, body map[string]any) ManagementResult {
	rawMsgs, _ := body["messages"].([]any)
	if len(rawMsgs) == 0 {
		return ManagementResult{
			StatusCode:        400,
			StatusDescription: "messages array is required",
			ErrorCondition:    errmap.AMQPConditionInvalidField,
		}
	}
	seqs := make([]int64, 0, len(rawMsgs))
	for _, item := range rawMsgs {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		var rawPayload []byte
		switch bv := m["message"].(type) {
		case []byte:
			rawPayload = bv
		case string:
			rawPayload = decodeBase64OrUTF8(bv)
		default:
			if bs, ok := m["body"].(string); ok {
				rawPayload = []byte(bs)
			} else if bb, ok := m["body"].([]byte); ok {
				rawPayload = bb
			}
		}
		msgID, _ := m["message-id"].(string)
		if msgID == "" {
			msgID, _ = m["messageId"].(string)
		}
		if msgID == "" {
			msgID = uuid.NewString()
		}
		sessID, _ := m["session-id"].(string)
		if sessID == "" {
			sessID, _ = m["sessionId"].(string)
		}
		partKey, _ := m["partition-key"].(string)
		schedStr, _ := m["scheduledEnqueueTimeUtc"].(string)
		if schedStr == "" {
			schedStr, _ = m["scheduled-enqueue-time"].(string)
		}
		schedTime := s.clock().UTC().Add(time.Minute)
		if schedStr != "" {
			if parsed, err := parseAzureTime(schedStr); err == nil {
				schedTime = parsed
			}
		}
		msg := Message{
			MessageID: msgID,
			Body:      rawPayload,
			Properties: BrokerProperties{
				MessageId:               msgID,
				SessionId:               sessID,
				PartitionKey:            partKey,
				ScheduledEnqueueTimeUtc: schedTime.Format(time.RFC3339),
			},
			Attributes: s.injectActorAttrs(ctx, nil),
		}
		var seq int64
		err := s.checkFaultAndObserve(ctx, "ScheduleMessage", func() error {
			var serr error
			seq, serr = s.backend.ScheduleMessage(ctx, target.Entity, msg, schedTime)
			return serr
		})
		if err != nil {
			de := errmap.NormalizeDomainError(err)
			return ManagementResult{
				StatusCode:        400,
				StatusDescription: errmap.SanitizeWireMessage(de.Message),
				ErrorCondition:    de.Code,
			}
		}
		seqs = append(seqs, seq)
	}
	return ManagementResult{
		StatusCode:        200,
		StatusDescription: "OK",
		Body: map[string]any{
			"sequence-numbers": seqs,
		},
	}
}

func (s *Service) mgmtCancelScheduledMessage(ctx context.Context, target SubTarget, body map[string]any) ManagementResult {
	seqs := extractInt64Slice(body["sequence-numbers"])
	if len(seqs) == 0 {
		seqs = extractInt64Slice(body["sequenceNumbers"])
	}
	if len(seqs) == 0 {
		return ManagementResult{
			StatusCode:        400,
			StatusDescription: "sequence-numbers is required",
			ErrorCondition:    errmap.AMQPConditionInvalidField,
		}
	}
	for _, seq := range seqs {
		err := s.checkFaultAndObserve(ctx, "CancelScheduledMessage", func() error {
			return s.backend.CancelScheduledMessage(ctx, target.Entity, seq)
		})
		if err != nil {
			return ManagementResult{
				StatusCode:        404,
				StatusDescription: fmt.Sprintf("Scheduled message %d not found.", seq),
				ErrorCondition:    "com.microsoft:MessageNotFoundError",
			}
		}
	}
	return ManagementResult{
		StatusCode:        200,
		StatusDescription: "OK",
		Body:              map[string]any{},
	}
}

func (s *Service) mgmtRenewLock(ctx context.Context, body map[string]any) ManagementResult {
	tokens := extractStringSlice(body["lock-tokens"])
	if len(tokens) == 0 {
		tokens = extractStringSlice(body["lockTokens"])
	}
	if len(tokens) == 0 {
		return ManagementResult{
			StatusCode:        400,
			StatusDescription: "lock-tokens is required",
			ErrorCondition:    errmap.AMQPConditionInvalidField,
		}
	}
	expirations := make([]string, 0, len(tokens))
	for _, tok := range tokens {
		exp, err := s.RenewMessageLock(ctx, tok, DefaultLockDuration)
		if err != nil {
			return ManagementResult{
				StatusCode:        410,
				StatusDescription: "Message lock lost or already settled.",
				ErrorCondition:    "com.microsoft:MessageLockLostError",
			}
		}
		expirations = append(expirations, exp.UTC().Format(time.RFC3339Nano))
	}
	return ManagementResult{
		StatusCode:        200,
		StatusDescription: "OK",
		Body: map[string]any{
			"expirations": expirations,
		},
	}
}

func (s *Service) mgmtDefer(ctx context.Context, target SubTarget, body map[string]any) ManagementResult {
	tokens := extractStringSlice(body["lock-tokens"])
	if len(tokens) == 0 {
		tokens = extractStringSlice(body["lockTokens"])
	}
	for _, tok := range tokens {
		if err := s.DeferMessage(ctx, target.Entity, tok); err != nil {
			return ManagementResult{
				StatusCode:        410,
				StatusDescription: "Message lock lost.",
				ErrorCondition:    "com.microsoft:MessageLockLostError",
			}
		}
	}
	return ManagementResult{StatusCode: 200, StatusDescription: "OK", Body: map[string]any{}}
}

func (s *Service) mgmtReceiveBySeq(ctx context.Context, target SubTarget, body map[string]any) ManagementResult {
	seqs := extractInt64Slice(body["sequence-numbers"])
	if len(seqs) == 0 {
		seqs = extractInt64Slice(body["sequenceNumbers"])
	}
	var msgs []Message
	err := s.checkFaultAndObserve(ctx, "ReceiveDeferred", func() error {
		var rerr error
		msgs, rerr = s.backend.ReceiveDeferred(ctx, target, seqs)
		return rerr
	})
	if err != nil {
		return ManagementResult{
			StatusCode:        404,
			StatusDescription: "Deferred message not found.",
			ErrorCondition:    "com.microsoft:MessageNotFoundError",
		}
	}
	out := make([]map[string]any, 0, len(msgs))
	for _, m := range msgs {
		entry := s.locks.Acquire(target.Entity, target.SubShort, "", m, DefaultLockDuration, "")
		out = append(out, map[string]any{
			"lock-token":      entry.LockToken,
			"sequence-number": entry.SequenceNumber,
			"message-id":      m.MessageID,
			"body":            string(m.Body),
		})
	}
	return ManagementResult{
		StatusCode:        200,
		StatusDescription: "OK",
		Body:              map[string]any{"messages": out},
	}
}

func (s *Service) mgmtPeekMessage(ctx context.Context, target SubTarget, body map[string]any) ManagementResult {
	fromSeq := int64(0)
	if v, ok := asInt64(body["from-sequence-number"]); ok {
		fromSeq = v
	}
	const maxPeekCount = 1000
	count := 10
	if v, ok := asInt64(body["message-count"]); ok && v > 0 {
		if v > maxPeekCount {
			v = maxPeekCount
		}
		count = int(v)
	}
	var msgs []Message
	err := s.checkFaultAndObserve(ctx, "PeekMessages", func() error {
		var perr error
		msgs, perr = s.backend.PeekMessages(ctx, target, fromSeq, count)
		return perr
	})
	if err != nil {
		return ManagementResult{StatusCode: 404, StatusDescription: errmap.NormalizeDomainError(err).Message, ErrorCondition: errmap.AMQPConditionNotFound}
	}
	out := make([]map[string]any, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, map[string]any{
			"sequence-number": m.SequenceNumber,
			"message-id":      m.MessageID,
			"body":            string(m.Body),
		})
	}
	return ManagementResult{
		StatusCode:        200,
		StatusDescription: "OK",
		Body:              map[string]any{"messages": out},
	}
}

func (s *Service) mgmtUpdateDisposition(ctx context.Context, target SubTarget, body map[string]any) ManagementResult {
	disp, _ := body["disposition-status"].(string)
	tokens := extractStringSlice(body["lock-tokens"])
	if len(tokens) == 0 {
		tokens = extractStringSlice(body["lockTokens"])
	}
	reason, _ := body["deadletter-reason"].(string)
	desc, _ := body["deadletter-description"].(string)

	for _, tok := range tokens {
		var err error
		switch strings.ToLower(disp) {
		case "completed":
			err = s.CompleteMessage(ctx, tok, 0)
		case "abandoned":
			err = s.AbandonMessage(ctx, tok, 0)
		case "suspended", "deadlettered":
			err = s.DeadLetterMessage(ctx, target.Entity, tok, 0, reason, desc)
		case "deferred":
			err = s.DeferMessage(ctx, target.Entity, tok)
		default:
			return ManagementResult{StatusCode: 400, StatusDescription: "Unknown disposition-status", ErrorCondition: errmap.AMQPConditionInvalidField}
		}
		if err != nil {
			return ManagementResult{StatusCode: 410, StatusDescription: errmap.NormalizeDomainError(err).Message, ErrorCondition: "com.microsoft:MessageLockLostError"}
		}
	}
	return ManagementResult{StatusCode: 200, StatusDescription: "OK", Body: map[string]any{}}
}

func (s *Service) mgmtRenewSessionLock(ctx context.Context, target SubTarget, body map[string]any, owner string) ManagementResult {
	sid, _ := body["session-id"].(string)
	if sid == "" {
		sid, _ = body["sessionId"].(string)
	}
	var info SessionLockInfo
	err := s.checkFaultAndObserve(ctx, "RenewSessionLock", func() error {
		var serr error
		info, serr = s.backend.RenewSessionLock(ctx, target.Entity, sid, owner, DefaultLockDuration)
		return serr
	})
	if err != nil {
		return ManagementResult{StatusCode: 409, StatusDescription: errmap.NormalizeDomainError(err).Message, ErrorCondition: errmap.AMQPConditionSessionCannotBeLocked}
	}
	return ManagementResult{
		StatusCode:        200,
		StatusDescription: "OK",
		Body:              map[string]any{"expiration": info.LockedUntil.UTC().Format(time.RFC3339Nano)},
	}
}

func (s *Service) mgmtGetSessionState(ctx context.Context, target SubTarget, body map[string]any) ManagementResult {
	sid, _ := body["session-id"].(string)
	if sid == "" {
		sid, _ = body["sessionId"].(string)
	}
	var state []byte
	err := s.checkFaultAndObserve(ctx, "GetSessionState", func() error {
		var serr error
		state, serr = s.backend.GetSessionState(ctx, target.Entity, sid)
		return serr
	})
	if err != nil {
		return ManagementResult{StatusCode: 500, StatusDescription: errmap.NormalizeDomainError(err).Message, ErrorCondition: errmap.AMQPConditionInternalError}
	}
	return ManagementResult{
		StatusCode:        200,
		StatusDescription: "OK",
		Body:              map[string]any{"session-state": state},
	}
}

func (s *Service) mgmtSetSessionState(ctx context.Context, target SubTarget, body map[string]any) ManagementResult {
	sid, _ := body["session-id"].(string)
	if sid == "" {
		sid, _ = body["sessionId"].(string)
	}
	var state []byte
	switch raw := body["session-state"].(type) {
	case []byte:
		state = raw
	case string:
		state = decodeBase64OrUTF8(raw)
	}
	err := s.checkFaultAndObserve(ctx, "SetSessionState", func() error {
		return s.backend.SetSessionState(ctx, target.Entity, sid, state)
	})
	if err != nil {
		return ManagementResult{StatusCode: 400, StatusDescription: errmap.NormalizeDomainError(err).Message, ErrorCondition: errmap.AMQPConditionInvalidField}
	}
	return ManagementResult{StatusCode: 200, StatusDescription: "OK", Body: map[string]any{}}
}

func (s *Service) mgmtGetRules(ctx context.Context, target SubTarget) ManagementResult {
	var rules []RuleMeta
	err := s.checkFaultAndObserve(ctx, "GetRules", func() error {
		var rerr error
		rules, rerr = s.backend.GetRules(ctx, target.QueueOrTopic, target.Subscription)
		return rerr
	})
	if err != nil {
		return ManagementResult{StatusCode: 404, StatusDescription: errmap.NormalizeDomainError(err).Message, ErrorCondition: errmap.AMQPConditionNotFound}
	}
	encoded := make([]any, 0, len(rules))
	for _, r := range rules {
		encoded = append(encoded, map[string]any{
			"rule-name":      r.Name,
			"filter-type":    string(r.FilterType),
			"sql-expression": r.SqlFilter,
		})
	}
	return ManagementResult{
		StatusCode:        200,
		StatusDescription: "OK",
		Body:              map[string]any{"rules": encoded},
	}
}

func (s *Service) mgmtAddRule(ctx context.Context, target SubTarget, body map[string]any) ManagementResult {
	ruleName, _ := body["rule-name"].(string)
	if ruleName == "" {
		ruleName, _ = body["ruleName"].(string)
	}
	if ruleName == "" {
		ruleName = "rule-1"
	}
	sqlExpr, _ := body["sql-expression"].(string)
	rule := RuleMeta{
		Name:       ruleName,
		FilterType: RuleFilterSql,
		SqlFilter:  sqlExpr,
	}
	if sqlExpr == "" {
		rule.FilterType = RuleFilterTrue
		rule.SqlFilter = "1=1"
	}
	err := s.checkFaultAndObserve(ctx, "AddRule", func() error {
		return s.backend.AddRule(ctx, target.QueueOrTopic, target.Subscription, rule)
	})
	if err != nil {
		return ManagementResult{StatusCode: 404, StatusDescription: errmap.NormalizeDomainError(err).Message, ErrorCondition: errmap.AMQPConditionNotFound}
	}
	return ManagementResult{StatusCode: 200, StatusDescription: "OK", Body: map[string]any{}}
}

func (s *Service) mgmtRemoveRule(ctx context.Context, target SubTarget, body map[string]any) ManagementResult {
	ruleName, _ := body["rule-name"].(string)
	if ruleName == "" {
		ruleName, _ = body["ruleName"].(string)
	}
	err := s.checkFaultAndObserve(ctx, "RemoveRule", func() error {
		return s.backend.RemoveRule(ctx, target.QueueOrTopic, target.Subscription, ruleName)
	})
	if err != nil {
		return ManagementResult{StatusCode: 404, StatusDescription: errmap.NormalizeDomainError(err).Message, ErrorCondition: errmap.AMQPConditionNotFound}
	}
	return ManagementResult{StatusCode: 200, StatusDescription: "OK", Body: map[string]any{}}
}

func extractInt64Slice(v any) []int64 {
	var out []int64
	switch tv := v.(type) {
	case []int64:
		return tv
	case []any:
		for _, item := range tv {
			if n, ok := asInt64(item); ok {
				out = append(out, n)
			}
		}
	}
	return out
}

func asInt64(v any) (int64, bool) {
	switch tv := v.(type) {
	case int64:
		return tv, true
	case int:
		return int64(tv), true
	case int32:
		return int64(tv), true
	case float64:
		return int64(tv), true
	case json.Number:
		n, err := tv.Int64()
		return n, err == nil
	case string:
		n, err := strconv.ParseInt(tv, 10, 64)
		return n, err == nil
	default:
		return 0, false
	}
}

func extractStringSlice(v any) []string {
	var out []string
	switch tv := v.(type) {
	case []string:
		return tv
	case []any:
		for _, item := range tv {
			out = append(out, fmt.Sprint(item))
		}
	}
	return out
}
