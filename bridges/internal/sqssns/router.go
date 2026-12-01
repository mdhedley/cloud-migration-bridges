package sqssns

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

// Router dispatches SQS JSON 1.0, SQS Query/XML, and SNS Query/XML HTTP requests,
// and implements OperationClassifier and AuditTargetExtractor for bridgecore.Pipeline.
type Router struct {
	svc *Service
}

// NewRouter constructs a Router wrapping svc.
func NewRouter(svc *Service) *Router {
	return &Router{svc: svc}
}

// HandleError implements bridgecore.ErrorHandler.
func (h *Router) HandleError(w http.ResponseWriter, r *http.Request) error {
	if h.svc != nil && h.svc.cfg.Chaos.Enabled && r != nil && r.URL != nil && strings.HasPrefix(r.URL.Path, "/_chaos/") {
		return h.handleChaos(w, r)
	}
	cls, _ := protocol.ClassificationFromContext(r.Context())

	switch cls.Protocol {
	case protocol.ProtocolAWSJSON10, protocol.ProtocolAWSJSONGeneric:
		if cls.Service == "sqs" || strings.HasPrefix(strings.ToLower(cls.TargetPrefix), "amazonsqs") {
			return h.handleSQSJSON(w, r, cls.Operation)
		}
	case protocol.ProtocolAWSQuery:
		vals, err := parseQueryParams(r)
		if err != nil {
			return invalidParamErr(err.Error())
		}
		op := cls.Operation
		if op == "" {
			op = vals.Get("Action")
		}
		if cls.Service == "sns" || isSNSAction(op) || vals.Get("Version") == "2010-03-31" {
			return h.handleSNSQuery(w, r, op, vals)
		}
		return h.handleSQSQuery(w, r, op, vals)
	}

	return &errmap.DomainError{
		Kind:       errmap.KindInvalidArgument,
		HTTPStatus: http.StatusBadRequest,
		Code:       "InvalidAction",
		Message:    "Unsupported protocol or service for aws-sqs-sns.",
	}
}

// OperationClassifier implements bridgecore.OperationClassifier for cpguard.
func (h *Router) OperationClassifier(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
	if h.svc != nil && h.svc.cfg.Chaos.Enabled && r != nil && r.URL != nil && strings.HasPrefix(r.URL.Path, "/_chaos/") {
		return cpguard.EvalRequest{}, false
	}
	op := cls.Operation
	if op == "" {
		return cpguard.EvalRequest{}, false
	}
	if cls.Service == "sts" {
		return cpguard.EvalRequest{}, false
	}

	switch op {
	case "CreateQueue":
		qName := peekQueueName(r, cls)
		return cpguard.EvalRequest{
			Class:     cpguard.ClassControlWrite,
			Operation: op,
			Resource:  qName,
			Checker: func(ctx context.Context, res string) (bool, error) {
				return h.svc.broker.QueueExists(ctx, res), nil
			},
		}, true
	case "CreateTopic":
		tName := peekTopicName(r, cls)
		return cpguard.EvalRequest{
			Class:     cpguard.ClassControlWrite,
			Operation: op,
			Resource:  tName,
			Checker: func(ctx context.Context, res string) (bool, error) {
				return h.svc.broker.TopicExists(ctx, res), nil
			},
		}, true
	case "SetSubscriptionAttributes":
		subARN := peekQueryValues(r).Get("SubscriptionArn")
		res := peekTopicName(r, cls)
		if res == "" {
			res = subARN
		}
		return cpguard.EvalRequest{
			Class:     cpguard.ClassControlWrite,
			Operation: op,
			Resource:  res,
			Checker: func(ctx context.Context, _ string) (bool, error) {
				if subARN == "" {
					return false, nil
				}
				_, ok := h.svc.broker.GetSubscription(ctx, subARN)
				return ok, nil
			},
		}, true
	case "SetQueueAttributes", "TagQueue", "Subscribe", "ConfirmSubscription", "SetTopicAttributes", "TagResource":
		res := peekQueueName(r, cls)
		if res == "" {
			res = peekTopicName(r, cls)
		}
		return cpguard.EvalRequest{
			Class:     cpguard.ClassControlWrite,
			Operation: op,
			Resource:  res,
			Checker: func(ctx context.Context, _ string) (bool, error) {
				if res == "" {
					return false, nil
				}
				// Allow attribute verification / tag checks when resource already exists.
				if h.svc.broker.QueueExists(ctx, res) || h.svc.broker.TopicExists(ctx, res) {
					return true, nil
				}
				return false, nil
			},
		}, true
	case "DeleteQueue", "UntagQueue", "DeleteTopic", "Unsubscribe", "UntagResource":
		res := peekQueueName(r, cls)
		if res == "" {
			res = peekTopicName(r, cls)
		}
		return cpguard.EvalRequest{
			Class:     cpguard.ClassControlDestructive,
			Operation: op,
			Resource:  res,
		}, true
	case "GetQueueUrl", "GetQueueAttributes", "ListQueues", "ListDeadLetterSourceQueues", "ListQueueTags",
		"ListTopics", "GetTopicAttributes", "ListSubscriptions", "ListSubscriptionsByTopic", "GetSubscriptionAttributes", "ListTagsForResource":
		res := peekQueueName(r, cls)
		if res == "" {
			res = peekTopicName(r, cls)
		}
		return cpguard.EvalRequest{
			Class:     cpguard.ClassControlRead,
			Operation: op,
			Resource:  res,
		}, true
	default:
		return cpguard.EvalRequest{
			Class:     cpguard.ClassData,
			Operation: op,
		}, true
	}
}

// AuditTargetExtractor implements bridgecore.AuditTargetExtractor for Layer 4 audit logs.
func (h *Router) AuditTargetExtractor(r *http.Request, cls protocol.Classification) audit.TargetInfo {
	op := cls.Operation
	cat := audit.CategoryDataWrite
	switch op {
	case "ReceiveMessage":
		cat = audit.CategoryDataRead
	case "GetQueueUrl", "GetQueueAttributes", "ListQueues", "ListDeadLetterSourceQueues", "ListQueueTags",
		"ListTopics", "GetTopicAttributes", "ListSubscriptions", "ListSubscriptionsByTopic", "GetSubscriptionAttributes", "ListTagsForResource":
		cat = audit.CategoryAdminRead
	case "CreateQueue", "DeleteQueue", "SetQueueAttributes", "TagQueue", "UntagQueue",
		"CreateTopic", "DeleteTopic", "SetTopicAttributes", "Subscribe", "ConfirmSubscription", "Unsubscribe", "SetSubscriptionAttributes", "TagResource", "UntagResource":
		cat = audit.CategoryAdminWrite
	}

	res := peekQueueName(r, cls)
	gcpRes := ""
	if res != "" {
		gcpRes = "projects/" + h.svc.cfg.GCPProjectID + "/topics/sqs-" + res
	} else if t := peekTopicName(r, cls); t != "" {
		res = t
		gcpRes = "projects/" + h.svc.cfg.GCPProjectID + "/topics/sns-" + t
	}
	return audit.TargetInfo{
		Resource:    res,
		RawKey:      res,
		Category:    cat,
		GCPService:  "pubsub.googleapis.com",
		GCPResource: gcpRes,
	}
}

func isSNSAction(op string) bool {
	switch op {
	case "Publish", "PublishBatch", "PublishSMSOrMobilePush",
		"CreateTopic", "DeleteTopic", "ListTopics", "GetTopicAttributes", "SetTopicAttributes",
		"Subscribe", "ConfirmSubscription", "Unsubscribe", "ListSubscriptions", "ListSubscriptionsByTopic",
		"GetSubscriptionAttributes", "SetSubscriptionAttributes", "TagResource", "UntagResource", "ListTagsForResource":
		return true
	default:
		return false
	}
}

func peekBodyRestore(r *http.Request) []byte {
	if r == nil || r.Body == nil {
		return nil
	}
	const peekLimit = 2 << 20 // 2 MiB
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

func peekQueueName(r *http.Request, cls protocol.Classification) string {
	if r == nil {
		return ""
	}
	raw := peekBodyRestore(r)
	if cls.Protocol == protocol.ProtocolAWSJSON10 || cls.Protocol == protocol.ProtocolAWSJSONGeneric {
		var body struct {
			QueueURL  string `json:"QueueUrl"`
			QueueName string `json:"QueueName"`
		}
		_ = json.Unmarshal(raw, &body)
		return extractQueueNameFromURLOrName(body.QueueURL, body.QueueName, r.URL.Path)
	}
	vals := r.URL.Query()
	if len(raw) > 0 {
		if fv, err := url.ParseQuery(string(raw)); err == nil {
			for k, vs := range fv {
				vals[k] = vs
			}
		}
	}
	return extractQueueNameFromURLOrName(vals.Get("QueueUrl"), vals.Get("QueueName"), r.URL.Path)
}

func peekQueryValues(r *http.Request) url.Values {
	if r == nil {
		return url.Values{}
	}
	raw := peekBodyRestore(r)
	vals := r.URL.Query()
	if len(raw) > 0 {
		if fv, err := url.ParseQuery(string(raw)); err == nil {
			for k, vs := range fv {
				vals[k] = vs
			}
		}
	}
	return vals
}

func peekTopicName(r *http.Request, _ protocol.Classification) string {
	if r == nil {
		return ""
	}
	vals := peekQueryValues(r)
	if n := vals.Get("Name"); n != "" {
		return n
	}
	if arn := vals.Get("TopicArn"); arn != "" {
		return extractTopicNameFromARN(arn)
	}
	if arn := vals.Get("TargetArn"); arn != "" {
		return extractTopicNameFromARN(arn)
	}
	if arn := vals.Get("ResourceArn"); arn != "" {
		return extractTopicNameFromARN(arn)
	}
	if subARN := vals.Get("SubscriptionArn"); subARN != "" {
		return extractTopicNameFromSubscriptionARN(subARN)
	}
	return ""
}

func (h *Router) handleChaos(w http.ResponseWriter, r *http.Request) error {
	switch r.URL.Path {
	case "/_chaos/modify-ack-fault":
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return nil
		}
		var req struct {
			Streak       int64  `json:"streak"`
			LeaseID      string `json:"lease_id"`
			Subscription string `json:"subscription"`
		}
		if raw, err := io.ReadAll(io.LimitReader(r.Body, 64<<10)); err == nil && len(bytes.TrimSpace(raw)) > 0 {
			if err := json.Unmarshal(raw, &req); err != nil {
				http.Error(w, "invalid json body", http.StatusBadRequest)
				return nil
			}
		}
		if s := strings.TrimSpace(r.URL.Query().Get("streak")); s != "" {
			n, err := strconv.ParseInt(s, 10, 64)
			if err != nil {
				http.Error(w, "invalid streak query param", http.StatusBadRequest)
				return nil
			}
			req.Streak = n
		}
		if req.Streak < 0 {
			http.Error(w, "streak must be >= 0", http.StatusBadRequest)
			return nil
		}
		if lid := strings.TrimSpace(r.URL.Query().Get("lease_id")); lid != "" {
			req.LeaseID = lid
		}
		if sub := strings.TrimSpace(r.URL.Query().Get("subscription")); sub != "" {
			req.Subscription = sub
		}
		h.svc.chaos.setFault(req.Streak, req.LeaseID, req.Subscription)
		writeChaosJSON(w, http.StatusOK, map[string]any{
			"status":    "ok",
			"streak":    req.Streak,
			"remaining": req.Streak,
		})
		return nil

	case "/_chaos/lease-stats":
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return nil
		}
		writeChaosJSON(w, http.StatusOK, h.svc.chaos.snapshot(h.svc.leases.ActiveCount()))
		return nil

	default:
		http.NotFound(w, r)
		return nil
	}
}

func writeChaosJSON(w http.ResponseWriter, status int, v any) {
	raw, _ := json.Marshal(v)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}
