package sqssns

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/lease"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/semantics"
)

// Service implements SQS and SNS operations over QueueBroker, FIFODedupStore, and lease.Manager.
type Service struct {
	cfg             Config
	broker          QueueBroker
	dedup           FIFODedupStore
	receipts        *ReceiptCodec
	leases          *lease.Manager
	tombstoneCloser io.Closer
	purges          *purgeTracker
	chaos           *chaosState
	clock           func() time.Time
}

type chaosState struct {
	mu             sync.Mutex
	faultRemaining int64
	leaseFilter    string
	subFilter      string
	injectedErrors atomic.Int64
	renewSuccesses atomic.Int64
	evictions      atomic.Int64
	expirations    atomic.Int64
	releases       atomic.Int64
	tombstoned     atomic.Int64
}

func (c *chaosState) setFault(streak int64, leaseID, sub string) {
	c.mu.Lock()
	c.faultRemaining = streak
	c.leaseFilter = strings.TrimSpace(leaseID)
	c.subFilter = strings.TrimSpace(sub)
	c.mu.Unlock()
}

func (c *chaosState) consumeFault(info lease.LeaseInfo) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.faultRemaining <= 0 {
		return false
	}
	if c.leaseFilter != "" && info.LeaseID != c.leaseFilter {
		return false
	}
	if c.subFilter != "" && info.Subscription != c.subFilter {
		return false
	}
	c.faultRemaining--
	return true
}

func (c *chaosState) snapshot(activeLeases int) map[string]any {
	c.mu.Lock()
	rem := c.faultRemaining
	c.mu.Unlock()
	return map[string]any{
		"active_leases":   activeLeases,
		"fault_remaining": rem,
		"injected_errors": c.injectedErrors.Load(),
		"renew_successes": c.renewSuccesses.Load(),
		"evictions":       c.evictions.Load(),
		"expirations":     c.expirations.Load(),
		"releases":        c.releases.Load(),
		"tombstoned":      c.tombstoned.Load(),
	}
}

// NewService constructs a Service and its lease.Manager.
func NewService(cfg Config, broker QueueBroker, dedup FIFODedupStore, leases *lease.Manager) (*Service, error) {
	if cfg.MaxLeaseDuration <= 0 {
		if cfg.Semantics != nil {
			cfg.MaxLeaseDuration = cfg.Semantics.MaxLeaseDuration()
		} else {
			cfg.MaxLeaseDuration = semantics.DefaultMaxLeaseDuration
		}
	}
	if !cfg.CPUIdle && cfg.Semantics != nil {
		cfg.CPUIdle = cfg.Semantics.CPUIdle()
	}
	if dedup == nil {
		dedup = NewMemoryFIFODedupStore(time.Now)
	}
	var sc *chaosState
	if cfg.Chaos.Enabled {
		sc = &chaosState{}
	}
	var tombstoneCloser io.Closer
	if leases == nil {
		var tombstones lease.TombstoneStore
		if strings.EqualFold(cfg.LeaseStoreMode, "firestore") {
			fsClient, err := newFirestoreClient(context.Background(), cfg)
			if err != nil {
				return nil, fmt.Errorf("sqssns: init firestore tombstone store: %w", err)
			}
			ts := NewFirestoreTombstoneStore(fsClient, "sqs_lease_tombstones")
			tombstones = ts
			tombstoneCloser = ts
		}
		leaseCfg := lease.Config{
			BridgeName:     cfg.BridgeName,
			Metrics:        cfg.Metrics,
			TombstoneStore: tombstones,
			ModifyAckDeadline: func(ctx context.Context, info lease.LeaseInfo, extend time.Duration) error {
				if sc != nil && lease.IsBackgroundRenewal(ctx) && sc.consumeFault(info) {
					sc.injectedErrors.Add(1)
					return status.Error(codes.Unavailable, "chaos: injected ModifyAckDeadline error")
				}
				err := broker.ModifyAckDeadline(ctx, info.Subscription, info.AckID, extend)
				if sc != nil && err == nil && lease.IsBackgroundRenewal(ctx) {
					sc.renewSuccesses.Add(1)
				}
				return err
			},
		}
		if cfg.Chaos.Enabled {
			leaseCfg.RenewInterval = cfg.Chaos.RenewInterval
			leaseCfg.ExtendDuration = cfg.Chaos.ExtendDuration
			leaseCfg.TombstoneTTL = cfg.Chaos.TombstoneTTL
			leaseCfg.OnStop = func(info lease.LeaseInfo, reason lease.StopReason, _ error) {
				switch reason {
				case lease.StopReasonRenewalFailed:
					sc.evictions.Add(1)
				case lease.StopReasonExpired:
					sc.expirations.Add(1)
				case lease.StopReasonReleased:
					sc.releases.Add(1)
				case lease.StopReasonTombstoned:
					sc.tombstoned.Add(1)
				}
				if reason == lease.StopReasonExpired || reason == lease.StopReasonRenewalFailed {
					nackCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					defer cancel()
					_ = broker.ModifyAckDeadline(nackCtx, info.Subscription, info.AckID, 0)
				}
			}
		}
		var err error
		leases, err = lease.NewManager(leaseCfg)
		if err != nil {
			if tombstoneCloser != nil {
				_ = tombstoneCloser.Close()
			}
			return nil, fmt.Errorf("sqssns: init lease manager: %w", err)
		}
	}
	return &Service{
		cfg:             cfg,
		broker:          broker,
		dedup:           dedup,
		receipts:        NewReceiptCodec(cfg.ReceiptHMACKey),
		leases:          leases,
		tombstoneCloser: tombstoneCloser,
		purges:          newPurgeTracker(time.Now),
		chaos:           sc,
		clock:           time.Now,
	}, nil
}

// Close releases resources owned by Service (such as a Firestore TombstoneStore client).
func (s *Service) Close() error {
	if s.tombstoneCloser != nil {
		return s.tombstoneCloser.Close()
	}
	return nil
}

// LeaseManager returns the underlying *lease.Manager for shutdown hook registration.
func (s *Service) LeaseManager() *lease.Manager { return s.leases }

// Broker returns the backing QueueBroker.
func (s *Service) Broker() QueueBroker { return s.broker }

func (s *Service) checkFaultAndObserve(ctx context.Context, op string, fn func() error) error {
	if s.cfg.FaultChecker != nil && s.cfg.FaultChecker.Enabled() {
		if err := s.cfg.FaultChecker.Check(ctx, "pubsub", "cloudtasks", "firestore"); err != nil {
			return err
		}
	}
	start := s.clock()
	err := fn()
	if s.cfg.Metrics != nil {
		s.cfg.Metrics.ObserveBackendDuration(s.cfg.BridgeName, op, "pubsub", time.Since(start))
	}
	return err
}

type requestEndpointCtxKey struct{}

func (s *Service) withRequestEndpoint(r *http.Request) context.Context {
	if r == nil {
		return context.Background()
	}
	ep := s.resolveRequestEndpoint(r)
	if ep == "" {
		return r.Context()
	}
	return context.WithValue(r.Context(), requestEndpointCtxKey{}, ep)
}

func (s *Service) resolveRequestEndpoint(r *http.Request) string {
	if r == nil || s.cfg.PublicEndpointSet || !s.cfg.TrustForwardedHost {
		return s.cfg.AdvertisedEndpoint
	}
	hasBridgeFwdHost := false
	if r.Header != nil {
		for _, v := range r.Header.Values(auth.HeaderBridgeForwardedHost) {
			if strings.TrimSpace(v) != "" {
				hasBridgeFwdHost = true
				break
			}
		}
	}
	if hasBridgeFwdHost {
		fwdHost, ok := auth.SanitizeForwardedHost(r)
		if !ok {
			return s.cfg.AdvertisedEndpoint
		}
		// TLS is terminated between the local proxy and Cloud Run, so Cloud Run's
		// outer X-Forwarded-Proto: https must not override the proxy scheme unless
		// X-Bridge-Forwarded-Proto explicitly states it.
		scheme := "http"
		if proto, ok := sanitizeSingleProtoHeader(r.Header, "X-Bridge-Forwarded-Proto"); ok {
			scheme = proto
		}
		return scheme + "://" + fwdHost
	}
	if host := strings.TrimSpace(r.Host); host != "" {
		if validHost, ok := auth.SanitizeHost(host); ok {
			scheme := "http"
			if r.TLS != nil {
				scheme = "https"
			} else if proto, ok := sanitizeForwardedProtoHeader(r.Header, "X-Forwarded-Proto"); ok {
				scheme = proto
			}
			return scheme + "://" + validHost
		}
	}
	return s.cfg.AdvertisedEndpoint
}

func sanitizeSingleProtoHeader(h http.Header, name string) (string, bool) {
	if h == nil {
		return "", false
	}
	var found string
	for _, v := range h.Values(name) {
		trimmed := strings.ToLower(strings.TrimSpace(v))
		if trimmed == "" {
			continue
		}
		if found != "" && found != trimmed {
			return "", false
		}
		found = trimmed
	}
	if found == "http" || found == "https" {
		return found, true
	}
	return "", false
}

func sanitizeForwardedProtoHeader(h http.Header, name string) (string, bool) {
	if h == nil {
		return "", false
	}
	for _, v := range h.Values(name) {
		first := strings.ToLower(strings.TrimSpace(strings.Split(v, ",")[0]))
		if first == "http" || first == "https" {
			return first, true
		}
		if first != "" {
			return "", false
		}
	}
	return "", false
}

func (s *Service) queueURL(queueName string) string {
	return s.queueURLWithContext(context.Background(), queueName)
}

func (s *Service) queueURLWithContext(ctx context.Context, queueName string) string {
	base := s.cfg.AdvertisedEndpoint
	if ctx != nil {
		if ep, ok := ctx.Value(requestEndpointCtxKey{}).(string); ok && ep != "" {
			base = ep
		}
	}
	base = strings.TrimRight(base, "/")
	return fmt.Sprintf("%s/%s/%s", base, s.cfg.AWSAccountID, queueName)
}

func (s *Service) queueARN(queueName string) string {
	return fmt.Sprintf("arn:aws:sqs:%s:%s:%s", s.cfg.AWSRegion, s.cfg.AWSAccountID, queueName)
}

func (s *Service) topicARN(topicName string) string {
	return fmt.Sprintf("arn:aws:sns:%s:%s:%s", s.cfg.AWSRegion, s.cfg.AWSAccountID, topicName)
}

func (s *Service) injectActorAttrs(ctx context.Context, psAttrs map[string]string) map[string]string {
	p, ok := auth.PrincipalFromContext(ctx)
	if !ok || p == nil {
		return psAttrs
	}
	actor := p.ActorLabel()
	if actor == "" {
		return psAttrs
	}
	return audit.InjectPubSubAuditAttributes(psAttrs, actor)
}

func payloadBytes(body string, attrs map[string]MessageAttribute) int {
	total := len(body)
	for k, v := range attrs {
		total += len(k) + len(v.DataType)
		if strings.HasPrefix(v.DataType, "Binary") {
			total += len(v.BinaryValue)
		} else {
			total += len(v.StringValue)
		}
	}
	return total
}

const cpuIdleVisibilityCeilingSecs = 900

func (s *Service) effectiveVisibilityCeiling() (int, string) {
	ceilingSecs := MaxVisibilityTimeoutSecs
	reason := "BRIDGE_MAX_LEASE_DURATION (12h)"
	maxDur := s.cfg.MaxLeaseDuration
	if maxDur <= 0 && s.cfg.Semantics != nil {
		maxDur = s.cfg.Semantics.MaxLeaseDuration()
	}
	if maxDur > 0 {
		maxLeaseSecs := int(maxDur.Seconds())
		if maxLeaseSecs < ceilingSecs {
			ceilingSecs = maxLeaseSecs
			reason = fmt.Sprintf("BRIDGE_MAX_LEASE_DURATION (%s)", maxDur)
		}
	}
	cpuIdle := s.cfg.CPUIdle || (s.cfg.Semantics != nil && s.cfg.Semantics.CPUIdle())
	if cpuIdle && cpuIdleVisibilityCeilingSecs < ceilingSecs {
		ceilingSecs = cpuIdleVisibilityCeilingSecs
		reason = "BRIDGE_CPU_IDLE=true (900s Cloud Run idle ceiling)"
	}
	return ceilingSecs, reason
}

func (s *Service) enforceMaxHeartbeat(ctx context.Context, sourceOp string, visSecs int) (int, error) {
	if visSecs < 0 {
		return visSecs, invalidParamErr("VisibilityTimeout must be between 0 and 43200.")
	}
	ceilingSecs, ceilingSource := s.effectiveVisibilityCeiling()
	if visSecs <= ceilingSecs {
		return visSecs, nil
	}
	msg := fmt.Sprintf("VisibilityTimeout %ds exceeds %s ceiling (%ds)", visSecs, ceilingSource, ceilingSecs)
	if s.cfg.Semantics.IsRelaxed(semantics.GuardSQSVisibilityExceedsMaxHeartbeat) {
		s.cfg.Semantics.RecordRelaxed(ctx, semantics.GuardSQSVisibilityExceedsMaxHeartbeat, sourceOp, msg)
		if ceilingSecs > MaxVisibilityTimeoutSecs {
			return MaxVisibilityTimeoutSecs, nil
		}
		return ceilingSecs, nil
	}
	return visSecs, s.cfg.Semantics.Check(
		ctx,
		semantics.GuardSQSVisibilityExceedsMaxHeartbeat,
		sourceOp,
		msg,
		invalidParamErr(msg).(*errmap.DomainError),
	)
}

func invalidParamErr(msg string) error {
	return &errmap.DomainError{
		Kind:           errmap.KindInvalidArgument,
		HTTPStatus:     http.StatusBadRequest,
		Code:           "InvalidParameterValue",
		QueryErrorCode: "InvalidParameterValue;Sender",
		Message:        msg,
		Cause:          ErrInvalidParameter,
	}
}

func snsInvalidParamErr(msg string) error {
	return &errmap.DomainError{
		Kind:       errmap.KindInvalidArgument,
		HTTPStatus: http.StatusBadRequest,
		Code:       "InvalidParameter",
		Message:    msg,
	}
}

func batchTooLongErr(msg string) error {
	return &errmap.DomainError{
		Kind:           errmap.KindPayloadTooLarge,
		HTTPStatus:     http.StatusBadRequest,
		Code:           "BatchRequestTooLong",
		QueryErrorCode: "AWS.SimpleQueueService.BatchRequestTooLong;Sender",
		Message:        msg,
	}
}

func emptyBatchErr() error {
	return &errmap.DomainError{
		Kind:           errmap.KindInvalidArgument,
		HTTPStatus:     http.StatusBadRequest,
		Code:           "EmptyBatchRequest",
		QueryErrorCode: "AWS.SimpleQueueService.EmptyBatchRequest;Sender",
		Message:        "There should be at least one SendMessageBatchRequestEntry in the request.",
	}
}

func tooManyBatchErr() error {
	return &errmap.DomainError{
		Kind:           errmap.KindInvalidArgument,
		HTTPStatus:     http.StatusBadRequest,
		Code:           "TooManyEntriesInBatchRequest",
		QueryErrorCode: "AWS.SimpleQueueService.TooManyEntriesInBatchRequest;Sender",
		Message:        "Maximum number of entries per request are 10.",
	}
}

func duplicateBatchIDErr(id string) error {
	return &errmap.DomainError{
		Kind:           errmap.KindInvalidArgument,
		HTTPStatus:     http.StatusBadRequest,
		Code:           "BatchEntryIdsNotDistinct",
		QueryErrorCode: "AWS.SimpleQueueService.BatchEntryIdsNotDistinct;Sender",
		Message:        fmt.Sprintf("Id %s repeated.", id),
	}
}

// --- SQS Operations ---

type SendMessageInput struct {
	QueueName              string
	Body                   string
	DelaySeconds           *int
	MessageAttributes      map[string]MessageAttribute
	MessageGroupID         string
	MessageDeduplicationID string
}

type SendMessageOutput struct {
	MessageID              string `json:"MessageId"`
	MD5OfMessageBody       string `json:"MD5OfMessageBody"`
	MD5OfMessageAttributes string `json:"MD5OfMessageAttributes,omitempty"`
	SequenceNumber         string `json:"SequenceNumber,omitempty"`
}

func (s *Service) SendMessage(ctx context.Context, in SendMessageInput) (SendMessageOutput, error) {
	if in.QueueName == "" {
		return SendMessageOutput{}, invalidParamErr("QueueUrl or QueueName is required.")
	}
	var qMeta QueueMeta
	var exists bool
	if err := s.checkFaultAndObserve(ctx, "SendMessage.GetQueue", func() error {
		qMeta, exists = s.broker.GetQueue(ctx, in.QueueName)
		return nil
	}); err != nil {
		return SendMessageOutput{}, err
	}
	if !exists {
		return SendMessageOutput{}, queueNotFoundErr(in.QueueName)
	}

	if payloadBytes(in.Body, in.MessageAttributes) > s.cfg.MaxMessageBytes {
		return SendMessageOutput{}, invalidParamErr(fmt.Sprintf("Message size exceeds limit of %d bytes.", s.cfg.MaxMessageBytes))
	}

	delaySecs := qMeta.DelaySeconds
	if in.DelaySeconds != nil {
		if *in.DelaySeconds < 0 || *in.DelaySeconds > MaxDelaySeconds {
			return SendMessageOutput{}, invalidParamErr("DelaySeconds must be between 0 and 900.")
		}
		delaySecs = *in.DelaySeconds
	}

	if !qMeta.Fifo {
		if in.MessageGroupID != "" || in.MessageDeduplicationID != "" {
			return SendMessageOutput{}, invalidParamErr("MessageGroupId and MessageDeduplicationId are only valid for FIFO queues.")
		}
	} else {
		if strings.TrimSpace(in.MessageGroupID) == "" {
			return SendMessageOutput{}, invalidParamErr("The request must contain the parameter MessageGroupId.")
		}
	}

	psAttrs := EncodePubSubAttributes(in.MessageAttributes)
	psAttrs = s.injectActorAttrs(ctx, psAttrs)
	if in.MessageGroupID != "" {
		psAttrs["_sqs_group_id"] = in.MessageGroupID
	}

	var msgID, seqNum string
	if qMeta.Fifo {
		dedupID := strings.TrimSpace(in.MessageDeduplicationID)
		if dedupID == "" {
			if !qMeta.ContentBasedDeduplication {
				return SendMessageOutput{}, invalidParamErr("The queue should either have ContentBasedDeduplication enabled or MessageDeduplicationId provided explicitly.")
			}
			dedupID = ComputeContentDedupID(in.Body)
		}
		psAttrs["_dedup_id"] = dedupID

		entry, _, err := s.dedup.GetOrReserve(ctx, in.QueueName, dedupID, FIFODedupTTL, func(seq string) (string, error) {
			attrsWithSeq := make(map[string]string, len(psAttrs)+1)
			for k, v := range psAttrs {
				attrsWithSeq[k] = v
			}
			attrsWithSeq["_sqs_seq"] = seq
			var publishedID string
			err := s.checkFaultAndObserve(ctx, "SendMessage.FIFO", func() error {
				var pubErr error
				publishedID, pubErr = s.broker.PublishToQueue(ctx, in.QueueName, PublishReq{
					Body:        in.Body,
					Attributes:  attrsWithSeq,
					OrderingKey: in.MessageGroupID,
					Delay:       time.Duration(delaySecs) * time.Second,
				})
				return pubErr
			})
			return publishedID, err
		})
		if err != nil {
			return SendMessageOutput{}, err
		}
		msgID = entry.MessageID
		seqNum = entry.SequenceNumber
	} else {
		err := s.checkFaultAndObserve(ctx, "SendMessage", func() error {
			var pubErr error
			msgID, pubErr = s.broker.PublishToQueue(ctx, in.QueueName, PublishReq{
				Body:       in.Body,
				Attributes: psAttrs,
				Delay:      time.Duration(delaySecs) * time.Second,
			})
			return pubErr
		})
		if err != nil {
			return SendMessageOutput{}, err
		}
	}

	return SendMessageOutput{
		MessageID:              msgID,
		MD5OfMessageBody:       ComputeBodyMD5(in.Body),
		MD5OfMessageAttributes: ComputeMessageAttributesMD5(in.MessageAttributes),
		SequenceNumber:         seqNum,
	}, nil
}

type SendMessageBatchEntryInput struct {
	ID                     string
	Body                   string
	DelaySeconds           *int
	MessageAttributes      map[string]MessageAttribute
	MessageGroupID         string
	MessageDeduplicationID string
}

type SendMessageBatchSuccess struct {
	ID                     string `json:"Id"`
	MessageID              string `json:"MessageId"`
	MD5OfMessageBody       string `json:"MD5OfMessageBody"`
	MD5OfMessageAttributes string `json:"MD5OfMessageAttributes,omitempty"`
	SequenceNumber         string `json:"SequenceNumber,omitempty"`
}

type BatchErrorEntry struct {
	ID          string `json:"Id"`
	SenderFault bool   `json:"SenderFault"`
	Code        string `json:"Code"`
	Message     string `json:"Message"`
}

type SendMessageBatchOutput struct {
	Successful []SendMessageBatchSuccess `json:"Successful"`
	Failed     []BatchErrorEntry         `json:"Failed"`
}

func (s *Service) SendMessageBatch(ctx context.Context, queueName string, entries []SendMessageBatchEntryInput) (SendMessageBatchOutput, error) {
	if len(entries) == 0 {
		return SendMessageBatchOutput{}, emptyBatchErr()
	}
	if len(entries) > MaxBatchEntries {
		return SendMessageBatchOutput{}, tooManyBatchErr()
	}
	seenIDs := make(map[string]bool, len(entries))
	totalBytes := 0
	for _, e := range entries {
		if e.ID == "" {
			return SendMessageBatchOutput{}, invalidParamErr("Batch entry Id must not be empty.")
		}
		if seenIDs[e.ID] {
			return SendMessageBatchOutput{}, duplicateBatchIDErr(e.ID)
		}
		seenIDs[e.ID] = true
		totalBytes += payloadBytes(e.Body, e.MessageAttributes)
	}
	if totalBytes > s.cfg.MaxMessageBytes {
		return SendMessageBatchOutput{}, batchTooLongErr(fmt.Sprintf("Batch size %d exceeds %d bytes.", totalBytes, s.cfg.MaxMessageBytes))
	}

	if _, ok := s.broker.GetQueue(ctx, queueName); !ok {
		return SendMessageBatchOutput{}, queueNotFoundErr(queueName)
	}

	out := SendMessageBatchOutput{
		Successful: make([]SendMessageBatchSuccess, 0, len(entries)),
		Failed:     make([]BatchErrorEntry, 0),
	}
	for _, e := range entries {
		res, err := s.SendMessage(ctx, SendMessageInput{
			QueueName:              queueName,
			Body:                   e.Body,
			DelaySeconds:           e.DelaySeconds,
			MessageAttributes:      e.MessageAttributes,
			MessageGroupID:         e.MessageGroupID,
			MessageDeduplicationID: e.MessageDeduplicationID,
		})
		if err != nil {
			de := errmap.FromError(err)
			out.Failed = append(out.Failed, BatchErrorEntry{
				ID:          e.ID,
				SenderFault: true,
				Code:        de.Code,
				Message:     de.Message,
			})
			continue
		}
		out.Successful = append(out.Successful, SendMessageBatchSuccess{
			ID:                     e.ID,
			MessageID:              res.MessageID,
			MD5OfMessageBody:       res.MD5OfMessageBody,
			MD5OfMessageAttributes: res.MD5OfMessageAttributes,
			SequenceNumber:         res.SequenceNumber,
		})
	}
	return out, nil
}

type ReceiveMessageInput struct {
	QueueName           string
	MaxNumberOfMessages *int
	VisibilityTimeout   *int
	WaitTimeSeconds     *int
	AttributeNames      []string
	MessageAttrNames    []string
}

type SQSMessage struct {
	MessageID              string                      `json:"MessageId"`
	ReceiptHandle          string                      `json:"ReceiptHandle"`
	MD5OfBody              string                      `json:"MD5OfBody"`
	Body                   string                      `json:"Body"`
	Attributes             map[string]string           `json:"Attributes,omitempty"`
	MD5OfMessageAttributes string                      `json:"MD5OfMessageAttributes,omitempty"`
	MessageAttributes      map[string]MessageAttribute `json:"MessageAttributes,omitempty"`
}

type ReceiveMessageOutput struct {
	Messages []SQSMessage `json:"Messages"`
}

func (s *Service) effectiveExtendDuration() time.Duration {
	if s.cfg.Chaos.Enabled && s.cfg.Chaos.ExtendDuration > 0 {
		return s.cfg.Chaos.ExtendDuration
	}
	return lease.DefaultExtendDuration
}

func (s *Service) shouldUseBackgroundLease(dur time.Duration) bool {
	if dur <= 0 {
		return false
	}
	if lease.NeedsBackgroundLease(dur, s.effectiveExtendDuration()) {
		return true
	}
	return s.cfg.Chaos.Enabled && (s.cfg.Chaos.ExtendDuration > 0 || s.cfg.Chaos.VisibilityOverride > 0 || s.cfg.Chaos.RenewInterval > 0)
}

func (s *Service) ReceiveMessage(ctx context.Context, in ReceiveMessageInput) (ReceiveMessageOutput, error) {
	maxMsgs := 1
	if in.MaxNumberOfMessages != nil {
		if *in.MaxNumberOfMessages < 1 || *in.MaxNumberOfMessages > MaxBatchEntries {
			return ReceiveMessageOutput{}, invalidParamErr("Value for parameter MaxNumberOfMessages is invalid. Reason: Must be between 1 and 10.")
		}
		maxMsgs = *in.MaxNumberOfMessages
	}

	qMeta, ok := s.broker.GetQueue(ctx, in.QueueName)
	if !ok {
		return ReceiveMessageOutput{}, queueNotFoundErr(in.QueueName)
	}

	visSecs := qMeta.VisibilityTimeoutSeconds
	if in.VisibilityTimeout != nil {
		visSecs = *in.VisibilityTimeout
	}
	var verr error
	visSecs, verr = s.enforceMaxHeartbeat(ctx, "ReceiveMessage", visSecs)
	if verr != nil {
		return ReceiveMessageOutput{}, verr
	}

	waitSecs := qMeta.ReceiveWaitTimeSeconds
	if in.WaitTimeSeconds != nil {
		if *in.WaitTimeSeconds < 0 || *in.WaitTimeSeconds > MaxWaitTimeSeconds {
			return ReceiveMessageOutput{}, invalidParamErr("Value for parameter WaitTimeSeconds is invalid. Reason: Must be between 0 and 20.")
		}
		waitSecs = *in.WaitTimeSeconds
	}

	waitDur := time.Duration(waitSecs) * time.Second
	deadline := s.clock().Add(waitDur)
	outMsgs := make([]SQSMessage, 0)

	for attempt := 0; attempt < 2; attempt++ {
		remWait := time.Until(deadline)
		if attempt > 0 && remWait <= 0 {
			break
		}
		if attempt == 0 {
			remWait = waitDur
		}

		var pulled []ReceivedMsg
		if err := s.checkFaultAndObserve(ctx, "ReceiveMessage.Pull", func() error {
			var pullErr error
			pulled, pullErr = s.broker.PullQueue(ctx, in.QueueName, maxMsgs, remWait)
			return pullErr
		}); err != nil {
			return ReceiveMessageOutput{}, err
		}

		if len(pulled) == 0 {
			break
		}

		allDLQ := true
		for _, rm := range pulled {
			// maxReceiveCount < 5 DLQ interception (03-aws-sqs-sns.md §4.7).
			if qMeta.RedrivePolicy != nil && qMeta.RedrivePolicy.MaxReceiveCount > 0 &&
				qMeta.RedrivePolicy.MaxReceiveCount < 5 && rm.DeliveryAttempt > qMeta.RedrivePolicy.MaxReceiveCount {
				dlqTarget := qMeta.RedrivePolicy.DeadLetterTarget
				dlqAttrs := make(map[string]string, len(rm.Attributes)+1)
				for k, v := range rm.Attributes {
					dlqAttrs[k] = v
				}
				dlqAttrs["_dlq_source_sub"] = qMeta.SubName
				if _, pubErr := s.broker.PublishToQueue(ctx, dlqTarget, PublishReq{
					Body:         rm.Body,
					Attributes:   dlqAttrs,
					OrderingKey:  rm.OrderingKey,
					PreMessageID: rm.MessageID,
				}); pubErr == nil {
					_ = s.broker.Acknowledge(ctx, qMeta.SubName, rm.AckID)
				}
				continue
			}

			allDLQ = false
			leaseUUID := uuid.NewString()
			visDur := time.Duration(visSecs) * time.Second
			if s.cfg.Chaos.Enabled && s.cfg.Chaos.VisibilityOverride > 0 && visSecs > 0 {
				visDur = s.cfg.Chaos.VisibilityOverride
			}
			expiresMs := s.clock().Add(visDur).UnixMilli()

			if visDur == 0 {
				_ = s.broker.ModifyAckDeadline(ctx, qMeta.SubName, rm.AckID, 0)
			} else if s.shouldUseBackgroundLease(visDur) {
				if _, err := s.leases.Acquire(ctx, lease.AcquireRequest{
					LeaseID:       leaseUUID,
					Subscription:  qMeta.SubName,
					AckID:         rm.AckID,
					Duration:      visDur,
					InitialExtend: true,
				}); err != nil {
					return ReceiveMessageOutput{}, err
				}
			} else {
				if err := s.broker.ModifyAckDeadline(ctx, qMeta.SubName, rm.AckID, visDur); err != nil {
					return ReceiveMessageOutput{}, err
				}
			}

			rh := s.receipts.Encode(ReceiptPayload{
				SubShortID:     qMeta.ShortID,
				LeaseUUID:      leaseUUID,
				ExpiresEpochMs: expiresMs,
				AckID:          rm.AckID,
			})

			userAttrs := DecodePubSubAttributes(rm.Attributes)
			filteredUserAttrs := selectRequestedMsgAttrs(userAttrs, in.MessageAttrNames)
			sysAttrs := buildSQSSystemAttributes(rm, in.AttributeNames)

			msg := SQSMessage{
				MessageID:              rm.MessageID,
				ReceiptHandle:          rh,
				MD5OfBody:              ComputeBodyMD5(rm.Body),
				Body:                   rm.Body,
				Attributes:             sysAttrs,
				MD5OfMessageAttributes: ComputeMessageAttributesMD5(filteredUserAttrs),
				MessageAttributes:      filteredUserAttrs,
			}
			outMsgs = append(outMsgs, msg)
		}

		if !allDLQ || len(outMsgs) > 0 {
			break
		}
	}

	return ReceiveMessageOutput{Messages: outMsgs}, nil
}

func (s *Service) DeleteMessage(ctx context.Context, queueName, receiptHandle string) error {
	qMeta, ok := s.broker.GetQueue(ctx, queueName)
	if !ok {
		return queueNotFoundErr(queueName)
	}
	payload, err := s.receipts.Decode(receiptHandle, qMeta.ShortID)
	if err != nil {
		return err
	}
	_ = s.leases.Release(ctx, payload.LeaseUUID)
	return s.checkFaultAndObserve(ctx, "DeleteMessage", func() error {
		return s.broker.Acknowledge(ctx, qMeta.SubName, payload.AckID)
	})
}

func (s *Service) DeleteMessageBatch(ctx context.Context, queueName string, entries []struct {
	ID            string
	ReceiptHandle string
}) ([]string, []BatchErrorEntry, error) {
	if len(entries) == 0 {
		return nil, nil, emptyBatchErr()
	}
	if len(entries) > MaxBatchEntries {
		return nil, nil, tooManyBatchErr()
	}
	seen := make(map[string]bool, len(entries))
	for _, e := range entries {
		if seen[e.ID] {
			return nil, nil, duplicateBatchIDErr(e.ID)
		}
		seen[e.ID] = true
	}
	qMeta, ok := s.broker.GetQueue(ctx, queueName)
	if !ok {
		return nil, nil, queueNotFoundErr(queueName)
	}

	var okIDs []string
	var failed []BatchErrorEntry
	var ackIDs []string
	for _, e := range entries {
		payload, err := s.receipts.Decode(e.ReceiptHandle, qMeta.ShortID)
		if err != nil {
			de := errmap.FromError(err)
			failed = append(failed, BatchErrorEntry{
				ID:          e.ID,
				SenderFault: true,
				Code:        de.Code,
				Message:     de.Message,
			})
			continue
		}
		_ = s.leases.Release(ctx, payload.LeaseUUID)
		ackIDs = append(ackIDs, payload.AckID)
		okIDs = append(okIDs, e.ID)
	}
	if len(ackIDs) > 0 {
		if err := s.checkFaultAndObserve(ctx, "DeleteMessageBatch", func() error {
			return s.broker.Acknowledge(ctx, qMeta.SubName, ackIDs...)
		}); err != nil {
			return nil, nil, err
		}
	}
	return okIDs, failed, nil
}

func (s *Service) ChangeMessageVisibility(ctx context.Context, queueName, receiptHandle string, visSecs int) error {
	var verr error
	visSecs, verr = s.enforceMaxHeartbeat(ctx, "ChangeMessageVisibility", visSecs)
	if verr != nil {
		return verr
	}
	return s.changeMessageVisibilityInternal(ctx, queueName, receiptHandle, visSecs)
}

func (s *Service) changeMessageVisibilityInternal(ctx context.Context, queueName, receiptHandle string, visSecs int) error {
	if visSecs < 0 || visSecs > MaxVisibilityTimeoutSecs {
		return invalidParamErr("VisibilityTimeout must be between 0 and 43200.")
	}
	qMeta, ok := s.broker.GetQueue(ctx, queueName)
	if !ok {
		return queueNotFoundErr(queueName)
	}
	payload, err := s.receipts.Decode(receiptHandle, qMeta.ShortID)
	if err != nil {
		return err
	}
	dur := time.Duration(visSecs) * time.Second
	if visSecs == 0 {
		_ = s.leases.Release(ctx, payload.LeaseUUID)
		return s.checkFaultAndObserve(ctx, "ChangeMessageVisibility", func() error {
			return s.broker.ModifyAckDeadline(ctx, qMeta.SubName, payload.AckID, 0)
		})
	}
	if s.shouldUseBackgroundLease(dur) {
		if _, found := s.leases.Get(payload.LeaseUUID); found {
			if _, err := s.leases.Update(ctx, payload.LeaseUUID, dur); err != nil {
				return err
			}
			extendDur := min(s.effectiveExtendDuration(), dur)
			return s.checkFaultAndObserve(ctx, "ChangeMessageVisibility", func() error {
				return s.broker.ModifyAckDeadline(ctx, qMeta.SubName, payload.AckID, extendDur)
			})
		}
		return s.checkFaultAndObserve(ctx, "ChangeMessageVisibility", func() error {
			_, err := s.leases.Acquire(ctx, lease.AcquireRequest{
				LeaseID:       payload.LeaseUUID,
				Subscription:  qMeta.SubName,
				AckID:         payload.AckID,
				Duration:      dur,
				InitialExtend: true,
			})
			return err
		})
	}
	_ = s.leases.Release(ctx, payload.LeaseUUID)
	return s.checkFaultAndObserve(ctx, "ChangeMessageVisibility", func() error {
		return s.broker.ModifyAckDeadline(ctx, qMeta.SubName, payload.AckID, dur)
	})
}

func (s *Service) ChangeMessageVisibilityBatch(ctx context.Context, queueName string, entries []struct {
	ID                string
	ReceiptHandle     string
	VisibilityTimeout int
}) ([]string, []BatchErrorEntry, error) {
	if len(entries) == 0 {
		return nil, nil, emptyBatchErr()
	}
	if len(entries) > MaxBatchEntries {
		return nil, nil, tooManyBatchErr()
	}
	seen := make(map[string]bool, len(entries))
	for _, e := range entries {
		if seen[e.ID] {
			return nil, nil, duplicateBatchIDErr(e.ID)
		}
		seen[e.ID] = true
	}
	if _, ok := s.broker.GetQueue(ctx, queueName); !ok {
		return nil, nil, queueNotFoundErr(queueName)
	}
	effectiveTimeouts := make([]int, len(entries))
	ceilingSecs, _ := s.effectiveVisibilityCeiling()
	for i, e := range entries {
		if e.VisibilityTimeout > ceilingSecs {
			capped, verr := s.enforceMaxHeartbeat(ctx, "ChangeMessageVisibilityBatch", e.VisibilityTimeout)
			if verr != nil {
				return nil, nil, verr
			}
			effectiveTimeouts[i] = capped
		} else {
			effectiveTimeouts[i] = e.VisibilityTimeout
		}
	}
	var okIDs []string
	var failed []BatchErrorEntry
	for i, e := range entries {
		if err := s.changeMessageVisibilityInternal(ctx, queueName, e.ReceiptHandle, effectiveTimeouts[i]); err != nil {
			de := errmap.FromError(err)
			failed = append(failed, BatchErrorEntry{
				ID:          e.ID,
				SenderFault: true,
				Code:        de.Code,
				Message:     de.Message,
			})
			continue
		}
		okIDs = append(okIDs, e.ID)
	}
	return okIDs, failed, nil
}

func (s *Service) PurgeQueue(ctx context.Context, queueName string) error {
	if _, ok := s.broker.GetQueue(ctx, queueName); !ok {
		return queueNotFoundErr(queueName)
	}
	if err := s.purges.checkAndRecord(queueName, s.cfg.DisablePurgeCooldown); err != nil {
		return err
	}
	return s.checkFaultAndObserve(ctx, "PurgeQueue", func() error {
		return s.broker.SeekQueue(ctx, queueName, s.clock().UTC())
	})
}

func (s *Service) GetQueueURL(ctx context.Context, queueName string) (string, error) {
	if queueName == "" {
		return "", invalidParamErr("QueueName is required.")
	}
	var exists bool
	if err := s.checkFaultAndObserve(ctx, "GetQueueUrl", func() error {
		exists = s.broker.QueueExists(ctx, queueName)
		return nil
	}); err != nil {
		return "", err
	}
	if !exists {
		return "", queueNotFoundErr(queueName)
	}
	return s.queueURLWithContext(ctx, queueName), nil
}

func (s *Service) DeleteQueue(ctx context.Context, queueName string) error {
	return s.checkFaultAndObserve(ctx, "DeleteQueue", func() error {
		return s.broker.DeleteQueue(ctx, queueName)
	})
}

func (s *Service) SetQueueAttributes(ctx context.Context, queueName string, attrs map[string]string) error {
	return s.checkFaultAndObserve(ctx, "SetQueueAttributes", func() error {
		return s.broker.SetQueueAttributes(ctx, queueName, attrs)
	})
}

func (s *Service) TagQueue(ctx context.Context, queueName string, tags map[string]string) error {
	return s.checkFaultAndObserve(ctx, "TagQueue", func() error {
		return s.broker.TagQueue(ctx, queueName, tags)
	})
}

func (s *Service) UntagQueue(ctx context.Context, queueName string, keys []string) error {
	return s.checkFaultAndObserve(ctx, "UntagQueue", func() error {
		return s.broker.UntagQueue(ctx, queueName, keys)
	})
}

func (s *Service) ListQueueTags(ctx context.Context, queueName string) (map[string]string, error) {
	var tags map[string]string
	err := s.checkFaultAndObserve(ctx, "ListQueueTags", func() error {
		var lerr error
		tags, lerr = s.broker.ListQueueTags(ctx, queueName)
		return lerr
	})
	return tags, err
}

func (s *Service) CreateQueue(ctx context.Context, queueName string, attrs map[string]string, tags map[string]string) (string, error) {
	if queueName == "" {
		return "", invalidParamErr("QueueName is required.")
	}
	seed := QueueSeed{
		Name:                      queueName,
		Fifo:                      strings.HasSuffix(queueName, ".fifo") || strings.EqualFold(attrs["FifoQueue"], "true"),
		ContentBasedDeduplication: strings.EqualFold(attrs["ContentBasedDeduplication"], "true"),
		VisibilityTimeoutSeconds:  DefaultVisibilitySecs,
		MessageRetentionSeconds:   DefaultRetentionSecs,
	}
	if v, ok := attrs["VisibilityTimeout"]; ok {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 && n <= MaxVisibilityTimeoutSecs {
			seed.VisibilityTimeoutSeconds = n
		}
	}
	if v, ok := attrs["MessageRetentionPeriod"]; ok {
		if n, err := strconv.Atoi(v); err == nil && n >= 60 {
			seed.MessageRetentionSeconds = n
		}
	}
	if v, ok := attrs["DelaySeconds"]; ok {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 && n <= MaxDelaySeconds {
			seed.DelaySeconds = n
		}
	}
	if v, ok := attrs["ReceiveMessageWaitTimeSeconds"]; ok {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 && n <= MaxWaitTimeSeconds {
			seed.ReceiveWaitTimeSeconds = n
		}
	}
	if v, ok := attrs["RedrivePolicy"]; ok && v != "" {
		rp, err := parseRedrivePolicyAttr(v)
		if err != nil {
			return "", err
		}
		seed.RedrivePolicy = rp
	}

	if err := s.checkFaultAndObserve(ctx, "CreateQueue", func() error {
		_, err := s.broker.CreateQueue(ctx, seed, tags)
		return err
	}); err != nil {
		return "", err
	}
	return s.queueURLWithContext(ctx, queueName), nil
}

func (s *Service) GetQueueAttributes(ctx context.Context, queueName string, names []string) (map[string]string, error) {
	var (
		meta                   QueueMeta
		ok                     bool
		vis, inflight, delayed int
	)
	if err := s.checkFaultAndObserve(ctx, "GetQueueAttributes", func() error {
		meta, ok = s.broker.GetQueue(ctx, queueName)
		if !ok {
			return queueNotFoundErr(queueName)
		}
		vis, inflight, delayed = s.broker.ApproximateDepth(ctx, queueName)
		return nil
	}); err != nil {
		return nil, err
	}
	maxMsgBytes := s.cfg.MaxMessageBytes
	if meta.MaximumMessageSize > 0 {
		maxMsgBytes = meta.MaximumMessageSize
	}
	all := map[string]string{
		"QueueArn":                              s.queueARN(meta.Name),
		"ApproximateNumberOfMessages":           strconv.Itoa(vis),
		"ApproximateNumberOfMessagesNotVisible": strconv.Itoa(inflight),
		"ApproximateNumberOfMessagesDelayed":    strconv.Itoa(delayed),
		"CreatedTimestamp":                      strconv.FormatInt(meta.CreatedAt.Unix(), 10),
		"LastModifiedTimestamp":                 strconv.FormatInt(meta.CreatedAt.Unix(), 10),
		"VisibilityTimeout":                     strconv.Itoa(meta.VisibilityTimeoutSeconds),
		"MaximumMessageSize":                    strconv.Itoa(maxMsgBytes),
		"MessageRetentionPeriod":                strconv.Itoa(meta.MessageRetentionSeconds),
		"DelaySeconds":                          strconv.Itoa(meta.DelaySeconds),
		"ReceiveMessageWaitTimeSeconds":         strconv.Itoa(meta.ReceiveWaitTimeSeconds),
		"FifoQueue":                             strconv.FormatBool(meta.Fifo),
		"ContentBasedDeduplication":             strconv.FormatBool(meta.ContentBasedDeduplication),
	}
	if meta.RedrivePolicy != nil {
		rpJSON, _ := json.Marshal(map[string]any{
			"deadLetterTargetArn": s.queueARN(meta.RedrivePolicy.DeadLetterTarget),
			"maxReceiveCount":     meta.RedrivePolicy.MaxReceiveCount,
		})
		all["RedrivePolicy"] = string(rpJSON)
	}
	if len(names) == 0 {
		return all, nil
	}
	wantAll := false
	for _, n := range names {
		if n == "All" {
			wantAll = true
			break
		}
	}
	if wantAll {
		return all, nil
	}
	out := make(map[string]string, len(names))
	for _, n := range names {
		if v, exists := all[n]; exists {
			out[n] = v
		}
	}
	return out, nil
}

func (s *Service) ListQueues(ctx context.Context, prefix string, maxResults int) ([]string, error) {
	var metas []QueueMeta
	if err := s.checkFaultAndObserve(ctx, "ListQueues", func() error {
		var err error
		metas, err = s.broker.ListQueues(ctx, prefix)
		return err
	}); err != nil {
		return nil, err
	}
	urls := make([]string, 0, len(metas))
	for _, m := range metas {
		urls = append(urls, s.queueURLWithContext(ctx, m.Name))
		if maxResults > 0 && len(urls) >= maxResults {
			break
		}
	}
	return urls, nil
}

func (s *Service) ListDeadLetterSourceQueues(ctx context.Context, dlqName string) ([]string, error) {
	var metas []QueueMeta
	if err := s.checkFaultAndObserve(ctx, "ListDeadLetterSourceQueues", func() error {
		var err error
		metas, err = s.broker.ListDeadLetterSourceQueues(ctx, dlqName)
		return err
	}); err != nil {
		return nil, err
	}
	urls := make([]string, 0, len(metas))
	for _, m := range metas {
		urls = append(urls, s.queueURLWithContext(ctx, m.Name))
	}
	return urls, nil
}

// --- SNS DDL Operations (fault-checked & observed) ---

func (s *Service) CreateTopic(ctx context.Context, seed TopicSeed, tags map[string]string) (TopicMeta, error) {
	var meta TopicMeta
	err := s.checkFaultAndObserve(ctx, "CreateTopic", func() error {
		var cerr error
		meta, cerr = s.broker.CreateTopic(ctx, seed, tags)
		return cerr
	})
	return meta, err
}

func (s *Service) DeleteTopic(ctx context.Context, topicName string) error {
	return s.checkFaultAndObserve(ctx, "DeleteTopic", func() error {
		return s.broker.DeleteTopic(ctx, topicName)
	})
}

func (s *Service) ListTopics(ctx context.Context) ([]TopicMeta, error) {
	var topics []TopicMeta
	err := s.checkFaultAndObserve(ctx, "ListTopics", func() error {
		var lerr error
		topics, lerr = s.broker.ListTopics(ctx)
		return lerr
	})
	return topics, err
}

func (s *Service) GetTopicAttributes(ctx context.Context, topicName string) (TopicMeta, error) {
	var meta TopicMeta
	err := s.checkFaultAndObserve(ctx, "GetTopicAttributes", func() error {
		var ok bool
		meta, ok = s.broker.GetTopic(ctx, topicName)
		if !ok {
			return topicNotFoundErr(topicName)
		}
		return nil
	})
	return meta, err
}

func (s *Service) SetTopicAttributes(ctx context.Context, topicName, attrName, attrVal string) error {
	return s.checkFaultAndObserve(ctx, "SetTopicAttributes", func() error {
		return s.broker.SetTopicAttributes(ctx, topicName, attrName, attrVal)
	})
}

func (s *Service) Subscribe(ctx context.Context, topicName, proto, endpoint string, attrs map[string]string) (SubscriptionMeta, error) {
	var sub SubscriptionMeta
	err := s.checkFaultAndObserve(ctx, "Subscribe", func() error {
		var serr error
		sub, serr = s.broker.Subscribe(ctx, topicName, proto, endpoint, attrs)
		return serr
	})
	return sub, err
}

func (s *Service) ConfirmSubscription(ctx context.Context, topicName, token string) (SubscriptionMeta, error) {
	var sub SubscriptionMeta
	err := s.checkFaultAndObserve(ctx, "ConfirmSubscription", func() error {
		var cerr error
		sub, cerr = s.broker.ConfirmSubscription(ctx, topicName, token)
		return cerr
	})
	return sub, err
}

func (s *Service) Unsubscribe(ctx context.Context, subARN string) error {
	return s.checkFaultAndObserve(ctx, "Unsubscribe", func() error {
		return s.broker.Unsubscribe(ctx, subARN)
	})
}

func (s *Service) ListSubscriptions(ctx context.Context, topicName string) ([]SubscriptionMeta, error) {
	var subs []SubscriptionMeta
	err := s.checkFaultAndObserve(ctx, "ListSubscriptions", func() error {
		var lerr error
		subs, lerr = s.broker.ListSubscriptions(ctx, topicName)
		return lerr
	})
	return subs, err
}

func (s *Service) GetSubscriptionAttributes(ctx context.Context, subARN string) (SubscriptionMeta, error) {
	var sub SubscriptionMeta
	err := s.checkFaultAndObserve(ctx, "GetSubscriptionAttributes", func() error {
		var ok bool
		sub, ok = s.broker.GetSubscription(ctx, subARN)
		if !ok {
			return subscriptionNotFoundErr(subARN)
		}
		return nil
	})
	return sub, err
}

func (s *Service) SetSubscriptionAttributes(ctx context.Context, subARN, attrName, attrVal string) error {
	return s.checkFaultAndObserve(ctx, "SetSubscriptionAttributes", func() error {
		return s.broker.SetSubscriptionAttributes(ctx, subARN, attrName, attrVal)
	})
}

func (s *Service) TagResource(ctx context.Context, arn string, tags map[string]string) error {
	return s.checkFaultAndObserve(ctx, "TagResource", func() error {
		return s.broker.TagResource(ctx, arn, tags)
	})
}

func (s *Service) UntagResource(ctx context.Context, arn string, keys []string) error {
	return s.checkFaultAndObserve(ctx, "UntagResource", func() error {
		return s.broker.UntagResource(ctx, arn, keys)
	})
}

func (s *Service) ListTagsForResource(ctx context.Context, arn string) (map[string]string, error) {
	var tags map[string]string
	err := s.checkFaultAndObserve(ctx, "ListTagsForResource", func() error {
		var lerr error
		tags, lerr = s.broker.ListTagsForResource(ctx, arn)
		return lerr
	})
	return tags, err
}

// --- SNS Operations ---

type PublishInput struct {
	TopicARN          string
	TargetARN         string
	PhoneNumber       string
	Subject           string
	Message           string
	MessageAttributes map[string]MessageAttribute
	MessageGroupID    string
	MessageDedupID    string
}

func (s *Service) Publish(ctx context.Context, in PublishInput) (string, error) {
	if strings.TrimSpace(in.PhoneNumber) != "" || strings.Contains(in.TargetARN, ":endpoint/") {
		if r := codec.UnmappedFeatureReporterFromContext(ctx); r != nil {
			r.ReportUnmappedFeature(ctx, s.cfg.BridgeName, "PublishSMSOrMobilePush", "PhoneNumber/PlatformApplicationArn SMS/Push is unmapped")
		}
		return "", snsInvalidParamErr("Direct PhoneNumber SMS and mobile push endpoints are not supported; use Firebase Cloud Messaging (FCM).")
	}
	arn := in.TopicARN
	if arn == "" {
		arn = in.TargetARN
	}
	topicName := extractTopicNameFromARN(arn)
	if topicName == "" {
		return "", snsInvalidParamErr("TopicArn is required.")
	}
	if payloadBytes(in.Message, in.MessageAttributes) > s.cfg.MaxMessageBytes {
		return "", snsInvalidParamErr(fmt.Sprintf("Message size exceeds limit of %d bytes.", s.cfg.MaxMessageBytes))
	}
	psAttrs := EncodePubSubAttributes(in.MessageAttributes)
	psAttrs = s.injectActorAttrs(ctx, psAttrs)

	var msgID string
	err := s.checkFaultAndObserve(ctx, "Publish", func() error {
		var pubErr error
		msgID, pubErr = s.broker.PublishToTopic(ctx, topicName, in.Subject, PublishReq{
			Body:        in.Message,
			Attributes:  psAttrs,
			OrderingKey: in.MessageGroupID,
		}, in.MessageAttributes)
		return pubErr
	})
	return msgID, err
}

type PublishBatchEntryInput struct {
	ID                string
	Subject           string
	Message           string
	MessageAttributes map[string]MessageAttribute
	MessageGroupID    string
	MessageDedupID    string
}

type PublishBatchOutput struct {
	Successful []struct {
		ID        string
		MessageID string
	}
	Failed []BatchErrorEntry
}

func (s *Service) PublishBatch(ctx context.Context, topicARN string, entries []PublishBatchEntryInput) (PublishBatchOutput, error) {
	if len(entries) == 0 {
		return PublishBatchOutput{}, &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			HTTPStatus: http.StatusBadRequest,
			Code:       "EmptyBatchRequest",
			Message:    "Batch request must contain at least one entry.",
		}
	}
	if len(entries) > MaxBatchEntries {
		return PublishBatchOutput{}, &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			HTTPStatus: http.StatusBadRequest,
			Code:       "TooManyEntriesInBatchRequest",
			Message:    "Maximum number of entries per PublishBatch request is 10.",
		}
	}
	seen := make(map[string]bool, len(entries))
	totalBytes := 0
	for _, e := range entries {
		if e.ID == "" {
			return PublishBatchOutput{}, snsInvalidParamErr("Batch entry Id is required.")
		}
		if seen[e.ID] {
			return PublishBatchOutput{}, &errmap.DomainError{
				Kind:       errmap.KindInvalidArgument,
				HTTPStatus: http.StatusBadRequest,
				Code:       "BatchEntryIdsNotDistinct",
				Message:    fmt.Sprintf("Id %s repeated.", e.ID),
			}
		}
		seen[e.ID] = true
		totalBytes += payloadBytes(e.Message, e.MessageAttributes)
	}
	if totalBytes > s.cfg.MaxMessageBytes {
		return PublishBatchOutput{}, &errmap.DomainError{
			Kind:       errmap.KindPayloadTooLarge,
			HTTPStatus: http.StatusBadRequest,
			Code:       "BatchRequestTooLong",
			Message:    "Batch payload exceeds maximum allowed size.",
		}
	}

	topicName := extractTopicNameFromARN(topicARN)
	if !s.broker.TopicExists(ctx, topicName) {
		return PublishBatchOutput{}, topicNotFoundErr(topicName)
	}

	var out PublishBatchOutput
	for _, e := range entries {
		msgID, err := s.Publish(ctx, PublishInput{
			TopicARN:          topicARN,
			Subject:           e.Subject,
			Message:           e.Message,
			MessageAttributes: e.MessageAttributes,
			MessageGroupID:    e.MessageGroupID,
			MessageDedupID:    e.MessageDedupID,
		})
		if err != nil {
			de := errmap.FromError(err)
			out.Failed = append(out.Failed, BatchErrorEntry{
				ID:          e.ID,
				SenderFault: true,
				Code:        de.Code,
				Message:     de.Message,
			})
			continue
		}
		out.Successful = append(out.Successful, struct {
			ID        string
			MessageID string
		}{ID: e.ID, MessageID: msgID})
	}
	return out, nil
}

// --- Helpers ---

func extractQueueNameFromURLOrName(queueURL, queueName, urlPath string) string {
	if q := strings.TrimSpace(queueName); q != "" {
		return q
	}
	if u := strings.TrimSpace(queueURL); u != "" {
		u = strings.TrimRight(u, "/")
		if idx := strings.LastIndexByte(u, '/'); idx >= 0 {
			return u[idx+1:]
		}
		return u
	}
	p := strings.Trim(urlPath, "/")
	if p != "" {
		parts := strings.Split(p, "/")
		if len(parts) >= 2 {
			return parts[len(parts)-1]
		}
	}
	return ""
}

func extractQueueNameFromEndpoint(endpoint string) string {
	e := strings.TrimSpace(endpoint)
	if e == "" {
		return ""
	}
	if strings.HasPrefix(e, "arn:") {
		if idx := strings.LastIndexByte(e, ':'); idx >= 0 {
			return e[idx+1:]
		}
	}
	e = strings.TrimRight(e, "/")
	if idx := strings.LastIndexByte(e, '/'); idx >= 0 {
		return e[idx+1:]
	}
	return e
}

func extractTopicNameFromARN(arn string) string {
	a := strings.TrimSpace(arn)
	if a == "" {
		return ""
	}
	if strings.HasPrefix(a, "arn:") {
		parts := strings.Split(a, ":")
		if len(parts) >= 6 {
			return parts[5]
		}
		if idx := strings.LastIndexByte(a, ':'); idx >= 0 {
			return a[idx+1:]
		}
	}
	return a
}

func extractTopicNameFromSubscriptionARN(arn string) string {
	return extractTopicNameFromARN(arn)
}

func applyQueueAttributes(meta *QueueMeta, attrs map[string]string) error {
	updated := *meta
	if v, ok := attrs["VisibilityTimeout"]; ok {
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil || n < 0 || n > MaxVisibilityTimeoutSecs {
			return invalidParamErr("Invalid value for parameter VisibilityTimeout: must be between 0 and 43200.")
		}
		updated.VisibilityTimeoutSeconds = n
	}
	if v, ok := attrs["MessageRetentionPeriod"]; ok {
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil || n < MinRetentionSecs || n > MaxRetentionSecs {
			return invalidParamErr("Invalid value for parameter MessageRetentionPeriod: must be between 60 and 1209600.")
		}
		updated.MessageRetentionSeconds = n
	}
	if v, ok := attrs["MaximumMessageSize"]; ok {
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil || n < MinMessageBytes || n > DefaultMaxMessageBytes {
			return invalidParamErr("Invalid value for parameter MaximumMessageSize: must be between 1024 and 262144.")
		}
		updated.MaximumMessageSize = n
	}
	if v, ok := attrs["DelaySeconds"]; ok {
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil || n < 0 || n > MaxDelaySeconds {
			return invalidParamErr("Invalid value for parameter DelaySeconds: must be between 0 and 900.")
		}
		updated.DelaySeconds = n
	}
	if v, ok := attrs["ReceiveMessageWaitTimeSeconds"]; ok {
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil || n < 0 || n > MaxWaitTimeSeconds {
			return invalidParamErr("Invalid value for parameter ReceiveMessageWaitTimeSeconds: must be between 0 and 20.")
		}
		updated.ReceiveWaitTimeSeconds = n
	}
	if v, ok := attrs["ContentBasedDeduplication"]; ok {
		updated.ContentBasedDeduplication = strings.EqualFold(v, "true")
	}
	if v, ok := attrs["RedrivePolicy"]; ok {
		rp, err := parseRedrivePolicyAttr(v)
		if err != nil {
			return err
		}
		updated.RedrivePolicy = rp
	}
	*meta = updated
	return nil
}

func parseRedrivePolicyAttr(raw string) (*RedrivePolicy, error) {
	var parsed struct {
		DeadLetterTargetARN string `json:"deadLetterTargetArn"`
		MaxReceiveCount     any    `json:"maxReceiveCount"`
	}
	if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
		return nil, invalidParamErr("Invalid RedrivePolicy JSON.")
	}
	cnt := 0
	switch v := parsed.MaxReceiveCount.(type) {
	case float64:
		cnt = int(v)
	case string:
		n, err := strconv.Atoi(v)
		if err != nil {
			return nil, invalidParamErr("Invalid maxReceiveCount in RedrivePolicy.")
		}
		cnt = n
	}
	if cnt < 1 || cnt > 1000 {
		return nil, invalidParamErr("maxReceiveCount must be between 1 and 1000.")
	}
	target := extractQueueNameFromEndpoint(parsed.DeadLetterTargetARN)
	if target == "" {
		return nil, invalidParamErr("deadLetterTargetArn is required in RedrivePolicy.")
	}
	return &RedrivePolicy{
		MaxReceiveCount:  cnt,
		DeadLetterTarget: target,
	}, nil
}

func selectRequestedMsgAttrs(attrs map[string]MessageAttribute, requested []string) map[string]MessageAttribute {
	if len(attrs) == 0 {
		return nil
	}
	if len(requested) == 0 {
		// Default in our bridge: if MessageAttributeNames not supplied, still return nil unless requested?
		// Wait: AWS ReceiveMessage only returns MessageAttributes if MessageAttributeNames includes "All", ".*", or the attr name.
		// However check E2E tests: _t1_f15_01 passes MessageAttributeNames=["All"]. What if someone omits it?
		// Let's check: AWS returns none when MessageAttributeNames is omitted.
		return nil
	}
	for _, n := range requested {
		if n == "All" || n == ".*" {
			return attrs
		}
	}
	out := make(map[string]MessageAttribute)
	for _, n := range requested {
		if strings.HasSuffix(n, ".*") {
			pfx := strings.TrimSuffix(n, ".*")
			for k, v := range attrs {
				if strings.HasPrefix(k, pfx) {
					out[k] = v
				}
			}
			continue
		}
		if v, ok := attrs[n]; ok {
			out[n] = v
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func buildSQSSystemAttributes(rm ReceivedMsg, requested []string) map[string]string {
	if len(requested) == 0 {
		return nil
	}
	sentMs := strconv.FormatInt(rm.PublishTime.UnixMilli(), 10)
	all := map[string]string{
		"ApproximateReceiveCount":          strconv.Itoa(max(1, rm.DeliveryAttempt)),
		"SentTimestamp":                    sentMs,
		"ApproximateFirstReceiveTimestamp": sentMs,
	}
	if rm.OrderingKey != "" {
		all["MessageGroupId"] = rm.OrderingKey
	}
	if d := rm.Attributes["_dedup_id"]; d != "" {
		all["MessageDeduplicationId"] = d
	}
	if seq := rm.Attributes["_sqs_seq"]; seq != "" {
		all["SequenceNumber"] = seq
	}

	for _, n := range requested {
		if n == "All" {
			return all
		}
	}
	out := make(map[string]string)
	for _, n := range requested {
		if v, ok := all[n]; ok {
			out[n] = v
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

var _ = errors.Is
