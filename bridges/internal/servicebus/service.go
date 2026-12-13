package servicebus

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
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
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/lease"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

// Service implements all Azure Service Bus and Azure Queue Storage operations
// over ServiceBusBackend, LockRegistry, PopReceiptRegistry, and lease.Manager.
type Service struct {
	cfg             Config
	backend         ServiceBusBackend
	locks           *LockRegistry
	popReceipts     *PopReceiptRegistry
	leases          *lease.Manager
	tombstoneCloser io.Closer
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

// NewService constructs Service and initializes lease.Manager (with optional FirestoreTombstoneStore).
func NewService(cfg Config, backend ServiceBusBackend, leases *lease.Manager) (*Service, error) {
	if cfg.AuthMode == "" {
		cfg.AuthMode = auth.AuthModeFederatedPrincipal
	}
	if cfg.CPGuard == nil {
		cfg.CPGuard = cpguard.New(cpguard.Config{})
	}
	if backend == nil {
		var err error
		backend, err = NewMemoryDriver(cfg)
		if err != nil {
			return nil, err
		}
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
				return nil, fmt.Errorf("servicebus: init firestore tombstone store: %w", err)
			}
			ts := NewFirestoreTombstoneStore(fsClient, "sb_lease_tombstones")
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
				err := backend.ModifyAckDeadline(ctx, info.Subscription, info.AckID, extend)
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
					_ = backend.ModifyAckDeadline(nackCtx, info.Subscription, info.AckID, 0)
				}
			}
		}
		var err error
		leases, err = lease.NewManager(leaseCfg)
		if err != nil {
			if tombstoneCloser != nil {
				_ = tombstoneCloser.Close()
			}
			return nil, fmt.Errorf("servicebus: init lease manager: %w", err)
		}
	}

	return &Service{
		cfg:             cfg,
		backend:         backend,
		locks:           NewLockRegistry(time.Now),
		popReceipts:     NewPopReceiptRegistry(time.Now),
		leases:          leases,
		tombstoneCloser: tombstoneCloser,
		chaos:           sc,
		clock:           time.Now,
	}, nil
}

// Close releases resources owned by Service.
func (s *Service) Close() error {
	var err error
	if s.tombstoneCloser != nil {
		err = s.tombstoneCloser.Close()
	}
	if c, ok := s.cfg.SecretProvider.(io.Closer); ok && c != nil {
		if cerr := c.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}
	return err
}

// Config returns the active Config.
func (s *Service) Config() Config { return s.cfg }

// Backend returns the backing ServiceBusBackend.
func (s *Service) Backend() ServiceBusBackend { return s.backend }

// Locks returns the PeekLock LockRegistry.
func (s *Service) Locks() *LockRegistry { return s.locks }

// LeaseManager returns the background lease.Manager.
func (s *Service) LeaseManager() *lease.Manager { return s.leases }

func (s *Service) checkFaultAndObserve(ctx context.Context, op string, fn func() error) error {
	if s.cfg.FaultChecker != nil && s.cfg.FaultChecker.Enabled() {
		if err := s.cfg.FaultChecker.Check(ctx, "pubsub", "firestore", "cloudtasks"); err != nil {
			return err
		}
	}
	start := s.clock()
	err := fn()
	if s.cfg.Metrics != nil {
		s.cfg.Metrics.ObserveBackendDuration(s.cfg.BridgeName, op, s.backend.BackendName(), time.Since(start))
	}
	return err
}

func (s *Service) injectActorAttrs(ctx context.Context, attrs map[string]string) map[string]string {
	p, ok := auth.PrincipalFromContext(ctx)
	if !ok || p == nil {
		return attrs
	}
	actor := p.ActorLabel()
	if actor == "" {
		return attrs
	}
	return audit.InjectPubSubAuditAttributes(attrs, actor)
}

func (s *Service) verifyBearerOrActorToken(ctx context.Context, r *http.Request) (*auth.JWTClaims, error) {
	if r == nil {
		return nil, nil
	}
	authHdr, err := auth.ExtractSingleAuthorizationHeader(r.Header)
	if err != nil {
		return nil, err
	}
	rawTok, isBearer := auth.ParseBearerToken(authHdr)
	if !isBearer {
		return nil, nil
	}
	if rawTok == "" {
		return nil, auth.ErrInvalidIdentityToken
	}
	if s.cfg.JWKSVerifier != nil {
		claims, err := s.cfg.JWKSVerifier.Verify(ctx, rawTok)
		if err != nil {
			return nil, err
		}
		if p, ok := auth.PrincipalFromContext(ctx); ok && p != nil {
			sub := claims.PrimarySubject()
			if sub != "" {
				p.FederatedSubject = sub
				p.ObjectID = claims.ObjectID
				p.TenantID = claims.TenantID
				p.ActorVerified = true
				p.ActorClaims = claims
			}
		}
		return claims, nil
	}
	// No JWKSVerifier configured (e.g., WORKLOAD_PASSTHROUGH without MOCKGCP_ENDPOINT):
	// fail closed on any Bearer JWT so forged tokens like "bad.jwt.sig" ALWAYS return 401.
	return nil, auth.ErrInvalidIdentityToken
}

// VerifyCBSToken validates AMQP $cbs put-token credentials (jwt / bearer / sastoken).
func (s *Service) VerifyCBSToken(ctx context.Context, tokenType, audience, token string) error {
	_, err := s.VerifyCBSTokenPrincipal(ctx, tokenType, audience, token)
	return err
}

// VerifyCBSTokenPrincipal validates AMQP $cbs put-token credentials and returns
// the verified CallerPrincipal for connection/entity binding and Layer 4 audit.
func (s *Service) VerifyCBSTokenPrincipal(ctx context.Context, tokenType, audience, token string) (*auth.CallerPrincipal, error) {
	_ = audience
	tt := strings.ToLower(strings.TrimSpace(tokenType))
	tok := strings.TrimSpace(token)
	mode := s.cfg.AuthMode
	if mode == "" {
		mode = auth.AuthModeFederatedPrincipal
	}
	switch tt {
	case protocol.AMQPCBSTypeJWT, protocol.AMQPCBSTypeBearer:
		if tok == "" {
			return nil, auth.ErrInvalidIdentityToken
		}
		if isSharedAccessSignatureToken(tok) {
			return s.verifyCBSSASToken(ctx, mode, tok)
		}
		if s.cfg.JWKSVerifier == nil {
			return nil, auth.ErrInvalidIdentityToken
		}
		claims, err := s.cfg.JWKSVerifier.Verify(ctx, tok)
		if err != nil {
			return nil, err
		}
		sub := claims.PrimarySubject()
		return &auth.CallerPrincipal{
			AuthMode:         mode,
			AuthMethod:       auth.AuthMethodAzureBearerJWT,
			ActorVerified:    true,
			Cloud:            auth.CloudAzure,
			FederatedSubject: sub,
			ObjectID:         claims.ObjectID,
			TenantID:         claims.TenantID,
			GCPIdentityType:  auth.GCPIdentityWorkforceFederation,
			ActorClaims:      claims,
		}, nil

	case protocol.AMQPCBSTypeSASToken:
		return s.verifyCBSSASToken(ctx, mode, tok)

	default:
		if mode == auth.AuthModeWorkloadPassthrough {
			return &auth.CallerPrincipal{
				AuthMode:        auth.AuthModeWorkloadPassthrough,
				AuthMethod:      auth.AuthMethodWorkloadPassthrough,
				Cloud:           auth.CloudAzure,
				GCPIdentityType: auth.GCPIdentityWorkloadADC,
			}, nil
		}
		return nil, auth.ErrUnauthenticated
	}
}

func isSharedAccessSignatureToken(tok string) bool {
	const prefix = "sharedaccesssignature"
	if len(tok) < len(prefix) || !strings.EqualFold(tok[:len(prefix)], prefix) {
		return false
	}
	return len(tok) == len(prefix) || tok[len(prefix)] == ' ' || tok[len(prefix)] == '\t'
}

func (s *Service) verifyCBSSASToken(ctx context.Context, mode auth.AuthMode, tok string) (*auth.CallerPrincipal, error) {
	if mode == auth.AuthModeFederatedPrincipal {
		return nil, auth.ErrUnauthenticated
	}
	if mode == auth.AuthModeVerifiedHMACMapping {
		// Fail closed whenever SecretProvider is nil or SAS signature verification fails.
		if s.cfg.SecretProvider == nil {
			return nil, auth.ErrInvalidSAS
		}
		rec, err := auth.VerifyAzureSharedAccessSignature(ctx, tok, s.cfg.SecretProvider, s.clock)
		if err != nil {
			return nil, err
		}
		return principalFromHMACRecord(rec), nil
	}
	// WORKLOAD_PASSTHROUGH
	if s.cfg.SecretProvider != nil {
		rec, err := auth.VerifyAzureSharedAccessSignature(ctx, tok, s.cfg.SecretProvider, s.clock)
		if err != nil {
			return nil, err
		}
		return principalFromHMACRecord(rec), nil
	}
	if tok == "" || !strings.Contains(strings.ToLower(tok), "sig=") {
		return nil, auth.ErrSignatureDoesNotMatch
	}
	return &auth.CallerPrincipal{
		AuthMode:        auth.AuthModeWorkloadPassthrough,
		AuthMethod:      auth.AuthMethodWorkloadPassthrough,
		Cloud:           auth.CloudAzure,
		GCPIdentityType: auth.GCPIdentityWorkloadADC,
	}, nil
}

func principalFromHMACRecord(rec *auth.HMACKeyRecord) *auth.CallerPrincipal {
	label := rec.PrincipalLabel
	if label == "" {
		label = rec.KeyID
	}
	var chain []string
	if rec.TargetServiceAccount != "" {
		chain = []string{rec.TargetServiceAccount}
	}
	return &auth.CallerPrincipal{
		AuthMode:         auth.AuthModeVerifiedHMACMapping,
		AuthMethod:       auth.AuthMethodAzureSAS,
		ActorVerified:    true,
		Cloud:            auth.CloudAzure,
		AccessKeyID:      rec.KeyID,
		FederatedSubject: label,
		GCPIdentityType:  auth.GCPIdentitySAImpersonation,
		GCPPrincipal:     rec.TargetServiceAccount,
		DelegationChain:  chain,
	}
}

func (s *Service) amqpAuditSourcePrincipal(p *auth.CallerPrincipal) audit.SourcePrincipal {
	if p == nil {
		return audit.SourcePrincipal{Cloud: "azure"}
	}
	cloud := string(p.Cloud)
	if cloud == "" {
		cloud = "azure"
	}
	return audit.SourcePrincipal{
		Cloud:            cloud,
		ARN:              p.ARN,
		AccessKeyID:      p.AccessKeyID,
		ObjectID:         p.ObjectID,
		FederatedSubject: p.FederatedSubject,
		TenantID:         p.TenantID,
	}
}

func (s *Service) amqpAuditGCPIdentity(p *auth.CallerPrincipal) audit.GCPIdentity {
	if p == nil {
		return audit.GCPIdentity{Type: audit.GCPIdentityNone}
	}
	idType := audit.GCPIdentityType(p.GCPIdentityType)
	if idType == "" {
		idType = audit.GCPIdentityNone
	}
	id := audit.GCPIdentity{
		Type:      idType,
		Principal: p.GCPPrincipal,
	}
	for _, sa := range p.DelegationChain {
		id.DelegationInfo = append(id.DelegationInfo, audit.DelegationHop{
			PrincipalSubject:    p.FederatedSubject,
			ServiceAccountEmail: sa,
		})
	}
	return id
}

func (s *Service) emitAMQPAuthAudit(ctx context.Context, audience string, p *auth.CallerPrincipal, err error) {
	if s.cfg.AuditEmitter == nil {
		return
	}
	mode := string(s.cfg.AuthMode)
	if err != nil {
		ae := auth.AsAuthError(err)
		_ = s.cfg.AuditEmitter.EmitDeny(ctx, audit.Record{
			Category:        audit.CategoryDeny,
			AuthMode:        mode,
			ActorVerified:   false,
			SourcePrincipal: audit.SourcePrincipal{Cloud: "azure"},
			GCPIdentity:     audit.GCPIdentity{Type: audit.GCPIdentityNone},
			SourceOperation: audit.SourceOperation{
				Service:  "azure-servicebus",
				Action:   "AMQP.CBS.PutToken",
				Resource: audience,
			},
			Reason:    ae.Message,
			ErrorCode: ae.WireCode(),
		})
		return
	}
	_, _ = s.cfg.AuditEmitter.EmitAllow(ctx, audit.Record{
		Category:        audit.CategoryAuth,
		AuthMode:        mode,
		ActorVerified:   p != nil && p.ActorVerified,
		SourcePrincipal: s.amqpAuditSourcePrincipal(p),
		GCPIdentity:     s.amqpAuditGCPIdentity(p),
		SourceOperation: audit.SourceOperation{
			Service:  "azure-servicebus",
			Action:   "AMQP.CBS.PutToken",
			Resource: audience,
		},
	})
}

func (s *Service) emitAMQPCPGuardDeny(ctx context.Context, res cpguard.Result) {
	if s.cfg.AuditEmitter == nil {
		return
	}
	p, _ := auth.PrincipalFromContext(ctx)
	_ = s.cfg.AuditEmitter.EmitCPGuardDeny(
		ctx,
		res,
		string(s.cfg.AuthMode),
		s.amqpAuditSourcePrincipal(p),
		s.amqpAuditGCPIdentity(p),
		"azure-servicebus",
	)
}

func (s *Service) emitAMQPDenyAudit(ctx context.Context, op, entity, reason, code string) {
	if s.cfg.AuditEmitter == nil {
		return
	}
	p, _ := auth.PrincipalFromContext(ctx)
	_ = s.cfg.AuditEmitter.EmitDeny(ctx, audit.Record{
		Category:        audit.CategoryDeny,
		AuthMode:        string(s.cfg.AuthMode),
		ActorVerified:   p != nil && p.ActorVerified,
		SourcePrincipal: s.amqpAuditSourcePrincipal(p),
		GCPIdentity:     s.amqpAuditGCPIdentity(p),
		SourceOperation: audit.SourceOperation{
			Service:  "azure-servicebus",
			Action:   op,
			Resource: entity,
			RawKey:   entity,
		},
		Reason:    reason,
		ErrorCode: code,
	})
}

func (s *Service) emitAMQPAudit(ctx context.Context, op, entity string, cat audit.OperationCategory, err error) {
	if s.cfg.AuditEmitter == nil {
		return
	}
	p, _ := auth.PrincipalFromContext(ctx)
	target := ParseEntityTarget(entity)
	gcpRes := "projects/" + s.cfg.GCPProjectID + "/topics/" + target.TopicShort
	if err != nil {
		de := errmap.FromError(err)
		if de.Kind == errmap.KindPermissionDenied || de.Kind == errmap.KindUnauthenticated || de.Kind == errmap.KindExpiredToken ||
			de.HTTPStatus == http.StatusUnauthorized || de.HTTPStatus == http.StatusForbidden {
			_ = s.cfg.AuditEmitter.EmitDeny(ctx, audit.Record{
				Category:        audit.CategoryDeny,
				AuthMode:        string(s.cfg.AuthMode),
				ActorVerified:   p != nil && p.ActorVerified,
				SourcePrincipal: s.amqpAuditSourcePrincipal(p),
				GCPIdentity:     s.amqpAuditGCPIdentity(p),
				SourceOperation: audit.SourceOperation{
					Service:  "azure-servicebus",
					Action:   op,
					Resource: entity,
					RawKey:   entity,
				},
				GCPTarget: audit.GCPTarget{
					Service:  "pubsub.googleapis.com",
					Resource: gcpRes,
				},
				Reason:    de.Message,
				ErrorCode: de.Code,
			})
			return
		}
	}
	_, _ = s.cfg.AuditEmitter.EmitAllow(ctx, audit.Record{
		Category:        cat,
		AuthMode:        string(s.cfg.AuthMode),
		ActorVerified:   p != nil && p.ActorVerified,
		SourcePrincipal: s.amqpAuditSourcePrincipal(p),
		GCPIdentity:     s.amqpAuditGCPIdentity(p),
		SourceOperation: audit.SourceOperation{
			Service:  "azure-servicebus",
			Action:   op,
			Resource: entity,
			RawKey:   entity,
		},
		GCPTarget: audit.GCPTarget{
			Service:  "pubsub.googleapis.com",
			Resource: gcpRes,
		},
	})
}

// --- Service Bus Operations ---

func validateAppProperties(props map[string]any) error {
	for k := range props {
		if isInternalSBAttr(k) {
			return &errmap.DomainError{
				Kind:       errmap.KindInvalidArgument,
				HTTPStatus: http.StatusBadRequest,
				Code:       "InvalidArgument",
				Message:    fmt.Sprintf("ApplicationProperty %q is reserved for internal bridge metadata.", k),
			}
		}
	}
	return nil
}

func (s *Service) SendMessage(ctx context.Context, entity string, msg Message) (int64, error) {
	if err := validateAppProperties(msg.AppProperties); err != nil {
		return 0, err
	}
	if len(msg.Body) > s.cfg.MaxSBMessageBytes {
		return 0, &errmap.DomainError{
			Kind:       errmap.KindPayloadTooLarge,
			HTTPStatus: http.StatusRequestEntityTooLarge,
			Code:       errmap.AMQPConditionMessageSizeExceeded,
			Message:    fmt.Sprintf("Message payload %d bytes exceeds Service Bus limit %d bytes.", len(msg.Body), s.cfg.MaxSBMessageBytes),
		}
	}
	if msg.MessageID == "" {
		msg.MessageID = msg.Properties.MessageId
	}
	if msg.MessageID == "" {
		msg.MessageID = uuid.NewString()
	}
	msg.Properties.MessageId = msg.MessageID
	msg.Attributes = s.injectActorAttrs(ctx, msg.Attributes)

	// Check ScheduledEnqueueTimeUtc
	if schedRaw := strings.TrimSpace(msg.Properties.ScheduledEnqueueTimeUtc); schedRaw != "" {
		schedTime, err := parseAzureTime(schedRaw)
		if err != nil {
			return 0, &errmap.DomainError{
				Kind:       errmap.KindInvalidArgument,
				HTTPStatus: http.StatusBadRequest,
				Code:       "InvalidArgument",
				Message:    "Invalid ScheduledEnqueueTimeUtc: " + err.Error(),
			}
		}
		if schedTime.After(s.clock().UTC()) {
			var seq int64
			err := s.checkFaultAndObserve(ctx, "ScheduleMessage", func() error {
				var serr error
				seq, serr = s.backend.ScheduleMessage(ctx, entity, msg, schedTime)
				return serr
			})
			return seq, err
		}
	}

	var seq int64
	err := s.checkFaultAndObserve(ctx, "SendMessage", func() error {
		var perr error
		seq, perr = s.backend.Publish(ctx, entity, msg)
		return perr
	})
	return seq, err
}

func (s *Service) SendMessageBatch(ctx context.Context, entity string, msgs []Message) ([]int64, error) {
	total := 0
	for i := range msgs {
		if err := validateAppProperties(msgs[i].AppProperties); err != nil {
			return nil, err
		}
		total += len(msgs[i].Body)
		if len(msgs[i].Body) > s.cfg.MaxSBMessageBytes || total > s.cfg.MaxSBMessageBytes {
			return nil, &errmap.DomainError{
				Kind:       errmap.KindPayloadTooLarge,
				HTTPStatus: http.StatusRequestEntityTooLarge,
				Code:       errmap.AMQPConditionMessageSizeExceeded,
				Message:    fmt.Sprintf("Batch payload %d bytes exceeds Service Bus limit %d bytes.", total, s.cfg.MaxSBMessageBytes),
			}
		}
		if msgs[i].MessageID == "" {
			msgs[i].MessageID = msgs[i].Properties.MessageId
		}
		if msgs[i].MessageID == "" {
			msgs[i].MessageID = uuid.NewString()
		}
		msgs[i].Properties.MessageId = msgs[i].MessageID
		msgs[i].Attributes = s.injectActorAttrs(ctx, msgs[i].Attributes)
	}
	var seqs []int64
	err := s.checkFaultAndObserve(ctx, "SendMessageBatch", func() error {
		var perr error
		seqs, perr = s.backend.PublishBatch(ctx, entity, msgs)
		return perr
	})
	return seqs, err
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

func (s *Service) effectiveSessionLockTTL(entity string) time.Duration {
	if s.cfg.Chaos.Enabled && s.cfg.Chaos.VisibilityOverride > 0 {
		return s.cfg.Chaos.VisibilityOverride
	}
	target := ParseEntityTarget(entity)
	if q, ok := s.backend.GetQueue(context.Background(), target.QueueOrTopic); ok && q.LockDuration > 0 {
		return q.LockDuration
	}
	if target.IsTopic {
		if sub, ok := s.backend.GetSubscription(context.Background(), target.QueueOrTopic, target.Subscription); ok && sub.LockDuration > 0 {
			return sub.LockDuration
		}
	}
	return DefaultLockDuration
}

func (s *Service) effectivePubSubAckDeadline(d time.Duration) time.Duration {
	if s.cfg.Chaos.Enabled {
		if d <= 0 {
			return 0
		}
		if d > 600*time.Second {
			return 600 * time.Second
		}
		return d
	}
	return clampPubSubAckDeadline(d)
}

func (s *Service) ReceivePeekLock(ctx context.Context, entityPath string, maxMessages int, sessionID string, wait time.Duration, linkID string) ([]*LockEntry, error) {
	target := ParseEntityTarget(entityPath)
	lockTTL := DefaultLockDuration
	maxDeliv := 0
	if q, ok := s.backend.GetQueue(ctx, target.QueueOrTopic); ok {
		if q.LockDuration > 0 {
			lockTTL = q.LockDuration
		}
		maxDeliv = q.MaxDeliveryCount
	} else if target.IsTopic {
		if sub, ok := s.backend.GetSubscription(ctx, target.QueueOrTopic, target.Subscription); ok {
			if sub.LockDuration > 0 {
				lockTTL = sub.LockDuration
			}
			maxDeliv = sub.MaxDeliveryCount
		}
	}
	if s.cfg.Chaos.Enabled && s.cfg.Chaos.VisibilityOverride > 0 {
		lockTTL = s.cfg.Chaos.VisibilityOverride
	}

	deadline := s.clock().Add(wait)
	var entries []*LockEntry
	for attempt := 0; attempt < 2; attempt++ {
		remWait := time.Until(deadline)
		if attempt > 0 && remWait <= 0 {
			break
		}
		if attempt == 0 {
			remWait = wait
		}

		var pulled []PulledMessage
		err := s.checkFaultAndObserve(ctx, "ReceiveMessages", func() error {
			var perr error
			pulled, perr = s.backend.Pull(ctx, target, maxMessages, sessionID, remWait)
			return perr
		})
		if err != nil {
			return nil, err
		}
		if len(pulled) == 0 {
			break
		}

		allDLQ := true
		for _, pm := range pulled {
			if !target.IsDLQ && maxDeliv > 0 && pm.DeliveryAttempt > maxDeliv {
				_ = s.backend.DeadLetter(ctx, target, pm.AckID, pm.Message, "MaxDeliveryCountExceeded", fmt.Sprintf("Message exceeded MaxDeliveryCount (%d).", maxDeliv))
				continue
			}
			allDLQ = false
			entry := s.locks.Acquire(target.Entity, pm.SubName, pm.AckID, pm.Message, lockTTL, linkID)
			entry.Message.DeliveryCount = pm.DeliveryAttempt
			entry.Message.Properties.LockToken = entry.LockToken
			entry.Message.Properties.LockedUntilUtc = formatRFC1123UTC(entry.LockedUntil)
			entry.Message.Properties.SequenceNumber = entry.SequenceNumber
			entry.Message.Properties.DeliveryCount = pm.DeliveryAttempt
			if s.shouldUseBackgroundLease(lockTTL) {
				_, _ = s.leases.Acquire(ctx, lease.AcquireRequest{
					LeaseID:       entry.LockToken,
					Subscription:  pm.SubName,
					AckID:         pm.AckID,
					Duration:      lockTTL,
					InitialExtend: true,
				})
			} else {
				_ = s.backend.ModifyAckDeadline(ctx, pm.SubName, pm.AckID, s.effectivePubSubAckDeadline(lockTTL))
			}
			entries = append(entries, entry)
		}
		if !allDLQ || len(entries) > 0 {
			break
		}
	}
	return entries, nil
}

func (s *Service) ReceiveAndDelete(ctx context.Context, entityPath string, maxMessages int, sessionID string, wait time.Duration) ([]Message, error) {
	target := ParseEntityTarget(entityPath)
	var pulled []PulledMessage
	err := s.checkFaultAndObserve(ctx, "ReceiveMessages", func() error {
		var perr error
		pulled, perr = s.backend.Pull(ctx, target, maxMessages, sessionID, wait)
		return perr
	})
	if err != nil {
		return nil, err
	}
	msgs := make([]Message, 0, len(pulled))
	for _, pm := range pulled {
		_ = s.backend.Acknowledge(ctx, pm.SubName, pm.AckID)
		msgs = append(msgs, pm.Message)
	}
	return msgs, nil
}

func (s *Service) CompleteMessage(ctx context.Context, lockToken string, expectedSeq int64) error {
	entry, err := s.locks.Settle(lockToken)
	if err != nil {
		return err
	}
	if expectedSeq > 0 && entry.SequenceNumber != expectedSeq {
		return lockLostError("sequence number mismatch for lock token")
	}
	_ = s.leases.Release(ctx, entry.LockToken)
	return s.checkFaultAndObserve(ctx, "CompleteMessage", func() error {
		return s.backend.Acknowledge(ctx, entry.SubPath, entry.AckID)
	})
}

func (s *Service) AbandonMessage(ctx context.Context, lockToken string, expectedSeq int64) error {
	entry, err := s.locks.Settle(lockToken)
	if err != nil {
		return err
	}
	if expectedSeq > 0 && entry.SequenceNumber != expectedSeq {
		return lockLostError("sequence number mismatch for lock token")
	}
	_ = s.leases.Release(ctx, entry.LockToken)
	return s.checkFaultAndObserve(ctx, "AbandonMessage", func() error {
		return s.backend.ModifyAckDeadline(ctx, entry.SubPath, entry.AckID, 0)
	})
}

func (s *Service) DeadLetterMessage(ctx context.Context, entityPath, lockToken string, expectedSeq int64, reason, desc string) error {
	entry, err := s.locks.Settle(lockToken)
	if err != nil {
		return err
	}
	if expectedSeq > 0 && entry.SequenceNumber != expectedSeq {
		return lockLostError("sequence number mismatch for lock token")
	}
	_ = s.leases.Release(ctx, entry.LockToken)
	target := ParseEntityTarget(entityPath)
	if target.Entity == "" {
		target = ParseEntityTarget(entry.Entity)
	}
	return s.checkFaultAndObserve(ctx, "DeadLetterMessage", func() error {
		return s.backend.DeadLetter(ctx, target, entry.AckID, entry.Message, reason, desc)
	})
}

func (s *Service) DeferMessage(ctx context.Context, entityPath, lockToken string) error {
	entry, err := s.locks.Settle(lockToken)
	if err != nil {
		return err
	}
	_ = s.leases.Release(ctx, entry.LockToken)
	target := ParseEntityTarget(entityPath)
	if target.Entity == "" {
		target = ParseEntityTarget(entry.Entity)
	}
	return s.checkFaultAndObserve(ctx, "DeferMessage", func() error {
		return s.backend.DeferMessage(ctx, target, entry.AckID, entry.Message)
	})
}

func (s *Service) RenewMessageLock(ctx context.Context, lockToken string, dur time.Duration) (time.Time, error) {
	if dur <= 0 {
		if s.cfg.Chaos.Enabled && s.cfg.Chaos.VisibilityOverride > 0 {
			dur = s.cfg.Chaos.VisibilityOverride
		} else {
			dur = DefaultLockDuration
		}
	}
	entry, err := s.locks.Renew(lockToken, dur)
	if err != nil {
		return time.Time{}, err
	}
	err = s.checkFaultAndObserve(ctx, "RenewMessageLock", func() error {
		if s.shouldUseBackgroundLease(dur) {
			if _, uerr := s.leases.Update(ctx, entry.LockToken, dur); errors.Is(uerr, lease.ErrLeaseNotFound) {
				_, uerr = s.leases.Acquire(ctx, lease.AcquireRequest{
					LeaseID:       entry.LockToken,
					Subscription:  entry.SubPath,
					AckID:         entry.AckID,
					Duration:      dur,
					InitialExtend: true,
				})
				return uerr
			} else {
				return uerr
			}
		}
		return s.backend.ModifyAckDeadline(ctx, entry.SubPath, entry.AckID, s.effectivePubSubAckDeadline(dur))
	})
	if err != nil {
		return time.Time{}, err
	}
	return entry.LockedUntil, nil
}

func (s *Service) ReleaseLinkLocks(ctx context.Context, linkID string) {
	released := s.locks.ReleaseLinkLocks(linkID)
	for _, entry := range released {
		_ = s.leases.Release(ctx, entry.LockToken)
		_ = s.backend.ModifyAckDeadline(ctx, entry.SubPath, entry.AckID, 0)
	}
}

func clampPubSubAckDeadline(d time.Duration) time.Duration {
	if d < 10*time.Second {
		return 10 * time.Second
	}
	if d > 600*time.Second {
		return 600 * time.Second
	}
	return d
}

func parseAzureTime(raw string) (time.Time, error) {
	trimmed := strings.TrimSpace(raw)
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		time.RFC1123,
		time.RFC1123Z,
		"Mon, 2 Jan 2006 15:04:05 GMT",
	} {
		if t, err := time.Parse(layout, trimmed); err == nil {
			return t.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("unrecognized timestamp format %q", raw)
}

func reportUnmapped(ctx context.Context, bridgeName, feature, detail string) {
	if rep := codec.UnmappedFeatureReporterFromContext(ctx); rep != nil {
		rep.ReportUnmappedFeature(ctx, bridgeName, feature, detail)
	}
}

// Helper for strict JSON decoding with clean error.
func decodeJSONBody(r *http.Request, dst any) error {
	if r == nil || r.Body == nil {
		return io.EOF
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	if err != nil {
		return err
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return nil
	}
	return json.Unmarshal(raw, dst)
}

func decodeBase64OrUTF8(raw string) []byte {
	if dec, err := base64.StdEncoding.DecodeString(raw); err == nil && len(raw) > 0 {
		return dec
	}
	return []byte(raw)
}
