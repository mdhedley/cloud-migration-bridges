package eventhubs

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/eventhubs/amqp"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

// Service coordinates Event Hubs data plane, management metadata, epoch fencing, and audit.
type Service struct {
	cfg     Config
	backend EventHubsBackend
	epochs  *EpochRegistry
	metrics *EventHubsMetrics
	clock   func() time.Time
}

// NewService constructs a Service wrapping cfg, backend, and metrics.
func NewService(cfg Config, backend EventHubsBackend, metrics *EventHubsMetrics) (*Service, error) {
	if cfg.AuthMode == "" {
		cfg.AuthMode = auth.AuthModeFederatedPrincipal
	}
	if backend == nil {
		backend = NewMemoryDriver(cfg, metrics)
	}
	return &Service{
		cfg:     cfg,
		backend: backend,
		epochs:  NewEpochRegistry(),
		metrics: metrics,
		clock:   time.Now,
	}, nil
}

// Close releases resources held by Service.
func (s *Service) Close() error {
	if c, ok := s.cfg.SecretProvider.(io.Closer); ok && c != nil {
		return c.Close()
	}
	return nil
}

func (s *Service) Config() Config             { return s.cfg }
func (s *Service) Backend() EventHubsBackend  { return s.backend }
func (s *Service) Epochs() *EpochRegistry     { return s.epochs }
func (s *Service) Metrics() *EventHubsMetrics { return s.metrics }

func (s *Service) checkFaultAndObserve(ctx context.Context, op string, fn func() error) error {
	if s.cfg.FaultChecker != nil && s.cfg.FaultChecker.Enabled() {
		if err := s.cfg.FaultChecker.Check(ctx, "pubsub"); err != nil {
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
	// Fail closed on any Bearer JWT when no JWKSVerifier is configured.
	return nil, auth.ErrInvalidIdentityToken
}

// VerifyCBSTokenPrincipal validates AMQP $cbs put-token credentials and returns CallerPrincipal.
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
		if tok == "" || s.cfg.JWKSVerifier == nil {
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
		if mode == auth.AuthModeFederatedPrincipal {
			return nil, auth.ErrUnauthenticated
		}
		if mode == auth.AuthModeVerifiedHMACMapping {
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
				Service:  "azure-eventhubs",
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
			Service:  "azure-eventhubs",
			Action:   "AMQP.CBS.PutToken",
			Resource: audience,
		},
	})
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
			Service:  "azure-eventhubs",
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
	parsed := ParseAddress(entity)
	topicShort := parsed.TopicShort
	if topicShort == "" {
		topicShort = "eh-default"
	}
	gcpRes := "projects/" + s.cfg.GCPProjectID + "/topics/" + topicShort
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
					Service:  "azure-eventhubs",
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
			Service:  "azure-eventhubs",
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

// SendEvents validates payload bounds and publishes events to an Event Hub (or explicit partition).
func (s *Service) SendEvents(ctx context.Context, hub string, explicitPartition string, events []EventData) ([]int64, error) {
	if len(events) == 0 {
		return nil, &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			HTTPStatus: http.StatusBadRequest,
			Code:       "InvalidArgument",
			Message:    "At least one event is required.",
		}
	}
	limit := s.cfg.MaxMessageBytes
	if limit <= 0 {
		limit = DefaultMaxMessageBytes
	}
	total := 0
	prepared := make([]EventData, len(events))
	for i, ev := range events {
		if len(ev.Body) > limit {
			return nil, payloadTooLargeErr(len(ev.Body), limit)
		}
		total += len(ev.Body)
		if total > limit {
			return nil, payloadTooLargeErr(total, limit)
		}
		if ev.MessageID == "" {
			ev.MessageID = uuid.NewString()
		}
		ev.Attributes = s.injectActorAttrs(ctx, ev.Attributes)
		prepared[i] = ev
	}

	var seqs []int64
	err := s.checkFaultAndObserve(ctx, "SendEvents", func() error {
		var perr error
		seqs, perr = s.backend.PublishBatch(ctx, hub, explicitPartition, prepared)
		return perr
	})
	return seqs, err
}

// ExecuteManagement handles Event Hubs AMQP $management READ queries.
func (s *Service) ExecuteManagement(ctx context.Context, req amqp.ManagementReq) amqp.ManagementResp {
	op := strings.ToUpper(strings.TrimSpace(req.Operation))
	if op != "" && op != protocol.AMQPOpEventHubRead {
		return amqp.ManagementResp{
			StatusCode:        400,
			StatusDescription: fmt.Sprintf("Unsupported Event Hubs $management operation: %s", req.Operation),
			ErrorCondition:    errmap.AMQPConditionInvalidField,
		}
	}

	hubName := strings.TrimSpace(req.Name)
	if hubName == "" {
		hubName = ParseAddress(req.Entity).Hub
	}
	if hubName == "" {
		return amqp.ManagementResp{
			StatusCode:        400,
			StatusDescription: "Missing Event Hub name",
			ErrorCondition:    errmap.AMQPConditionInvalidField,
		}
	}

	switch strings.ToLower(strings.TrimSpace(req.EntityType)) {
	case protocol.AMQPEventHubTypeEntity, "":
		meta, ok := s.backend.GetHub(ctx, hubName)
		if !ok {
			return amqp.ManagementResp{
				StatusCode:        404,
				StatusDescription: fmt.Sprintf("The Event Hub %q could not be found.", hubName),
				ErrorCondition:    errmap.AMQPConditionNotFound,
			}
		}
		return amqp.ManagementResp{
			StatusCode:        200,
			StatusDescription: "OK",
			Body: map[string]any{
				"name":            meta.Name,
				"created_at":      amqp.Timestamp(meta.CreatedAt),
				"partition_count": int32(meta.PartitionCount),
				"partition_ids":   meta.PartitionIDs,
			},
		}

	case protocol.AMQPEventHubTypePartition:
		info, err := s.backend.GetPartitionRuntimeInfo(ctx, hubName, req.Partition)
		if err != nil {
			de := errmap.NormalizeDomainError(err)
			code := int32(400)
			if de.HTTPStatus == http.StatusNotFound {
				code = 404
			}
			return amqp.ManagementResp{
				StatusCode:        code,
				StatusDescription: de.Message,
				ErrorCondition:    errmap.ToAMQPError(err).Condition,
			}
		}
		return amqp.ManagementResp{
			StatusCode:        200,
			StatusDescription: "OK",
			Body: map[string]any{
				"name":                          info.Name,
				"partition":                     info.PartitionID,
				"begin_sequence_number":         info.BeginSequenceNumber,
				"last_enqueued_sequence_number": info.LastEnqueuedSequenceNumber,
				"last_enqueued_offset":          info.LastEnqueuedOffset,
				"last_enqueued_time_utc":        amqp.Timestamp(info.LastEnqueuedTimeUTC),
				"is_empty":                      info.IsEmpty,
			},
		}

	default:
		return amqp.ManagementResp{
			StatusCode:        400,
			StatusDescription: fmt.Sprintf("Unsupported Event Hubs $management entity type: %s", req.EntityType),
			ErrorCondition:    errmap.AMQPConditionInvalidField,
		}
	}
}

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
