package servicebus

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/servicebus/amqp"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

// NewAMQPAdapter wraps svc as an amqp.BridgeAdapter.
func NewAMQPAdapter(svc *Service) amqp.BridgeAdapter {
	return &amqpAdapter{svc: svc}
}

type amqpAdapter struct {
	svc *Service
}

func (a *amqpAdapter) AuthMode() auth.AuthMode {
	if a.svc == nil || a.svc.cfg.AuthMode == "" {
		return auth.AuthModeFederatedPrincipal
	}
	return a.svc.cfg.AuthMode
}

func (a *amqpAdapter) SuppressDiagnosticHeaders() bool {
	return a.svc != nil && a.svc.cfg.SuppressDiagnosticHeaders
}

func (a *amqpAdapter) VerifyCBS(ctx context.Context, tokenType, audience, token string) (*auth.CallerPrincipal, error) {
	p, err := a.svc.VerifyCBSTokenPrincipal(ctx, tokenType, audience, token)
	a.svc.emitAMQPAuthAudit(ctx, audience, p, err)
	return p, err
}

func (a *amqpAdapter) AuditAMQPDeny(ctx context.Context, op, entity, reason, code string) {
	a.svc.emitAMQPDenyAudit(ctx, op, entity, reason, code)
}

func (a *amqpAdapter) CheckEntity(ctx context.Context, entity string, isReceiver bool) error {
	target := ParseEntityTarget(entity)
	if target.IsTopic {
		if !a.svc.backend.SubscriptionExists(ctx, target.QueueOrTopic, target.Subscription) {
			return entityNotFoundErr(entity)
		}
		return nil
	}
	if a.svc.backend.QueueExists(ctx, target.QueueOrTopic) {
		return nil
	}
	if !isReceiver && a.svc.backend.TopicExists(ctx, target.QueueOrTopic) {
		return nil
	}
	return entityNotFoundErr(entity)
}

func (a *amqpAdapter) Publish(ctx context.Context, entity string, im amqp.InboundMessage) error {
	msg := inboundToSBMessage(im)
	_, err := a.svc.SendMessage(ctx, entity, msg)
	a.svc.emitAMQPAudit(ctx, "AMQP.SendMessage", entity, audit.CategoryDataWrite, err)
	return err
}

func (a *amqpAdapter) PublishBatch(ctx context.Context, entity string, ims []amqp.InboundMessage) error {
	msgs := make([]Message, len(ims))
	for i, im := range ims {
		msgs[i] = inboundToSBMessage(im)
	}
	_, err := a.svc.SendMessageBatch(ctx, entity, msgs)
	a.svc.emitAMQPAudit(ctx, "AMQP.SendMessageBatch", entity, audit.CategoryDataWrite, err)
	return err
}

func (a *amqpAdapter) ReceivePeekLock(ctx context.Context, entity string, max int, sessionID string, linkID string) ([]amqp.Delivery, error) {
	entries, err := a.svc.ReceivePeekLock(ctx, entity, max, sessionID, 200*time.Millisecond, linkID)
	a.svc.emitAMQPAudit(ctx, "AMQP.ReceivePeekLock", entity, audit.CategoryDataRead, err)
	if err != nil {
		return nil, err
	}
	out := make([]amqp.Delivery, 0, len(entries))
	for _, e := range entries {
		out = append(out, lockEntryToDelivery(e))
	}
	return out, nil
}

func (a *amqpAdapter) ReceiveAndDelete(ctx context.Context, entity string, max int, sessionID string) ([]amqp.Delivery, error) {
	msgs, err := a.svc.ReceiveAndDelete(ctx, entity, max, sessionID, 200*time.Millisecond)
	a.svc.emitAMQPAudit(ctx, "AMQP.ReceiveAndDelete", entity, audit.CategoryDataRead, err)
	if err != nil {
		return nil, err
	}
	out := make([]amqp.Delivery, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, amqp.Delivery{
			SequenceNumber: m.SequenceNumber,
			DeliveryCount:  m.DeliveryCount,
			MessageID:      m.MessageID,
			CorrelationID:  m.Properties.CorrelationId,
			Subject:        m.Properties.Label,
			ContentType:    m.ContentType,
			SessionID:      m.Properties.SessionId,
			Body:           m.Body,
			EnqueuedAt:     m.EnqueuedTimeUtc,
			AppProperties:  m.AppProperties,
		})
	}
	return out, nil
}

func (a *amqpAdapter) Complete(ctx context.Context, lockToken string) error {
	err := a.svc.CompleteMessage(ctx, lockToken, 0)
	a.svc.emitAMQPAudit(ctx, "AMQP.Complete", lockToken, audit.CategoryDataWrite, err)
	return err
}

func (a *amqpAdapter) Abandon(ctx context.Context, lockToken string) error {
	err := a.svc.AbandonMessage(ctx, lockToken, 0)
	a.svc.emitAMQPAudit(ctx, "AMQP.Abandon", lockToken, audit.CategoryDataWrite, err)
	return err
}

func (a *amqpAdapter) DeadLetter(ctx context.Context, entity, lockToken, reason, desc string) error {
	err := a.svc.DeadLetterMessage(ctx, entity, lockToken, 0, reason, desc)
	a.svc.emitAMQPAudit(ctx, "AMQP.DeadLetter", entity, audit.CategoryDataWrite, err)
	return err
}

func (a *amqpAdapter) ReleaseLinkLocks(ctx context.Context, linkID string) {
	a.svc.ReleaseLinkLocks(ctx, linkID)
}

func (a *amqpAdapter) AcquireSessionLock(ctx context.Context, entity, sessionID, owner string) error {
	return a.svc.checkFaultAndObserve(ctx, "AcquireSessionLock", func() error {
		_, err := a.svc.backend.AcquireSessionLock(ctx, entity, sessionID, owner, a.svc.effectiveSessionLockTTL(entity))
		return err
	})
}

func (a *amqpAdapter) ReleaseSessionLock(ctx context.Context, entity, sessionID, owner string) {
	_ = a.svc.backend.ReleaseSessionLock(ctx, entity, sessionID, owner)
}

func (a *amqpAdapter) ExecuteManagement(ctx context.Context, entity, op string, body map[string]any, owner string) amqp.ManagementResp {
	var (
		cpReq    *cpguard.EvalRequest
		auditCat = audit.CategoryDataWrite
	)
	switch op {
	case protocol.AMQPOpGetRules:
		cpReq = &cpguard.EvalRequest{
			Class:     cpguard.ClassControlRead,
			Operation: op,
			Resource:  entity,
		}
		auditCat = audit.CategoryAdminRead
	case protocol.AMQPOpAddRule:
		cpReq = &cpguard.EvalRequest{
			Class:     cpguard.ClassControlWrite,
			Operation: op,
			Resource:  entity,
		}
		auditCat = audit.CategoryAdminWrite
	case protocol.AMQPOpRemoveRule:
		cpReq = &cpguard.EvalRequest{
			Class:     cpguard.ClassControlDestructive,
			Operation: op,
			Resource:  entity,
		}
		auditCat = audit.CategoryAdminWrite
	case protocol.AMQPOpPeekMessage, protocol.AMQPOpGetSessionState:
		auditCat = audit.CategoryDataRead
	}

	if cpReq != nil && a.svc.cfg.CPGuard != nil {
		cpRes, cpErr := a.svc.cfg.CPGuard.Evaluate(ctx, *cpReq)
		if cpErr != nil {
			a.svc.emitAMQPCPGuardDeny(ctx, cpRes)
			return amqp.ManagementResp{
				StatusCode:        403,
				StatusDescription: cpRes.Reason,
				ErrorCondition:    errmap.AMQPConditionUnauthorizedAccess,
			}
		}
	}

	res := a.svc.ExecuteManagement(ctx, entity, op, body, owner)
	var auditErr error
	if res.StatusCode == 401 || res.StatusCode == 403 {
		auditErr = &errmap.DomainError{
			Kind:       errmap.KindPermissionDenied,
			HTTPStatus: int(res.StatusCode),
			Code:       res.ErrorCondition,
			Message:    res.StatusDescription,
		}
	}
	a.svc.emitAMQPAudit(ctx, "AMQP.Management."+op, entity, auditCat, auditErr)
	return amqp.ManagementResp{
		StatusCode:        res.StatusCode,
		StatusDescription: res.StatusDescription,
		ErrorCondition:    res.ErrorCondition,
		Body:              res.Body,
	}
}

func inboundToSBMessage(im amqp.InboundMessage) Message {
	return Message{
		MessageID:     im.MessageID,
		Body:          im.Body,
		ContentType:   im.ContentType,
		AppProperties: im.AppProperties,
		Properties: BrokerProperties{
			MessageId:     im.MessageID,
			CorrelationId: im.CorrelationID,
			Label:         im.Subject,
			Subject:       im.Subject,
			ContentType:   im.ContentType,
			ReplyTo:       im.ReplyTo,
			To:            im.To,
			SessionId:     im.SessionID,
		},
	}
}

func lockEntryToDelivery(e *LockEntry) amqp.Delivery {
	return amqp.Delivery{
		LockToken:      e.LockToken,
		DotNetGUID:     e.DotNetGUID,
		SequenceNumber: e.SequenceNumber,
		DeliveryCount:  e.Message.DeliveryCount,
		MessageID:      e.Message.MessageID,
		CorrelationID:  e.Message.Properties.CorrelationId,
		Subject:        e.Message.Properties.Label,
		ContentType:    e.Message.ContentType,
		SessionID:      e.Message.Properties.SessionId,
		Body:           e.Message.Body,
		EnqueuedAt:     e.Message.EnqueuedTimeUtc,
		LockedUntil:    e.LockedUntil,
		AppProperties:  e.Message.AppProperties,
	}
}

// AMQPTCPListener manages the raw AMQP 1.0 TCP listener (default :5672).
type AMQPTCPListener struct {
	addr   string
	server *amqp.Server

	mu     sync.Mutex
	ln     net.Listener
	closed bool
	wg     sync.WaitGroup
}

// NewAMQPTCPListener constructs an AMQPTCPListener on addr.
func NewAMQPTCPListener(addr string, server *amqp.Server) *AMQPTCPListener {
	return &AMQPTCPListener{
		addr:   addr,
		server: server,
	}
}

// Start binds addr and serves incoming AMQP 1.0 TCP connections in the background.
func (l *AMQPTCPListener) Start(ctx context.Context) (string, error) {
	ln, err := net.Listen("tcp", l.addr)
	if err != nil {
		return "", err
	}
	l.mu.Lock()
	l.ln = ln
	l.mu.Unlock()

	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				if errors.Is(err, net.ErrClosed) {
					return
				}
				l.mu.Lock()
				closed := l.closed
				l.mu.Unlock()
				if closed {
					return
				}
				continue
			}
			l.wg.Add(1)
			go func(c net.Conn) {
				defer l.wg.Done()
				_ = l.server.ServeConn(ctx, c)
			}(conn)
		}
	}()
	return ln.Addr().String(), nil
}

// Close closes the TCP listener and drains active AMQP connections.
func (l *AMQPTCPListener) Close() error {
	l.mu.Lock()
	l.closed = true
	ln := l.ln
	l.mu.Unlock()
	if ln != nil {
		_ = ln.Close()
	}
	if l.server != nil {
		_ = l.server.Close()
	}
	l.wg.Wait()
	return nil
}

var _ = errmap.KindNotFound
