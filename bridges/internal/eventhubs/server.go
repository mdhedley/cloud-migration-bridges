package eventhubs

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/eventhubs/amqp"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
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

func (a *amqpAdapter) AttachSender(ctx context.Context, addr string) error {
	parsed := ParseAddress(addr)
	hub, ok := a.svc.backend.GetHub(ctx, parsed.Hub)
	if !ok {
		err := hubNotFoundErr(parsed.Hub)
		a.svc.emitAMQPAudit(ctx, "AMQP.AttachSender", addr, audit.CategoryDataWrite, err)
		return err
	}
	if parsed.HasExplicitPartition {
		if _, err := ValidatePartitionID(parsed.PartitionID, hub.PartitionCount); err != nil {
			a.svc.emitAMQPAudit(ctx, "AMQP.AttachSender", addr, audit.CategoryDataWrite, err)
			return err
		}
	}
	a.svc.emitAMQPAudit(ctx, "AMQP.AttachSender", addr, audit.CategoryDataWrite, nil)
	return nil
}

func (a *amqpAdapter) AttachReceiver(ctx context.Context, addr, linkID, selector string, epoch int64, hasEpoch bool, evict func(reason string)) error {
	parsed := ParseAddress(addr)
	hub, ok := a.svc.backend.GetHub(ctx, parsed.Hub)
	if !ok {
		err := hubNotFoundErr(parsed.Hub)
		a.svc.emitAMQPAudit(ctx, "AMQP.AttachReceiver", addr, audit.CategoryDataRead, err)
		return err
	}
	cg := parsed.ConsumerGroup
	if cg == "" {
		cg = DefaultConsumerGroup
	}
	if !a.svc.backend.ConsumerGroupExists(ctx, hub.Name, cg) {
		err := consumerGroupNotFoundErr(hub.Name, cg)
		a.svc.emitAMQPAudit(ctx, "AMQP.AttachReceiver", addr, audit.CategoryDataRead, err)
		return err
	}
	if !parsed.HasExplicitPartition {
		err := invalidPartitionErr("", hub.PartitionCount)
		a.svc.emitAMQPAudit(ctx, "AMQP.AttachReceiver", addr, audit.CategoryDataRead, err)
		return err
	}
	if _, err := ValidatePartitionID(parsed.PartitionID, hub.PartitionCount); err != nil {
		a.svc.emitAMQPAudit(ctx, "AMQP.AttachReceiver", addr, audit.CategoryDataRead, err)
		return err
	}
	sel, err := ParseSelector(selector)
	if err != nil {
		derr := &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			HTTPStatus: http.StatusBadRequest,
			Code:       errmap.AMQPConditionInvalidField,
			Message:    err.Error(),
		}
		a.svc.emitAMQPAudit(ctx, "AMQP.AttachReceiver", addr, audit.CategoryDataRead, derr)
		return derr
	}

	if hasEpoch {
		prevEvict, reason, err := a.svc.epochs.Acquire(hub.Name, cg, parsed.PartitionID, linkID, epoch, evict)
		if err != nil {
			a.svc.emitAMQPAudit(ctx, "AMQP.AttachReceiver", addr, audit.CategoryDataRead, err)
			return err
		}
		if prevEvict != nil {
			if a.svc.metrics != nil {
				a.svc.metrics.EpochSteals.WithLabelValues(hub.Name, cg).Inc()
			}
			prevEvict(reason)
		}
	}

	if err := a.svc.backend.OpenReceiver(ctx, linkID, hub.Name, cg, parsed.PartitionID, sel); err != nil {
		if hasEpoch {
			a.svc.epochs.Release(hub.Name, cg, parsed.PartitionID, linkID)
		}
		a.svc.emitAMQPAudit(ctx, "AMQP.AttachReceiver", addr, audit.CategoryDataRead, err)
		return err
	}
	a.svc.emitAMQPAudit(ctx, "AMQP.AttachReceiver", addr, audit.CategoryDataRead, nil)
	return nil
}

func (a *amqpAdapter) DetachReceiver(ctx context.Context, addr, linkID string) {
	parsed := ParseAddress(addr)
	cg := parsed.ConsumerGroup
	if cg == "" {
		cg = DefaultConsumerGroup
	}
	a.svc.epochs.Release(parsed.Hub, cg, parsed.PartitionID, linkID)
	a.svc.backend.CloseReceiver(ctx, linkID)
}

func (a *amqpAdapter) Publish(ctx context.Context, addr string, im amqp.InboundMessage) error {
	parsed := ParseAddress(addr)
	ev := inboundToEventData(im)
	_, err := a.svc.SendEvents(ctx, parsed.Hub, parsed.PartitionID, []EventData{ev})
	a.svc.emitAMQPAudit(ctx, "AMQP.SendEvent", addr, audit.CategoryDataWrite, err)
	return err
}

func (a *amqpAdapter) PublishBatch(ctx context.Context, addr string, ims []amqp.InboundMessage) error {
	parsed := ParseAddress(addr)
	events := make([]EventData, len(ims))
	for i, im := range ims {
		events[i] = inboundToEventData(im)
	}
	_, err := a.svc.SendEvents(ctx, parsed.Hub, parsed.PartitionID, events)
	a.svc.emitAMQPAudit(ctx, "AMQP.SendEventBatch", addr, audit.CategoryDataWrite, err)
	return err
}

func (a *amqpAdapter) Receive(ctx context.Context, addr, linkID string, max int) ([]amqp.Delivery, error) {
	parsed := ParseAddress(addr)
	cg := parsed.ConsumerGroup
	if cg == "" {
		cg = DefaultConsumerGroup
	}
	var events []EventData
	err := a.svc.checkFaultAndObserve(ctx, "ReceiveEvents", func() error {
		var rerr error
		events, rerr = a.svc.backend.ReceiveEvents(ctx, linkID, parsed.Hub, cg, parsed.PartitionID, max, 200*time.Millisecond)
		return rerr
	})
	a.svc.emitAMQPAudit(ctx, "AMQP.ReceiveEvents", addr, audit.CategoryDataRead, err)
	if err != nil {
		return nil, err
	}
	out := make([]amqp.Delivery, 0, len(events))
	for _, ev := range events {
		out = append(out, amqp.Delivery{
			SequenceNumber: ev.SequenceNumber,
			Offset:         ev.Offset,
			PartitionKey:   ev.PartitionKey,
			MessageID:      ev.MessageID,
			CorrelationID:  ev.CorrelationID,
			ContentType:    ev.ContentType,
			Body:           ev.Body,
			EnqueuedAt:     ev.EnqueuedTimeUTC,
			AppProperties:  ev.Properties,
		})
	}
	return out, nil
}

func (a *amqpAdapter) ExecuteManagement(ctx context.Context, req amqp.ManagementReq) amqp.ManagementResp {
	res := a.svc.ExecuteManagement(ctx, req)
	var auditErr error
	if res.StatusCode == 401 || res.StatusCode == 403 {
		auditErr = &errmap.DomainError{
			Kind:       errmap.KindPermissionDenied,
			HTTPStatus: int(res.StatusCode),
			Code:       res.ErrorCondition,
			Message:    res.StatusDescription,
		}
	}
	target := req.Name
	if target == "" {
		target = req.Entity
	}
	a.svc.emitAMQPAudit(ctx, "AMQP.Management."+req.Operation, target, audit.CategoryAdminRead, auditErr)
	return res
}

func inboundToEventData(im amqp.InboundMessage) EventData {
	return EventData{
		Body:          im.Body,
		PartitionKey:  im.PartitionKey,
		Properties:    im.AppProperties,
		MessageID:     im.MessageID,
		CorrelationID: im.CorrelationID,
		ContentType:   im.ContentType,
	}
}

// AMQPTCPListener manages the raw AMQP 1.0 TCP listener (default :5673).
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
