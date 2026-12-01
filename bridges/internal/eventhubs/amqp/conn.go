package amqp

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

// InboundMessage is an Event Hubs AMQP message decoded from a TRANSFER frame.
type InboundMessage struct {
	MessageID     string
	CorrelationID string
	ContentType   string
	PartitionKey  string
	Body          []byte
	AppProperties map[string]any
}

// Delivery is an Event Hubs stream delivery returned to an AMQP receiver link.
type Delivery struct {
	SequenceNumber int64
	Offset         string
	PartitionKey   string
	MessageID      string
	CorrelationID  string
	ContentType    string
	Body           []byte
	EnqueuedAt     time.Time
	AppProperties  map[string]any
}

// ManagementReq captures Event Hubs $management request fields from ApplicationProperties (0x74) / Body (0x77).
type ManagementReq struct {
	Entity        string
	Operation     string
	EntityType    string
	Name          string
	Partition     string
	AppProperties map[string]any
	Body          map[string]any
}

// ManagementResp models Event Hubs $management RPC output (kebab-case status-code / status-description).
type ManagementResp struct {
	StatusCode        int32
	StatusDescription string
	ErrorCondition    string
	Body              map[string]any
}

// BridgeAdapter decouples the pure AMQP 1.0 protocol engine from Event Hubs Service.
type BridgeAdapter interface {
	AuthMode() auth.AuthMode
	VerifyCBS(ctx context.Context, tokenType, audience, token string) (*auth.CallerPrincipal, error)
	AuditAMQPDeny(ctx context.Context, op, entity, reason, code string)
	AttachSender(ctx context.Context, addr string) error
	AttachReceiver(ctx context.Context, addr, linkID, selector string, epoch int64, hasEpoch bool, evict func(reason string)) error
	DetachReceiver(ctx context.Context, addr, linkID string)
	Publish(ctx context.Context, addr string, msg InboundMessage) error
	PublishBatch(ctx context.Context, addr string, msgs []InboundMessage) error
	Receive(ctx context.Context, addr, linkID string, max int) ([]Delivery, error)
	ExecuteManagement(ctx context.Context, req ManagementReq) ManagementResp
}

// Server serves AMQP 1.0 connections (raw TCP and AMQPWSB10 WebSockets) for Event Hubs.
type Server struct {
	adapter      BridgeAdapter
	containerID  string
	maxBatch     int
	suppressDiag bool
	mu           sync.Mutex
	conns        map[net.Conn]struct{}
	wg           sync.WaitGroup
}

// SetSuppressDiagnosticHeaders configures whether AMQP error frames omit x-bridge-error-origin.
func (s *Server) SetSuppressDiagnosticHeaders(suppress bool) {
	s.mu.Lock()
	s.suppressDiag = suppress
	s.mu.Unlock()
}

// NewServer constructs an Event Hubs AMQP 1.0 Server backed by adapter.
func NewServer(adapter BridgeAdapter, maxBatchBytes int) *Server {
	if maxBatchBytes <= 0 {
		maxBatchBytes = protocol.AMQPDefaultMaxBatchBytes
	}
	return &Server{
		adapter:     adapter,
		containerID: "gcp-bridge-eventhubs-" + uuid.NewString()[:8],
		maxBatch:    maxBatchBytes,
		conns:       make(map[net.Conn]struct{}),
	}
}

// Close closes all active AMQP connections and waits for handlers to drain.
func (s *Server) Close() error {
	s.mu.Lock()
	for c := range s.conns {
		_ = c.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
	return nil
}

type amqpLink struct {
	id            string
	handle        uint32
	name          string
	isReceiver    bool // client is receiver (server sends TRANSFERs)
	address       string
	targetAddress string
	rcvSettleMode uint8
	selector      string
	epoch         int64
	hasEpoch      bool
	isCBS         bool
	isMgmt        bool
	mgmtEntity    string

	evicted    atomic.Bool
	detached   atomic.Bool
	sendMu     sync.Mutex // serializes ATTACH/TRANSFER vs terminal DETACH (lock order: sendMu -> c.writeMu)
	cancelMu   sync.Mutex
	flowCancel context.CancelFunc

	partialBuf        bytes.Buffer
	partialInProgress bool
	partialDelivID    uint32
	partialHasDelivID bool
	partialMsgFormat  uint32
	partialSettled    bool
}

func (l *amqpLink) resetPartialTransfer() {
	if l == nil {
		return
	}
	l.partialBuf = bytes.Buffer{}
	l.partialInProgress = false
	l.partialDelivID = 0
	l.partialHasDelivID = false
	l.partialMsgFormat = 0
	l.partialSettled = false
}

func (l *amqpLink) setFlowCancel(fn context.CancelFunc) {
	l.cancelMu.Lock()
	l.flowCancel = fn
	l.cancelMu.Unlock()
}

func (l *amqpLink) clearFlowCancel() {
	l.cancelMu.Lock()
	l.flowCancel = nil
	l.cancelMu.Unlock()
}

func (l *amqpLink) cancelFlow() {
	l.cancelMu.Lock()
	fn := l.flowCancel
	l.flowCancel = nil
	l.cancelMu.Unlock()
	if fn != nil {
		fn()
	}
}

type amqpSession struct {
	localChannel  uint16
	remoteChannel uint16
	nextOutID     atomic.Uint32
	linksByHandle map[uint32]*amqpLink
}

// ServeConn negotiates AMQP 1.0 and handles frames until close or error.
func (s *Server) ServeConn(ctx context.Context, conn net.Conn) error {
	if conn == nil {
		return errors.New("amqp: nil conn")
	}
	s.mu.Lock()
	s.conns[conn] = struct{}{}
	s.wg.Add(1)
	s.mu.Unlock()

	defer func() {
		_ = conn.Close()
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		s.wg.Done()
	}()

	stopCancel := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer stopCancel()

	hdr, err := protocol.NegotiateAMQPProtocolHeader(conn, protocol.AMQPHeaderBare, protocol.AMQPHeaderBare, protocol.AMQPHeaderSASL)
	if err != nil {
		return err
	}

	if hdr == protocol.AMQPHeaderSASL {
		if err := s.handleSASL(conn); err != nil {
			return err
		}
		if _, err := protocol.NegotiateAMQPProtocolHeader(conn, protocol.AMQPHeaderBare, protocol.AMQPHeaderBare); err != nil {
			return err
		}
	}

	mode := auth.AuthModeFederatedPrincipal
	if s.adapter != nil && s.adapter.AuthMode() != "" {
		mode = s.adapter.AuthMode()
	}
	c := &connState{
		srv:          s,
		conn:         conn,
		sessions:     make(map[uint16]*amqpSession),
		ownerID:      "eh-amqp-" + uuid.NewString()[:8],
		authMode:     mode,
		cbsAudiences: make(map[string]*auth.CallerPrincipal),
	}
	if initP, ok := auth.PrincipalFromContext(ctx); ok && initP != nil && initP.ActorVerified {
		c.cbsAuthenticated = true
		c.cbsPrincipal = initP
	}
	defer c.cleanup(ctx)

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		frame, err := protocol.ReadAMQPFrame(conn, protocol.AMQPDefaultMaxFrameSize)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		if frame.IsHeartbeat() {
			continue
		}
		desc, fields, payload, err := DecodePerformative(frame)
		if err != nil {
			return err
		}
		if err := c.dispatch(ctx, frame.Channel, desc, fields, payload); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

func (s *Server) handleSASL(conn net.Conn) error {
	mechFrame, err := EncodeFrame(DescSASLMechanisms, []any{
		[]Symbol{"ANONYMOUS", "PLAIN", "MSSBCBS"},
	}, 0, nil, protocol.AMQPFrameTypeSASL)
	if err != nil {
		return err
	}
	if _, err := conn.Write(mechFrame); err != nil {
		return err
	}

	f, err := protocol.ReadAMQPFrame(conn, protocol.AMQPDefaultMaxFrameSize)
	if err != nil {
		return err
	}
	desc, _, _, err := DecodePerformative(f)
	if err != nil {
		return err
	}
	if desc != DescSASLInit {
		return fmt.Errorf("amqp: expected sasl-init (0x41), got 0x%x", desc)
	}

	outFrame, err := EncodeFrame(DescSASLOutcome, []any{
		UByte(0),
	}, 0, nil, protocol.AMQPFrameTypeSASL)
	if err != nil {
		return err
	}
	_, err = conn.Write(outFrame)
	return err
}

type connState struct {
	srv              *Server
	conn             net.Conn
	writeMu          sync.Mutex
	mu               sync.Mutex // guards sessions and linksByHandle
	sessions         map[uint16]*amqpSession
	ownerID          string
	authMode         auth.AuthMode
	cbsMu            sync.RWMutex
	cbsAuthenticated bool
	cbsPrincipal     *auth.CallerPrincipal
	cbsAudiences     map[string]*auth.CallerPrincipal
}

func normalizeCBSAudience(raw string) string {
	s := strings.TrimSpace(strings.ToLower(raw))
	if s == "" {
		return ""
	}
	if strings.Contains(s, "://") {
		if u, err := url.Parse(s); err == nil {
			s = u.Path
		}
	}
	s = strings.Trim(s, "/")
	s = strings.TrimSuffix(s, "/$management")
	return strings.Trim(s, "/")
}

func (c *connState) grantCBSAuth(audience string, p *auth.CallerPrincipal) {
	norm := normalizeCBSAudience(audience)
	c.cbsMu.Lock()
	c.cbsAuthenticated = true
	c.cbsPrincipal = p
	if c.cbsAudiences == nil {
		c.cbsAudiences = make(map[string]*auth.CallerPrincipal)
	}
	c.cbsAudiences[norm] = p
	c.cbsMu.Unlock()
}

func (c *connState) revokeCBSAuth() {
	c.cbsMu.Lock()
	c.cbsAuthenticated = false
	c.cbsPrincipal = nil
	c.cbsAudiences = make(map[string]*auth.CallerPrincipal)
	c.cbsMu.Unlock()
}

func (c *connState) authorizeEntity(ctx context.Context, op, entity string) (context.Context, *auth.CallerPrincipal, error) {
	if c.authMode == auth.AuthModeWorkloadPassthrough {
		c.cbsMu.RLock()
		p := c.cbsPrincipal
		c.cbsMu.RUnlock()
		if p == nil {
			if ctxP, ok := auth.PrincipalFromContext(ctx); ok && ctxP != nil {
				p = ctxP
			} else {
				p = &auth.CallerPrincipal{
					AuthMode:        auth.AuthModeWorkloadPassthrough,
					AuthMethod:      auth.AuthMethodWorkloadPassthrough,
					Cloud:           auth.CloudAzure,
					GCPIdentityType: auth.GCPIdentityWorkloadADC,
				}
			}
		}
		return auth.ContextWithPrincipal(ctx, p), p, nil
	}

	norm := normalizeCBSAudience(entity)
	c.cbsMu.RLock()
	authed := c.cbsAuthenticated
	defaultP := c.cbsPrincipal
	var matched *auth.CallerPrincipal
	if authed && defaultP != nil {
		if len(c.cbsAudiences) == 0 || norm == "" {
			matched = defaultP
		} else if p, ok := c.cbsAudiences[norm]; ok && p != nil {
			matched = p
		} else if p, ok := c.cbsAudiences[""]; ok && p != nil {
			matched = p
		} else {
			for aud, p := range c.cbsAudiences {
				if aud != "" && (strings.HasPrefix(norm, aud+"/") || strings.HasPrefix(aud, norm+"/")) {
					matched = p
					break
				}
			}
		}
	}
	c.cbsMu.RUnlock()

	if !authed || matched == nil {
		if c.srv.adapter != nil {
			c.srv.adapter.AuditAMQPDeny(ctx, op, entity, "AMQP $cbs authentication required", errmap.AMQPConditionUnauthorizedAccess)
		}
		return ctx, nil, &errmap.DomainError{
			Kind:    errmap.KindUnauthenticated,
			Code:    errmap.AMQPConditionUnauthorizedAccess,
			Message: "AMQP $cbs authentication required",
		}
	}
	return auth.ContextWithPrincipal(ctx, matched), matched, nil
}

// EvictLink safely detaches an active link from any goroutine (used for cross-connection epoch preemption).
func (c *connState) EvictLink(ch uint16, handle uint32, ae errmap.AMQPError) {
	c.mu.Lock()
	var evicted *amqpLink
	if sess := c.sessions[ch]; sess != nil {
		evicted = sess.linksByHandle[handle]
	}
	c.mu.Unlock()
	c.evictLink(ch, evicted, ae)
}

func (c *connState) evictLink(ch uint16, evicted *amqpLink, ae errmap.AMQPError) {
	if evicted == nil {
		return
	}
	c.mu.Lock()
	if sess := c.sessions[ch]; sess != nil && sess.linksByHandle[evicted.handle] == evicted {
		delete(sess.linksByHandle, evicted.handle)
	}
	c.mu.Unlock()

	evicted.evicted.Store(true)
	evicted.cancelFlow()

	evicted.sendMu.Lock()
	if evicted.detached.CompareAndSwap(false, true) {
		detFrame, err := EncodeFrame(DescDetach, []any{
			UInt(evicted.handle),
			true,
			c.encodeAMQPError(ae),
		}, ch, nil, protocol.AMQPFrameTypeAMQP)
		if err == nil {
			_ = c.writeFrame(detFrame)
		}
	}
	evicted.sendMu.Unlock()

	if evicted.isReceiver && !evicted.isCBS && !evicted.isMgmt && c.srv.adapter != nil {
		c.srv.adapter.DetachReceiver(context.Background(), evicted.address, evicted.id)
	}
}

func (c *connState) detachLinkWithError(ctx context.Context, ch uint16, handle uint32, ae errmap.AMQPError) error {
	c.mu.Lock()
	var lnk *amqpLink
	if sess := c.sessions[ch]; sess != nil {
		lnk = sess.linksByHandle[handle]
		delete(sess.linksByHandle, handle)
	}
	c.mu.Unlock()
	if lnk == nil {
		return nil
	}
	lnk.evicted.Store(true)
	lnk.cancelFlow()
	lnk.resetPartialTransfer()

	var writeErr error
	lnk.sendMu.Lock()
	if lnk.detached.CompareAndSwap(false, true) {
		detFrame, err := EncodeFrame(DescDetach, []any{
			UInt(handle),
			true,
			c.encodeAMQPError(ae),
		}, ch, nil, protocol.AMQPFrameTypeAMQP)
		if err != nil {
			writeErr = err
		} else {
			writeErr = c.writeFrame(detFrame)
		}
	}
	lnk.sendMu.Unlock()

	if lnk.isReceiver && !lnk.isCBS && !lnk.isMgmt && c.srv.adapter != nil {
		c.srv.adapter.DetachReceiver(ctx, lnk.address, lnk.id)
	}
	return writeErr
}

func (c *connState) suppressDiagnosticHeaders() bool {
	if c.srv != nil {
		c.srv.mu.Lock()
		sup := c.srv.suppressDiag
		c.srv.mu.Unlock()
		if sup {
			return true
		}
		if sa, ok := c.srv.adapter.(interface{ SuppressDiagnosticHeaders() bool }); ok && sa.SuppressDiagnosticHeaders() {
			return true
		}
	}
	if raw, ok := os.LookupEnv(bridgecore.EnvSuppressDiagnosticHeaders); ok {
		if b, err := strconv.ParseBool(strings.TrimSpace(raw)); err == nil && b {
			return true
		}
	}
	return false
}

func (c *connState) encodeAMQPError(ae errmap.AMQPError) Described {
	fields := []any{
		Symbol(ae.Condition),
		ae.Description,
	}
	if !c.suppressDiagnosticHeaders() {
		origin := string(ae.Origin)
		if origin == "" && ae.Info != nil {
			if v, ok := ae.Info["x-bridge-error-origin"].(string); ok {
				origin = v
			}
		}
		if origin != "" {
			fields = append(fields, map[Symbol]any{
				Symbol("x-bridge-error-origin"): origin,
			})
		}
	}
	return Described{
		Descriptor: DescError,
		Value:      fields,
	}
}

func (c *connState) writeFrame(b []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_, err := c.conn.Write(b)
	return err
}

func (c *connState) cleanup(ctx context.Context) {
	c.mu.Lock()
	var allLinks []*amqpLink
	var rxLinks []*amqpLink
	for _, sess := range c.sessions {
		for _, lnk := range sess.linksByHandle {
			allLinks = append(allLinks, lnk)
			if lnk.isReceiver && !lnk.isCBS && !lnk.isMgmt {
				rxLinks = append(rxLinks, lnk)
			}
		}
	}
	c.sessions = make(map[uint16]*amqpSession)
	c.mu.Unlock()

	for _, lnk := range allLinks {
		lnk.evicted.Store(true)
		lnk.cancelFlow()
		lnk.resetPartialTransfer()
	}
	if c.srv.adapter != nil {
		for _, lnk := range rxLinks {
			c.srv.adapter.DetachReceiver(ctx, lnk.address, lnk.id)
		}
	}
}

func (c *connState) getOrCreateSession(ch uint16) *amqpSession {
	c.mu.Lock()
	defer c.mu.Unlock()
	sess := c.sessions[ch]
	if sess == nil {
		sess = &amqpSession{
			localChannel:  ch,
			remoteChannel: ch,
			linksByHandle: make(map[uint32]*amqpLink),
		}
		c.sessions[ch] = sess
	}
	return sess
}

func (c *connState) getSession(ch uint16) *amqpSession {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sessions[ch]
}

func (c *connState) getLink(ch uint16, handle uint32) (*amqpSession, *amqpLink) {
	c.mu.Lock()
	defer c.mu.Unlock()
	sess := c.sessions[ch]
	if sess == nil {
		return nil, nil
	}
	return sess, sess.linksByHandle[handle]
}

func (c *connState) dispatch(ctx context.Context, ch uint16, desc uint64, fields []any, payload []byte) error {
	switch desc {
	case DescOpen:
		frame, err := EncodeFrame(DescOpen, []any{
			c.srv.containerID,
			"localhost",
			UInt(protocol.AMQPDefaultMaxFrameSize),
			UShort(255),
			UInt(240000),
		}, 0, nil, protocol.AMQPFrameTypeAMQP)
		if err != nil {
			return err
		}
		return c.writeFrame(frame)

	case DescBegin:
		c.mu.Lock()
		c.sessions[ch] = &amqpSession{
			localChannel:  ch,
			remoteChannel: ch,
			linksByHandle: make(map[uint32]*amqpLink),
		}
		c.mu.Unlock()
		frame, err := EncodeFrame(DescBegin, []any{
			UShort(ch),
			UInt(0),
			UInt(1000),
			UInt(1000),
		}, ch, nil, protocol.AMQPFrameTypeAMQP)
		if err != nil {
			return err
		}
		return c.writeFrame(frame)

	case DescAttach:
		return c.handleAttach(ctx, ch, fields)

	case DescFlow:
		return c.handleFlow(ctx, ch, fields)

	case DescTransfer:
		return c.handleTransfer(ctx, ch, fields, payload)

	case DescDisposition:
		return nil

	case DescDetach:
		return c.handleDetach(ctx, ch, fields)

	case DescEnd:
		c.mu.Lock()
		sess := c.sessions[ch]
		var allLinks []*amqpLink
		var rxLinks []*amqpLink
		if sess != nil {
			for _, lnk := range sess.linksByHandle {
				allLinks = append(allLinks, lnk)
				if lnk.isReceiver && !lnk.isCBS && !lnk.isMgmt {
					rxLinks = append(rxLinks, lnk)
				}
			}
			delete(c.sessions, ch)
		}
		c.mu.Unlock()
		for _, lnk := range allLinks {
			lnk.evicted.Store(true)
			lnk.cancelFlow()
			lnk.resetPartialTransfer()
		}
		if c.srv.adapter != nil {
			for _, lnk := range rxLinks {
				c.srv.adapter.DetachReceiver(ctx, lnk.address, lnk.id)
			}
		}
		frame, err := EncodeFrame(DescEnd, []any{}, ch, nil, protocol.AMQPFrameTypeAMQP)
		if err != nil {
			return err
		}
		return c.writeFrame(frame)

	case DescClose:
		frame, err := EncodeFrame(DescClose, []any{}, 0, nil, protocol.AMQPFrameTypeAMQP)
		if err == nil {
			_ = c.writeFrame(frame)
		}
		return io.EOF

	default:
		return nil
	}
}

func (c *connState) handleAttach(ctx context.Context, ch uint16, fields []any) error {
	sess := c.getOrCreateSession(ch)

	name := ""
	if len(fields) > 0 {
		name = asString(fields[0])
	}
	var handle uint32
	if len(fields) > 1 {
		if h, ok := asUint64(fields[1]); ok {
			handle = uint32(h)
		}
	}
	clientIsReceiver := false
	if len(fields) > 2 {
		if b, ok := fields[2].(bool); ok {
			clientIsReceiver = b
		}
	}
	rcvSettle := uint8(0) // Event Hubs uses rcv-settle-mode=0 (first/settled)
	if len(fields) > 4 {
		if m, ok := asUint64(fields[4]); ok {
			rcvSettle = uint8(m)
		}
	}

	var srcAddr, dstAddr, selectorFilter string
	if len(fields) > 5 {
		if d, ok := fields[5].(Described); ok {
			if sl, ok := d.Value.([]any); ok && len(sl) > 0 {
				srcAddr = asString(sl[0])
				if len(sl) > 7 {
					if fmap, ok := sl[7].(map[string]any); ok {
						if sf, exists := fmap["apache.org:selector-filter:string"]; exists {
							if sd, ok := sf.(Described); ok {
								selectorFilter = asString(sd.Value)
							} else {
								selectorFilter = asString(sf)
							}
						}
					}
				}
			}
		}
	}
	if len(fields) > 6 {
		if d, ok := fields[6].(Described); ok {
			if tl, ok := d.Value.([]any); ok && len(tl) > 0 {
				dstAddr = asString(tl[0])
			}
		}
	}

	var epoch int64
	hasEpoch := false
	if len(fields) > 13 {
		if props, ok := fields[13].(map[string]any); ok {
			if rawEp, exists := props["com.microsoft:epoch"]; exists {
				if ep, ok := asInt64(rawEp); ok {
					epoch = ep
					hasEpoch = true
				}
			}
		}
	}

	addr := dstAddr
	if clientIsReceiver && srcAddr != "" {
		addr = srcAddr
	}
	if addr == "" {
		if srcAddr != "" {
			addr = srcAddr
		} else {
			addr = dstAddr
		}
	}

	lowerAddr := strings.ToLower(addr)
	isCBS := lowerAddr == protocol.AMQPCBSAddress
	isMgmt := lowerAddr == protocol.AMQPManagementAddress || strings.HasSuffix(lowerAddr, "/"+protocol.AMQPManagementAddress)
	mgmtEntity := ""
	if isMgmt && lowerAddr != protocol.AMQPManagementAddress {
		mgmtEntity = strings.TrimSuffix(addr, "/$management")
		mgmtEntity = strings.TrimSuffix(mgmtEntity, "/$MANAGEMENT")
	}

	lnk := &amqpLink{
		id:            uuid.NewString(),
		handle:        handle,
		name:          name,
		isReceiver:    clientIsReceiver,
		address:       addr,
		targetAddress: dstAddr,
		rcvSettleMode: rcvSettle,
		selector:      selectorFilter,
		epoch:         epoch,
		hasEpoch:      hasEpoch,
		isCBS:         isCBS,
		isMgmt:        isMgmt,
		mgmtEntity:    mgmtEntity,
	}

	lnk.sendMu.Lock()
	c.mu.Lock()
	prev := sess.linksByHandle[handle]
	sess.linksByHandle[handle] = lnk
	c.mu.Unlock()
	if prev != nil {
		prev.resetPartialTransfer()
	}

	var attachErr *errmap.AMQPError
	if !isCBS {
		authEntity := addr
		if isMgmt {
			authEntity = mgmtEntity
		}
		authCtx, _, authErr := c.authorizeEntity(ctx, "AMQP.Attach", authEntity)
		if authErr != nil {
			ae := errmap.ToAMQPError(authErr)
			attachErr = &ae
		} else if !isMgmt && addr != "" && c.srv.adapter != nil {
			if clientIsReceiver {
				evictFn := func(reason string) {
					c.evictLink(ch, lnk, errmap.ToAMQPError(&errmap.DomainError{
						Kind:    errmap.KindLinkStolen,
						Origin:  errmap.OriginBridgeValidation,
						Code:    errmap.AMQPConditionLinkStolen,
						Message: reason,
					}))
				}
				if err := c.srv.adapter.AttachReceiver(authCtx, addr, lnk.id, selectorFilter, epoch, hasEpoch, evictFn); err != nil {
					ae := errmap.ToAMQPError(err)
					attachErr = &ae
				}
			} else {
				if err := c.srv.adapter.AttachSender(authCtx, addr); err != nil {
					ae := errmap.ToAMQPError(err)
					attachErr = &ae
				}
			}
		}
	}

	if attachErr != nil {
		c.mu.Lock()
		if sess.linksByHandle[handle] == lnk {
			delete(sess.linksByHandle, handle)
		}
		c.mu.Unlock()
	}

	serverRole := !clientIsReceiver // server is sender when client is receiver
	respFields := []any{
		name,
		UInt(handle),
		serverRole,
		UByte(0),
		UByte(rcvSettle),
		Described{Descriptor: DescSource, Value: []any{srcAddr}},
		Described{Descriptor: DescTarget, Value: []any{dstAddr}},
		nil,
		nil,
		UInt(0),
	}
	attFrame, err := EncodeFrame(DescAttach, respFields, ch, nil, protocol.AMQPFrameTypeAMQP)
	if err != nil {
		lnk.sendMu.Unlock()
		return err
	}
	if err := c.writeFrame(attFrame); err != nil {
		lnk.sendMu.Unlock()
		return err
	}

	if attachErr != nil {
		lnk.evicted.Store(true)
		lnk.detached.Store(true)
		detFrame, _ := EncodeFrame(DescDetach, []any{
			UInt(handle),
			true,
			c.encodeAMQPError(*attachErr),
		}, ch, nil, protocol.AMQPFrameTypeAMQP)
		err := c.writeFrame(detFrame)
		lnk.sendMu.Unlock()
		return err
	}

	if !clientIsReceiver {
		flowFrame, err := EncodeFrame(DescFlow, []any{
			UInt(0),
			UInt(1000),
			UInt(0),
			UInt(1000),
			UInt(handle),
			UInt(0),
			UInt(100),
		}, ch, nil, protocol.AMQPFrameTypeAMQP)
		if err != nil {
			lnk.sendMu.Unlock()
			return err
		}
		err = c.writeFrame(flowFrame)
		lnk.sendMu.Unlock()
		return err
	}
	lnk.sendMu.Unlock()
	return nil
}

func (c *connState) handleFlow(ctx context.Context, ch uint16, fields []any) error {
	if len(fields) < 7 {
		return nil
	}
	hVal, ok := asUint64(fields[4])
	if !ok {
		return nil
	}
	sess, lnk := c.getLink(ch, uint32(hVal))
	if sess == nil || lnk == nil || !lnk.isReceiver {
		return nil
	}
	creditVal, ok := asUint64(fields[6])
	if !ok || creditVal == 0 {
		return nil
	}
	maxMsgs := int(creditVal)
	if maxMsgs > 100 {
		maxMsgs = 100
	}

	if lnk.isCBS || lnk.isMgmt || c.srv.adapter == nil {
		return nil
	}
	if lnk.evicted.Load() || lnk.detached.Load() {
		return nil
	}

	authCtx, _, authErr := c.authorizeEntity(ctx, "AMQP.Flow", lnk.address)
	if authErr != nil {
		return c.detachLinkWithError(ctx, ch, lnk.handle, errmap.ToAMQPError(authErr))
	}

	if lnk.evicted.Load() || lnk.detached.Load() {
		return nil
	}
	rxCtx, rxCancel := context.WithCancel(authCtx)
	lnk.setFlowCancel(rxCancel)
	if lnk.evicted.Load() || lnk.detached.Load() {
		rxCancel()
		lnk.clearFlowCancel()
		return nil
	}
	deliveries, err := c.srv.adapter.Receive(rxCtx, lnk.address, lnk.id, maxMsgs)
	lnk.clearFlowCancel()
	rxCancel()
	if err != nil {
		if lnk.evicted.Load() || lnk.detached.Load() {
			return nil
		}
		return c.detachLinkWithError(ctx, ch, lnk.handle, errmap.ToAMQPError(err))
	}

	for _, d := range deliveries {
		if lnk.evicted.Load() || lnk.detached.Load() {
			return nil
		}
		ann := map[Symbol]any{
			"x-opt-offset":          d.Offset,
			"x-opt-sequence-number": d.SequenceNumber,
			"x-opt-enqueued-time":   Timestamp(d.EnqueuedAt),
		}
		if d.PartitionKey != "" {
			ann["x-opt-partition-key"] = d.PartitionKey
		}

		sections := []Described{
			{
				Descriptor: DescHeader,
				Value:      []any{true, UByte(4)},
			},
			{
				Descriptor: DescMessageAnnotations,
				Value:      ann,
			},
			{
				Descriptor: DescProperties,
				Value: []any{
					nilIfEmpty(d.MessageID),
					nil,
					nil,
					nil,
					nil,
					nilIfEmpty(d.CorrelationID),
					nilIfEmpty(d.ContentType),
				},
			},
		}
		if len(d.AppProperties) > 0 {
			sections = append(sections, Described{
				Descriptor: DescApplicationProperties,
				Value:      d.AppProperties,
			})
		}
		sections = append(sections, Described{
			Descriptor: DescData,
			Value:      d.Body,
		})

		msgBytes, err := EncodeMessageSections(sections)
		if err != nil {
			continue
		}

		lnk.sendMu.Lock()
		if lnk.evicted.Load() || lnk.detached.Load() {
			lnk.sendMu.Unlock()
			return nil
		}
		delivID := sess.nextOutID.Add(1) - 1
		var tag [8]byte
		binary.BigEndian.PutUint64(tag[:], uint64(delivID))
		xferFields := []any{
			UInt(lnk.handle),
			UInt(delivID),
			tag[:],
			UInt(0), // message-format = 0
			true,    // settled = true (Event Hubs rcv-settle-mode=0)
		}
		frame, ferr := EncodeFrame(DescTransfer, xferFields, ch, msgBytes, protocol.AMQPFrameTypeAMQP)
		if ferr == nil {
			ferr = c.writeFrame(frame)
		}
		lnk.sendMu.Unlock()
		if ferr != nil {
			return ferr
		}
	}
	return nil
}

func nilIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func (c *connState) handleTransfer(ctx context.Context, ch uint16, fields []any, payload []byte) error {
	if len(fields) < 1 {
		return nil
	}
	hVal, ok := asUint64(fields[0])
	if !ok {
		return nil
	}
	sess, lnk := c.getLink(ch, uint32(hVal))
	if sess == nil || lnk == nil {
		return nil
	}
	var delivID uint32
	hasDelivID := false
	if len(fields) > 1 {
		if id, ok := asUint64(fields[1]); ok {
			delivID = uint32(id)
			hasDelivID = true
		}
	}
	msgFormat := uint32(0)
	if len(fields) > 3 {
		if mf, ok := asUint64(fields[3]); ok {
			msgFormat = uint32(mf)
		}
	}
	clientSettled := false
	if len(fields) > 4 {
		if s, ok := fields[4].(bool); ok {
			clientSettled = s
		}
	}
	more := false
	if len(fields) > 5 {
		if m, ok := fields[5].(bool); ok {
			more = m
		}
	}
	aborted := false
	if len(fields) > 9 {
		if a, ok := fields[9].(bool); ok {
			aborted = a
		}
	}
	if aborted || lnk.evicted.Load() || lnk.detached.Load() {
		lnk.resetPartialTransfer()
		return nil
	}
	if lnk.partialInProgress || more {
		if !lnk.partialInProgress {
			lnk.partialInProgress = true
			lnk.partialDelivID = delivID
			lnk.partialHasDelivID = hasDelivID
			lnk.partialMsgFormat = msgFormat
			lnk.partialSettled = clientSettled
			lnk.partialBuf.Reset()
		}
		if len(payload) > maxAMQPPayloadSize || lnk.partialBuf.Len()+len(payload) > maxAMQPPayloadSize {
			pDelivID := lnk.partialDelivID
			pHasDelivID := lnk.partialHasDelivID
			pSettled := lnk.partialSettled
			lnk.resetPartialTransfer()
			ae := errmap.ToAMQPError(&errmap.DomainError{
				Kind:    errmap.KindPayloadTooLarge,
				Code:    errmap.AMQPConditionMessageSizeExceeded,
				Message: fmt.Sprintf("AMQP multi-frame TRANSFER exceeds max payload size %d", maxAMQPPayloadSize),
			})
			if pHasDelivID && !pSettled {
				state := Described{
					Descriptor: DescRejected,
					Value:      []any{c.encodeAMQPError(ae)},
				}
				if disp, derr := EncodeFrame(DescDisposition, []any{
					true, UInt(pDelivID), UInt(pDelivID), true, state,
				}, ch, nil, protocol.AMQPFrameTypeAMQP); derr == nil {
					_ = c.writeFrame(disp)
				}
			}
			return c.detachLinkWithError(ctx, ch, lnk.handle, ae)
		}
		if len(payload) > 0 {
			lnk.partialBuf.Write(payload)
		}
		if more {
			return nil
		}
		delivID = lnk.partialDelivID
		hasDelivID = lnk.partialHasDelivID
		msgFormat = lnk.partialMsgFormat
		clientSettled = lnk.partialSettled
		assembled := make([]byte, lnk.partialBuf.Len())
		copy(assembled, lnk.partialBuf.Bytes())
		lnk.resetPartialTransfer()
		payload = assembled
	}

	if lnk.isCBS {
		return c.handleCBSTransfer(ctx, ch, sess, delivID, hasDelivID, payload)
	}
	if lnk.isMgmt {
		return c.handleMgmtTransfer(ctx, ch, sess, lnk, delivID, hasDelivID, payload)
	}

	authCtx, _, authErr := c.authorizeEntity(ctx, "AMQP.Transfer", lnk.address)
	if authErr != nil {
		ae := errmap.ToAMQPError(authErr)
		if hasDelivID && !clientSettled {
			state := Described{
				Descriptor: DescRejected,
				Value: []any{
					c.encodeAMQPError(ae),
				},
			}
			disp, derr := EncodeFrame(DescDisposition, []any{
				true, UInt(delivID), UInt(delivID), true, state,
			}, ch, nil, protocol.AMQPFrameTypeAMQP)
			if derr == nil {
				_ = c.writeFrame(disp)
			}
		}
		return c.detachLinkWithError(ctx, ch, lnk.handle, ae)
	}

	var err error
	if msgFormat == protocol.AMQPBatchMessageFormat {
		rawMsgs, derr := protocol.DecodeAMQPBatch(payload, c.srv.maxBatch)
		if derr != nil {
			if errors.Is(derr, protocol.ErrInvalidAMQPBatch) && len(payload) > c.srv.maxBatch {
				err = &errmap.DomainError{Kind: errmap.KindPayloadTooLarge, Code: errmap.AMQPConditionMessageSizeExceeded, Message: derr.Error()}
			} else {
				err = &errmap.DomainError{Kind: errmap.KindInvalidArgument, Message: derr.Error()}
			}
		} else {
			msgs := make([]InboundMessage, 0, len(rawMsgs))
			for _, rm := range rawMsgs {
				im, perr := parseAMQPMessage(rm)
				if perr != nil {
					err = perr
					break
				}
				msgs = append(msgs, im)
			}
			if err == nil && c.srv.adapter != nil {
				err = c.srv.adapter.PublishBatch(authCtx, lnk.address, msgs)
			}
		}
	} else {
		var im InboundMessage
		im, err = parseAMQPMessage(payload)
		if err == nil && c.srv.adapter != nil {
			err = c.srv.adapter.Publish(authCtx, lnk.address, im)
		}
	}

	if hasDelivID && !clientSettled {
		var state Described
		if err != nil {
			ae := errmap.ToAMQPError(err)
			state = Described{
				Descriptor: DescRejected,
				Value: []any{
					c.encodeAMQPError(ae),
				},
			}
		} else {
			state = Described{Descriptor: DescAccepted, Value: []any{}}
		}
		disp, derr := EncodeFrame(DescDisposition, []any{
			true,
			UInt(delivID),
			UInt(delivID),
			true,
			state,
		}, ch, nil, protocol.AMQPFrameTypeAMQP)
		if derr == nil {
			return c.writeFrame(disp)
		}
	}
	return nil
}

func (c *connState) handleCBSTransfer(ctx context.Context, ch uint16, sess *amqpSession, delivID uint32, hasDelivID bool, payload []byte) error {
	sections, err := DecodeMessageSections(payload)
	if err != nil {
		return err
	}
	var msgID, replyTo, op, tokType, audience, token string
	if props, ok := sections[DescProperties].([]any); ok {
		if len(props) > 0 {
			msgID = asString(props[0])
		}
		if len(props) > 2 {
			replyTo = asString(props[2])
		}
	}
	if app, ok := sections[DescApplicationProperties].(map[string]any); ok {
		op = asString(app["operation"])
		tokType = asString(app[protocol.AMQPCBSPropType])
		audience = asString(app[protocol.AMQPCBSPropName])
	}
	switch bv := sections[DescAmqpValue].(type) {
	case string:
		token = bv
	case []byte:
		token = string(bv)
	}
	if token == "" {
		if db, ok := sections[DescData].([]byte); ok {
			token = string(db)
		}
	}

	statusCode := int32(202)
	statusDesc := "Accepted"
	if op != "" && !strings.EqualFold(op, protocol.AMQPCBSOpPutToken) {
		statusCode = 400
		statusDesc = "Unsupported $cbs operation"
	} else if c.srv.adapter != nil {
		principal, verr := c.srv.adapter.VerifyCBS(ctx, tokType, audience, token)
		if verr != nil {
			c.revokeCBSAuth()
			statusCode = 401
			statusDesc = "Unauthorized"
		} else {
			c.grantCBSAuth(audience, principal)
		}
	} else if c.authMode != auth.AuthModeWorkloadPassthrough {
		c.revokeCBSAuth()
		statusCode = 401
		statusDesc = "Unauthorized"
	}

	if hasDelivID {
		disp, _ := EncodeFrame(DescDisposition, []any{
			true, UInt(delivID), UInt(delivID), true, Described{Descriptor: DescAccepted, Value: []any{}},
		}, ch, nil, protocol.AMQPFrameTypeAMQP)
		_ = c.writeFrame(disp)
	}

	if replyLnk := c.findReplyLink(sess, replyTo); replyLnk != nil {
		resp := protocol.AMQPCBSResponse{
			CorrelationID:     msgID,
			StatusCode:        statusCode,
			StatusDescription: statusDesc,
		}
		respBytes, err := EncodeMessageSections([]Described{
			{Descriptor: DescProperties, Value: []any{uuid.NewString(), nil, nil, nil, nil, msgID}},
			{Descriptor: DescApplicationProperties, Value: resp.ApplicationProperties()},
			{Descriptor: DescAmqpValue, Value: nil},
		})
		if err == nil {
			outID := sess.nextOutID.Add(1) - 1
			frame, err := EncodeFrame(DescTransfer, []any{
				UInt(replyLnk.handle), UInt(outID), []byte{byte(outID)}, UInt(0), true,
			}, ch, respBytes, protocol.AMQPFrameTypeAMQP)
			if err == nil {
				return c.writeFrame(frame)
			}
		}
	}
	return nil
}

func (c *connState) handleMgmtTransfer(ctx context.Context, ch uint16, sess *amqpSession, lnk *amqpLink, delivID uint32, hasDelivID bool, payload []byte) error {
	sections, err := DecodeMessageSections(payload)
	if err != nil {
		return err
	}
	var msgID, replyTo string
	if props, ok := sections[DescProperties].([]any); ok {
		if len(props) > 0 {
			msgID = asString(props[0])
		}
		if len(props) > 2 {
			replyTo = asString(props[2])
		}
	}
	app, _ := sections[DescApplicationProperties].(map[string]any)
	if app == nil {
		app = map[string]any{}
	}
	bodyMap, _ := sections[DescAmqpValue].(map[string]any)
	if bodyMap == nil {
		bodyMap = map[string]any{}
	}

	op := asString(app["operation"])
	if op == "" {
		op = asString(bodyMap["operation"])
	}
	entityType := asString(app["type"])
	if entityType == "" {
		entityType = asString(bodyMap["type"])
	}
	name := asString(app["name"])
	if name == "" {
		name = asString(bodyMap["name"])
	}
	if name == "" {
		name = lnk.mgmtEntity
	}
	partition := asString(app["partition"])
	if partition == "" {
		partition = asString(bodyMap["partition"])
	}

	var mresp ManagementResp
	authTarget := name
	if authTarget == "" {
		authTarget = lnk.mgmtEntity
	}
	authCtx, _, authErr := c.authorizeEntity(ctx, "AMQP.Management."+op, authTarget)
	if authErr != nil {
		mresp = ManagementResp{
			StatusCode:        401,
			StatusDescription: "Unauthorized",
			ErrorCondition:    errmap.AMQPConditionUnauthorizedAccess,
		}
	} else if c.srv.adapter != nil {
		mresp = c.srv.adapter.ExecuteManagement(authCtx, ManagementReq{
			Entity:        authTarget,
			Operation:     op,
			EntityType:    entityType,
			Name:          name,
			Partition:     partition,
			AppProperties: app,
			Body:          bodyMap,
		})
	} else {
		mresp = ManagementResp{StatusCode: 500, StatusDescription: "no adapter"}
	}

	if hasDelivID {
		disp, _ := EncodeFrame(DescDisposition, []any{
			true, UInt(delivID), UInt(delivID), true, Described{Descriptor: DescAccepted, Value: []any{}},
		}, ch, nil, protocol.AMQPFrameTypeAMQP)
		_ = c.writeFrame(disp)
	}

	if replyLnk := c.findReplyLink(sess, replyTo); replyLnk != nil {
		mgmt := protocol.AMQPManagementResponse{
			CorrelationID:     msgID,
			StatusCode:        mresp.StatusCode,
			StatusDescription: mresp.StatusDescription,
			ServiceBusCasing:  false, // CRITICAL: Event Hubs emits kebab-case status-code/status-description!
			Body:              mresp.Body,
		}
		appProps := mgmt.ApplicationProperties()
		if mresp.ErrorCondition != "" {
			appProps["error-condition"] = mresp.ErrorCondition
		}
		respBytes, err := EncodeMessageSections([]Described{
			{Descriptor: DescProperties, Value: []any{uuid.NewString(), nil, nil, nil, nil, msgID}},
			{Descriptor: DescApplicationProperties, Value: appProps},
			{Descriptor: DescAmqpValue, Value: mresp.Body},
		})
		if err == nil {
			outID := sess.nextOutID.Add(1) - 1
			frame, err := EncodeFrame(DescTransfer, []any{
				UInt(replyLnk.handle), UInt(outID), []byte{byte(outID)}, UInt(0), true,
			}, ch, respBytes, protocol.AMQPFrameTypeAMQP)
			if err == nil {
				return c.writeFrame(frame)
			}
		}
	}
	return nil
}

func (c *connState) findReplyLink(sess *amqpSession, replyTo string) *amqpLink {
	if sess == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, l := range sess.linksByHandle {
		if l.isReceiver && (replyTo == "" || l.address == replyTo || l.targetAddress == replyTo) {
			return l
		}
	}
	return nil
}

func (c *connState) handleDetach(ctx context.Context, ch uint16, fields []any) error {
	if len(fields) < 1 {
		return nil
	}
	hVal, ok := asUint64(fields[0])
	if !ok {
		return nil
	}
	handle := uint32(hVal)
	c.mu.Lock()
	var lnk *amqpLink
	if sess := c.sessions[ch]; sess != nil {
		lnk = sess.linksByHandle[handle]
		delete(sess.linksByHandle, handle)
	}
	c.mu.Unlock()

	if lnk == nil {
		return nil
	}
	lnk.evicted.Store(true)
	lnk.cancelFlow()
	lnk.resetPartialTransfer()

	var writeErr error
	lnk.sendMu.Lock()
	if lnk.detached.CompareAndSwap(false, true) {
		detFrame, err := EncodeFrame(DescDetach, []any{UInt(handle), true}, ch, nil, protocol.AMQPFrameTypeAMQP)
		if err != nil {
			writeErr = err
		} else {
			writeErr = c.writeFrame(detFrame)
		}
	}
	lnk.sendMu.Unlock()

	if lnk.isReceiver && !lnk.isCBS && !lnk.isMgmt && c.srv.adapter != nil {
		c.srv.adapter.DetachReceiver(ctx, lnk.address, lnk.id)
	}
	return writeErr
}

func parseAMQPMessage(payload []byte) (InboundMessage, error) {
	sections, err := DecodeMessageSections(payload)
	if err != nil {
		return InboundMessage{}, err
	}
	var im InboundMessage
	if ann, ok := sections[DescMessageAnnotations].(map[string]any); ok {
		im.PartitionKey = asString(ann["x-opt-partition-key"])
	}
	if props, ok := sections[DescProperties].([]any); ok {
		if len(props) > 0 {
			im.MessageID = asString(props[0])
		}
		if len(props) > 5 {
			im.CorrelationID = asString(props[5])
		}
		if len(props) > 6 {
			im.ContentType = asString(props[6])
		}
	}
	if app, ok := sections[DescApplicationProperties].(map[string]any); ok {
		im.AppProperties = app
	}
	if db, ok := sections[DescData].([]byte); ok {
		im.Body = db
	} else if av, exists := sections[DescAmqpValue]; exists {
		switch tv := av.(type) {
		case []byte:
			im.Body = tv
		case string:
			im.Body = []byte(tv)
		default:
			im.Body = []byte(fmt.Sprint(tv))
		}
	}
	return im, nil
}
