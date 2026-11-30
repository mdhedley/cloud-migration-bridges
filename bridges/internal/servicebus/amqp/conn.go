package amqp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/protocol"
)

// InboundMessage is an AMQP message decoded from a TRANSFER frame.
type InboundMessage struct {
	MessageID     string
	CorrelationID string
	Subject       string
	ContentType   string
	ReplyTo       string
	To            string
	SessionID     string
	Body          []byte
	AppProperties map[string]any
}

// Delivery is a PeekLock or ReceiveAndDelete delivery returned to an AMQP receiver link.
type Delivery struct {
	LockToken      string
	DotNetGUID     [16]byte
	SequenceNumber int64
	DeliveryCount  int
	MessageID      string
	CorrelationID  string
	Subject        string
	ContentType    string
	SessionID      string
	Body           []byte
	EnqueuedAt     time.Time
	LockedUntil    time.Time
	AppProperties  map[string]any
}

// ManagementResp mirrors Service Bus $management RPC output.
type ManagementResp struct {
	StatusCode        int32
	StatusDescription string
	ErrorCondition    string
	Body              map[string]any
}

// BridgeAdapter decouples the pure AMQP 1.0 protocol engine from ServiceBus Service.
type BridgeAdapter interface {
	AuthMode() auth.AuthMode
	VerifyCBS(ctx context.Context, tokenType, audience, token string) (*auth.CallerPrincipal, error)
	AuditAMQPDeny(ctx context.Context, op, entity, reason, code string)
	CheckEntity(ctx context.Context, entity string, isReceiver bool) error
	Publish(ctx context.Context, entity string, msg InboundMessage) error
	PublishBatch(ctx context.Context, entity string, msgs []InboundMessage) error
	ReceivePeekLock(ctx context.Context, entity string, max int, sessionID string, linkID string) ([]Delivery, error)
	ReceiveAndDelete(ctx context.Context, entity string, max int, sessionID string) ([]Delivery, error)
	Complete(ctx context.Context, lockToken string) error
	Abandon(ctx context.Context, lockToken string) error
	DeadLetter(ctx context.Context, entity, lockToken, reason, desc string) error
	ReleaseLinkLocks(ctx context.Context, linkID string)
	AcquireSessionLock(ctx context.Context, entity, sessionID, owner string) error
	ReleaseSessionLock(ctx context.Context, entity, sessionID, owner string)
	ExecuteManagement(ctx context.Context, entity, op string, body map[string]any, owner string) ManagementResp
}

// Server serves AMQP 1.0 connections (raw TCP and AMQPWSB10 WebSockets).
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

// NewServer constructs an AMQP 1.0 Server backed by adapter.
func NewServer(adapter BridgeAdapter, maxBatchBytes int) *Server {
	if maxBatchBytes <= 0 {
		maxBatchBytes = protocol.AMQPDefaultMaxBatchBytes
	}
	return &Server{
		adapter:     adapter,
		containerID: "gcp-bridge-servicebus-" + uuid.NewString()[:8],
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
	id             string
	handle         uint32
	name           string
	isReceiver     bool // client is receiver (server sends TRANSFERs)
	address        string
	targetAddress  string
	sndSettleMode  uint8
	rcvSettleMode  uint8
	credit         uint32
	deliveryCount  uint32
	sessionID      string
	hasSessionLock bool
	isCBS          bool
	isMgmt         bool
	mgmtEntity     string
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

	hdr, err := protocol.NegotiateAMQPProtocolHeader(conn, protocol.AMQPHeaderBare, protocol.AMQPHeaderBare, protocol.AMQPHeaderSASL)
	if err != nil {
		return err
	}

	if hdr == protocol.AMQPHeaderSASL {
		if err := s.handleSASL(conn); err != nil {
			return err
		}
		// Per AMQP 1.0 Part 2 §2.2 / Part 5 §5.1, after SASL_OUTCOME both peers
		// transition to the bare AMQP 1.0 header. Exchange headers concurrently so
		// neither read-first clients (rhea/pyamqp) nor wait-for-server clients
		// (qpid-proton-j/go-amqp) deadlock.
		writeErrCh := make(chan error, 1)
		go func() {
			writeErrCh <- protocol.WriteAMQPProtocolHeader(conn, protocol.AMQPHeaderBare)
		}()
		gotHdr, rerr := protocol.ReadAMQPProtocolHeader(conn)
		if rerr != nil {
			_ = conn.Close()
			<-writeErrCh
			return rerr
		}
		if werr := <-writeErrCh; werr != nil {
			return werr
		}
		if gotHdr != protocol.AMQPHeaderBare {
			return fmt.Errorf("%w: unsupported header id=%d version=%d.%d.%d",
				protocol.ErrInvalidAMQPProtocolHeader, gotHdr[4], gotHdr[5], gotHdr[6], gotHdr[7])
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
		deliveries:   make(map[uint32]trackedDelivery),
		ownerID:      "amqp-" + uuid.NewString()[:8],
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
	// Send sasl-mechanisms (0x40)
	mechFrame, err := EncodeFrame(DescSASLMechanisms, []any{
		[]Symbol{"ANONYMOUS", "PLAIN", "MSSBCBS"},
	}, 0, nil, protocol.AMQPFrameTypeSASL)
	if err != nil {
		return err
	}
	if _, err := conn.Write(mechFrame); err != nil {
		return err
	}

	// Read sasl-init (0x41)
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

	// Send sasl-outcome (0x44, code=0 ok)
	outFrame, err := EncodeFrame(DescSASLOutcome, []any{
		UByte(0),
	}, 0, nil, protocol.AMQPFrameTypeSASL)
	if err != nil {
		return err
	}
	_, err = conn.Write(outFrame)
	return err
}

type trackedDelivery struct {
	lockToken string
	entity    string
}

type connState struct {
	srv              *Server
	conn             net.Conn
	writeMu          sync.Mutex
	sessions         map[uint16]*amqpSession
	deliveries       map[uint32]trackedDelivery
	ownerID          string
	delivMu          sync.Mutex
	authMode         auth.AuthMode
	cbsMu            sync.RWMutex
	cbsAuthenticated bool
	cbsPrincipal     *auth.CallerPrincipal
	cbsAudiences     map[string]*auth.CallerPrincipal
}

func stripAMQPSchemeAuthority(raw string) string {
	s := strings.TrimSpace(raw)
	if idx := strings.Index(s, "://"); idx > 0 {
		scheme := strings.ToLower(s[:idx])
		if scheme == "amqps" || scheme == "amqp" || scheme == "sb" || scheme == "https" || scheme == "http" {
			if u, err := url.Parse(s); err == nil {
				s = u.Path
			} else {
				rest := s[idx+3:]
				if slash := strings.IndexByte(rest, '/'); slash >= 0 {
					s = rest[slash:]
				} else {
					s = ""
				}
			}
		}
	}
	return strings.Trim(s, "/")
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
	s = strings.TrimSuffix(s, "/$deadletterqueue")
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

func (c *connState) detachLinkWithError(ctx context.Context, ch uint16, sess *amqpSession, handle uint32, ae errmap.AMQPError) error {
	if sess != nil {
		if lnk := sess.linksByHandle[handle]; lnk != nil {
			if c.srv.adapter != nil {
				c.srv.adapter.ReleaseLinkLocks(ctx, lnk.id)
				if lnk.hasSessionLock && lnk.sessionID != "" {
					c.srv.adapter.ReleaseSessionLock(ctx, lnk.address, lnk.sessionID, c.ownerID)
				}
			}
			delete(sess.linksByHandle, handle)
		}
	}
	detFrame, err := EncodeFrame(DescDetach, []any{
		UInt(handle),
		true,
		c.encodeAMQPError(ae),
	}, ch, nil, protocol.AMQPFrameTypeAMQP)
	if err != nil {
		return err
	}
	return c.writeFrame(detFrame)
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
	for _, sess := range c.sessions {
		for _, lnk := range sess.linksByHandle {
			if c.srv.adapter != nil {
				c.srv.adapter.ReleaseLinkLocks(ctx, lnk.id)
				if lnk.hasSessionLock && lnk.sessionID != "" {
					c.srv.adapter.ReleaseSessionLock(ctx, lnk.address, lnk.sessionID, c.ownerID)
				}
			}
		}
	}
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
		sess := &amqpSession{
			localChannel:  ch,
			remoteChannel: ch,
			linksByHandle: make(map[uint32]*amqpLink),
		}
		c.sessions[ch] = sess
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
		return c.handleDisposition(ctx, ch, fields)

	case DescDetach:
		return c.handleDetach(ctx, ch, fields)

	case DescEnd:
		delete(c.sessions, ch)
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
	sess := c.sessions[ch]
	if sess == nil {
		sess = &amqpSession{localChannel: ch, remoteChannel: ch, linksByHandle: make(map[uint32]*amqpLink)}
		c.sessions[ch] = sess
	}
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
	sndSettle := uint8(0) // unsettled default when omitted
	if len(fields) > 3 {
		if m, ok := asUint64(fields[3]); ok && m <= 2 {
			sndSettle = uint8(m)
		}
	}
	rcvSettle := uint8(1) // PeekLock default
	if len(fields) > 4 {
		if m, ok := asUint64(fields[4]); ok && m <= 1 {
			rcvSettle = uint8(m)
		}
	}

	var srcAddr, dstAddr, sessionFilter string
	if len(fields) > 5 {
		if d, ok := fields[5].(Described); ok {
			if sl, ok := d.Value.([]any); ok && len(sl) > 0 {
				srcAddr = asString(sl[0])
				if len(sl) > 7 {
					if fmap, ok := sl[7].(map[string]any); ok {
						if sf, exists := fmap["com.microsoft:session-filter"]; exists {
							sessionFilter = fmt.Sprint(sf)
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

	normAddr := stripAMQPSchemeAuthority(addr)
	lowerAddr := strings.ToLower(normAddr)
	isCBS := lowerAddr == protocol.AMQPCBSAddress
	isMgmt := lowerAddr == protocol.AMQPManagementAddress || strings.HasSuffix(lowerAddr, "/"+protocol.AMQPManagementAddress)
	mgmtEntity := ""
	if isMgmt && lowerAddr != protocol.AMQPManagementAddress {
		mgmtEntity = strings.TrimSuffix(normAddr, "/$management")
		mgmtEntity = strings.TrimSuffix(mgmtEntity, "/$MANAGEMENT")
	}

	lnk := &amqpLink{
		id:            uuid.NewString(),
		handle:        handle,
		name:          name,
		isReceiver:    clientIsReceiver,
		address:       addr,
		targetAddress: dstAddr,
		sndSettleMode: sndSettle,
		rcvSettleMode: rcvSettle,
		sessionID:     sessionFilter,
		isCBS:         isCBS,
		isMgmt:        isMgmt,
		mgmtEntity:    mgmtEntity,
	}
	sess.linksByHandle[handle] = lnk

	// Enforce $cbs authentication before validating entity or opening $management link.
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
			if err := c.srv.adapter.CheckEntity(authCtx, addr, clientIsReceiver); err != nil {
				ae := errmap.ToAMQPError(err)
				attachErr = &ae
			} else if clientIsReceiver && sessionFilter != "" {
				if err := c.srv.adapter.AcquireSessionLock(authCtx, addr, sessionFilter, c.ownerID); err != nil {
					ae := errmap.ToAMQPError(err)
					attachErr = &ae
				} else {
					lnk.hasSessionLock = true
				}
			}
		}
	}

	if attachErr != nil {
		delete(sess.linksByHandle, handle)
	}

	maxMsgSize := uint64(protocol.AMQPDefaultMaxBatchBytes)
	if c.srv != nil && c.srv.maxBatch > 0 {
		maxMsgSize = uint64(c.srv.maxBatch)
	}
	serverRole := !clientIsReceiver // server is sender when client is receiver
	respFields := []any{
		name,
		UInt(handle),
		serverRole,
		UByte(sndSettle),
		UByte(rcvSettle),
		Described{Descriptor: DescSource, Value: []any{srcAddr}},
		Described{Descriptor: DescTarget, Value: []any{dstAddr}},
		nil,
		nil,
		UInt(0),           // initial-delivery-count
		ULong(maxMsgSize), // max-message-size
	}
	attFrame, err := EncodeFrame(DescAttach, respFields, ch, nil, protocol.AMQPFrameTypeAMQP)
	if err != nil {
		return err
	}
	if err := c.writeFrame(attFrame); err != nil {
		return err
	}

	if attachErr != nil {
		detFrame, _ := EncodeFrame(DescDetach, []any{
			UInt(handle),
			true,
			c.encodeAMQPError(*attachErr),
		}, ch, nil, protocol.AMQPFrameTypeAMQP)
		return c.writeFrame(detFrame)
	}

	// If client is a sender, grant link credit via FLOW.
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
			return err
		}
		return c.writeFrame(flowFrame)
	}
	return nil
}

func (c *connState) handleFlow(ctx context.Context, ch uint16, fields []any) error {
	sess := c.sessions[ch]
	if sess == nil || len(fields) < 7 {
		return nil
	}
	hVal, ok := asUint64(fields[4])
	if !ok {
		return nil
	}
	lnk := sess.linksByHandle[uint32(hVal)]
	if lnk == nil || !lnk.isReceiver {
		return nil
	}
	creditVal, ok := asUint64(fields[6])
	if !ok || creditVal == 0 {
		return nil
	}
	maxMsgs := int(creditVal)
	if maxMsgs > 32 {
		maxMsgs = 32
	}

	if lnk.isCBS || lnk.isMgmt || c.srv.adapter == nil {
		return nil
	}

	authCtx, _, authErr := c.authorizeEntity(ctx, "AMQP.Flow", lnk.address)
	if authErr != nil {
		return c.detachLinkWithError(ctx, ch, sess, lnk.handle, errmap.ToAMQPError(authErr))
	}

	preSettled := lnk.rcvSettleMode == 0 || lnk.sndSettleMode == 1
	var deliveries []Delivery
	var err error
	if preSettled {
		deliveries, err = c.srv.adapter.ReceiveAndDelete(authCtx, lnk.address, maxMsgs, lnk.sessionID)
	} else {
		deliveries, err = c.srv.adapter.ReceivePeekLock(authCtx, lnk.address, maxMsgs, lnk.sessionID, lnk.id)
	}
	if err != nil {
		return c.detachLinkWithError(ctx, ch, sess, lnk.handle, errmap.ToAMQPError(err))
	}

	for _, d := range deliveries {
		delivID := sess.nextOutID.Add(1) - 1
		settled := preSettled
		if !settled {
			c.delivMu.Lock()
			c.deliveries[delivID] = trackedDelivery{
				lockToken: d.LockToken,
				entity:    lnk.address,
			}
			c.delivMu.Unlock()
		}

		// Encode AMQP message sections (Header 0x70, MessageAnnotations 0x72, Properties 0x73, ApplicationProperties 0x74, Data 0x75)
		delivCount := uint32(0)
		if d.DeliveryCount > 1 {
			delivCount = uint32(d.DeliveryCount - 1)
		}
		sections := []Described{
			{
				Descriptor: DescHeader,
				Value:      []any{true, UByte(4), nil, nil, UInt(delivCount)},
			},
			{
				Descriptor: DescMessageAnnotations,
				Value: map[Symbol]any{
					"x-opt-sequence-number": d.SequenceNumber,
					"x-opt-enqueued-time":   Timestamp(d.EnqueuedAt),
					"x-opt-locked-until":    Timestamp(d.LockedUntil),
				},
			},
			{
				Descriptor: DescProperties,
				Value: []any{
					stringOrNil(d.MessageID),     // 0: message-id
					nil,                          // 1: user-id
					d.ToNil(),                    // 2: to
					stringOrNil(d.Subject),       // 3: subject
					nil,                          // 4: reply-to
					stringOrNil(d.CorrelationID), // 5: correlation-id
					symbolOrNil(d.ContentType),   // 6: content-type (AMQP symbol or nil)
					nil,                          // 7: content-encoding (AMQP symbol or nil)
					nil,                          // 8: absolute-expiry-time
					nil,                          // 9: creation-time
					stringOrNil(d.SessionID),     // 10: group-id
					nil,                          // 11: group-sequence
					nil,                          // 12: reply-to-group-id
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

		xferFields := []any{
			UInt(lnk.handle),
			UInt(delivID),
			d.DotNetGUID[:], // CRITICAL: 16-byte mixed-endian .NET Guid bytes!
			UInt(0),         // message-format = 0
			settled,
		}
		frame, err := EncodeFrame(DescTransfer, xferFields, ch, msgBytes, protocol.AMQPFrameTypeAMQP)
		if err != nil {
			return err
		}
		if err := c.writeFrame(frame); err != nil {
			return err
		}
	}
	return nil
}

func (d Delivery) ToNil() any {
	return nil
}

func stringOrNil(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func symbolOrNil(s string) any {
	if s == "" {
		return nil
	}
	return Symbol(s)
}

func (c *connState) handleTransfer(ctx context.Context, ch uint16, fields []any, payload []byte) error {
	sess := c.sessions[ch]
	if sess == nil || len(fields) < 1 {
		return nil
	}
	hVal, ok := asUint64(fields[0])
	if !ok {
		return nil
	}
	lnk := sess.linksByHandle[uint32(hVal)]
	if lnk == nil {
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

	// 1. $cbs Claims-Based Security link
	if lnk.isCBS {
		return c.handleCBSTransfer(ctx, ch, sess, lnk, delivID, hasDelivID, payload)
	}

	// 2. $management RPC link
	if lnk.isMgmt {
		return c.handleMgmtTransfer(ctx, ch, sess, lnk, delivID, hasDelivID, payload)
	}

	// 3. Entity sender (batched 0x80013700 or single AMQP message)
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
		return c.detachLinkWithError(ctx, ch, sess, lnk.handle, ae)
	}

	var err error
	if msgFormat == protocol.AMQPBatchMessageFormat {
		rawMsgs, derr := protocol.DecodeAMQPBatch(payload, c.srv.maxBatch)
		if derr != nil {
			err = &errmap.DomainError{Kind: errmap.KindInvalidArgument, Message: derr.Error()}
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

func (c *connState) handleCBSTransfer(ctx context.Context, ch uint16, sess *amqpSession, lnk *amqpLink, delivID uint32, hasDelivID bool, payload []byte) error {
	sections, err := DecodeMessageSections(payload)
	if err != nil {
		return err
	}
	var rawMsgID any
	var msgID, replyTo, op, tokType, audience, token string
	if props, ok := sections[DescProperties].([]any); ok {
		if len(props) > 0 {
			rawMsgID = props[0]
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
	case Symbol:
		token = string(bv)
	case []byte:
		token = string(bv)
	}
	if token == "" {
		switch db := sections[DescData].(type) {
		case []byte:
			token = string(db)
		case string:
			token = db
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
		corrID := correlationIDForResponse(rawMsgID, msgID)
		respBytes, err := EncodeMessageSections([]Described{
			{Descriptor: DescProperties, Value: []any{uuid.NewString(), nil, nil, nil, nil, corrID}},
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
	var rawMsgID any
	var msgID, replyTo, op string
	if props, ok := sections[DescProperties].([]any); ok {
		if len(props) > 0 {
			rawMsgID = props[0]
			msgID = asString(props[0])
		}
		if len(props) > 2 {
			replyTo = asString(props[2])
		}
	}
	if app, ok := sections[DescApplicationProperties].(map[string]any); ok {
		op = asString(app["operation"])
	}
	bodyMap, _ := sections[DescAmqpValue].(map[string]any)
	if bodyMap == nil {
		bodyMap = map[string]any{}
	}

	var mresp ManagementResp
	authCtx, _, authErr := c.authorizeEntity(ctx, "AMQP.Management."+op, lnk.mgmtEntity)
	if authErr != nil {
		mresp = ManagementResp{
			StatusCode:        401,
			StatusDescription: "Unauthorized",
			ErrorCondition:    errmap.AMQPConditionUnauthorizedAccess,
		}
	} else if c.srv.adapter != nil {
		mresp = c.srv.adapter.ExecuteManagement(authCtx, lnk.mgmtEntity, op, bodyMap, c.ownerID)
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
			ServiceBusCasing:  true,
			Body:              mresp.Body,
		}
		appProps := mgmt.ApplicationProperties()
		if mresp.ErrorCondition != "" {
			appProps["errorCondition"] = mresp.ErrorCondition
		}
		corrID := correlationIDForResponse(rawMsgID, msgID)
		respBytes, err := EncodeMessageSections([]Described{
			{Descriptor: DescProperties, Value: []any{uuid.NewString(), nil, nil, nil, nil, corrID}},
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
	for _, l := range sess.linksByHandle {
		if l.isReceiver && (replyTo == "" || l.address == replyTo || l.targetAddress == replyTo) {
			return l
		}
	}
	return nil
}

func correlationIDForResponse(rawMsgID any, fallback string) any {
	switch rawMsgID.(type) {
	case string, Symbol, UUID, []byte, uint64, uint32, int64, int32:
		return rawMsgID
	default:
		return fallback
	}
}

func (c *connState) handleDisposition(ctx context.Context, ch uint16, fields []any) error {
	if len(fields) < 2 {
		return nil
	}
	clientRole, _ := fields[0].(bool)
	first, ok := asUint64(fields[1])
	if !ok || first > math.MaxUint32 {
		return nil
	}
	last := first
	if len(fields) > 2 {
		if l, ok := asUint64(fields[2]); ok {
			last = l
		}
	}
	if last < first || last > math.MaxUint32 {
		return nil
	}
	settled := false
	if len(fields) > 3 {
		if s, ok := fields[3].(bool); ok {
			settled = s
		}
	}
	var stateDesc uint64
	var reason, desc string
	var clientState any
	if len(fields) > 4 {
		clientState = fields[4]
		if d, ok := fields[4].(Described); ok {
			stateDesc, _ = asUint64(d.Descriptor)
			if stateDesc == DescRejected {
				if rl, ok := d.Value.([]any); ok && len(rl) > 0 {
					if ed, ok := rl[0].(Described); ok {
						if el, ok := ed.Value.([]any); ok {
							if len(el) > 0 {
								reason = asString(el[0])
							}
							if len(el) > 1 {
								desc = asString(el[1])
							}
						}
					}
				}
			}
		}
	}

	var firstErr error
	if c.srv.adapter != nil {
		processID := func(id uint32) {
			c.delivMu.Lock()
			td, exists := c.deliveries[id]
			if exists {
				delete(c.deliveries, id)
			}
			c.delivMu.Unlock()
			if !exists {
				return
			}
			authCtx, _, authErr := c.authorizeEntity(ctx, "AMQP.Disposition", td.entity)
			if authErr != nil {
				if firstErr == nil {
					firstErr = authErr
				}
				return
			}
			var opErr error
			switch stateDesc {
			case DescAccepted:
				opErr = c.srv.adapter.Complete(authCtx, td.lockToken)
			case DescRejected:
				opErr = c.srv.adapter.DeadLetter(authCtx, td.entity, td.lockToken, reason, desc)
			case DescModified, DescReleased:
				opErr = c.srv.adapter.Abandon(authCtx, td.lockToken)
			}
			if opErr != nil && firstErr == nil {
				firstErr = opErr
			}
		}

		if last-first <= 4096 {
			for id64 := first; id64 <= last; id64++ {
				processID(uint32(id64))
			}
		} else {
			c.delivMu.Lock()
			var ids []uint32
			for id := range c.deliveries {
				if uint64(id) >= first && uint64(id) <= last {
					ids = append(ids, id)
				}
			}
			c.delivMu.Unlock()
			for _, id := range ids {
				processID(id)
			}
		}
	}

	// Per AMQP 1.0 rcv-settle-mode=second (1), when the receiver sends an unsettled
	// DISPOSITION (settled=false), the sender must settle and echo back DISPOSITION(settled=true).
	if !settled {
		echoState := clientState
		if firstErr != nil {
			ae := errmap.ToAMQPError(firstErr)
			echoState = Described{
				Descriptor: DescRejected,
				Value: []any{
					c.encodeAMQPError(ae),
				},
			}
		} else if echoState == nil {
			echoState = Described{Descriptor: DescAccepted, Value: []any{}}
		}
		disp, derr := EncodeFrame(DescDisposition, []any{
			!clientRole,
			UInt(uint32(first)),
			UInt(uint32(last)),
			true,
			echoState,
		}, ch, nil, protocol.AMQPFrameTypeAMQP)
		if derr != nil {
			return derr
		}
		return c.writeFrame(disp)
	}
	return nil
}

func (c *connState) handleDetach(ctx context.Context, ch uint16, fields []any) error {
	sess := c.sessions[ch]
	if sess == nil || len(fields) < 1 {
		return nil
	}
	hVal, ok := asUint64(fields[0])
	if !ok {
		return nil
	}
	handle := uint32(hVal)
	if lnk := sess.linksByHandle[handle]; lnk != nil {
		if c.srv.adapter != nil {
			c.srv.adapter.ReleaseLinkLocks(ctx, lnk.id)
			if lnk.hasSessionLock && lnk.sessionID != "" {
				c.srv.adapter.ReleaseSessionLock(ctx, lnk.address, lnk.sessionID, c.ownerID)
			}
		}
		delete(sess.linksByHandle, handle)
	}
	detFrame, err := EncodeFrame(DescDetach, []any{UInt(handle), true}, ch, nil, protocol.AMQPFrameTypeAMQP)
	if err != nil {
		return err
	}
	return c.writeFrame(detFrame)
}

func parseAMQPMessage(payload []byte) (InboundMessage, error) {
	sections, err := DecodeMessageSections(payload)
	if err != nil {
		return InboundMessage{}, err
	}
	var im InboundMessage
	if props, ok := sections[DescProperties].([]any); ok {
		if len(props) > 0 {
			im.MessageID = asString(props[0])
		}
		if len(props) > 2 {
			im.To = asString(props[2])
		}
		if len(props) > 3 {
			im.Subject = asString(props[3])
		}
		if len(props) > 4 {
			im.ReplyTo = asString(props[4])
		}
		if len(props) > 5 {
			im.CorrelationID = asString(props[5])
		}
		if len(props) > 6 {
			im.ContentType = asString(props[6])
		}
		if len(props) > 10 {
			im.SessionID = asString(props[10])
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
