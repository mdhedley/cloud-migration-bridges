package serverlessshims

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

var (
	ErrInitFailed = errors.New("lambda runtime init error reported")
	ErrNotReady   = errors.New("lambda runtime worker not yet initialized")
)

// Invocation represents a single translated request waiting for or executing in a Lambda RIC.
type Invocation struct {
	RequestID   string
	EventJSON   []byte
	DeadlineMs  int64
	FunctionARN string
	XRayTraceID string
	IsAsync     bool

	resultCh chan InvocationResult
}

// InvocationResult carries the response or error posted back to :9001.
type InvocationResult struct {
	Payload      []byte
	IsError      bool
	ErrorType    string
	ResponseMode string
}

type extensionState struct {
	id     string
	name   string
	events map[string]bool
	ch     chan extensionEvent
}

type extensionEvent struct {
	EventType          string            `json:"eventType"`
	DeadlineMs         int64             `json:"deadlineMs,omitempty"`
	RequestID          string            `json:"requestId,omitempty"`
	InvokedFunctionArn string            `json:"invokedFunctionArn,omitempty"`
	Tracing            *extensionTracing `json:"tracing,omitempty"`
	ShutdownReason     string            `json:"shutdownReason,omitempty"`
}

type extensionTracing struct {
	Type  string `json:"type"`
	Value string `json:"value"`
}

// TelemetrySubscription records a Lambda Telemetry API subscriber on :9001.
type TelemetrySubscription struct {
	ExtensionID   string
	SchemaVersion string
	Types         []string
	Destination   map[string]any
}

// Dispatcher coordinates :8080 ingress invocations with :9001 Lambda Runtime/Extensions/Telemetry APIs.
type Dispatcher struct {
	cfg          Config
	sem          chan struct{}
	pendingQueue chan *Invocation

	mu            sync.Mutex
	active        map[string]*Invocation
	extensions    map[string]*extensionState
	telemetrySubs []TelemetrySubscription
	initErrDetail string

	initFailed atomic.Bool
	ready      atomic.Bool
	firstPoll  atomic.Bool
	closed     atomic.Bool
	closeOnce  sync.Once
	closeCh    chan struct{}
}

// NewDispatcher constructs a Dispatcher enforcing cfg.MaxConcurrency (default 1).
func NewDispatcher(cfg Config, readyImmediately bool) *Dispatcher {
	maxConc := cfg.MaxConcurrency
	if maxConc < 1 {
		maxConc = 1
	}
	d := &Dispatcher{
		cfg:          cfg,
		sem:          make(chan struct{}, maxConc),
		pendingQueue: make(chan *Invocation),
		active:       make(map[string]*Invocation),
		extensions:   make(map[string]*extensionState),
		closeCh:      make(chan struct{}),
	}
	d.ready.Store(readyImmediately)
	return d
}

// ReadinessCheck implements telemetry.ReadinessCheckFunc for /healthz/ready and /_shim/readyz.
func (d *Dispatcher) ReadinessCheck(context.Context) error {
	if d.initFailed.Load() {
		return ErrInitFailed
	}
	if !d.ready.Load() {
		return ErrNotReady
	}
	return nil
}

// SetReady explicitly sets readiness state (used by supervisor mode).
func (d *Dispatcher) SetReady(ready bool) {
	d.ready.Store(ready)
}

// SetInitFailed marks the runtime as fatally failed during init.
func (d *Dispatcher) SetInitFailed(detail string) {
	d.mu.Lock()
	d.initErrDetail = detail
	d.mu.Unlock()
	d.initFailed.Store(true)
	d.ready.Store(false)
}

// BroadcastShutdown sends a SHUTDOWN event to all extensions subscribed to SHUTDOWN.
func (d *Dispatcher) BroadcastShutdown(reason string) {
	if reason == "" {
		reason = "spindown"
	}
	ev := extensionEvent{
		EventType:      "SHUTDOWN",
		DeadlineMs:     time.Now().Add(2 * time.Second).UnixMilli(),
		ShutdownReason: reason,
	}
	d.mu.Lock()
	exts := make([]*extensionState, 0, len(d.extensions))
	for _, ext := range d.extensions {
		if ext.events["SHUTDOWN"] {
			exts = append(exts, ext)
		}
	}
	d.mu.Unlock()

	for _, ext := range exts {
		select {
		case ext.ch <- ev:
		default:
		}
	}
}

// Close cancels waiting pollers and marks the dispatcher closed.
func (d *Dispatcher) Close() {
	d.closeOnce.Do(func() {
		d.closed.Store(true)
		close(d.closeCh)
	})
}

// Invoke serializes on the concurrency semaphore, dispatches inv to a :9001 RIC poller,
// and waits for /response, /error, or ctx deadline expiration.
func (d *Dispatcher) Invoke(ctx context.Context, inv *Invocation) (InvocationResult, error) {
	if d.closed.Load() {
		return InvocationResult{}, context.Canceled
	}
	if inv.resultCh == nil {
		inv.resultCh = make(chan InvocationResult, 1)
	}

	// Acquire concurrency slot (concurrency=1 by default).
	select {
	case d.sem <- struct{}{}:
	case <-ctx.Done():
		return InvocationResult{}, ctx.Err()
	case <-d.closeCh:
		return InvocationResult{}, context.Canceled
	}
	defer func() { <-d.sem }()

	// Register in active map before queueing so a fast /response cannot race.
	d.mu.Lock()
	d.active[inv.RequestID] = inv
	d.mu.Unlock()

	cleanup := func() {
		d.mu.Lock()
		delete(d.active, inv.RequestID)
		d.mu.Unlock()
	}

	// Deliver invocation to a waiting /invocation/next poller.
	select {
	case d.pendingQueue <- inv:
	case <-ctx.Done():
		cleanup()
		return InvocationResult{}, ctx.Err()
	case <-d.closeCh:
		cleanup()
		return InvocationResult{}, context.Canceled
	}

	// Wait for /response, /error, or deadline expiration.
	select {
	case res := <-inv.resultCh:
		cleanup()
		return res, nil
	case <-ctx.Done():
		cleanup()
		return InvocationResult{}, ctx.Err()
	case <-d.closeCh:
		cleanup()
		return InvocationResult{}, context.Canceled
	}
}

func (d *Dispatcher) notifyInvokeExtensions(inv *Invocation) {
	ev := extensionEvent{
		EventType:          "INVOKE",
		DeadlineMs:         inv.DeadlineMs,
		RequestID:          inv.RequestID,
		InvokedFunctionArn: inv.FunctionARN,
		Tracing: &extensionTracing{
			Type:  "X-Amzn-Trace-Id",
			Value: inv.XRayTraceID,
		},
	}

	d.mu.Lock()
	exts := make([]*extensionState, 0, len(d.extensions))
	for _, ext := range d.extensions {
		if ext.events["INVOKE"] {
			exts = append(exts, ext)
		}
	}
	d.mu.Unlock()

	for _, ext := range exts {
		select {
		case ext.ch <- ev:
		default:
		}
	}
}

// RuntimeServer serves the internal loopback AWS Lambda Runtime, Extensions, and Telemetry APIs.
type RuntimeServer struct {
	cfg        Config
	dispatcher *Dispatcher
	httpServer *http.Server

	mu         sync.Mutex
	listenAddr string
}

// NewRuntimeServer constructs a RuntimeServer bound to cfg.RuntimeListenAddr.
func NewRuntimeServer(cfg Config, dispatcher *Dispatcher) *RuntimeServer {
	rs := &RuntimeServer{
		cfg:        cfg,
		dispatcher: dispatcher,
		listenAddr: cfg.RuntimeListenAddr,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/", rs.route)
	rs.httpServer = &http.Server{
		Addr:              cfg.RuntimeListenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	return rs
}

// Addr returns the bound listener address.
func (rs *RuntimeServer) Addr() string {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	return rs.listenAddr
}

// Start opens the loopback listener and serves requests in a background goroutine.
// Lifecycle shutdown is orchestrated via Close() (registered as a bridgecore shutdown hook)
// so :8080 requests drain and child/extension shutdown completes before :9001 closes.
func (rs *RuntimeServer) Start(_ context.Context) (string, error) {
	ln, err := net.Listen("tcp", rs.cfg.RuntimeListenAddr)
	if err != nil {
		return "", fmt.Errorf("serverlessshims: listen runtime API %q: %w", rs.cfg.RuntimeListenAddr, err)
	}
	addr := ln.Addr().String()
	rs.mu.Lock()
	rs.listenAddr = addr
	rs.mu.Unlock()

	go func() {
		if err := rs.httpServer.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("lambda runtime API server error", "error", err.Error())
		}
	}()

	return addr, nil
}

// Close gracefully shuts down the runtime API server and wakes blocked pollers.
func (rs *RuntimeServer) Close(ctx context.Context) error {
	rs.dispatcher.Close()
	if ctx == nil {
		ctx = context.Background()
	}
	return rs.httpServer.Shutdown(ctx)
}

func (rs *RuntimeServer) route(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path

	switch {
	case path == "/2018-06-01/runtime/invocation/next" && r.Method == http.MethodGet:
		rs.handleInvocationNext(w, r)
	case strings.HasPrefix(path, "/2018-06-01/runtime/invocation/") && r.Method == http.MethodPost:
		rest := strings.TrimPrefix(path, "/2018-06-01/runtime/invocation/")
		if strings.HasSuffix(rest, "/response") {
			reqID := strings.TrimSuffix(rest, "/response")
			rs.handleInvocationResponse(w, r, reqID)
			return
		}
		if strings.HasSuffix(rest, "/error") {
			reqID := strings.TrimSuffix(rest, "/error")
			rs.handleInvocationError(w, r, reqID)
			return
		}
		rs.writeRuntimeJSONError(w, http.StatusNotFound, "NotFound", "unsupported runtime invocation endpoint")
	case path == "/2018-06-01/runtime/init/error" && r.Method == http.MethodPost:
		rs.handleInitError(w, r)
	case path == "/2020-01-01/extension/register" && r.Method == http.MethodPost:
		rs.handleExtensionRegister(w, r)
	case path == "/2020-01-01/extension/event/next" && r.Method == http.MethodGet:
		rs.handleExtensionEventNext(w, r)
	case (path == "/2022-07-01/telemetry" || path == "/2022-11-10/telemetry") && r.Method == http.MethodPut:
		rs.handleTelemetrySubscribe(w, r)
	default:
		rs.writeRuntimeJSONError(w, http.StatusNotFound, "NotFound", "unknown lambda runtime endpoint")
	}
}

func (rs *RuntimeServer) handleInvocationNext(w http.ResponseWriter, r *http.Request) {
	if rs.dispatcher.firstPoll.CompareAndSwap(false, true) && !rs.dispatcher.initFailed.Load() {
		rs.dispatcher.SetReady(true)
	}

	select {
	case inv := <-rs.dispatcher.pendingQueue:
		rs.dispatcher.notifyInvokeExtensions(inv)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Lambda-Runtime-Aws-Request-Id", inv.RequestID)
		w.Header().Set("Lambda-Runtime-Deadline-Ms", strconv.FormatInt(inv.DeadlineMs, 10))
		w.Header().Set("Lambda-Runtime-Invoked-Function-Arn", inv.FunctionARN)
		if inv.XRayTraceID != "" {
			w.Header().Set("Lambda-Runtime-Trace-Id", inv.XRayTraceID)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(inv.EventJSON)
	case <-r.Context().Done():
		return
	case <-rs.dispatcher.closeCh:
		rs.writeRuntimeJSONError(w, http.StatusServiceUnavailable, "RuntimeShuttingDown", "lambda runtime shutting down")
	}
}

func (rs *RuntimeServer) handleInvocationResponse(w http.ResponseWriter, r *http.Request, reqID string) {
	if reqID == "" || strings.Contains(reqID, "/") {
		rs.writeRuntimeJSONError(w, http.StatusNotFound, "InvalidRequestId", "invocation not found")
		return
	}
	rs.dispatcher.mu.Lock()
	inv, ok := rs.dispatcher.active[reqID]
	rs.dispatcher.mu.Unlock()
	if !ok {
		rs.writeRuntimeJSONError(w, http.StatusNotFound, "InvalidRequestId", "invocation not found")
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, int64(25*1024*1024)))
	if err != nil {
		rs.writeRuntimeJSONError(w, http.StatusBadRequest, "InvalidPayload", "failed to read response body")
		return
	}

	respMode := strings.ToLower(strings.TrimSpace(r.Header.Get("Lambda-Runtime-Function-Response-Mode")))
	select {
	case inv.resultCh <- InvocationResult{
		Payload:      body,
		IsError:      false,
		ResponseMode: respMode,
	}:
	default:
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

func (rs *RuntimeServer) handleInvocationError(w http.ResponseWriter, r *http.Request, reqID string) {
	if reqID == "" || strings.Contains(reqID, "/") {
		rs.writeRuntimeJSONError(w, http.StatusNotFound, "InvalidRequestId", "invocation not found")
		return
	}
	rs.dispatcher.mu.Lock()
	inv, ok := rs.dispatcher.active[reqID]
	rs.dispatcher.mu.Unlock()
	if !ok {
		rs.writeRuntimeJSONError(w, http.StatusNotFound, "InvalidRequestId", "invocation not found")
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, int64(1024*1024)))
	if err != nil {
		rs.writeRuntimeJSONError(w, http.StatusBadRequest, "InvalidPayload", "failed to read error payload")
		return
	}

	errType := strings.TrimSpace(r.Header.Get("Lambda-Runtime-Function-Error-Type"))
	select {
	case inv.resultCh <- InvocationResult{
		Payload:   body,
		IsError:   true,
		ErrorType: errType,
	}:
	default:
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

func (rs *RuntimeServer) handleInitError(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(io.LimitReader(r.Body, int64(256*1024)))
	errType := strings.TrimSpace(r.Header.Get("Lambda-Runtime-Function-Error-Type"))
	slog.Error("lambda runtime fatal init error",
		"severity", "CRITICAL",
		"errorType", errType,
		"detail", string(body),
	)
	rs.dispatcher.SetInitFailed(errType)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write([]byte(`{"status":"init_error_recorded"}`))
}

func (rs *RuntimeServer) handleExtensionRegister(w http.ResponseWriter, r *http.Request) {
	extName := strings.TrimSpace(r.Header.Get("Lambda-Extension-Name"))
	if extName == "" {
		rs.writeRuntimeJSONError(w, http.StatusForbidden, "Extension.MissingHeader", "Lambda-Extension-Name header is required")
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, 256*1024))
	if err != nil {
		rs.writeRuntimeJSONError(w, http.StatusBadRequest, "Extension.InvalidBody", "invalid registration payload")
		return
	}

	var req struct {
		Events []string `json:"events"`
	}
	if len(strings.TrimSpace(string(body))) > 0 {
		if err := json.Unmarshal(body, &req); err != nil {
			rs.writeRuntimeJSONError(w, http.StatusBadRequest, "Extension.InvalidBody", "malformed registration JSON")
			return
		}
	}

	evMap := make(map[string]bool, len(req.Events))
	for _, ev := range req.Events {
		evMap[strings.ToUpper(strings.TrimSpace(ev))] = true
	}

	extID := uuid.NewString()
	ext := &extensionState{
		id:     extID,
		name:   extName,
		events: evMap,
		ch:     make(chan extensionEvent, 16),
	}

	rs.dispatcher.mu.Lock()
	rs.dispatcher.extensions[extID] = ext
	rs.dispatcher.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Lambda-Extension-Identifier", extID)
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"functionName":    rs.cfg.FunctionName,
		"functionVersion": rs.cfg.FunctionRevision,
		"handler":         "handler",
	})
}

func (rs *RuntimeServer) handleExtensionEventNext(w http.ResponseWriter, r *http.Request) {
	extID := strings.TrimSpace(r.Header.Get("Lambda-Extension-Identifier"))
	if extID == "" {
		rs.writeRuntimeJSONError(w, http.StatusForbidden, "Extension.MissingIdentifier", "Lambda-Extension-Identifier header is required")
		return
	}

	rs.dispatcher.mu.Lock()
	ext, ok := rs.dispatcher.extensions[extID]
	rs.dispatcher.mu.Unlock()
	if !ok {
		rs.writeRuntimeJSONError(w, http.StatusForbidden, "Extension.UnknownIdentifier", "unknown extension identifier")
		return
	}

	select {
	case ev := <-ext.ch:
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(ev)
	case <-r.Context().Done():
		return
	case <-rs.dispatcher.closeCh:
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(extensionEvent{
			EventType:      "SHUTDOWN",
			DeadlineMs:     time.Now().Add(2 * time.Second).UnixMilli(),
			ShutdownReason: "spindown",
		})
	}
}

func (rs *RuntimeServer) handleTelemetrySubscribe(w http.ResponseWriter, r *http.Request) {
	extID := strings.TrimSpace(r.Header.Get("Lambda-Extension-Identifier"))
	if extID == "" {
		rs.writeRuntimeJSONError(w, http.StatusForbidden, "Telemetry.MissingIdentifier", "Lambda-Extension-Identifier header is required")
		return
	}

	rs.dispatcher.mu.Lock()
	_, ok := rs.dispatcher.extensions[extID]
	rs.dispatcher.mu.Unlock()
	if !ok {
		rs.writeRuntimeJSONError(w, http.StatusForbidden, "Telemetry.UnknownIdentifier", "unknown extension identifier")
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, 256*1024))
	if err != nil {
		rs.writeRuntimeJSONError(w, http.StatusBadRequest, "Telemetry.InvalidBody", "invalid telemetry subscription")
		return
	}

	var sub struct {
		SchemaVersion string         `json:"schemaVersion"`
		Types         []string       `json:"types"`
		Destination   map[string]any `json:"destination"`
	}
	if err := json.Unmarshal(body, &sub); err != nil {
		rs.writeRuntimeJSONError(w, http.StatusBadRequest, "Telemetry.InvalidBody", "malformed telemetry JSON")
		return
	}

	rs.dispatcher.mu.Lock()
	rs.dispatcher.telemetrySubs = append(rs.dispatcher.telemetrySubs, TelemetrySubscription{
		ExtensionID:   extID,
		SchemaVersion: sub.SchemaVersion,
		Types:         sub.Types,
		Destination:   sub.Destination,
	})
	rs.dispatcher.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"OK"}`))
}

func (rs *RuntimeServer) suppressDiagnosticHeaders() bool {
	if rs != nil && rs.cfg.Base.SuppressDiagnosticHeaders {
		return true
	}
	if raw, ok := os.LookupEnv(bridgecore.EnvSuppressDiagnosticHeaders); ok {
		if b, err := strconv.ParseBool(strings.TrimSpace(raw)); err == nil && b {
			return true
		}
	}
	return false
}

func runtimeAPIErrorOrigin(status int) errmap.ErrorOrigin {
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden:
		return errmap.OriginBridgeAuth
	case http.StatusServiceUnavailable:
		return errmap.OriginGCPBackend
	case http.StatusBadRequest, http.StatusNotFound:
		return errmap.OriginBridgeValidation
	default:
		return errmap.StatusFallbackOrigin(status)
	}
}

func (rs *RuntimeServer) writeRuntimeJSONError(w http.ResponseWriter, status int, errType, msg string) {
	origin := runtimeAPIErrorOrigin(status)
	if status >= http.StatusBadRequest && !rs.suppressDiagnosticHeaders() {
		errmap.SetOriginHeader(w.Header(), origin)
	}
	slog.Warn("lambda runtime API error",
		slog.Int("statusCode", status),
		slog.String("errorType", errType),
		slog.String("errorOrigin", string(origin)),
	)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"errorMessage": msg,
		"errorType":    errType,
	})
}
