package bridgecore

import (
	"bufio"
	"bytes"
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/observe"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/semantics"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

// ErrorHandler is an HTTP handler that returns a domain, gRPC, or cpguard error
// to be formatted onto the active wire protocol by the pipeline's ErrorMapper.
type ErrorHandler func(w http.ResponseWriter, r *http.Request) error

// OperationClassifier maps an inbound request + protocol classification to a
// cpguard.EvalRequest. Returning ok=false bypasses cpguard for that request.
type OperationClassifier func(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool)

// AuditTargetExtractor supplies optional resource name, raw key (hashed with
// salted SHA-256 unless AUDIT_LOG_RAW_KEYS=true), operation category, and GCP
// target metadata for Layer 4 audit logging.
type AuditTargetExtractor func(r *http.Request, cls protocol.Classification) audit.TargetInfo

// SkipAuthFunc returns true when a specific request is explicitly permitted to
// bypass caller authentication (for example, unauthenticated webhook validation
// handshakes). STS endpoints never invoke SkipAuthFunc.
type SkipAuthFunc func(r *http.Request, cls protocol.Classification) bool

// PipelineOptions configures NewPipeline.
type PipelineOptions struct {
	Config               Config
	Telemetry            *telemetry.Provider
	Authenticator        *auth.Authenticator
	STSBroker            *auth.STSBroker
	AuditEmitter         *audit.Emitter
	CPGuard              *cpguard.Guard
	OperationClassifier  OperationClassifier
	AuditTargetExtractor AuditTargetExtractor
	SkipAuthFunc         SkipAuthFunc
	GCPBackendName       string
	DefaultProtocol      protocol.Protocol
	DefaultService       string
	DefaultAzureSurface  string
	ExtraReadinessPaths  []string
	Observer             *observe.Recorder
	Handler              http.Handler
	ErrorHandler         ErrorHandler
}

// Pipeline executes the canonical Stage 1 bridge HTTP middleware stack in strict
// deterministic order:
//
//	Health/Metrics Bypass (/healthz/live, /healthz/ready, /metrics)
//	-> [1] Telemetry (trace extract + metrics + UnmappedFeatureReporter)
//	-> [2] Protocol Demux (protocol.Classify + Azure x-ms-version check)
//	-> [3] Auth (3-mode + built-in AWS STS Broker)
//	-> [4] Audit (4-layer attribution + unconditional DENY emission)
//	-> [5] CPGuard
//	-> [6] Handler / Codec -> [7] ErrorMapper -> [8] Wire Framing
type Pipeline struct {
	Config        Config
	Telemetry     *telemetry.Provider
	Authenticator *auth.Authenticator
	STSBroker     *auth.STSBroker
	AuditEmitter  *audit.Emitter
	CPGuard       *cpguard.Guard

	opClassifier        OperationClassifier
	auditExtractor      AuditTargetExtractor
	skipAuthFunc        SkipAuthFunc
	gcpBackend          string
	defaultProtocol     protocol.Protocol
	defaultService      string
	defaultAzureSurface string
	extraReadinessPaths map[string]struct{}
	observer            *observe.Recorder
	handler                 http.Handler
	errHandler              ErrorHandler
	otelWrapped             http.Handler
	allowLoopbackDataMetric bool
}

// NewPipeline validates opts.Config (including the strict WORKLOAD_PASSTHROUGH
// loopback check) and constructs an immutable Pipeline.
func NewPipeline(ctx context.Context, opts PipelineOptions) (*Pipeline, error) {
	cfg := opts.Config
	if cfg.BridgeName == "" {
		cfg.BridgeName = "gcp-migration-bridge"
	}
	if cfg.AuthMode == "" {
		cfg.AuthMode = auth.AuthModeFederatedPrincipal
	}
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = "127.0.0.1:8080"
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	tel := opts.Telemetry
	if tel == nil {
		var err error
		tel, err = telemetry.Init(ctx, telemetry.Config{
			ServiceName:    cfg.BridgeName,
			ServiceVersion: cfg.ServiceVersion,
			BridgeName:     cfg.BridgeName,
			LogLevel:       cfg.LogLevel,
		})
		if err != nil {
			return nil, fmt.Errorf("bridgecore: init telemetry: %w", err)
		}
	}

	emitter := opts.AuditEmitter
	if emitter == nil {
		var err error
		emitter, err = audit.NewEmitter(cfg.Audit)
		if err != nil {
			return nil, fmt.Errorf("bridgecore: init audit emitter: %w", err)
		}
	}

	guard := opts.CPGuard
	if guard == nil {
		guard = cpguard.New(cfg.CPGuard)
	}

	authenticator := opts.Authenticator
	if authenticator == nil {
		var err error
		authenticator, err = auth.NewAuthenticator(auth.AuthenticatorConfig{
			Mode:            cfg.AuthMode,
			AccountID:       cfg.STS.AWSAccountID,
			WorkforcePoolID: cfg.OIDC.WorkforceIdentityPoolID,
			WorkloadPoolID:  cfg.OIDC.WorkloadIdentityPoolID,
		})
		if err != nil {
			return nil, fmt.Errorf("bridgecore: init authenticator: %w", err)
		}
	}

	backend := opts.GCPBackendName
	if backend == "" {
		backend = "gcp"
	}

	var extraReadiness map[string]struct{}
	if len(opts.ExtraReadinessPaths) > 0 {
		extraReadiness = make(map[string]struct{}, len(opts.ExtraReadinessPaths))
		for _, rp := range opts.ExtraReadinessPaths {
			trimmed := strings.TrimSpace(rp)
			if trimmed == "" {
				continue
			}
			if !strings.HasPrefix(trimmed, "/") {
				trimmed = "/" + trimmed
			}
			extraReadiness[trimmed] = struct{}{}
		}
	}

	isLoopbackListen, _ := auth.IsLoopbackListenAddr(cfg.ListenAddr)

	p := &Pipeline{
		Config:                  cfg,
		Telemetry:               tel,
		Authenticator:           authenticator,
		STSBroker:               opts.STSBroker,
		AuditEmitter:            emitter,
		CPGuard:                 guard,
		opClassifier:            opts.OperationClassifier,
		auditExtractor:          opts.AuditTargetExtractor,
		skipAuthFunc:            opts.SkipAuthFunc,
		gcpBackend:              backend,
		defaultProtocol:         opts.DefaultProtocol,
		defaultService:          opts.DefaultService,
		defaultAzureSurface:     opts.DefaultAzureSurface,
		extraReadinessPaths:     extraReadiness,
		observer:                opts.Observer,
		handler:                 opts.Handler,
		errHandler:              opts.ErrorHandler,
		allowLoopbackDataMetric: isLoopbackListen,
	}

	p.otelWrapped = tel.WrapHTTPHandler(http.HandlerFunc(p.servePipeline), cfg.BridgeName)
	return p, nil
}

// ServeHTTP dispatches health/metrics probes before entering the cloud pipeline.
func (p *Pipeline) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if p.tryServeBypass(w, r) {
		return
	}
	p.otelWrapped.ServeHTTP(w, r)
}

// tryServeBypass handles /healthz/live, /healthz/ready, and (when explicitly
// permitted or authenticated) /metrics while guarding against S3/Azure
// bucket-name collisions (e.g. a SigV4 request to /metrics).
//
// Security invariant for /metrics on the data-plane listener:
//   - When Config.MetricsListenAddr is set, /metrics is isolated to the dedicated
//     metrics listener and NEVER served on the data-plane port.
//   - When Config.MetricsBearerToken is set, /metrics requires a matching
//     Authorization: Bearer <token> header (constant-time verified) and rejects
//     unauthenticated probes with 401.
//   - Otherwise, unauthenticated /metrics on the data-plane port is ONLY served
//     for loopback listeners (127.0.0.1 / [::1] / localhost) or when
//     Config.MetricsAllowUnauthenticatedDataPlane is explicitly true; non-loopback
//     data-plane ports fail closed so /metrics is not exposed unauthenticated.
func (p *Pipeline) tryServeBypass(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return false
	}
	if r.URL.Path == "/metrics" {
		return p.tryServeDataPlaneMetrics(w, r)
	}
	if hasCloudProtocolHeaders(r) {
		return false
	}
	switch r.URL.Path {
	case "/healthz/live":
		telemetry.LivenessHandler().ServeHTTP(w, r)
		return true
	case "/healthz/ready":
		p.Telemetry.Readiness.Handler().ServeHTTP(w, r)
		return true
	default:
		if _, ok := p.extraReadinessPaths[r.URL.Path]; ok {
			p.Telemetry.Readiness.Handler().ServeHTTP(w, r)
			return true
		}
		return false
	}
}

func (p *Pipeline) tryServeDataPlaneMetrics(w http.ResponseWriter, r *http.Request) bool {
	// Isolated off the data-plane port whenever a dedicated metrics listener is configured.
	if strings.TrimSpace(p.Config.MetricsListenAddr) != "" {
		return false
	}
	// Bearer-token authenticated /metrics on the data-plane port.
	if token := strings.TrimSpace(p.Config.MetricsBearerToken); token != "" {
		if hasNonBearerCloudProtocolHeaders(r) {
			return false
		}
		authVals := r.Header.Values("Authorization")
		var nonEmpty []string
		for _, v := range authVals {
			if t := strings.TrimSpace(v); t != "" {
				nonEmpty = append(nonEmpty, t)
			}
		}
		if len(nonEmpty) == 1 {
			if gotTok, ok := auth.ParseBearerToken(nonEmpty[0]); ok &&
				gotTok != "" &&
				subtle.ConstantTimeCompare([]byte(gotTok), []byte(token)) == 1 {
				p.Telemetry.Metrics.Handler().ServeHTTP(w, r)
				return true
			}
			// Non-matching Authorization header may be a cloud protocol request (e.g. Azure JWT);
			// let it fall through to normal cloud auth + audit DENY.
			if hasCloudProtocolHeaders(r) {
				return false
			}
		} else if len(nonEmpty) > 1 {
			return false
		}
		// Unauthenticated or wrong-scheme /metrics request when bearer token is required: fail closed with 401.
		_ = p.AuditEmitter.EmitDeny(r.Context(), audit.Record{
			Category:      audit.CategoryDeny,
			AuthMode:      string(p.Config.AuthMode),
			ActorVerified: false,
			GCPIdentity:   audit.GCPIdentity{Type: audit.GCPIdentityNone},
			SourceOperation: audit.SourceOperation{
				Service: "bridge-metrics",
				Action:  "ScrapeMetrics",
			},
			Reason:    "missing or invalid metrics bearer token",
			ErrorCode: "Unauthorized",
		})
		w.Header().Set("WWW-Authenticate", `Bearer realm="metrics"`)
		errmap.SetOriginHeader(w.Header(), errmap.OriginBridgeAuth)
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return true
	}
	// Unauthenticated /metrics on non-loopback data-plane listeners fails closed by default.
	if !p.allowLoopbackDataMetric && !p.Config.MetricsAllowUnauthenticatedDataPlane {
		return false
	}
	if hasCloudProtocolHeaders(r) {
		return false
	}
	p.Telemetry.Metrics.Handler().ServeHTTP(w, r)
	return true
}

func hasNonBearerCloudProtocolHeaders(r *http.Request) bool {
	for _, raw := range r.Header.Values("Authorization") {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		if _, isBearer := auth.ParseBearerToken(trimmed); isBearer {
			continue
		}
		lowerAuth := strings.ToLower(trimmed)
		if strings.HasPrefix(lowerAuth, "aws4-") ||
			strings.HasPrefix(lowerAuth, "sharedkey ") ||
			strings.HasPrefix(lowerAuth, "sharedkeylite ") ||
			strings.HasPrefix(lowerAuth, "sharedaccesssignature ") ||
			strings.Contains(lowerAuth, "type=master") ||
			strings.Contains(lowerAuth, "type%3dmaster") ||
			strings.Contains(lowerAuth, "type=aad") ||
			strings.Contains(lowerAuth, "type%3daad") {
			return true
		}
	}
	if r.Header.Get("X-Amz-Target") != "" ||
		r.Header.Get("X-Amz-Date") != "" ||
		r.Header.Get("X-Amz-Security-Token") != "" ||
		r.Header.Get("X-Ms-Version") != "" ||
		r.Header.Get("X-Ms-Date") != "" ||
		r.Header.Get("Aeg-Sas-Key") != "" ||
		r.Header.Get("Aeg-Sas-Token") != "" ||
		r.Header.Get("Api-Key") != "" {
		return true
	}
	for _, v := range r.Header.Values(auth.HeaderBridgeActorToken) {
		if strings.TrimSpace(v) != "" {
			return true
		}
	}
	if auth.IsAzureSASRequest(r) || auth.IsUserDelegationSASRequest(r) {
		return true
	}
	if r.URL != nil {
		q := r.URL.Query()
		if q.Get("X-Amz-Signature") != "" ||
			q.Get("X-Amz-Algorithm") != "" ||
			q.Get("Action") != "" ||
			q.Has("restype") ||
			q.Has("comp") ||
			q.Has("list-type") {
			return true
		}
	}
	return false
}

func hasCloudProtocolHeaders(r *http.Request) bool {
	nonEmptyAuth := 0
	for _, raw := range r.Header.Values("Authorization") {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		nonEmptyAuth++
		if nonEmptyAuth > 1 {
			return true
		}
		_, isBearer := auth.ParseBearerToken(trimmed)
		lowerAuth := strings.ToLower(trimmed)
		if isBearer ||
			strings.HasPrefix(lowerAuth, "aws4-") ||
			strings.HasPrefix(lowerAuth, "sharedkey ") ||
			strings.HasPrefix(lowerAuth, "sharedkeylite ") ||
			strings.HasPrefix(lowerAuth, "sharedaccesssignature ") ||
			strings.Contains(lowerAuth, "type=master") ||
			strings.Contains(lowerAuth, "type%3dmaster") ||
			strings.Contains(lowerAuth, "type=aad") ||
			strings.Contains(lowerAuth, "type%3daad") {
			return true
		}
	}
	if r.Header.Get("X-Amz-Target") != "" ||
		r.Header.Get("X-Amz-Date") != "" ||
		r.Header.Get("X-Amz-Security-Token") != "" ||
		r.Header.Get("X-Ms-Version") != "" ||
		r.Header.Get("X-Ms-Date") != "" ||
		r.Header.Get("Aeg-Sas-Key") != "" ||
		r.Header.Get("Aeg-Sas-Token") != "" ||
		r.Header.Get("Api-Key") != "" {
		return true
	}
	for _, v := range r.Header.Values(auth.HeaderBridgeActorToken) {
		if strings.TrimSpace(v) != "" {
			return true
		}
	}
	if auth.IsAzureSASRequest(r) || auth.IsUserDelegationSASRequest(r) {
		return true
	}
	if r.URL != nil {
		q := r.URL.Query()
		if q.Get("X-Amz-Signature") != "" ||
			q.Get("X-Amz-Algorithm") != "" ||
			q.Get("Action") != "" ||
			q.Has("restype") ||
			q.Has("comp") ||
			q.Has("list-type") {
			return true
		}
	}
	return false
}

func (p *Pipeline) servePipeline(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	ctx := r.Context()

	// [1] Telemetry context enrichment & status capture.
	ctx = codec.WithUnmappedFeatureReporter(ctx, p.Telemetry.Metrics)
	ctx = audit.WithEmitter(ctx, p.AuditEmitter)

	var (
		tracker *semantics.EventTracker
		reqBody []byte
	)
	if p.observer != nil {
		ctx, tracker = semantics.WithEventTracker(ctx)
		if p.observer.CapturesBody() && r.Body != nil {
			reqBody = peekAndRestoreBody(r, p.observer.MaxBodyBytes())
		}
	}
	r = r.WithContext(ctx)

	scw := newStatusCapturingWriter(
		w,
		p.Config.SuppressDiagnosticHeaders,
		p.observer != nil && p.observer.CapturesResponseBody(),
		observeMaxBody(p.observer),
	)
	sourceOp := "unknown"
	defer func() {
		elapsed := time.Since(start)
		status := scw.StatusCode()
		p.Telemetry.Metrics.RecordRequest(p.Config.BridgeName, sourceOp, status, p.gcpBackend)
		p.Telemetry.Metrics.ObserveTranslationDuration(p.Config.BridgeName, sourceOp, elapsed)
		p.Telemetry.Metrics.RecordGraduationOp(p.Config.BridgeName, sourceOp, telemetry.ClassifyOpComplexity(p.Config.BridgeName, sourceOp))
		if status >= http.StatusBadRequest {
			origin := scw.CapturedOrigin()
			if origin == "" {
				origin = string(errmap.StatusFallbackOrigin(status))
			}
			p.Telemetry.Metrics.RecordErrorOrigin(p.Config.BridgeName, sourceOp, origin, status)
			telemetry.LoggerWithContext(ctx, p.Telemetry.Logger).Warn(
				"bridge request error",
				slog.String("sourceOp", sourceOp),
				slog.Int("statusCode", status),
				slog.String("errorOrigin", origin),
			)
		}
		if p.observer != nil {
			ev := tracker.Snapshot()
			reqPath := "/"
			rawQuery := ""
			if r.URL != nil {
				reqPath = r.URL.Path
				rawQuery = r.URL.RawQuery
			}
			p.observer.Observe(observe.RawPair{
				Timestamp:       start.UTC(),
				BridgeID:        p.Config.BridgeName,
				SourceOp:        sourceOp,
				Method:          r.Method,
				Path:            reqPath,
				Query:           rawQuery,
				RequestHeaders:  r.Header,
				RequestBody:     reqBody,
				StatusCode:      status,
				ResponseHeaders: scw.Header(),
				ResponseBody:    scw.CapturedBody(),
				LatencyMS:       float64(elapsed.Microseconds()) / 1000.0,
				SemanticGuard:   ev.SemanticGuard,
				UnmappedFeature: ev.UnmappedFeature,
			})
		}
	}()

	// [2] Protocol Demux (+ Azure x-ms-version validation).
	cls, err := protocol.Classify(r)
	if err != nil {
		var (
			errCode  string
			de       *errmap.DomainError
			wireCls  = protocol.Classification{Protocol: protocol.ProtocolUnknown}
			auditSvc = "protocol"
		)
		switch {
		case errors.Is(err, protocol.ErrConflictingQueryParams):
			errCode = "MalformedQueryString"
			de = &errmap.DomainError{
				Kind:       errmap.KindInvalidArgument,
				HTTPStatus: http.StatusBadRequest,
				Code:       "MalformedQueryString",
				Message:    err.Error(),
				Cause:      err,
			}
			svc := "sts"
			if r.URL != nil {
				switch r.URL.Query().Get("Version") {
				case "2010-03-31":
					svc = "sns"
				case "2012-11-05":
					svc = "sqs"
				}
			}
			wireCls = protocol.Classification{Protocol: protocol.ProtocolAWSQuery, Service: svc}
		case errors.Is(err, protocol.ErrQueryFormTooLarge):
			errCode = "PayloadTooLarge"
			de = &errmap.DomainError{
				Kind:       errmap.KindPayloadTooLarge,
				HTTPStatus: http.StatusRequestEntityTooLarge,
				Message:    err.Error(),
				Cause:      err,
			}
		default:
			errCode = "MalformedQueryString"
			de = &errmap.DomainError{
				Kind:       errmap.KindInvalidArgument,
				HTTPStatus: http.StatusBadRequest,
				Code:       "MalformedQueryString",
				Message:    err.Error(),
				Cause:      err,
			}
		}
		_ = p.AuditEmitter.EmitDeny(ctx, audit.Record{
			Category: audit.CategoryDeny,
			AuthMode: string(p.Config.AuthMode),
			SourceOperation: audit.SourceOperation{
				Service: auditSvc,
				Action:  r.Method,
			},
			Reason:    err.Error(),
			ErrorCode: errCode,
		})
		_ = WriteWireError(scw, r, wireCls, de)
		return
	}
	sourceOp = formatSourceOp(cls, r)

	if cls.Protocol == protocol.ProtocolUnknown && p.defaultProtocol != "" {
		cls.Protocol = p.defaultProtocol
		if cls.Service == "" {
			cls.Service = p.defaultService
		}
		if cls.AzureSurface == "" {
			cls.AzureSurface = p.defaultAzureSurface
		}
		if cls.Protocol == protocol.ProtocolAWSS3RESTXML && r.URL != nil {
			cls.Bucket, cls.Key = protocol.SplitBucketKey(r.URL.Path)
		}
		sourceOp = formatSourceOp(cls, r)
	}

	if cls.Protocol == protocol.ProtocolAzureREST {
		if rawVer := strings.TrimSpace(r.Header.Get("x-ms-version")); rawVer != "" {
			if verr := protocol.ValidateAzureVersion(rawVer); verr != nil {
				_ = p.AuditEmitter.EmitDeny(ctx, audit.Record{
					Category: audit.CategoryDeny,
					AuthMode: string(p.Config.AuthMode),
					SourceOperation: audit.SourceOperation{
						Service: cls.AzureSurface,
						Action:  sourceOp,
					},
					Reason:    verr.Error(),
					ErrorCode: "InvalidHeaderValue",
				})
				_ = WriteWireError(scw, r, cls, &errmap.DomainError{
					Kind:       errmap.KindInvalidArgument,
					Code:       "InvalidHeaderValue",
					HTTPStatus: http.StatusBadRequest,
					Message:    verr.Error(),
					Cause:      verr,
				})
				return
			}
		}
	}

	ctx = protocol.WithClassification(ctx, cls)
	r = r.WithContext(ctx)

	// [3A] Built-in AWS STS Broker interception (when configured).
	if cls.Protocol == protocol.ProtocolAWSQuery && cls.Service == "sts" && p.STSBroker != nil {
		p.serveSTSBroker(scw, r, cls, sourceOp)
		return
	}

	// [3B] Standard 3-Mode Auth Middleware.
	var (
		principal *auth.CallerPrincipal
		streaming *auth.StreamingSigV4Verifier
	)
	if p.skipAuthFunc != nil && cls.Service != "sts" && p.skipAuthFunc(r, cls) {
		principal = &auth.CallerPrincipal{
			AuthMode:      p.Config.AuthMode,
			AuthMethod:    auth.AuthMethodWorkloadPassthrough,
			ActorVerified: false,
			Cloud:         auth.Cloud(cloudNameForClassification(cls)),
		}
	} else {
		var err error
		principal, streaming, err = p.Authenticator.Authenticate(ctx, r)
		if err != nil {
			ae := auth.AsAuthError(err)
			_ = p.AuditEmitter.EmitDeny(ctx, audit.Record{
				Category:      audit.CategoryDeny,
				AuthMode:      string(p.Config.AuthMode),
				ActorVerified: false,
				SourcePrincipal: audit.SourcePrincipal{
					Cloud: cloudNameForClassification(cls),
				},
				GCPIdentity: audit.GCPIdentity{Type: audit.GCPIdentityNone},
				SourceOperation: audit.SourceOperation{
					Service: serviceNameForClassification(cls),
					Action:  actionNameForClassification(cls, r),
				},
				Reason:    ae.Message,
				ErrorCode: ae.WireCode(),
			})
			if cls.Protocol == protocol.ProtocolAzureREST && cls.AzureSurface == "keyvault" {
				issuer := strings.TrimSpace(p.Config.OIDC.Issuer)
				if issuer == "" {
					issuer = "https://login.microsoftonline.com/common"
				}
				scw.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer authorization=%q, resource="https://vault.azure.net"`, issuer))
			}
			_ = auth.WriteAuthError(scw, r, cls, err)
			return
		}
	}

	ctx = auth.ContextWithPrincipal(ctx, principal)
	if tok := principal.GCPAccessToken(); tok != "" {
		ctx = gcpclient.WithBearerToken(ctx, tok)
	}
	if streaming != nil {
		ctx = auth.ContextWithStreamingSigV4(ctx, streaming)
	}

	// [4] Simultaneous 4-Layer Audit Attribution.
	targetInfo := audit.TargetInfo{}
	if p.auditExtractor != nil {
		targetInfo = p.auditExtractor(r, cls)
	}
	l1Identity := buildLayer1Identity(principal)
	attr := audit.BuildAttribution(ctx, audit.AttributionInput{
		Actor:       principal.ActorLabel(),
		OID:         principal.ObjectID,
		Tenant:      principal.TenantID,
		SourceOp:    sourceOp,
		Layer1:      l1Identity,
		BearerToken: principal.GCPAccessToken(),
	})
	ctx = attr.InjectContext(ctx)
	r = r.WithContext(ctx)

	// [5] CPGuard Middleware.
	var cpRes cpguard.Result
	if p.opClassifier != nil {
		if evalReq, ok := p.opClassifier(r, cls); ok {
			res, cpErr := p.CPGuard.Evaluate(ctx, evalReq)
			cpRes = res
			if cpErr != nil {
				_ = p.AuditEmitter.EmitCPGuardDeny(
					ctx,
					res,
					string(principal.AuthMode),
					buildSourcePrincipal(principal),
					l1Identity,
					serviceNameForClassification(cls),
				)
				scw.Header().Set("X-Bridge-Error-Origin", "bridge-cpguard")
				_ = WriteWireError(scw, r, cls, cpguard.WithLoopbackHint(r, cpErr))
				return
			}
			ctx = cpguard.WithResult(ctx, res)
			r = r.WithContext(ctx)
		}
	}

	// [6] Handler / Codec -> [7] ErrorMapper -> [8] Wire Framing.
	var (
		handlerErr error
		framingW   http.ResponseWriter = scw
		ddbBuf     *dynamoFramingWriter
		azureW     *azureFramingWriter
	)

	// Wire Framing Guard:
	// - DynamoDB JSON 1.0: ensure X-Amz-Crc32 is present (buffered only for DynamoDB JSON 1.0).
	// - Azure REST: ensure X-Ms-Version (validated echo) and X-Ms-Request-Id are present without buffering streaming downloads!
	isDynamo := cls.Service == "dynamodb" || cls.Service == "dynamodbstreams"
	if isDynamo && (cls.Protocol == protocol.ProtocolAWSJSON10 || cls.Protocol == protocol.ProtocolSmithyRPCv2CBOR) {
		ddbBuf = newDynamoFramingWriter(scw, cls.Protocol == protocol.ProtocolSmithyRPCv2CBOR)
		framingW = ddbBuf
	} else if cls.Protocol == protocol.ProtocolAzureREST && cls.AzureSurface != "entra" {
		ver, _ := protocol.ResolveAzureVersion(r)
		azureW = &azureFramingWriter{
			ResponseWriter: scw,
			req:            r,
			version:        ver,
		}
		framingW = azureW
	}

	if p.errHandler != nil {
		handlerErr = p.errHandler(framingW, r)
	} else if p.handler != nil {
		p.handler.ServeHTTP(framingW, r)
	} else {
		handlerErr = &errmap.DomainError{
			Kind:       errmap.KindNotFound,
			HTTPStatus: http.StatusNotFound,
			Message:    "no handler registered for bridge pipeline",
		}
	}

	if handlerErr != nil {
		de := errmap.FromError(handlerErr)
		// Write directly to scw (errmap already sets exact wire framing including DynamoDB CRC32 / Azure headers).
		_ = WriteWireError(scw, r, cls, handlerErr)
		status := scw.StatusCode()
		isDeny := de.Kind == errmap.KindPermissionDenied ||
			de.Kind == errmap.KindUnauthenticated ||
			de.Kind == errmap.KindExpiredToken ||
			de.HTTPStatus == http.StatusUnauthorized ||
			de.HTTPStatus == http.StatusForbidden ||
			status == http.StatusUnauthorized ||
			status == http.StatusForbidden
		errCode := de.Code
		if errCode == "" && de.Kind != "" {
			errCode = string(de.Kind)
		}
		if errCode == "" {
			errCode = http.StatusText(status)
		}
		if isDeny {
			_ = p.AuditEmitter.EmitDeny(ctx, audit.Record{
				Category:        audit.CategoryDeny,
				AuthMode:        string(principal.AuthMode),
				ActorVerified:   principal.ActorVerified,
				SourcePrincipal: buildSourcePrincipal(principal),
				GCPIdentity:     l1Identity,
				SourceOperation: audit.SourceOperation{
					Service:  serviceNameForClassification(cls),
					Action:   actionNameForClassification(cls, r),
					Resource: targetInfo.Resource,
					RawKey:   targetInfo.RawKey,
				},
				GCPTarget: audit.GCPTarget{
					Service:  targetInfo.GCPService,
					Resource: targetInfo.GCPResource,
				},
				Reason:    de.Message,
				ErrorCode: errCode,
			})
		} else {
			p.emitErrorRecord(ctx, principal, l1Identity, cls, r, cpRes, targetInfo, errCode, de.Message, status)
		}
		return
	}

	if ddbBuf != nil {
		ddbBuf.flush(r.Method == http.MethodHead)
	}

	// Emit Layer 4 ALLOW (2xx/3xx), DENY (401/403), or ERROR (other >= 400).
	status := scw.StatusCode()
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		_ = p.AuditEmitter.EmitDeny(ctx, audit.Record{
			Category:        audit.CategoryDeny,
			AuthMode:        string(principal.AuthMode),
			ActorVerified:   principal.ActorVerified,
			SourcePrincipal: buildSourcePrincipal(principal),
			GCPIdentity:     l1Identity,
			SourceOperation: audit.SourceOperation{
				Service:  serviceNameForClassification(cls),
				Action:   actionNameForClassification(cls, r),
				Resource: targetInfo.Resource,
				RawKey:   targetInfo.RawKey,
			},
			GCPTarget: audit.GCPTarget{
				Service:  targetInfo.GCPService,
				Resource: targetInfo.GCPResource,
			},
			ErrorCode: http.StatusText(status),
		})
		return
	}
	if status >= http.StatusBadRequest {
		p.emitErrorRecord(ctx, principal, l1Identity, cls, r, cpRes, targetInfo, http.StatusText(status), "", status)
		return
	}

	p.emitAllowRecord(ctx, principal, l1Identity, cls, r, cpRes, targetInfo)
}

func (p *Pipeline) serveSTSBroker(scw *statusCapturingWriter, r *http.Request, cls protocol.Classification, sourceOp string) {
	ctx := r.Context()
	action := cls.Operation

	// AssumeRoleWithWebIdentity is an unsigned exchange carrying a WebIdentityToken JWT.
	// All other STS actions (GetCallerIdentity, AssumeRole, GetSessionToken) MUST pass Authenticator first.
	var principal *auth.CallerPrincipal
	if action != "AssumeRoleWithWebIdentity" {
		var err error
		principal, _, err = p.Authenticator.Authenticate(ctx, r)
		if err != nil {
			ae := auth.AsAuthError(err)
			_ = p.AuditEmitter.EmitDeny(ctx, audit.Record{
				Category:        audit.CategoryDeny,
				AuthMode:        string(p.Config.AuthMode),
				ActorVerified:   false,
				SourcePrincipal: audit.SourcePrincipal{Cloud: "aws"},
				GCPIdentity:     audit.GCPIdentity{Type: audit.GCPIdentityNone},
				SourceOperation: audit.SourceOperation{
					Service: "sts",
					Action:  action,
				},
				Reason:    ae.Message,
				ErrorCode: ae.WireCode(),
			})
			_ = auth.WriteAuthError(scw, r, cls, err)
			return
		}
		ctx = auth.ContextWithPrincipal(ctx, principal)
		if tok := principal.GCPAccessToken(); tok != "" {
			ctx = gcpclient.WithBearerToken(ctx, tok)
		}
		attr := audit.BuildAttribution(ctx, audit.AttributionInput{
			Actor:       principal.ActorLabel(),
			OID:         principal.ObjectID,
			Tenant:      principal.TenantID,
			SourceOp:    sourceOp,
			Layer1:      buildLayer1Identity(principal),
			BearerToken: principal.GCPAccessToken(),
		})
		ctx = attr.InjectContext(ctx)
		r = r.WithContext(ctx)
	}

	stsPrincipal, stsErr := p.STSBroker.ServeHTTPWithResult(scw, r)
	if stsPrincipal != nil {
		principal = stsPrincipal
	}

	status := scw.StatusCode()
	if status >= 400 || stsErr != nil {
		reason := ""
		if stsErr != nil {
			reason = stsErr.Error()
		}
		_ = p.AuditEmitter.EmitDeny(ctx, audit.Record{
			Category:        audit.CategoryDeny,
			AuthMode:        string(p.Config.AuthMode),
			ActorVerified:   principal != nil && principal.ActorVerified,
			SourcePrincipal: buildSourcePrincipal(principal),
			GCPIdentity:     buildLayer1Identity(principal),
			SourceOperation: audit.SourceOperation{
				Service: "sts",
				Action:  action,
			},
			Reason:    reason,
			ErrorCode: http.StatusText(status),
		})
		return
	}

	sp := buildSourcePrincipal(principal)
	if sp.Cloud == "" {
		sp.Cloud = "aws"
	}
	actorVerified := principal != nil && principal.ActorVerified
	l1 := buildLayer1Identity(principal)
	_, _ = p.AuditEmitter.EmitAllow(ctx, audit.Record{
		Category:        audit.CategoryAuth,
		AuthMode:        string(p.Config.AuthMode),
		ActorVerified:   actorVerified,
		SourcePrincipal: sp,
		GCPIdentity:     l1,
		SourceOperation: audit.SourceOperation{
			Service: "sts",
			Action:  action,
		},
	})
}

func (p *Pipeline) emitAllowRecord(
	ctx context.Context,
	principal *auth.CallerPrincipal,
	l1 audit.GCPIdentity,
	cls protocol.Classification,
	r *http.Request,
	cpRes cpguard.Result,
	target audit.TargetInfo,
) {
	cat := target.Category
	if cat == "" {
		cat = inferAuditCategory(cls, r, cpRes)
	}
	_, _ = p.AuditEmitter.EmitAllow(ctx, audit.Record{
		Category:        cat,
		AuthMode:        string(principal.AuthMode),
		ActorVerified:   principal.ActorVerified,
		SourcePrincipal: buildSourcePrincipal(principal),
		GCPIdentity:     l1,
		SourceOperation: audit.SourceOperation{
			Service:  serviceNameForClassification(cls),
			Action:   actionNameForClassification(cls, r),
			Resource: target.Resource,
			RawKey:   target.RawKey,
		},
		GCPTarget: audit.GCPTarget{
			Service:  target.GCPService,
			Resource: target.GCPResource,
		},
	})
}

func (p *Pipeline) emitErrorRecord(
	ctx context.Context,
	principal *auth.CallerPrincipal,
	l1 audit.GCPIdentity,
	cls protocol.Classification,
	r *http.Request,
	cpRes cpguard.Result,
	target audit.TargetInfo,
	errCode string,
	reason string,
	status int,
) {
	cat := target.Category
	if cat == "" {
		cat = inferAuditCategory(cls, r, cpRes)
	}
	sev := "WARNING"
	if status >= http.StatusInternalServerError {
		sev = "ERROR"
	}
	_, _ = p.AuditEmitter.EmitError(ctx, audit.Record{
		Severity:        sev,
		Category:        cat,
		AuthMode:        string(principal.AuthMode),
		ActorVerified:   principal.ActorVerified,
		SourcePrincipal: buildSourcePrincipal(principal),
		GCPIdentity:     l1,
		SourceOperation: audit.SourceOperation{
			Service:  serviceNameForClassification(cls),
			Action:   actionNameForClassification(cls, r),
			Resource: target.Resource,
			RawKey:   target.RawKey,
		},
		GCPTarget: audit.GCPTarget{
			Service:  target.GCPService,
			Resource: target.GCPResource,
		},
		Reason:    reason,
		ErrorCode: errCode,
	})
}

// WriteWireError writes err onto w in the exact wire format of cls.
func WriteWireError(w http.ResponseWriter, r *http.Request, cls protocol.Classification, err error) error {
	var domErr *errmap.DomainError
	if errors.As(err, &domErr) && domErr.Origin == errmap.OriginBridgeAuth && auth.IsLoopbackRequest(r) {
		cp := *domErr
		cp.Message = auth.AppendLoopbackAuthHint(r, cp.Message)
		if cp.ExtraHeaders != nil {
			if detail, ok := cp.ExtraHeaders["X-Ms-Authentication-Error-Detail"]; ok && detail != "" {
				cp.ExtraHeaders = maps.Clone(cp.ExtraHeaders)
				cp.ExtraHeaders["X-Ms-Authentication-Error-Detail"] = auth.AppendLoopbackAuthHint(r, detail)
			}
		}
		err = &cp
	}
	var denied *cpguard.DeniedError
	if errors.As(err, &denied) {
		err = cpguard.WithLoopbackHint(r, err)
	}

	switch cls.Protocol {
	case protocol.ProtocolAWSJSON10, protocol.ProtocolAWSJSON11, protocol.ProtocolAWSJSONGeneric:
		return errmap.WriteAWSJSON(w, err, errmap.AWSJSONOptions{
			Service:   awsJSONServiceFromName(cls.Service),
			QueryMode: protocol.IsAWSQueryMode(r),
		})

	case protocol.ProtocolAWSQuery:
		xmlns := "http://sns.amazonaws.com/doc/2010-03-31/"
		switch cls.Service {
		case "sts":
			xmlns = auth.STSXMLNamespace
		case "sqs":
			xmlns = "http://queue.amazonaws.com/doc/2012-11-05/"
		}
		return errmap.WriteAWSQueryXML(w, err, errmap.AWSQueryXMLOptions{Xmlns: xmlns})

	case protocol.ProtocolAWSS3RESTXML:
		return errmap.WriteAWSS3XML(w, r, err, r != nil && r.Method == http.MethodHead)

	case protocol.ProtocolAzureREST:
		flavor := errmap.AzureFlavorJSON
		switch cls.AzureSurface {
		case "cosmos":
			flavor = errmap.AzureFlavorCosmos
		case "table":
			flavor = errmap.AzureFlavorTable
		case "blob", "queue":
			flavor = errmap.AzureFlavorStorageXML
		}
		return errmap.WriteAzureREST(w, r, err, errmap.AzureRESTOptions{Flavor: flavor})

	case protocol.ProtocolSmithyRPCv2CBOR, protocol.ProtocolAWSCBOR11:
		de := errmap.NormalizeDomainError(err)
		status := de.HTTPStatus
		code := de.Code
		awsSvc := awsJSONServiceFromName(cls.Service)
		if awsSvc != errmap.AWSJSONGeneric {
			mappedStatus, mappedCode := errmap.AWSJSONErrorMapping(awsSvc, de.Kind)
			if status == 0 {
				status = mappedStatus
			}
			if code == "" {
				code = mappedCode
			}
		}
		if status == 0 {
			status = http.StatusBadRequest
		}
		if code == "" {
			code = string(de.Kind)
		}
		mode := protocol.CBORModeSmithyRPCv2
		if cls.Protocol == protocol.ProtocolAWSCBOR11 {
			mode = protocol.CBORModeAWS11
		}
		payload := map[string]any{
			"__type":  code,
			"message": errmap.SanitizeWireMessage(de.Message),
		}
		if len(de.CancellationReasons) > 0 {
			payload["CancellationReasons"] = de.CancellationReasons
		}
		if len(de.Item) > 0 {
			payload["Item"] = de.Item
		}
		isDDB := cls.Service == "dynamodb" || cls.Service == "dynamodbstreams"
		extraHeaders := maps.Clone(de.ExtraHeaders)
		if status >= http.StatusBadRequest {
			if extraHeaders == nil {
				extraHeaders = make(map[string]string, 1)
			}
			if extraHeaders[errmap.HeaderBridgeErrorOrigin] == "" {
				extraHeaders[errmap.HeaderBridgeErrorOrigin] = string(errmap.OriginFromError(de, status))
			}
		}
		return protocol.WriteCBORResponseWithOptions(w, mode, status, payload, protocol.CBORResponseOptions{
			IncludeCRC32: isDDB,
			RequestID:    de.RequestID,
			ExtraHeaders: extraHeaders,
		})

	default:
		de := errmap.NormalizeDomainError(err)
		status := de.HTTPStatus
		if status == 0 {
			switch de.Kind {
			case errmap.KindPayloadTooLarge:
				status = http.StatusRequestEntityTooLarge
			case errmap.KindUnauthenticated, errmap.KindExpiredToken:
				status = http.StatusUnauthorized
			case errmap.KindPermissionDenied:
				status = http.StatusForbidden
			case errmap.KindInvalidArgument:
				status = http.StatusBadRequest
			default:
				status = http.StatusInternalServerError
			}
		}
		code := de.Code
		if code == "" {
			code = string(de.Kind)
		}
		for k, v := range de.ExtraHeaders {
			w.Header().Set(k, v)
		}
		if status >= http.StatusBadRequest && w.Header().Get(errmap.HeaderBridgeErrorOrigin) == "" {
			errmap.SetOriginHeader(w.Header(), errmap.OriginFromError(de, status))
		}
		return protocol.WriteAWSJSONError(w, status, code, errmap.SanitizeWireMessage(de.Message), protocol.AWSJSONResponseOptions{Version: "1.1"})
	}
}

func awsJSONServiceFromName(svc string) errmap.AWSJSONService {
	switch svc {
	case "dynamodb", "dynamodbstreams":
		return errmap.AWSJSONDynamoDB
	case "sqs":
		return errmap.AWSJSONSQS
	case "events":
		return errmap.AWSJSONEventBridge
	case "kinesis":
		return errmap.AWSJSONKinesis
	case "secretsmanager":
		return errmap.AWSJSONSecretsManager
	case "ssm":
		return errmap.AWSJSONSSM
	case "kms":
		return errmap.AWSJSONKMS
	case "states", "awsstepfunctions", "amazonstatesservice":
		return errmap.AWSJSONStepFunctions
	case "cognito-idp", "awscognitoidentityproviderservice":
		return errmap.AWSJSONCognitoIDP
	case "cognito-identity", "awscognitoidentityservice":
		return errmap.AWSJSONCognitoIdentity
	default:
		return errmap.AWSJSONGeneric
	}
}

func buildSourcePrincipal(p *auth.CallerPrincipal) audit.SourcePrincipal {
	if p == nil {
		return audit.SourcePrincipal{}
	}
	return audit.SourcePrincipal{
		Cloud:            string(p.Cloud),
		ARN:              p.ARN,
		AccessKeyID:      p.AccessKeyID,
		ObjectID:         p.ObjectID,
		FederatedSubject: p.FederatedSubject,
		TenantID:         p.TenantID,
	}
}

func buildLayer1Identity(p *auth.CallerPrincipal) audit.GCPIdentity {
	if p == nil {
		return audit.GCPIdentity{Type: audit.GCPIdentityNone}
	}
	id := audit.GCPIdentity{
		Type:      audit.GCPIdentityType(p.GCPIdentityType),
		Principal: p.GCPPrincipal,
	}
	if id.Type == "" {
		id.Type = audit.GCPIdentityNone
	}
	for _, sa := range p.DelegationChain {
		id.DelegationInfo = append(id.DelegationInfo, audit.DelegationHop{
			PrincipalSubject:    p.FederatedSubject,
			ServiceAccountEmail: sa,
		})
	}
	return id
}

func inferAuditCategory(cls protocol.Classification, r *http.Request, cpRes cpguard.Result) audit.OperationCategory {
	switch cpRes.Class {
	case cpguard.ClassControlWrite, cpguard.ClassControlDestructive:
		return audit.CategoryAdminWrite
	case cpguard.ClassControlRead:
		return audit.CategoryAdminRead
	}
	op := strings.ToLower(cls.Operation)
	switch {
	case strings.HasPrefix(op, "create") || strings.HasPrefix(op, "delete") && (strings.Contains(op, "table") || strings.Contains(op, "bucket") || strings.Contains(op, "queue") || strings.Contains(op, "topic") || strings.Contains(op, "bus")):
		return audit.CategoryAdminWrite
	case strings.HasPrefix(op, "describe") || strings.HasPrefix(op, "list"):
		return audit.CategoryAdminRead
	case strings.HasPrefix(op, "get") || strings.HasPrefix(op, "query") || strings.HasPrefix(op, "scan") || strings.HasPrefix(op, "receive") || strings.HasPrefix(op, "decrypt"):
		return audit.CategoryDataRead
	case r.Method == http.MethodGet || r.Method == http.MethodHead:
		return audit.CategoryDataRead
	default:
		return audit.CategoryDataWrite
	}
}

func formatSourceOp(cls protocol.Classification, r *http.Request) string {
	svc := serviceNameForClassification(cls)
	act := actionNameForClassification(cls, r)
	if svc != "" && act != "" {
		return svc + "." + act
	}
	if act != "" {
		return act
	}
	return r.Method
}

func serviceNameForClassification(cls protocol.Classification) string {
	if cls.Service != "" {
		return cls.Service
	}
	if cls.AzureSurface != "" {
		return "azure-" + cls.AzureSurface
	}
	if cls.Protocol == protocol.ProtocolAWSS3RESTXML {
		return "s3"
	}
	return string(cls.Protocol)
}

func actionNameForClassification(cls protocol.Classification, r *http.Request) string {
	if cls.Operation != "" {
		return cls.Operation
	}
	return r.Method
}

func cloudNameForClassification(cls protocol.Classification) string {
	if cls.Protocol == protocol.ProtocolAzureREST || cls.Protocol == protocol.ProtocolAMQPWebSocket {
		return "azure"
	}
	return "aws"
}

// --- ResponseWriter Wrappers (preserving Flusher, Hijacker, Unwrap) ---

type statusCapturingWriter struct {
	http.ResponseWriter
	status         int
	wroteHeader    bool
	suppressDiag   bool
	capturedOrigin string
	captureBody    bool
	maxBody        int
	respBody       bytes.Buffer
}

func newStatusCapturingWriter(w http.ResponseWriter, suppressDiag, captureBody bool, maxBody int) *statusCapturingWriter {
	return &statusCapturingWriter{
		ResponseWriter: w,
		status:         http.StatusOK,
		suppressDiag:   suppressDiag,
		captureBody:    captureBody,
		maxBody:        maxBody,
	}
}

func (w *statusCapturingWriter) WriteHeader(code int) {
	if !w.wroteHeader {
		w.status = code
		w.wroteHeader = true
		if code >= http.StatusBadRequest {
			h := w.ResponseWriter.Header()
			origin := strings.TrimSpace(h.Get(errmap.HeaderBridgeErrorOrigin))
			if origin == "" {
				origin = string(errmap.StatusFallbackOrigin(code))
			}
			w.capturedOrigin = origin
			if w.suppressDiag {
				h.Del(errmap.HeaderBridgeErrorOrigin)
			} else if h.Get(errmap.HeaderBridgeErrorOrigin) == "" {
				h.Set(errmap.HeaderBridgeErrorOrigin, origin)
			}
		}
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusCapturingWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		if w.ResponseWriter.Header().Get("Content-Type") == "" {
			w.ResponseWriter.Header().Set("Content-Type", "application/octet-stream")
		}
		w.ResponseWriter.Header().Set("X-Content-Type-Options", "nosniff")
		w.WriteHeader(http.StatusOK)
	}
	if w.captureBody && w.respBody.Len() < w.maxBody {
		rem := w.maxBody - w.respBody.Len()
		if len(p) <= rem {
			_, _ = w.respBody.Write(p)
		} else {
			_, _ = w.respBody.Write(p[:rem])
		}
	}
	return w.ResponseWriter.Write(p)
}

func (w *statusCapturingWriter) StatusCode() int {
	return w.status
}

func (w *statusCapturingWriter) CapturedOrigin() string {
	if w.capturedOrigin != "" {
		return w.capturedOrigin
	}
	if w.status >= http.StatusBadRequest {
		if v := strings.TrimSpace(w.ResponseWriter.Header().Get(errmap.HeaderBridgeErrorOrigin)); v != "" {
			return v
		}
	}
	return ""
}

func (w *statusCapturingWriter) CapturedBody() []byte {
	if !w.captureBody {
		return nil
	}
	return w.respBody.Bytes()
}

func observeMaxBody(rec *observe.Recorder) int {
	if rec == nil {
		return 0
	}
	return rec.MaxBodyBytes()
}

type restoredBody struct {
	io.Reader
	io.Closer
}

func peekAndRestoreBody(r *http.Request, maxBytes int) []byte {
	if r == nil || r.Body == nil || maxBytes <= 0 {
		return nil
	}
	peeked, err := io.ReadAll(io.LimitReader(r.Body, int64(maxBytes)))
	if len(peeked) > 0 {
		if err != nil {
			r.Body = io.NopCloser(bytes.NewReader(peeked))
			return peeked
		}
		r.Body = restoredBody{
			Reader: io.MultiReader(bytes.NewReader(peeked), r.Body),
			Closer: r.Body,
		}
	}
	return peeked
}

func (w *statusCapturingWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *statusCapturingWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	h, ok := w.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, errors.New("bridgecore: underlying ResponseWriter does not implement http.Hijacker")
	}
	return h.Hijack()
}

func (w *statusCapturingWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// dynamoFramingWriter buffers DynamoDB JSON 1.0 and Smithy rpc-v2-cbor responses
// to guarantee X-Amz-Crc32, X-Amzn-RequestId, and Smithy-Protocol are stamped.
type dynamoFramingWriter struct {
	dst         http.ResponseWriter
	header      http.Header
	buf         bytes.Buffer
	status      int
	wroteHeader bool
	smithyCBOR  bool
}

func newDynamoFramingWriter(dst http.ResponseWriter, smithyCBOR bool) *dynamoFramingWriter {
	return &dynamoFramingWriter{
		dst:        dst,
		header:     make(http.Header),
		status:     http.StatusOK,
		smithyCBOR: smithyCBOR,
	}
}

func (w *dynamoFramingWriter) Header() http.Header { return w.header }

func (w *dynamoFramingWriter) WriteHeader(code int) {
	if !w.wroteHeader {
		w.status = code
		w.wroteHeader = true
	}
}

func (w *dynamoFramingWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	return w.buf.Write(p)
}

func (w *dynamoFramingWriter) flush(headOnly bool) {
	dst := w.dst.Header()
	for k, vals := range w.header {
		cp := make([]string, len(vals))
		copy(cp, vals)
		dst[k] = cp
	}
	body := w.buf.Bytes()
	if w.smithyCBOR {
		if dst.Get("Smithy-Protocol") == "" {
			dst.Set("Smithy-Protocol", protocol.SmithyProtocolRPCv2CBOR)
		}
		if dst.Get("Content-Type") == "" {
			dst.Set("Content-Type", protocol.ContentTypeCBOR)
		}
	}
	if dst.Get("X-Amzn-RequestId") == "" {
		dst.Set("X-Amzn-RequestId", uuid.NewString())
	}
	if dst.Get("X-Amz-Crc32") == "" {
		dst.Set("X-Amz-Crc32", protocol.FormatAWSCrc32Header(protocol.CRC32IEEE(body)))
	}
	if !headOnly {
		dst.Set("Content-Length", strconv.Itoa(len(body)))
	}
	w.dst.WriteHeader(w.status)
	if !headOnly && len(body) > 0 {
		_, _ = w.dst.Write(body)
	}
}

// azureFramingWriter stamps missing X-Ms-Version / X-Ms-Request-Id headers on
// first header write without buffering streaming blob download bodies!
type azureFramingWriter struct {
	http.ResponseWriter
	req     *http.Request
	version string
	stamped bool
}

func (w *azureFramingWriter) stampHeaders() {
	if w.stamped {
		return
	}
	w.stamped = true
	h := w.ResponseWriter.Header()
	if h.Get("X-Ms-Version") == "" || h.Get("X-Ms-Request-Id") == "" {
		opts := protocol.AzureHeaderOptions{
			Version:   w.version,
			RequestID: h.Get("X-Ms-Request-Id"),
		}
		_, _, _ = protocol.SetAzureCommonHeaders(h, w.req, opts)
	}
}

func (w *azureFramingWriter) WriteHeader(code int) {
	w.stampHeaders()
	w.ResponseWriter.WriteHeader(code)
}

func (w *azureFramingWriter) Write(p []byte) (int, error) {
	w.stampHeaders()
	if w.ResponseWriter.Header().Get("Content-Type") == "" {
		w.ResponseWriter.Header().Set("Content-Type", "application/octet-stream")
	}
	w.ResponseWriter.Header().Set("X-Content-Type-Options", "nosniff")
	return w.ResponseWriter.Write(p)
}

func (w *azureFramingWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *azureFramingWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}
