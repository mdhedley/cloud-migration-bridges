package bridgecore

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

const (
	defaultReadHeaderTimeout = 10 * time.Second
	defaultIdleTimeout       = 120 * time.Second
	defaultShutdownTimeout   = 25 * time.Second
)

// ShutdownHook is invoked during Server.Shutdown after active HTTP requests
// have drained (e.g., stopping lease.Manager, zero-wiping caches, closing JWKS).
type ShutdownHook func(ctx context.Context) error

// ServerOptions configures NewServer.
type ServerOptions struct {
	Pipeline          *Pipeline
	ReadHeaderTimeout time.Duration // Default: 10s
	IdleTimeout       time.Duration // Default: 120s
	DrainDelay        time.Duration // Default: 0 (set >0 in prod for LB readiness propagation)
	ShutdownTimeout   time.Duration // Default: 25s (must exceed DrainDelay)
	DisableH2C        bool          // Default false => Go 1.24 native HTTP/1.1 + h2c enabled
	ShutdownHooks     []ShutdownHook
}

// Server wraps Pipeline in a Go 1.24 native HTTP/1.1 + h2c http.Server with
// immediate /healthz/ready drain (503), graceful connection draining, ordered
// shutdown hooks, and telemetry flushing.
type Server struct {
	pipeline        *Pipeline
	httpServer      *http.Server
	metricsServer   *http.Server
	certPEM         []byte
	drainDelay      time.Duration
	shutdownTimeout time.Duration

	mu                sync.Mutex
	listenAddr        string
	metricsListenAddr string
	hooks             []ShutdownHook
	shutdownOnce      sync.Once
	shutdownErr       error
}

// NewServer validates opts.Pipeline.Config (including WORKLOAD_PASSTHROUGH
// loopback enforcement and TLS configuration) and configures Go 1.24 native
// HTTP/1.1 + HTTP/2 (TLS ALPN when TLS is enabled, or h2c otherwise).
func NewServer(opts ServerOptions) (*Server, error) {
	if opts.Pipeline == nil {
		return nil, errors.New("bridgecore: Server requires a non-nil Pipeline")
	}
	if err := opts.Pipeline.Config.Validate(); err != nil {
		return nil, err
	}

	tlsMat, err := resolveTLSMaterial(opts.Pipeline.Config)
	if err != nil {
		return nil, err
	}

	readHeaderTimeout := opts.ReadHeaderTimeout
	if readHeaderTimeout <= 0 {
		readHeaderTimeout = defaultReadHeaderTimeout
	}
	idleTimeout := opts.IdleTimeout
	if idleTimeout <= 0 {
		idleTimeout = defaultIdleTimeout
	}

	protos := new(http.Protocols)
	protos.SetHTTP1(true)
	protos.SetHTTP2(true)
	if tlsMat == nil && !opts.DisableH2C {
		// Go 1.24 native unencrypted HTTP/2 (h2c) with zero x/net dependency.
		protos.SetUnencryptedHTTP2(true)
	}

	var (
		handler http.Handler = opts.Pipeline
		tlsCfg  *tls.Config
		certPEM []byte
	)
	if tlsMat != nil {
		tlsCfg = tlsMat.tlsConfig
		certPEM = bytes.Clone(tlsMat.certPEM)
		handler = wrapEmulatorPEMHandler(opts.Pipeline, certPEM)
	}

	srv := &http.Server{
		Addr:              opts.Pipeline.Config.ListenAddr,
		Handler:           handler,
		TLSConfig:         tlsCfg,
		ReadHeaderTimeout: readHeaderTimeout,
		IdleTimeout:       idleTimeout,
		Protocols:         protos,
	}

	hooks := make([]ShutdownHook, len(opts.ShutdownHooks))
	copy(hooks, opts.ShutdownHooks)

	drainDelay := opts.DrainDelay
	if drainDelay <= 0 && opts.Pipeline.Config.ShutdownDrainDelay > 0 {
		drainDelay = opts.Pipeline.Config.ShutdownDrainDelay
	}
	shutTimeout := opts.ShutdownTimeout
	if shutTimeout <= 0 {
		shutTimeout = opts.Pipeline.Config.ShutdownTimeout
	}
	if shutTimeout <= 0 {
		shutTimeout = defaultShutdownTimeout
	}

	var metricsSrv *http.Server
	if mAddr := strings.TrimSpace(opts.Pipeline.Config.MetricsListenAddr); mAddr != "" {
		mux := http.NewServeMux()
		mux.Handle("/metrics", opts.Pipeline.Telemetry.Metrics.Handler())
		mux.Handle("/healthz/live", telemetry.LivenessHandler())
		mux.Handle("/healthz/ready", opts.Pipeline.Telemetry.Readiness.Handler())
		metricsSrv = &http.Server{
			Addr:              mAddr,
			Handler:           mux,
			ReadHeaderTimeout: readHeaderTimeout,
			IdleTimeout:       idleTimeout,
		}
	}

	return &Server{
		pipeline:          opts.Pipeline,
		httpServer:        srv,
		metricsServer:     metricsSrv,
		certPEM:           certPEM,
		drainDelay:        drainDelay,
		shutdownTimeout:   shutTimeout,
		listenAddr:        opts.Pipeline.Config.ListenAddr,
		metricsListenAddr: strings.TrimSpace(opts.Pipeline.Config.MetricsListenAddr),
		hooks:             hooks,
	}, nil
}

// TLSEnabled reports whether the server is configured to terminate TLS.
func (s *Server) TLSEnabled() bool {
	return s != nil && s.httpServer != nil && s.httpServer.TLSConfig != nil
}

// CertPEM returns a copy of the active PEM certificate chain served at
// /_explorer/emulator.pem when TLS is enabled, or nil otherwise.
func (s *Server) CertPEM() []byte {
	if s == nil || len(s.certPEM) == 0 {
		return nil
	}
	return bytes.Clone(s.certPEM)
}

func wrapEmulatorPEMHandler(next http.Handler, certPEM []byte) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if (r.Method == http.MethodGet || r.Method == http.MethodHead) &&
			r.URL != nil && r.URL.Path == "/_explorer/emulator.pem" &&
			!hasCloudProtocolHeaders(r) {
			w.Header().Set("Content-Type", "application/x-pem-file")
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("Content-Length", strconv.Itoa(len(certPEM)))
			w.WriteHeader(http.StatusOK)
			if r.Method != http.MethodHead {
				_, _ = w.Write(certPEM)
			}
			return
		}
		next.ServeHTTP(w, r)
	})
}

// Addr returns the bound listener address once Start/Serve is running (or the
// configured ListenAddr before bind).
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listenAddr
}

// MetricsAddr returns the bound isolated metrics listener address when
// Config.MetricsListenAddr is configured, or "" otherwise.
func (s *Server) MetricsAddr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.metricsListenAddr
}

// ServeMetrics accepts incoming connections on ln for the dedicated metrics
// listener (when Config.MetricsListenAddr is configured).
func (s *Server) ServeMetrics(ln net.Listener) error {
	if s.metricsServer == nil {
		return errors.New("bridgecore: dedicated metrics listener is not configured")
	}
	s.mu.Lock()
	s.metricsListenAddr = ln.Addr().String()
	s.mu.Unlock()
	err := s.metricsServer.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// RegisterShutdownHook registers a cleanup hook executed during Shutdown.
func (s *Server) RegisterShutdownHook(fn ShutdownHook) {
	if fn == nil {
		return
	}
	s.mu.Lock()
	s.hooks = append(s.hooks, fn)
	s.mu.Unlock()
}

// Start validates config, opens the TCP listener on Config.ListenAddr, and
// serves HTTP/1.1 + h2c traffic until ctx is cancelled or Shutdown is called.
func (s *Server) Start(ctx context.Context) error {
	if err := s.pipeline.Config.Validate(); err != nil {
		return err
	}
	ln, err := net.Listen("tcp", s.pipeline.Config.ListenAddr)
	if err != nil {
		return err
	}

	var metricsErrCh chan error
	if s.metricsServer != nil {
		mln, merr := net.Listen("tcp", s.pipeline.Config.MetricsListenAddr)
		if merr != nil {
			_ = ln.Close()
			return merr
		}
		metricsErrCh = make(chan error, 1)
		go func() {
			metricsErrCh <- s.ServeMetrics(mln)
		}()
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- s.Serve(ln)
	}()

	select {
	case err := <-errCh:
		if s.metricsServer != nil {
			_ = s.metricsServer.Close()
			<-metricsErrCh
		}
		return err
	case err := <-metricsErrCh:
		shutCtx, cancel := context.WithTimeout(context.Background(), s.shutdownTimeout)
		defer cancel()
		_ = s.Shutdown(shutCtx)
		<-errCh
		return err
	case <-ctx.Done():
		shutTimeout := s.shutdownTimeout
		if shutTimeout <= 0 {
			shutTimeout = defaultShutdownTimeout
		}
		if s.drainDelay > 0 && shutTimeout <= s.drainDelay {
			shutTimeout = s.drainDelay + 5*time.Second
		}
		shutCtx, cancel := context.WithTimeout(context.Background(), shutTimeout)
		defer cancel()
		shutErr := s.Shutdown(shutCtx)
		serveErr := <-errCh
		var mErr error
		if metricsErrCh != nil {
			mErr = <-metricsErrCh
		}
		return errors.Join(serveErr, mErr, shutErr)
	}
}

// Serve accepts incoming connections on ln (ideal for ephemeral :0 tests).
// Returns nil on graceful http.ErrServerClosed.
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	s.listenAddr = ln.Addr().String()
	s.mu.Unlock()

	if s.httpServer.TLSConfig != nil {
		err := s.httpServer.ServeTLS(ln, "", "")
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}

	if s.httpServer.Protocols != nil && s.httpServer.Protocols.UnencryptedHTTP2() && s.httpServer.ReadHeaderTimeout > 0 {
		ln = &prefaceTimeoutListener{
			Listener:          ln,
			readHeaderTimeout: s.httpServer.ReadHeaderTimeout,
		}
	}

	err := s.httpServer.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Shutdown executes the deterministic graceful shutdown sequence:
//  1. Immediately transition /healthz/ready to 503 Service Unavailable ("draining").
//  2. Optionally wait DrainDelay (respecting ctx.Done).
//  3. Drain in-flight HTTP/1.1 & h2c requests via httpServer.Shutdown(ctx).
//  4. Run registered ShutdownHooks in LIFO order.
//  5. Flush and shut down Telemetry providers last.
func (s *Server) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.shutdownOnce.Do(func() {
		var errs []error

		// 1. Immediate readiness drain -> /healthz/ready returns 503.
		if s.pipeline.Telemetry != nil && s.pipeline.Telemetry.Readiness != nil {
			s.pipeline.Telemetry.Readiness.SetDraining(true)
		}

		// 2. Optional load-balancer drain delay.
		if s.drainDelay > 0 {
			timer := time.NewTimer(s.drainDelay)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				errs = append(errs, ctx.Err())
			}
		}

		// 3. Graceful HTTP drain (data-plane + dedicated metrics listener if configured).
		if err := s.httpServer.Shutdown(ctx); err != nil {
			errs = append(errs, err)
		}
		if s.metricsServer != nil {
			if err := s.metricsServer.Shutdown(ctx); err != nil {
				errs = append(errs, err)
			}
		}

		// 4. Execute shutdown hooks in LIFO order.
		s.mu.Lock()
		hooks := make([]ShutdownHook, len(s.hooks))
		copy(hooks, s.hooks)
		s.mu.Unlock()
		for i := len(hooks) - 1; i >= 0; i-- {
			if err := hooks[i](ctx); err != nil {
				errs = append(errs, err)
			}
		}

		// 5. Flush telemetry last.
		if s.pipeline.Telemetry != nil {
			if err := s.pipeline.Telemetry.Shutdown(ctx); err != nil {
				errs = append(errs, err)
			}
		}

		s.shutdownErr = errors.Join(errs...)
	})
	return s.shutdownErr
}

var http2ClientPreface = []byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")

type prefaceTimeoutListener struct {
	net.Listener
	readHeaderTimeout time.Duration
}

func (l *prefaceTimeoutListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	// Go 1.24 net/http does not apply ReadHeaderTimeout before maybeServeUnencryptedHTTP2
	// peeks the 24-byte h2c preface; arm it on accept and disarm once h2c preface completes.
	_ = conn.SetReadDeadline(time.Now().Add(l.readHeaderTimeout))
	return &prefaceTimeoutConn{Conn: conn}, nil
}

type prefaceTimeoutConn struct {
	net.Conn
	done       atomic.Bool
	mu         sync.Mutex
	prefaceOff int
}

func (c *prefaceTimeoutConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 && !c.done.Load() {
		c.mu.Lock()
		if !c.done.Load() {
			rem := len(http2ClientPreface) - c.prefaceOff
			check := n
			if check > rem {
				check = rem
			}
			if !bytes.Equal(p[:check], http2ClientPreface[c.prefaceOff:c.prefaceOff+check]) {
				// Not an h2c preface; keep the armed ReadHeaderTimeout deadline until
				// net/http's readRequest takes over via SetReadDeadline.
				c.done.Store(true)
			} else {
				c.prefaceOff += check
				if c.prefaceOff == len(http2ClientPreface) {
					// Full h2c preface observed; clear the preface deadline before handing
					// off to Go 1.24's http2Server (which skips clearing when ReadTimeout==0).
					c.done.Store(true)
					_ = c.Conn.SetReadDeadline(time.Time{})
				}
			}
		}
		c.mu.Unlock()
	}
	return n, err
}

func (c *prefaceTimeoutConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.done.Store(true)
	return c.Conn.SetReadDeadline(t)
}

func (c *prefaceTimeoutConn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.done.Store(true)
	return c.Conn.SetDeadline(t)
}

func (c *prefaceTimeoutConn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return errors.ErrUnsupported
}

func (c *prefaceTimeoutConn) NetConn() net.Conn {
	return c.Conn
}
