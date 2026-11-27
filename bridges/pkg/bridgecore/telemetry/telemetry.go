package telemetry

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.34.0"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/stats"
)

// Config configures telemetry.Init.
type Config struct {
	ServiceName           string
	ServiceVersion        string
	BridgeName            string
	LogLevel              slog.Level
	LogWriter             io.Writer
	SpanExporter          sdktrace.SpanExporter
	SampleRatio           float64
	SampleNone            bool
	SetGlobalOTel         bool
	InjectXRay            bool
	InjectAzureDiagnostic bool
	InjectCloudTrace      bool
}

// Provider aggregates OpenTelemetry tracing/metrics providers, multi-cloud trace
// propagation, Cloud Logging structured slogger, Prometheus /metrics, and /healthz/*.
type Provider struct {
	TracerProvider *sdktrace.TracerProvider
	MeterProvider  *sdkmetric.MeterProvider
	Propagator     propagation.TextMapPropagator
	Logger         *slog.Logger
	Metrics        *Metrics
	Readiness      *ReadinessRegistry
}

// Init constructs a fully wired telemetry Provider. By default SetGlobalOTel is
// false so parallel test suites remain completely isolated.
func Init(ctx context.Context, cfg Config) (*Provider, error) {
	serviceName := cfg.ServiceName
	if serviceName == "" {
		serviceName = cfg.BridgeName
	}
	if serviceName == "" {
		serviceName = "gcp-migration-bridge"
	}

	resAttrs := []resource.Option{
		resource.WithAttributes(semconv.ServiceName(serviceName)),
	}
	if cfg.ServiceVersion != "" {
		resAttrs = append(resAttrs, resource.WithAttributes(semconv.ServiceVersion(cfg.ServiceVersion)))
	}
	res, err := resource.New(ctx, resAttrs...)
	if err != nil {
		return nil, err
	}

	var sampler sdktrace.Sampler
	switch {
	case cfg.SampleNone:
		sampler = sdktrace.NeverSample()
	case cfg.SampleRatio > 0 && cfg.SampleRatio < 1.0:
		sampler = sdktrace.ParentBased(sdktrace.TraceIDRatioBased(cfg.SampleRatio))
	default:
		sampler = sdktrace.AlwaysSample()
	}

	tpOpts := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sampler),
	}
	if cfg.SpanExporter != nil {
		tpOpts = append(tpOpts, sdktrace.WithSyncer(cfg.SpanExporter))
	}
	tp := sdktrace.NewTracerProvider(tpOpts...)

	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(res),
	)

	prop := BridgePropagator{
		InjectXRay:            cfg.InjectXRay,
		InjectAzureDiagnostic: cfg.InjectAzureDiagnostic,
		InjectCloudTrace:      cfg.InjectCloudTrace,
	}

	if cfg.SetGlobalOTel {
		otel.SetTracerProvider(tp)
		otel.SetMeterProvider(mp)
		otel.SetTextMapPropagator(prop)
	}

	logWriter := cfg.LogWriter
	if logWriter == nil {
		logWriter = os.Stdout
	}
	logger := NewLogger(logWriter, cfg.LogLevel, serviceName)

	return &Provider{
		TracerProvider: tp,
		MeterProvider:  mp,
		Propagator:     prop,
		Logger:         logger,
		Metrics:        NewMetrics(),
		Readiness:      NewReadinessRegistry(),
	}, nil
}

// Shutdown flushes and shuts down the TracerProvider and MeterProvider.
func (p *Provider) Shutdown(ctx context.Context) error {
	if p == nil {
		return nil
	}
	var errs []error
	if p.TracerProvider != nil {
		if err := p.TracerProvider.Shutdown(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if p.MeterProvider != nil {
		if err := p.MeterProvider.Shutdown(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// WrapHTTPHandler instruments next with otelhttp using p's isolated
// TracerProvider, MeterProvider, and multi-cloud BridgePropagator.
func (p *Provider) WrapHTTPHandler(next http.Handler, spanName string, opts ...otelhttp.Option) http.Handler {
	baseOpts := []otelhttp.Option{
		otelhttp.WithTracerProvider(p.TracerProvider),
		otelhttp.WithMeterProvider(p.MeterProvider),
		otelhttp.WithPropagators(p.Propagator),
	}
	baseOpts = append(baseOpts, opts...)
	return otelhttp.NewHandler(next, spanName, baseOpts...)
}

// GRPCClientStatsHandler returns an otelgrpc client stats.Handler wired to p.
func (p *Provider) GRPCClientStatsHandler() stats.Handler {
	return otelgrpc.NewClientHandler(
		otelgrpc.WithTracerProvider(p.TracerProvider),
		otelgrpc.WithMeterProvider(p.MeterProvider),
		otelgrpc.WithPropagators(p.Propagator),
	)
}

// GRPCServerStatsHandler returns an otelgrpc server stats.Handler wired to p.
func (p *Provider) GRPCServerStatsHandler() stats.Handler {
	return otelgrpc.NewServerHandler(
		otelgrpc.WithTracerProvider(p.TracerProvider),
		otelgrpc.WithMeterProvider(p.MeterProvider),
		otelgrpc.WithPropagators(p.Propagator),
	)
}

// NewLogger constructs a Cloud Logging-compatible structured JSON *slog.Logger
// mapping time -> timestamp (RFC3339Nano), level -> severity (DEBUG/INFO/WARNING/ERROR),
// and msg -> message.
func NewLogger(w io.Writer, level slog.Level, serviceName string) *slog.Logger {
	if w == nil {
		w = os.Stdout
	}
	h := slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level: level,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) > 0 {
				return a
			}
			switch a.Key {
			case slog.TimeKey:
				a.Key = "timestamp"
				if t, ok := a.Value.Any().(time.Time); ok {
					a.Value = slog.StringValue(t.UTC().Format(time.RFC3339Nano))
				}
			case slog.LevelKey:
				a.Key = "severity"
				if lvl, ok := a.Value.Any().(slog.Level); ok {
					a.Value = slog.StringValue(cloudLoggingSeverity(lvl))
				}
			case slog.MessageKey:
				a.Key = "message"
			}
			return a
		},
	})
	logger := slog.New(h)
	if serviceName != "" {
		logger = logger.With(slog.String("service", serviceName))
	}
	return logger
}

func cloudLoggingSeverity(lvl slog.Level) string {
	switch {
	case lvl < slog.LevelInfo:
		return "DEBUG"
	case lvl < slog.LevelWarn:
		return "INFO"
	case lvl < slog.LevelError:
		return "WARNING"
	default:
		return "ERROR"
	}
}

// LoggerWithContext enriches base with trace_id and span_id attributes whenever
// ctx carries a valid OpenTelemetry SpanContext.
func LoggerWithContext(ctx context.Context, base *slog.Logger) *slog.Logger {
	if base == nil {
		base = slog.Default()
	}
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return base
	}
	return base.With(
		slog.String("trace_id", sc.TraceID().String()),
		slog.String("span_id", sc.SpanID().String()),
	)
}
