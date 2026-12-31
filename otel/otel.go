package otel

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/lens077/go-connect-kit/meta"
	"github.com/lens077/go-connect-kit/otelguard"
	redisotel "github.com/redis/go-redis/extra/redisotel-native/v9"
	otelruntime "go.opentelemetry.io/contrib/instrumentation/runtime"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/log/global"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

const (
	defaultSampleRatio    = 1.0
	defaultMetricInterval = 30 * time.Second

	// attributeValueDepthLimit pins the depth cap for span and log attribute
	// values. otel v1.47 introduced the limit with a default of 64; writing it
	// down keeps our exported attribute shape identical even if upstream changes
	// that default later. It costs nothing here: values are flat except the
	// semconv scratch maps.
	attributeValueDepthLimit = 64
	// metricMaxExportBatchSize bounds a single OTLP metric export. The SDK default
	// is unlimited, so a cardinality spike can turn one collection cycle into a
	// multi-megabyte request; capping it trades extra requests for bounded memory.
	metricMaxExportBatchSize = 10000
	// otlpMaxResponseSize restates the exporter default (4 MiB). The limit cannot
	// be disabled upstream, so an explicit number is what stops a future default
	// change from silently loosening it.
	otlpMaxResponseSize = 4 << 20
)

// TLSOptions is the provider-neutral TLS configuration shared by OTLP signals.
type TLSOptions struct {
	Enabled            bool
	InsecureSkipVerify bool
	CAPEM              string
}

// TraceOptions configures OTLP trace export.
type TraceOptions struct {
	Endpoint    string
	SampleRatio *float64
	TLS         TLSOptions
}

// MetricOptions configures OTLP metric export.
type MetricOptions struct {
	Endpoint       string
	ExportInterval time.Duration
	TLS            TLSOptions
	// Guard wraps the metric exporter in otelguard: backoff, circuit breaking
	// and ntfy alerts. Nil means the defaults from otelguard.ConfigFromEnv(),
	// so a service is protected without any code of its own; set Disabled to
	// opt out (also possible with OTEL_GUARD_DISABLED=true).
	Guard *otelguard.Config
}

// LoggingOptions configures OTLP log export.
type LoggingOptions struct {
	Endpoint string
	TLS      TLSOptions
}

// Options composes only the signals a caller needs. A nil signal is disabled.
type Options struct {
	Trace            *TraceOptions
	Metric           *MetricOptions
	Logging          *LoggingOptions
	ServiceNamespace string
	RuntimeMetrics   bool
}

type shutdownGroup struct {
	once  sync.Once
	funcs []func(context.Context) error
	err   error
}

func (group *shutdownGroup) add(shutdown func(context.Context) error) {
	group.funcs = append(group.funcs, shutdown)
}

func (group *shutdownGroup) shutdown(ctx context.Context) error {
	group.once.Do(func() {
		for index := len(group.funcs) - 1; index >= 0; index-- {
			group.err = errors.Join(group.err, group.funcs[index](ctx))
		}
		group.funcs = nil
	})
	return group.err
}

type sdkLifecycle struct {
	mu       sync.RWMutex
	shutdown func(context.Context) error
}

func (sdk *sdkLifecycle) setShutdown(shutdown func(context.Context) error) {
	sdk.mu.Lock()
	sdk.shutdown = shutdown
	sdk.mu.Unlock()
}

func (sdk *sdkLifecycle) stop(ctx context.Context) error {
	sdk.mu.RLock()
	shutdown := sdk.shutdown
	sdk.mu.RUnlock()
	if shutdown == nil {
		return nil
	}
	return shutdown(ctx)
}

// Module eagerly registers lifecycle hooks, initializes OpenTelemetry on start,
// and provides the idempotent shutdown function for explicit flush points.
var Module = fx.Module("otel",
	fx.Provide(func(lc fx.Lifecycle, info meta.AppInfo, options Options, logger *zap.Logger) func(context.Context) error {
		sdk := &sdkLifecycle{}
		lc.Append(fx.Hook{
			OnStart: func(ctx context.Context) error {
				shutdown, err := SetupOTelSDK(ctx, info, options, logger)
				if err != nil {
					return err
				}
				sdk.setShutdown(shutdown)
				return nil
			},
			OnStop: sdk.stop,
		})
		return sdk.stop
	}),
	fx.Invoke(func(_ func(context.Context) error) {}),
)

// SetupOTelSDK initializes the configured trace, metric, and log export pipelines.
func SetupOTelSDK(ctx context.Context, info meta.AppInfo, options Options, logger *zap.Logger) (func(context.Context) error, error) {
	if options.Trace == nil && options.Metric == nil && options.Logging == nil {
		logger.Info("observability is disabled, skipping OpenTelemetry setup")
		return func(context.Context) error { return nil }, nil
	}

	shutdowns := &shutdownGroup{}
	shutdown := shutdowns.shutdown

	// SDK-internal failures stay off the bridged application logger: sending an
	// exporter failure through the application logger feeds it back into the
	// same failing OTLP log pipeline. With a metric guard installed they are
	// filtered (silent while the circuit is open, one warning per interval
	// otherwise); without one the default stderr handler stays in place.
	otel.SetTextMapPropagator(newPropagator())

	var guards []*otelguard.GuardedExporter

	res, err := newResource(info, options.ServiceNamespace)
	if err != nil {
		return shutdown, errors.Join(err, shutdown(ctx))
	}

	if options.Trace != nil {
		tracerProvider, err := newTracerProvider(ctx, res, *options.Trace, logger)
		if err != nil {
			return shutdown, errors.Join(err, shutdown(ctx))
		}
		shutdowns.add(tracerProvider.Shutdown)
		otel.SetTracerProvider(tracerProvider)
	}

	if options.Metric != nil {
		meterProvider, guard, err := newMeterProvider(ctx, res, info, *options.Metric, options.RuntimeMetrics, logger)
		if err != nil {
			return shutdown, errors.Join(err, shutdown(ctx))
		}
		shutdowns.add(meterProvider.Shutdown)
		otel.SetMeterProvider(meterProvider)

		if guard != nil {
			guards = append(guards, guard)
		}

		if options.RuntimeMetrics {
			if err := otelruntime.Start(); err != nil {
				return shutdown, errors.Join(err, shutdown(ctx))
			}
		}
	}

	if options.Logging != nil {
		loggerProvider, err := newLoggerProvider(ctx, res, *options.Logging, logger)
		if err != nil {
			return shutdown, errors.Join(err, shutdown(ctx))
		}
		shutdowns.add(loggerProvider.Shutdown)
		global.SetLoggerProvider(loggerProvider)
	}

	// Installed once every signal is wired, so the predicate sees them all.
	if len(guards) > 0 {
		otel.SetErrorHandler(otelguard.NewSilentErrorHandler(anyGuardOpen(guards), logger, guards[0].Config().ErrorLogInterval))
	}

	return shutdown, nil
}

func tlsClientConfig(options TLSOptions, logger *zap.Logger) *tls.Config {
	if !options.Enabled {
		return nil
	}

	config := &tls.Config{InsecureSkipVerify: options.InsecureSkipVerify}
	if !options.InsecureSkipVerify && options.CAPEM != "" {
		pool := x509.NewCertPool()
		if pool.AppendCertsFromPEM([]byte(options.CAPEM)) {
			config.RootCAs = pool
		} else {
			logger.Error("failed to append ca cert, falling back to system roots")
		}
	}
	return config
}

// The schema here must match resource.Default() in the selected OTel SDK.
// Keep the semantic-convention import aligned when upgrading the SDK;
// resource.Merge deliberately returns an error for genuinely mixed schemas.
func newResource(info meta.AppInfo, namespace string) (*resource.Resource, error) {
	otelAttributes := []attribute.KeyValue{
		semconv.ServiceName(info.Name),
		semconv.ServiceVersion(info.Version),
		semconv.AppBuildID(meta.Version),
		semconv.ServiceInstanceID(info.ID),
		semconv.DeploymentEnvironmentNameKey.String(info.Environment),
		semconv.HostIP(info.Host),
		semconv.ProcessRuntimeName("go"),
		semconv.ProcessRuntimeVersion(runtime.Version()),
	}
	if namespace != "" {
		otelAttributes = append(otelAttributes, semconv.ServiceNamespace(namespace))
	}
	return resource.Merge(
		resource.Default(),
		resource.NewWithAttributes(semconv.SchemaURL, otelAttributes...),
	)
}

func newPropagator() propagation.TextMapPropagator {
	return propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	)
}

var sqlcQueryNameRE = regexp.MustCompile(`--\s*name:\s*(\S+)`)

// SQLSpanName returns a bounded, useful span name for sqlc and handwritten SQL.
func SQLSpanName(statement string) string {
	if match := sqlcQueryNameRE.FindStringSubmatch(statement); match != nil {
		return match[1]
	}

	for line := range strings.SplitSeq(statement, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "--") {
			continue
		}
		if index := strings.IndexAny(line, " \t("); index > 0 {
			return line[:index]
		}
		return line
	}
	return "unknown"
}

func sampleRatio(options TraceOptions, logger *zap.Logger) float64 {
	if options.SampleRatio == nil {
		return defaultSampleRatio
	}

	ratio := *options.SampleRatio
	switch {
	case ratio < 0:
		logger.Warn("trace.sample_ratio below 0, clamped to 0", zap.Float64("configured", ratio))
		return 0
	case ratio > 1:
		logger.Warn("trace.sample_ratio above 1, clamped to 1", zap.Float64("configured", ratio))
		return 1
	default:
		return ratio
	}
}

func newTracerProvider(ctx context.Context, res *resource.Resource, options TraceOptions, logger *zap.Logger) (*trace.TracerProvider, error) {
	exporterOptions := []otlptracehttp.Option{
		otlptracehttp.WithEndpoint(options.Endpoint),
		otlptracehttp.WithCompression(otlptracehttp.GzipCompression),
		otlptracehttp.WithMaxResponseSize(otlpMaxResponseSize),
	}
	if tlsConfig := tlsClientConfig(options.TLS, logger); tlsConfig != nil {
		exporterOptions = append(exporterOptions, otlptracehttp.WithTLSClientConfig(tlsConfig))
	} else {
		exporterOptions = append(exporterOptions, otlptracehttp.WithInsecure())
	}

	exporter, err := otlptracehttp.New(ctx, exporterOptions...)
	if err != nil {
		return nil, err
	}

	ratio := sampleRatio(options, logger)
	logger.Info("trace sampler configured", zap.Float64("ratio", ratio))
	return trace.NewTracerProvider(
		trace.WithSampler(trace.ParentBased(trace.TraceIDRatioBased(ratio))),
		trace.WithResource(res),
		trace.WithAttributeValueDepthLimit(attributeValueDepthLimit),
		trace.WithSpanProcessor(trace.NewBatchSpanProcessor(exporter)),
	), nil
}

func newMeterProvider(ctx context.Context, res *resource.Resource, info meta.AppInfo, options MetricOptions, runtimeMetrics bool, logger *zap.Logger) (*metric.MeterProvider, *otelguard.GuardedExporter, error) {
	exporterOptions := []otlpmetrichttp.Option{
		otlpmetrichttp.WithEndpoint(options.Endpoint),
		otlpmetrichttp.WithCompression(otlpmetrichttp.GzipCompression),
		otlpmetrichttp.WithMaxResponseSize(otlpMaxResponseSize),
	}
	if tlsConfig := tlsClientConfig(options.TLS, logger); tlsConfig != nil {
		exporterOptions = append(exporterOptions, otlpmetrichttp.WithTLSClientConfig(tlsConfig))
	} else {
		exporterOptions = append(exporterOptions, otlpmetrichttp.WithInsecure())
	}

	inner, err := otlpmetrichttp.New(ctx, exporterOptions...)
	if err != nil {
		return nil, nil, err
	}

	var exporter metric.Exporter = inner
	var guard *otelguard.GuardedExporter
	if guardConfig := resolveGuardConfig(options.Guard, info.Name, options.Endpoint); guardConfig != nil {
		guard = otelguard.New(inner, *guardConfig, otelguard.WithLogger(logger))
		exporter = guard
	}

	interval := options.ExportInterval
	if interval <= 0 {
		interval = defaultMetricInterval
	}
	readerOptions := []metric.PeriodicReaderOption{
		metric.WithInterval(interval),
		metric.WithMaxExportBatchSize(metricMaxExportBatchSize),
	}
	if runtimeMetrics {
		readerOptions = append(readerOptions, metric.WithProducer(otelruntime.NewProducer()))
	}
	logger.Info("metric exporter configured", zap.Duration("interval", interval), zap.Bool("guarded", guard != nil))
	return metric.NewMeterProvider(
		metric.WithResource(res),
		metric.WithReader(metric.NewPeriodicReader(exporter, readerOptions...)),
	), guard, nil
}

// resolveGuardConfig decides whether the metric exporter is guarded. Guarding
// is the default: the guard is what keeps a broken OTLP endpoint from printing
// an export error on every collection cycle, so a service that only maps its
// endpoint is protected without adding code. An explicit Guard replaces the
// environment-derived config entirely; Config.Disabled (or
// OTEL_GUARD_DISABLED) opts back out and keeps the raw exporter.
func resolveGuardConfig(configured *otelguard.Config, service, endpoint string) *otelguard.Config {
	guardConfig := otelguard.ConfigFromEnv()
	if configured != nil {
		guardConfig = *configured
	}
	if guardConfig.Disabled {
		return nil
	}
	if guardConfig.Service == "" {
		guardConfig.Service = service
	}
	if guardConfig.Endpoint == "" {
		guardConfig.Endpoint = endpoint
	}
	return &guardConfig
}

// anyGuardOpen reports whether any guarded exporter is open. It is passed to the
// global error handler after every signal is wired, so the predicate covers all
// guards created in this setup.
func anyGuardOpen(guards []*otelguard.GuardedExporter) func() bool {
	return func() bool {
		for _, guard := range guards {
			if guard.IsOpen() {
				return true
			}
		}
		return false
	}
}

var redisOTelOnce sync.Once

// EnsureRedisInstrumentation enables go-redis metrics once per process.
func EnsureRedisInstrumentation(logger *zap.Logger) {
	redisOTelOnce.Do(func() {
		config := redisotel.NewConfig().WithEnabled(true)
		if err := redisotel.GetObservabilityInstance().Init(config); err != nil {
			logger.Error("failed to init redis otel instrumentation", zap.Error(err))
		}
	})
}

func newLoggerProvider(ctx context.Context, res *resource.Resource, options LoggingOptions, logger *zap.Logger) (*sdklog.LoggerProvider, error) {
	exporterOptions := []otlploghttp.Option{
		otlploghttp.WithEndpoint(options.Endpoint),
		otlploghttp.WithCompression(otlploghttp.GzipCompression),
		otlploghttp.WithMaxResponseSize(otlpMaxResponseSize),
	}
	if tlsConfig := tlsClientConfig(options.TLS, logger); tlsConfig != nil {
		exporterOptions = append(exporterOptions, otlploghttp.WithTLSClientConfig(tlsConfig))
	} else {
		exporterOptions = append(exporterOptions, otlploghttp.WithInsecure())
	}

	exporter, err := otlploghttp.New(ctx, exporterOptions...)
	if err != nil {
		return nil, err
	}
	return sdklog.NewLoggerProvider(
		sdklog.WithResource(res),
		sdklog.WithAttributeValueDepthLimit(attributeValueDepthLimit),
		sdklog.WithProcessor(sdklog.NewBatchProcessor(exporter)),
	), nil
}
