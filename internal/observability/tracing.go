package observability

import (
	"context"
	"net/http"
	"os"
	"strings"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
	"go.opentelemetry.io/otel/trace"
)

const defaultServiceName = "llm-inference-gateway"

// Tracing instruments inbound gateway requests and outbound provider calls.
// Export is opt-in so local development does not require a trace collector.
type Tracing struct {
	provider   trace.TracerProvider
	propagator propagation.TextMapPropagator
	shutdown   func(context.Context) error
	enabled    bool
}

func NewTracing(ctx context.Context) (*Tracing, error) {
	propagator := propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	)
	if !traceExportConfigured() {
		return newTracing(trace.NewNoopTracerProvider(), propagator, false, nil), nil
	}

	exporter, err := otlptracehttp.New(ctx)
	if err != nil {
		return nil, err
	}

	serviceName := strings.TrimSpace(os.Getenv("OTEL_SERVICE_NAME"))
	if serviceName == "" {
		serviceName = defaultServiceName
	}
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(resource.NewWithAttributes(
			semconv.SchemaURL,
			semconv.ServiceName(serviceName),
		)),
	)

	return newTracing(provider, propagator, true, provider.Shutdown), nil
}

func newTracing(
	provider trace.TracerProvider,
	propagator propagation.TextMapPropagator,
	enabled bool,
	shutdown func(context.Context) error,
) *Tracing {
	if shutdown == nil {
		shutdown = func(context.Context) error { return nil }
	}
	return &Tracing{
		provider:   provider,
		propagator: propagator,
		shutdown:   shutdown,
		enabled:    enabled,
	}
}

func (t *Tracing) Handler(next http.Handler) http.Handler {
	return otelhttp.NewHandler(
		next,
		"gateway.http",
		otelhttp.WithTracerProvider(t.provider),
		otelhttp.WithPropagators(t.propagator),
	)
}

func (t *Tracing) Transport(base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	return otelhttp.NewTransport(
		base,
		otelhttp.WithTracerProvider(t.provider),
		otelhttp.WithPropagators(t.propagator),
	)
}

func (t *Tracing) Enabled() bool {
	return t.enabled
}

func (t *Tracing) Shutdown(ctx context.Context) error {
	return t.shutdown(ctx)
}

func traceExportConfigured() bool {
	return strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")) != "" ||
		strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")) != ""
}
