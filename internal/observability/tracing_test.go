package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestNewTracingIsDisabledWithoutExporterEndpoint(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")

	tracing, err := NewTracing(context.Background())
	if err != nil {
		t.Fatalf("create tracing: %v", err)
	}
	if tracing.Enabled() {
		t.Error("tracing is enabled without an OTLP endpoint")
	}
	if err := tracing.Shutdown(context.Background()); err != nil {
		t.Errorf("shut down disabled tracing: %v", err)
	}
}

func TestTracingHandlerPreservesStreamingFlush(t *testing.T) {
	t.Parallel()

	tracing := newTracing(
		trace.NewNoopTracerProvider(),
		propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}),
		false,
		nil,
	)
	handler := tracing.Handler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Fatal("tracing middleware removed http.Flusher support")
		}
		_, _ = w.Write([]byte("event: ready\n\n"))
		flusher.Flush()
	}))

	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/v1/chat/stream", nil))

	if !response.Flushed {
		t.Error("traced stream response was not flushed")
	}
}

func TestTracingConnectsGatewayProviderAndLog(t *testing.T) {
	t.Parallel()

	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	tracing := newTracing(
		provider,
		propagation.NewCompositeTextMapPropagator(
			propagation.TraceContext{},
			propagation.Baggage{},
		),
		true,
		provider.Shutdown,
	)

	var propagatedTraceParent string
	client := &http.Client{Transport: tracing.Transport(roundTripFunc(func(request *http.Request) (*http.Response, error) {
		propagatedTraceParent = request.Header.Get("traceparent")
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader("ok")),
		}, nil
	}))}

	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	metrics := NewHTTPMetrics()
	app := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request, err := http.NewRequestWithContext(r.Context(), http.MethodPost, "https://api.cohere.test/v2/chat", nil)
		if err != nil {
			t.Fatalf("create provider request: %v", err)
		}
		response, err := client.Do(request)
		if err != nil {
			t.Fatalf("send provider request: %v", err)
		}
		_ = response.Body.Close()
		w.WriteHeader(http.StatusNoContent)
	})
	handler := tracing.Handler(metrics.Middleware(logger, app))
	handler.ServeHTTP(
		httptest.NewRecorder(),
		httptest.NewRequest(http.MethodPost, "/v1/chat", nil),
	)

	if propagatedTraceParent == "" {
		t.Fatal("provider request does not contain a traceparent header")
	}

	var serverSpan, clientSpan *tracetest.SpanStub
	spans := exporter.GetSpans()
	for i := range spans {
		switch spans[i].SpanKind {
		case trace.SpanKindServer:
			serverSpan = &spans[i]
		case trace.SpanKindClient:
			clientSpan = &spans[i]
		}
	}
	if serverSpan == nil || clientSpan == nil {
		t.Fatalf("span kinds = %#v, want one server span and one client span", spans)
	}
	if clientSpan.Parent.SpanID() != serverSpan.SpanContext.SpanID() {
		t.Errorf("client parent span = %s, want server span %s", clientSpan.Parent.SpanID(), serverSpan.SpanContext.SpanID())
	}
	if clientSpan.SpanContext.TraceID() != serverSpan.SpanContext.TraceID() {
		t.Errorf("client trace = %s, want server trace %s", clientSpan.SpanContext.TraceID(), serverSpan.SpanContext.TraceID())
	}

	var logEntry map[string]any
	if err := json.Unmarshal(logs.Bytes(), &logEntry); err != nil {
		t.Fatalf("decode request log: %v", err)
	}
	if logEntry["trace_id"] != serverSpan.SpanContext.TraceID().String() {
		t.Errorf("log trace_id = %v, want %s", logEntry["trace_id"], serverSpan.SpanContext.TraceID())
	}
	if logEntry["span_id"] != serverSpan.SpanContext.SpanID().String() {
		t.Errorf("log span_id = %v, want %s", logEntry["span_id"], serverSpan.SpanContext.SpanID())
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}
