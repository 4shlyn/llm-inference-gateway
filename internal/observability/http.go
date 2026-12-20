package observability

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel/trace"
)

const requestIDHeader = "X-Request-ID"

type requestIDContextKey struct{}

// HTTPMetrics records a small, bounded set of measurements for gateway HTTP
// requests. It owns a registry so tests and multiple gateway instances do not
// share global metric state.
type HTTPMetrics struct {
	registry  *prometheus.Registry
	requests  *prometheus.CounterVec
	durations *prometheus.HistogramVec
	inFlight  prometheus.Gauge
}

func NewHTTPMetrics() *HTTPMetrics {
	metrics := &HTTPMetrics{
		registry: prometheus.NewRegistry(),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "llm_gateway",
			Subsystem: "http",
			Name:      "requests_total",
			Help:      "Total number of gateway HTTP requests.",
		}, []string{"method", "route", "status"}),
		durations: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "llm_gateway",
			Subsystem: "http",
			Name:      "request_duration_seconds",
			Help:      "Gateway HTTP request duration in seconds.",
			Buckets:   prometheus.DefBuckets,
		}, []string{"method", "route", "status"}),
		inFlight: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "llm_gateway",
			Subsystem: "http",
			Name:      "requests_in_flight",
			Help:      "Current number of gateway HTTP requests being served.",
		}),
	}

	metrics.registry.MustRegister(metrics.requests, metrics.durations, metrics.inFlight)
	return metrics
}

func (m *HTTPMetrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

// Middleware adds a request ID, records metrics, and writes one structured log
// after the request completes. It intentionally does not log request bodies.
func (m *HTTPMetrics) Middleware(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		requestID := newRequestID()
		w.Header().Set(requestIDHeader, requestID)
		r = r.WithContext(context.WithValue(r.Context(), requestIDContextKey{}, requestID))

		recorder := &statusRecorder{ResponseWriter: w}
		var responseWriter http.ResponseWriter = recorder
		if flusher, ok := w.(http.Flusher); ok {
			responseWriter = &flushingStatusRecorder{
				statusRecorder: recorder,
				flusher:        flusher,
			}
		}

		m.inFlight.Inc()
		defer func() {
			m.inFlight.Dec()
			status := recorder.statusCode()
			route := routeLabel(r.Pattern)
			statusLabel := strconv.Itoa(status)
			duration := time.Since(started)

			m.requests.WithLabelValues(r.Method, route, statusLabel).Inc()
			m.durations.WithLabelValues(r.Method, route, statusLabel).Observe(duration.Seconds())
			logFields := []any{
				"request_id", requestID,
				"method", r.Method,
				"route", route,
				"status", status,
				"duration_ms", duration.Milliseconds(),
			}
			spanContext := trace.SpanContextFromContext(r.Context())
			if spanContext.IsValid() {
				logFields = append(logFields,
					"trace_id", spanContext.TraceID().String(),
					"span_id", spanContext.SpanID().String(),
				)
			}
			logger.InfoContext(r.Context(), "http request completed", logFields...)
		}()

		next.ServeHTTP(responseWriter, r)
	})
}

func RequestIDFromContext(ctx context.Context) string {
	requestID, _ := ctx.Value(requestIDContextKey{}).(string)
	return requestID
}

func newRequestID() string {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		// crypto/rand failures are exceptionally rare. A time-derived fallback
		// still preserves request correlation without failing a user request.
		return strconv.FormatInt(time.Now().UnixNano(), 16)
	}
	return hex.EncodeToString(value[:])
}

func routeLabel(pattern string) string {
	if _, route, found := strings.Cut(pattern, " "); found {
		pattern = route
	}
	if pattern == "" {
		return "unmatched"
	}
	return pattern
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (w *statusRecorder) WriteHeader(status int) {
	if w.status != 0 {
		return
	}
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusRecorder) Write(body []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(body)
}

func (w *statusRecorder) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *statusRecorder) statusCode() int {
	if w.status == 0 {
		return http.StatusOK
	}
	return w.status
}

type flushingStatusRecorder struct {
	*statusRecorder
	flusher http.Flusher
}

func (w *flushingStatusRecorder) Flush() {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	w.flusher.Flush()
}
