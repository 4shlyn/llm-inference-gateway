package observability

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMiddlewareAddsRequestIDMetricsAndStructuredLog(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	metrics := NewHTTPMetrics()
	app := http.NewServeMux()
	app.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if RequestIDFromContext(r.Context()) == "" {
			t.Error("request ID was not added to the request context")
		}
		w.WriteHeader(http.StatusNoContent)
	})
	handler := metrics.Middleware(logger, app)

	request := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)

	requestID := response.Header().Get(requestIDHeader)
	if len(requestID) != 32 {
		t.Errorf("request ID length = %d, want 32", len(requestID))
	}

	metricsResponse := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(metricsResponse, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if metricsResponse.Code != http.StatusOK {
		t.Fatalf("metrics status = %d, want %d", metricsResponse.Code, http.StatusOK)
	}
	metricsBody := metricsResponse.Body.String()
	for _, want := range []string{
		`llm_gateway_http_requests_total{method="GET",route="/healthz",status="204"} 1`,
		`llm_gateway_http_request_duration_seconds_count{method="GET",route="/healthz",status="204"} 1`,
		`llm_gateway_http_requests_in_flight 0`,
	} {
		if !strings.Contains(metricsBody, want) {
			t.Errorf("metrics output does not contain %q:\n%s", want, metricsBody)
		}
	}

	var entry map[string]any
	if err := json.Unmarshal(logs.Bytes(), &entry); err != nil {
		t.Fatalf("decode structured log: %v", err)
	}
	if entry["msg"] != "http request completed" || entry["request_id"] != requestID {
		t.Errorf("log entry = %#v, want completion message and matching request ID", entry)
	}
	if entry["method"] != "GET" || entry["route"] != "/healthz" || entry["status"] != float64(http.StatusNoContent) {
		t.Errorf("log request fields = %#v", entry)
	}
}

func TestMiddlewareDoesNotLogRequestBody(t *testing.T) {
	t.Parallel()

	const secretPrompt = "do not put this prompt in logs"
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	metrics := NewHTTPMetrics()
	handler := metrics.Middleware(logger, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
	}))

	request := httptest.NewRequest(http.MethodPost, "/v1/chat", strings.NewReader(secretPrompt))
	handler.ServeHTTP(httptest.NewRecorder(), request)

	if strings.Contains(logs.String(), secretPrompt) {
		t.Fatal("structured log contains the request body")
	}
}

func TestMiddlewarePreservesStreamingFlush(t *testing.T) {
	t.Parallel()

	metrics := NewHTTPMetrics()
	logger := slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil))
	handler := metrics.Middleware(logger, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Fatal("middleware removed http.Flusher support")
		}
		_, _ = w.Write([]byte("event: ready\n\n"))
		flusher.Flush()
	}))

	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/stream", nil))

	if !response.Flushed {
		t.Error("stream response was not flushed")
	}
}
