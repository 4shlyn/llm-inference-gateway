package api_test

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/4shlyn/llm-inference-gateway/internal/api"
	"github.com/4shlyn/llm-inference-gateway/internal/cohere"
	"github.com/4shlyn/llm-inference-gateway/internal/limit"
	"github.com/4shlyn/llm-inference-gateway/internal/routing"
	"github.com/4shlyn/llm-inference-gateway/internal/schedule"
)

func TestChatAcceptsValidRequest(t *testing.T) {
	t.Parallel()

	handler := newTestHandler(t, roundTripFunc(func(_ *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body: io.NopCloser(strings.NewReader(`{
				"id":"response-id",
				"finish_reason":"COMPLETE",
				"message":{"role":"assistant","content":[{"type":"text","text":"Hi there"}]},
				"usage":{"tokens":{"input_tokens":8,"output_tokens":3}}
			}`)),
		}, nil
	}))

	requestBody := `{
		"model": "example-model",
		"messages": [{"role": "user", "content": "Hello"}]
	}`
	response := sendChatRequest(t, handler, requestBody)

	if response.Code != http.StatusOK {
		t.Fatalf("status code = %d, want %d", response.Code, http.StatusOK)
	}

	var body api.ChatResponse
	if err := json.NewDecoder(response.Body).Decode(&body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.ID != "response-id" {
		t.Errorf("ID = %q, want %q", body.ID, "response-id")
	}
	if body.Message.Role != "assistant" || body.Message.Content != "Hi there" {
		t.Errorf("message = %#v, want an assistant message containing Hi there", body.Message)
	}
	if body.Usage.InputTokens != 8 || body.Usage.OutputTokens != 3 {
		t.Errorf("usage = %#v, want 8 input and 3 output tokens", body.Usage)
	}
}

func TestChatRejectsInvalidRequests(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		body      string
		wantError string
	}{
		{
			name:      "malformed JSON",
			body:      `{"model":`,
			wantError: "request body must contain valid JSON",
		},
		{
			name:      "unknown field",
			body:      `{"model":"example-model","messages":[],"prompt":"Hello"}`,
			wantError: "request body must contain valid JSON",
		},
		{
			name:      "multiple JSON objects",
			body:      `{"model":"example-model","messages":[]} {}`,
			wantError: "request body must contain one JSON object",
		},
		{
			name:      "missing model",
			body:      `{"messages":[{"role":"user","content":"Hello"}]}`,
			wantError: "model is required",
		},
		{
			name:      "empty messages",
			body:      `{"model":"example-model","messages":[]}`,
			wantError: "messages must contain at least one message",
		},
		{
			name:      "invalid role",
			body:      `{"model":"example-model","messages":[{"role":"robot","content":"Hello"}]}`,
			wantError: "messages[0].role must be system, user, or assistant",
		},
		{
			name:      "empty content",
			body:      `{"model":"example-model","messages":[{"role":"user","content":"  "}]}`,
			wantError: "messages[0].content is required",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			response := sendChatRequest(t, newTestHandler(t, nil), test.body)

			if response.Code != http.StatusBadRequest {
				t.Fatalf("status code = %d, want %d", response.Code, http.StatusBadRequest)
			}
			assertJSONError(t, response, test.wantError)
		})
	}
}

func TestChatRejectsOtherMethods(t *testing.T) {
	t.Parallel()

	request := httptest.NewRequest(http.MethodGet, "/v1/chat", nil)
	response := httptest.NewRecorder()

	newTestHandler(t, nil).ServeHTTP(response, request)

	if response.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status code = %d, want %d", response.Code, http.StatusMethodNotAllowed)
	}
}

func TestChatRequiresJSONContentType(t *testing.T) {
	t.Parallel()

	request := httptest.NewRequest(http.MethodPost, "/v1/chat", strings.NewReader(`{}`))
	request.Header.Set("Content-Type", "text/plain")
	response := httptest.NewRecorder()

	newTestHandler(t, nil).ServeHTTP(response, request)

	if response.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("status code = %d, want %d", response.Code, http.StatusUnsupportedMediaType)
	}
	assertJSONError(t, response, "Content-Type must be application/json")
}

func TestChatRejectsLargeRequest(t *testing.T) {
	t.Parallel()

	body := `{"model":"example-model","messages":[{"role":"user","content":"` +
		strings.Repeat("a", (1<<20)+1) + `"}]}`
	response := sendChatRequest(t, newTestHandler(t, nil), body)

	if response.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status code = %d, want %d", response.Code, http.StatusRequestEntityTooLarge)
	}
	assertJSONError(t, response, "request body is too large")
}

func TestChatMapsProviderRateLimit(t *testing.T) {
	t.Parallel()

	handler := newTestHandler(t, roundTripFunc(func(_ *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusTooManyRequests,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader(`{"message":"rate limit exceeded"}`)),
		}, nil
	}))
	response := sendChatRequest(t, handler, `{
		"model":"example-model",
		"messages":[{"role":"user","content":"Hello"}]
	}`)

	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("status code = %d, want %d", response.Code, http.StatusServiceUnavailable)
	}
	assertJSONError(t, response, "inference provider is temporarily unavailable")
}

func TestChatRejectsUnsupportedModelBeforeProviderCall(t *testing.T) {
	t.Parallel()

	var providerCalls atomic.Int64
	client, err := cohere.NewClient("test-api-key", &http.Client{Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
		providerCalls.Add(1)
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body: io.NopCloser(strings.NewReader(`{
				"id":"response-id",
				"finish_reason":"COMPLETE",
				"message":{"role":"assistant","content":[{"type":"text","text":"ok"}]},
				"usage":{"tokens":{"input_tokens":1,"output_tokens":1}}
			}`)),
		}, nil
	})})
	if err != nil {
		t.Fatalf("create Cohere client: %v", err)
	}
	router, err := routing.New(map[string]routing.Provider{"supported-model": client})
	if err != nil {
		t.Fatalf("create router: %v", err)
	}
	inferenceScheduler, err := schedule.New(1, 4, time.Second)
	if err != nil {
		t.Fatalf("create inference scheduler: %v", err)
	}
	tokenBucket, err := limit.NewTokenBucket(9, 0.000001)
	if err != nil {
		t.Fatalf("create token bucket: %v", err)
	}

	handler := api.NewHandler(router, inferenceScheduler, tokenBucket)
	response := sendChatRequest(t, handler, `{
		"model":"unknown-model",
		"messages":[{"role":"user","content":"Hello"}]
	}`)

	if response.Code != http.StatusBadRequest {
		t.Fatalf("status code = %d, want %d", response.Code, http.StatusBadRequest)
	}
	assertJSONError(t, response, "model is not supported")
	if got := providerCalls.Load(); got != 0 {
		t.Errorf("provider calls = %d, want 0", got)
	}

	response = sendChatRequest(t, handler, `{
		"model":"supported-model",
		"messages":[{"role":"user","content":"Hello"}]
	}`)
	if response.Code != http.StatusOK {
		t.Fatalf("supported model status code = %d, want %d", response.Code, http.StatusOK)
	}
	if got := providerCalls.Load(); got != 1 {
		t.Errorf("provider calls = %d, want 1", got)
	}
}

func TestChatMapsOpenProviderCircuit(t *testing.T) {
	t.Parallel()

	var providerCalls atomic.Int64
	client, err := cohere.NewClient("test-api-key", &http.Client{Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
		providerCalls.Add(1)
		return &http.Response{
			StatusCode: http.StatusInternalServerError,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader(`{"message":"provider failed"}`)),
		}, nil
	})})
	if err != nil {
		t.Fatalf("create Cohere client: %v", err)
	}
	protectedProvider, err := routing.NewCircuitBreaker(client, 1, time.Minute, cohere.IsAvailabilityFailure)
	if err != nil {
		t.Fatalf("create circuit breaker: %v", err)
	}
	router, err := routing.New(map[string]routing.Provider{"example-model": protectedProvider})
	if err != nil {
		t.Fatalf("create router: %v", err)
	}
	inferenceScheduler, err := schedule.New(1, 4, time.Second)
	if err != nil {
		t.Fatalf("create inference scheduler: %v", err)
	}
	tokenBucket, err := limit.NewTokenBucket(100, 100)
	if err != nil {
		t.Fatalf("create token bucket: %v", err)
	}
	handler := api.NewHandler(router, inferenceScheduler, tokenBucket)
	requestBody := `{
		"model":"example-model",
		"messages":[{"role":"user","content":"Hello"}]
	}`

	if response := sendChatRequest(t, handler, requestBody); response.Code != http.StatusBadGateway {
		t.Fatalf("first status code = %d, want %d", response.Code, http.StatusBadGateway)
	}
	response := sendChatRequest(t, handler, requestBody)
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("open circuit status code = %d, want %d", response.Code, http.StatusServiceUnavailable)
	}
	assertJSONError(t, response, "inference provider is temporarily unavailable")
	if got := providerCalls.Load(); got != 1 {
		t.Errorf("provider calls = %d, want 1", got)
	}
}

func TestChatReturns429WhenTokenBudgetIsExhausted(t *testing.T) {
	t.Parallel()

	var upstreamCalls atomic.Int64
	handler := newTestHandlerWithLimits(t, roundTripFunc(func(_ *http.Request) (*http.Response, error) {
		upstreamCalls.Add(1)
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body: io.NopCloser(strings.NewReader(`{
				"id":"response-id",
				"finish_reason":"COMPLETE",
				"message":{"role":"assistant","content":[{"type":"text","text":"ok"}]},
				"usage":{"tokens":{"input_tokens":1,"output_tokens":1}}
			}`)),
		}, nil
	}), 4, 9, 0.000001)

	requestBody := `{
		"model":"example-model",
		"messages":[{"role":"user","content":"Hello"}]
	}`
	if response := sendChatRequest(t, handler, requestBody); response.Code != http.StatusOK {
		t.Fatalf("first status code = %d, want %d", response.Code, http.StatusOK)
	}

	response := sendChatRequest(t, handler, requestBody)
	if response.Code != http.StatusTooManyRequests {
		t.Fatalf("second status code = %d, want %d", response.Code, http.StatusTooManyRequests)
	}
	assertJSONError(t, response, "token rate limit exceeded")
	if got := upstreamCalls.Load(); got != 1 {
		t.Errorf("upstream calls = %d, want 1", got)
	}
}

func TestChatLimitsConcurrentProviderRequests(t *testing.T) {
	t.Parallel()

	upstreamStarted := make(chan struct{}, 2)
	releaseUpstream := make(chan struct{})
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() { close(releaseUpstream) })
	}
	t.Cleanup(release)
	handler := newTestHandlerWithConcurrency(t, roundTripFunc(func(_ *http.Request) (*http.Response, error) {
		upstreamStarted <- struct{}{}
		<-releaseUpstream

		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body: io.NopCloser(strings.NewReader(`{
				"id":"response-id",
				"finish_reason":"COMPLETE",
				"message":{"role":"assistant","content":[{"type":"text","text":"ok"}]},
				"usage":{"tokens":{"input_tokens":1,"output_tokens":1}}
			}`)),
		}, nil
	}), 1)

	requestBody := `{
		"model":"example-model",
		"messages":[{"role":"user","content":"Hello"}]
	}`
	firstDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		firstDone <- sendChatRequest(t, handler, requestBody)
	}()
	<-upstreamStarted

	secondDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		secondDone <- sendChatRequest(t, handler, requestBody)
	}()

	select {
	case <-upstreamStarted:
		t.Fatal("second provider request started before the first completed")
	case <-time.After(20 * time.Millisecond):
	}

	release()

	if response := <-firstDone; response.Code != http.StatusOK {
		t.Errorf("first status code = %d, want %d", response.Code, http.StatusOK)
	}
	select {
	case <-upstreamStarted:
	case <-time.After(time.Second):
		t.Fatal("second provider request did not start after the first completed")
	}
	if response := <-secondDone; response.Code != http.StatusOK {
		t.Errorf("second status code = %d, want %d", response.Code, http.StatusOK)
	}
}

func sendChatRequest(t *testing.T, handler http.Handler, body string) *httptest.ResponseRecorder {
	t.Helper()

	request := httptest.NewRequest(http.MethodPost, "/v1/chat", strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	return response
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

func newTestHandler(t *testing.T, transport http.RoundTripper) http.Handler {
	return newTestHandlerWithConcurrency(t, transport, 4)
}

func newTestHandlerWithConcurrency(
	t *testing.T,
	transport http.RoundTripper,
	maxConcurrent int,
) http.Handler {
	return newTestHandlerWithLimits(t, transport, maxConcurrent, 1_000_000, 1_000_000)
}

func newTestHandlerWithLimits(
	t *testing.T,
	transport http.RoundTripper,
	maxConcurrent int,
	tokenCapacity int,
	tokenRefillPerSecond float64,
) http.Handler {
	t.Helper()

	if transport == nil {
		transport = roundTripFunc(func(_ *http.Request) (*http.Response, error) {
			t.Error("unexpected request to inference provider")
			return nil, errors.New("unexpected request to inference provider")
		})
	}

	client, err := cohere.NewClient("test-api-key", &http.Client{Transport: transport})
	if err != nil {
		t.Fatalf("create Cohere client: %v", err)
	}
	router, err := routing.New(map[string]routing.Provider{"example-model": client})
	if err != nil {
		t.Fatalf("create model router: %v", err)
	}

	inferenceScheduler, err := schedule.New(maxConcurrent, 64, time.Second)
	if err != nil {
		t.Fatalf("create inference scheduler: %v", err)
	}
	tokenBucket, err := limit.NewTokenBucket(tokenCapacity, tokenRefillPerSecond)
	if err != nil {
		t.Fatalf("create token bucket: %v", err)
	}

	return api.NewHandler(router, inferenceScheduler, tokenBucket)
}

func assertJSONError(t *testing.T, response *httptest.ResponseRecorder, want string) {
	t.Helper()

	if got := response.Header().Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q, want %q", got, "application/json")
	}

	var body struct {
		Error string `json:"error"`
	}
	if err := json.NewDecoder(response.Body).Decode(&body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Error != want {
		t.Errorf("error = %q, want %q", body.Error, want)
	}
}
