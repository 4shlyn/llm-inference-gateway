package api_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestChatStreamForwardsProviderEventsAsSSE(t *testing.T) {
	t.Parallel()

	handler := newTestHandler(t, roundTripFunc(func(request *http.Request) (*http.Response, error) {
		if got := request.Header.Get("Accept"); got != "text/event-stream" {
			t.Errorf("Accept = %q, want text/event-stream", got)
		}
		return streamHTTPResponse(
			"event: message-start\n" +
				`data: {"type":"message-start","id":"response-id"}` + "\n\n" +
				"event: content-delta\n" +
				`data: {"type":"content-delta","delta":{"message":{"content":{"text":"Hello"}}}}` + "\n\n" +
				"event: content-delta\n" +
				`data: {"type":"content-delta","delta":{"message":{"content":{"text":" there"}}}}` + "\n\n" +
				"event: message-end\n" +
				`data: {"type":"message-end","delta":{"finish_reason":"COMPLETE","usage":{"tokens":{"input_tokens":8,"output_tokens":2}}}}` + "\n\n",
		), nil
	}))

	response := sendStreamRequest(t, handler, `{
		"model":"example-model",
		"messages":[{"role":"user","content":"Hello"}]
	}`)

	if response.Code != http.StatusOK {
		t.Fatalf("status code = %d, want %d", response.Code, http.StatusOK)
	}
	if got := response.Header().Get("Content-Type"); got != "text/event-stream" {
		t.Errorf("Content-Type = %q, want text/event-stream", got)
	}
	if got := response.Header().Get("Cache-Control"); got != "no-cache" {
		t.Errorf("Cache-Control = %q, want no-cache", got)
	}
	if !response.Flushed {
		t.Error("response was not flushed while streaming")
	}

	body := response.Body.String()
	for _, want := range []string{
		"event: message-start",
		`data: {"id":"response-id"}`,
		"event: content-delta",
		`data: {"text":"Hello"}`,
		`data: {"text":" there"}`,
		"event: message-end",
		`data: {"finish_reason":"COMPLETE","usage":{"input_tokens":8,"output_tokens":2}}`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("response body does not contain %q:\n%s", want, body)
		}
	}
}

func TestChatStreamReturnsJSONWhenProviderFailsBeforeStreamStarts(t *testing.T) {
	t.Parallel()

	var calls atomic.Int64
	handler := newTestHandler(t, roundTripFunc(func(_ *http.Request) (*http.Response, error) {
		calls.Add(1)
		return &http.Response{
			StatusCode: http.StatusServiceUnavailable,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader(`{"message":"temporarily unavailable"}`)),
		}, nil
	}))

	response := sendStreamRequest(t, handler, `{
		"model":"example-model",
		"messages":[{"role":"user","content":"Hello"}]
	}`)

	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("status code = %d, want %d", response.Code, http.StatusServiceUnavailable)
	}
	if got := response.Header().Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", got)
	}
	assertJSONError(t, response, "inference provider is temporarily unavailable")
	if got := calls.Load(); got != 1 {
		t.Errorf("provider calls = %d, want 1 (streaming calls are not retried)", got)
	}
}

func TestChatStreamSendsErrorEventAfterStreamStarts(t *testing.T) {
	t.Parallel()

	handler := newTestHandler(t, roundTripFunc(func(_ *http.Request) (*http.Response, error) {
		return streamHTTPResponse(
			`data: {"type":"message-start","id":"response-id"}` + "\n\n" +
				`data: not-json` + "\n\n",
		), nil
	}))

	response := sendStreamRequest(t, handler, `{
		"model":"example-model",
		"messages":[{"role":"user","content":"Hello"}]
	}`)

	if response.Code != http.StatusOK {
		t.Fatalf("status code = %d, want %d", response.Code, http.StatusOK)
	}
	if body := response.Body.String(); !strings.Contains(body, "event: error") ||
		!strings.Contains(body, `data: {"error":"inference provider stream failed"}`) {
		t.Errorf("response body = %q, want a sanitized SSE error event", body)
	}
}

func TestChatStreamHoldsConcurrencyPermitUntilStreamEnds(t *testing.T) {
	t.Parallel()

	firstReader, firstWriter := io.Pipe()
	var closeOnce sync.Once
	t.Cleanup(func() {
		closeOnce.Do(func() { _ = firstWriter.Close() })
	})
	providerStarted := make(chan struct{}, 2)
	var calls atomic.Int64
	handler := newTestHandlerWithConcurrency(t, roundTripFunc(func(_ *http.Request) (*http.Response, error) {
		call := calls.Add(1)
		providerStarted <- struct{}{}
		if call == 1 {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       firstReader,
			}, nil
		}
		return streamHTTPResponse(`data: {"type":"message-end","delta":{"finish_reason":"COMPLETE"}}` + "\n\n"), nil
	}), 1)
	requestBody := `{
		"model":"example-model",
		"messages":[{"role":"user","content":"Hello"}]
	}`

	firstDone := make(chan *httptest.ResponseRecorder, 1)
	go func() { firstDone <- sendStreamRequest(t, handler, requestBody) }()
	<-providerStarted
	if _, err := firstWriter.Write([]byte(`data: {"type":"message-start","id":"first"}` + "\n\n")); err != nil {
		t.Fatalf("write first stream start: %v", err)
	}

	secondDone := make(chan *httptest.ResponseRecorder, 1)
	go func() { secondDone <- sendStreamRequest(t, handler, requestBody) }()
	select {
	case <-providerStarted:
		t.Fatal("second provider stream started before the first stream ended")
	case <-time.After(20 * time.Millisecond):
	}

	if _, err := firstWriter.Write([]byte(`data: {"type":"message-end","delta":{"finish_reason":"COMPLETE"}}` + "\n\n")); err != nil {
		t.Fatalf("write first stream end: %v", err)
	}
	closeOnce.Do(func() { _ = firstWriter.Close() })
	if response := <-firstDone; response.Code != http.StatusOK {
		t.Errorf("first status code = %d, want %d", response.Code, http.StatusOK)
	}

	select {
	case <-providerStarted:
	case <-time.After(time.Second):
		t.Fatal("second provider stream did not start after the first stream ended")
	}
	if response := <-secondDone; response.Code != http.StatusOK {
		t.Errorf("second status code = %d, want %d", response.Code, http.StatusOK)
	}
}

func TestChatStreamRejectsOtherMethods(t *testing.T) {
	t.Parallel()

	request := httptest.NewRequest(http.MethodGet, "/v1/chat/stream", nil)
	response := httptest.NewRecorder()
	newTestHandler(t, nil).ServeHTTP(response, request)

	if response.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status code = %d, want %d", response.Code, http.StatusMethodNotAllowed)
	}
}

func sendStreamRequest(t *testing.T, handler http.Handler, body string) *httptest.ResponseRecorder {
	t.Helper()

	request := httptest.NewRequest(http.MethodPost, "/v1/chat/stream", strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

func streamHTTPResponse(body string) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}
