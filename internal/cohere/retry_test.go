package cohere

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/4shlyn/llm-inference-gateway/internal/inference"
)

func TestClientChatRetriesTransientStatus(t *testing.T) {
	t.Parallel()

	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"message":"temporarily unavailable"}`))
			return
		}

		_, _ = w.Write([]byte(`{
			"id":"response-id",
			"finish_reason":"COMPLETE",
			"message":{"role":"assistant","content":[{"type":"text","text":"ok"}]}
		}`))
	}))
	defer server.Close()

	client := newRetryTestClient(t, server)
	response, err := client.Chat(context.Background(), inference.ChatRequest{})
	if err != nil {
		t.Fatalf("chat: %v", err)
	}
	if response.ID != "response-id" {
		t.Errorf("response ID = %q, want %q", response.ID, "response-id")
	}
	if got := calls.Load(); got != 3 {
		t.Errorf("calls = %d, want 3", got)
	}
}

func TestClientChatDoesNotRetryPermanentStatus(t *testing.T) {
	t.Parallel()

	statuses := []int{
		http.StatusBadRequest,
		http.StatusInternalServerError,
		http.StatusGatewayTimeout,
	}
	for _, status := range statuses {
		t.Run(http.StatusText(status), func(t *testing.T) {
			t.Parallel()

			var calls atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				w.WriteHeader(status)
				_, _ = w.Write([]byte(`{"message":"request failed"}`))
			}))
			defer server.Close()

			client := newRetryTestClient(t, server)
			if _, err := client.Chat(context.Background(), inference.ChatRequest{}); err == nil {
				t.Fatal("chat error = nil, want an error")
			}
			if got := calls.Load(); got != 1 {
				t.Errorf("calls = %d, want 1", got)
			}
		})
	}
}

func TestClientChatStopsAfterMaximumAttempts(t *testing.T) {
	t.Parallel()

	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"message":"rate limit exceeded"}`))
	}))
	defer server.Close()

	client := newRetryTestClient(t, server)
	_, err := client.Chat(context.Background(), inference.ChatRequest{})
	if err == nil {
		t.Fatal("chat error = nil, want an error")
	}
	var apiError *APIError
	if !errors.As(err, &apiError) {
		t.Fatalf("error type = %T, want *APIError", err)
	}
	if got := calls.Load(); got != defaultMaxAttempts {
		t.Errorf("calls = %d, want %d", got, defaultMaxAttempts)
	}
}

func TestClientChatCancelsDuringBackoff(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"message":"temporarily unavailable"}`))
	}))
	defer server.Close()

	client, err := newClient("test-api-key", server.URL, server.Client())
	if err != nil {
		t.Fatalf("create client: %v", err)
	}
	backoffStarted := make(chan struct{})
	client.retry.sleep = func(ctx context.Context, _ time.Duration) error {
		close(backoffStarted)
		<-ctx.Done()
		return ctx.Err()
	}

	ctx, cancel := context.WithCancel(context.Background())
	requestDone := make(chan error, 1)
	go func() {
		_, err := client.Chat(ctx, inference.ChatRequest{})
		requestDone <- err
	}()

	<-backoffStarted
	cancel()
	if err := <-requestDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
}

func TestRetryDelayUsesExponentialBackoffAndCap(t *testing.T) {
	t.Parallel()

	policy := retryPolicy{
		baseDelay: 100 * time.Millisecond,
		maxDelay:  250 * time.Millisecond,
		jitter:    func(delay time.Duration) time.Duration { return delay },
	}

	tests := []struct {
		retryNumber int
		want        time.Duration
	}{
		{retryNumber: 1, want: 100 * time.Millisecond},
		{retryNumber: 2, want: 200 * time.Millisecond},
		{retryNumber: 3, want: 250 * time.Millisecond},
		{retryNumber: 4, want: 250 * time.Millisecond},
	}

	for _, test := range tests {
		if got := policy.delay(test.retryNumber); got != test.want {
			t.Errorf("delay(%d) = %s, want %s", test.retryNumber, got, test.want)
		}
	}
}

func newRetryTestClient(t *testing.T, server *httptest.Server) *Client {
	t.Helper()

	client, err := newClient("test-api-key", server.URL, server.Client())
	if err != nil {
		t.Fatalf("create client: %v", err)
	}
	client.retry.sleep = func(context.Context, time.Duration) error { return nil }
	client.retry.jitter = func(delay time.Duration) time.Duration { return delay }

	return client
}
