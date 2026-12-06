package cohere

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/4shlyn/llm-inference-gateway/internal/inference"
)

func TestClientChat(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("method = %q, want %q", r.Method, http.MethodPost)
		}
		if r.URL.Path != "/v2/chat" {
			t.Errorf("path = %q, want %q", r.URL.Path, "/v2/chat")
		}
		if got := r.Header.Get("Authorization"); got != "Bearer test-api-key" {
			t.Errorf("Authorization = %q, want %q", got, "Bearer test-api-key")
		}
		if got := r.Header.Get("Content-Type"); got != "application/json" {
			t.Errorf("Content-Type = %q, want %q", got, "application/json")
		}
		if got := r.Header.Get("X-Client-Name"); got != "llm-inference-gateway" {
			t.Errorf("X-Client-Name = %q, want %q", got, "llm-inference-gateway")
		}

		var request struct {
			Model    string              `json:"model"`
			Messages []inference.Message `json:"messages"`
			Stream   bool                `json:"stream"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode request: %v", err)
			http.Error(w, "invalid test request", http.StatusBadRequest)
			return
		}
		if request.Model != "example-model" {
			t.Errorf("model = %q, want %q", request.Model, "example-model")
		}
		if len(request.Messages) != 1 || request.Messages[0].Content != "Hello" {
			t.Errorf("messages = %#v, want one message containing Hello", request.Messages)
		}
		if request.Stream {
			t.Error("stream = true, want false")
		}

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"id":"response-id",
			"finish_reason":"COMPLETE",
			"message":{"role":"assistant","content":[{"type":"text","text":"Hi there"}]},
			"usage":{"billed_units":{"input_tokens":2,"output_tokens":3},"tokens":{"input_tokens":8,"output_tokens":3}}
		}`))
	}))
	defer server.Close()

	client, err := newClient("test-api-key", server.URL, server.Client())
	if err != nil {
		t.Fatalf("create client: %v", err)
	}

	response, err := client.Chat(context.Background(), inference.ChatRequest{
		Model: "example-model",
		Messages: []inference.Message{
			{Role: "user", Content: "Hello"},
		},
	})
	if err != nil {
		t.Fatalf("chat: %v", err)
	}

	if response.ID != "response-id" {
		t.Errorf("ID = %q, want %q", response.ID, "response-id")
	}
	if response.Message.Content != "Hi there" {
		t.Errorf("content = %#v, want one text block containing Hi there", response.Message.Content)
	}
	if response.Usage.OutputTokens != 3 {
		t.Errorf("output tokens = %d, want 3", response.Usage.OutputTokens)
	}
}

func TestClientChatReturnsAPIError(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"message":"rate limit exceeded"}`))
	}))
	defer server.Close()

	client, err := newClient("test-api-key", server.URL, server.Client())
	if err != nil {
		t.Fatalf("create client: %v", err)
	}

	_, err = client.Chat(context.Background(), inference.ChatRequest{})
	if err == nil {
		t.Fatal("chat error = nil, want an error")
	}

	var apiError *APIError
	if !errors.As(err, &apiError) {
		t.Fatalf("error type = %T, want *APIError", err)
	}
	if apiError.StatusCode != http.StatusTooManyRequests {
		t.Errorf("status code = %d, want %d", apiError.StatusCode, http.StatusTooManyRequests)
	}
	if apiError.Message != "rate limit exceeded" {
		t.Errorf("message = %q, want %q", apiError.Message, "rate limit exceeded")
	}
}

func TestClientChatPropagatesCancellation(t *testing.T) {
	t.Parallel()

	serverCalled := make(chan struct{}, 1)
	releaseServer := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		serverCalled <- struct{}{}
		<-releaseServer
	}))
	t.Cleanup(func() {
		close(releaseServer)
		server.Close()
	})

	client, err := newClient("test-api-key", server.URL, server.Client())
	if err != nil {
		t.Fatalf("create client: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	requestDone := make(chan error, 1)
	go func() {
		_, err := client.Chat(ctx, inference.ChatRequest{})
		requestDone <- err
	}()

	<-serverCalled
	cancel()

	if err := <-requestDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
}

func TestNewClientValidatesConfiguration(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		apiKey     string
		baseURL    string
		httpClient *http.Client
	}{
		{name: "missing API key", baseURL: defaultBaseURL, httpClient: http.DefaultClient},
		{name: "missing HTTP client", apiKey: "test-api-key", baseURL: defaultBaseURL},
		{name: "invalid base URL", apiKey: "test-api-key", baseURL: "://bad", httpClient: http.DefaultClient},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			if _, err := newClient(test.apiKey, test.baseURL, test.httpClient); err == nil {
				t.Fatal("newClient error = nil, want an error")
			}
		})
	}
}
