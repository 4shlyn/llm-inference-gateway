package cohere

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/4shlyn/llm-inference-gateway/internal/inference"
)

func TestClientStreamChat(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Accept"); got != "text/event-stream" {
			t.Errorf("Accept = %q, want text/event-stream", got)
		}
		var request struct {
			Model  string `json:"model"`
			Stream bool   `json:"stream"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode request: %v", err)
			return
		}
		if request.Model != "example-model" || !request.Stream {
			t.Errorf("request = %#v, want example-model with streaming enabled", request)
		}

		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(
			"event: message-start\n" +
				`data: {"type":"message-start","id":"response-id","delta":{"message":{"role":"assistant"}}}` + "\n\n" +
				"event: content-start\n" +
				`data: {"type":"content-start","index":0}` + "\n\n" +
				"event: content-delta\n" +
				`data: {"type":"content-delta","delta":{"message":{"content":{"text":"Hello"}}}}` + "\n\n" +
				"event: content-delta\n" +
				`data: {"type":"content-delta","delta":{"message":{"content":{"text":" there"}}}}` + "\n\n" +
				"event: message-end\n" +
				`data: {"type":"message-end","delta":{"finish_reason":"COMPLETE","usage":{"tokens":{"input_tokens":7,"output_tokens":2}}}}` + "\n\n",
		))
	}))
	defer server.Close()

	client, err := newClient("test-api-key", server.URL, server.Client())
	if err != nil {
		t.Fatalf("create client: %v", err)
	}

	var events []inference.StreamEvent
	err = client.StreamChat(context.Background(), inference.ChatRequest{Model: "example-model"}, func(event inference.StreamEvent) error {
		events = append(events, event)
		return nil
	})
	if err != nil {
		t.Fatalf("stream chat: %v", err)
	}
	if len(events) != 4 {
		t.Fatalf("events = %#v, want 4 provider-neutral events", events)
	}
	if events[0].Type != inference.StreamEventMessageStart || events[0].ID != "response-id" {
		t.Errorf("start event = %#v", events[0])
	}
	if events[1].Text != "Hello" || events[2].Text != " there" {
		t.Errorf("delta events = %#v, %#v", events[1], events[2])
	}
	if events[3].Type != inference.StreamEventMessageEnd ||
		events[3].FinishReason != "COMPLETE" ||
		events[3].Usage.InputTokens != 7 ||
		events[3].Usage.OutputTokens != 2 {
		t.Errorf("end event = %#v", events[3])
	}
}

func TestClientStreamChatReturnsAPIErrorBeforeStreaming(t *testing.T) {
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
	err = client.StreamChat(context.Background(), inference.ChatRequest{}, func(inference.StreamEvent) error {
		t.Fatal("handler called for an error response")
		return nil
	})
	if !errors.Is(err, inference.ErrProviderUnavailable) {
		t.Fatalf("error = %v, want ErrProviderUnavailable", err)
	}
}

func TestReadStreamRejectsIncompleteStream(t *testing.T) {
	t.Parallel()

	stream := `data: {"type":"content-delta","delta":{"message":{"content":{"text":"partial"}}}}` + "\n\n"
	err := readStream(context.Background(), strings.NewReader(stream), func(inference.StreamEvent) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "ended before message-end") {
		t.Fatalf("error = %v, want incomplete stream error", err)
	}
}

func TestReadStreamWrapsConsumerError(t *testing.T) {
	t.Parallel()

	consumerErr := errors.New("client disconnected")
	stream := `data: {"type":"message-start","id":"response-id"}` + "\n\n"
	err := readStream(context.Background(), strings.NewReader(stream), func(inference.StreamEvent) error {
		return consumerErr
	})
	if !errors.Is(err, inference.ErrStreamConsumer) || !errors.Is(err, consumerErr) {
		t.Fatalf("error = %v, want wrapped stream consumer error", err)
	}
}
