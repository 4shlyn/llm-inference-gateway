package routing

import (
	"context"
	"errors"
	"testing"

	"github.com/4shlyn/llm-inference-gateway/internal/inference"
)

func TestRouterSelectsProviderByModel(t *testing.T) {
	t.Parallel()

	var received inference.ChatRequest
	provider := providerFunc(func(_ context.Context, request inference.ChatRequest) (inference.ChatResponse, error) {
		received = request
		return inference.ChatResponse{ID: "response-id"}, nil
	})
	router, err := New(map[string]Provider{"command-example": provider})
	if err != nil {
		t.Fatalf("create router: %v", err)
	}

	request := inference.ChatRequest{Model: "command-example"}
	response, err := router.Chat(context.Background(), request)
	if err != nil {
		t.Fatalf("route chat: %v", err)
	}
	if response.ID != "response-id" {
		t.Errorf("response ID = %q, want %q", response.ID, "response-id")
	}
	if received.Model != request.Model {
		t.Errorf("provider received model = %q, want %q", received.Model, request.Model)
	}
}

func TestRouterRejectsUnknownModel(t *testing.T) {
	t.Parallel()

	provider := providerFunc(func(_ context.Context, _ inference.ChatRequest) (inference.ChatResponse, error) {
		t.Fatal("provider called for an unknown model")
		return inference.ChatResponse{}, nil
	})
	router, err := New(map[string]Provider{"command-example": provider})
	if err != nil {
		t.Fatalf("create router: %v", err)
	}

	_, err = router.Chat(context.Background(), inference.ChatRequest{Model: "unknown"})
	if !errors.Is(err, ErrModelNotFound) {
		t.Fatalf("error = %v, want ErrModelNotFound", err)
	}
}

func TestRouterReportsSupportedModels(t *testing.T) {
	t.Parallel()

	provider := providerFunc(func(context.Context, inference.ChatRequest) (inference.ChatResponse, error) {
		return inference.ChatResponse{}, nil
	})
	router, err := New(map[string]Provider{"command-example": provider})
	if err != nil {
		t.Fatalf("create router: %v", err)
	}

	if !router.SupportsModel("command-example") {
		t.Error("SupportsModel(command-example) = false, want true")
	}
	if router.SupportsModel("unknown") {
		t.Error("SupportsModel(unknown) = true, want false")
	}
}

func TestRouterStreamsFromSelectedProvider(t *testing.T) {
	t.Parallel()

	provider := &streamingProviderStub{
		providerFunc: func(context.Context, inference.ChatRequest) (inference.ChatResponse, error) {
			return inference.ChatResponse{}, nil
		},
		stream: func(_ context.Context, request inference.ChatRequest, handle inference.StreamHandler) error {
			if request.Model != "command-example" {
				t.Errorf("model = %q, want command-example", request.Model)
			}
			return handle(inference.StreamEvent{Type: inference.StreamEventContentDelta, Text: "hello"})
		},
	}
	router, err := New(map[string]Provider{"command-example": provider})
	if err != nil {
		t.Fatalf("create router: %v", err)
	}

	var text string
	err = router.StreamChat(context.Background(), inference.ChatRequest{Model: "command-example"}, func(event inference.StreamEvent) error {
		text += event.Text
		return nil
	})
	if err != nil {
		t.Fatalf("stream chat: %v", err)
	}
	if text != "hello" {
		t.Errorf("streamed text = %q, want hello", text)
	}
}

func TestRouterRejectsStreamingFromUnsupportedProvider(t *testing.T) {
	t.Parallel()

	provider := providerFunc(func(context.Context, inference.ChatRequest) (inference.ChatResponse, error) {
		return inference.ChatResponse{}, nil
	})
	router, err := New(map[string]Provider{"command-example": provider})
	if err != nil {
		t.Fatalf("create router: %v", err)
	}

	err = router.StreamChat(context.Background(), inference.ChatRequest{Model: "command-example"}, func(inference.StreamEvent) error { return nil })
	if !errors.Is(err, ErrStreamingUnsupported) {
		t.Fatalf("error = %v, want ErrStreamingUnsupported", err)
	}
}

func TestNewRouterValidatesRoutes(t *testing.T) {
	t.Parallel()

	provider := providerFunc(func(context.Context, inference.ChatRequest) (inference.ChatResponse, error) {
		return inference.ChatResponse{}, nil
	})
	tests := []struct {
		name   string
		routes map[string]Provider
	}{
		{name: "empty table", routes: map[string]Provider{}},
		{name: "empty model", routes: map[string]Provider{" ": provider}},
		{name: "nil provider", routes: map[string]Provider{"command-example": nil}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			if _, err := New(test.routes); err == nil {
				t.Fatal("New error = nil, want an error")
			}
		})
	}
}

type providerFunc func(context.Context, inference.ChatRequest) (inference.ChatResponse, error)

func (f providerFunc) Chat(ctx context.Context, request inference.ChatRequest) (inference.ChatResponse, error) {
	return f(ctx, request)
}

type streamingProviderStub struct {
	providerFunc
	stream func(context.Context, inference.ChatRequest, inference.StreamHandler) error
}

func (p *streamingProviderStub) StreamChat(
	ctx context.Context,
	request inference.ChatRequest,
	handle inference.StreamHandler,
) error {
	return p.stream(ctx, request, handle)
}
