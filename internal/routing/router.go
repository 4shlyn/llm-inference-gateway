// Package routing selects an inference provider for a requested model.
package routing

import (
	"context"
	"errors"
	"strings"

	"github.com/4shlyn/llm-inference-gateway/internal/inference"
)

var (
	ErrModelNotFound        = errors.New("model is not supported")
	ErrStreamingUnsupported = errors.New("provider does not support streaming")
)

// Provider is the smallest behavior the router needs from an inference
// provider. Concrete clients satisfy this interface implicitly.
type Provider interface {
	Chat(context.Context, inference.ChatRequest) (inference.ChatResponse, error)
}

type StreamingProvider interface {
	StreamChat(context.Context, inference.ChatRequest, inference.StreamHandler) error
}

// Router contains an immutable model-to-provider routing table.
type Router struct {
	routes map[string]Provider
}

func New(routes map[string]Provider) (*Router, error) {
	if len(routes) == 0 {
		return nil, errors.New("at least one model route is required")
	}

	routeCopy := make(map[string]Provider, len(routes))
	for model, provider := range routes {
		model = strings.TrimSpace(model)
		if model == "" {
			return nil, errors.New("model route name is required")
		}
		if provider == nil {
			return nil, errors.New("model route provider is required")
		}
		routeCopy[model] = provider
	}

	return &Router{routes: routeCopy}, nil
}

func (r *Router) Chat(ctx context.Context, request inference.ChatRequest) (inference.ChatResponse, error) {
	provider, ok := r.routes[request.Model]
	if !ok {
		return inference.ChatResponse{}, ErrModelNotFound
	}

	return provider.Chat(ctx, request)
}

func (r *Router) StreamChat(
	ctx context.Context,
	request inference.ChatRequest,
	handle inference.StreamHandler,
) error {
	provider, ok := r.routes[request.Model]
	if !ok {
		return ErrModelNotFound
	}

	streamingProvider, ok := provider.(StreamingProvider)
	if !ok {
		return ErrStreamingUnsupported
	}

	return streamingProvider.StreamChat(ctx, request, handle)
}

func (r *Router) SupportsModel(model string) bool {
	_, ok := r.routes[model]
	return ok
}
