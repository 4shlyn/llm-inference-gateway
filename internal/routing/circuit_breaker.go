package routing

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/4shlyn/llm-inference-gateway/internal/inference"
)

var ErrCircuitOpen = errors.New("inference provider circuit is open")

type breakerState uint8

const (
	breakerClosed breakerState = iota
	breakerOpen
	breakerHalfOpen
)

// CircuitBreaker protects one provider. Calls run normally while closed. After
// consecutive availability failures reach the threshold, calls fail fast until
// openDuration passes. Then exactly one half-open probe is allowed.
type CircuitBreaker struct {
	provider         Provider
	failureThreshold int
	openDuration     time.Duration
	isFailure        func(error) bool
	now              func() time.Time

	mu                  sync.Mutex
	state               breakerState
	generation          uint64
	consecutiveFailures int
	openedAt            time.Time
}

func NewCircuitBreaker(
	provider Provider,
	failureThreshold int,
	openDuration time.Duration,
	isFailure func(error) bool,
) (*CircuitBreaker, error) {
	if provider == nil {
		return nil, errors.New("circuit breaker provider is required")
	}
	if failureThreshold < 1 {
		return nil, errors.New("circuit breaker failure threshold must be positive")
	}
	if openDuration <= 0 {
		return nil, errors.New("circuit breaker open duration must be positive")
	}
	if isFailure == nil {
		return nil, errors.New("circuit breaker failure classifier is required")
	}

	return &CircuitBreaker{
		provider:         provider,
		failureThreshold: failureThreshold,
		openDuration:     openDuration,
		isFailure:        isFailure,
		now:              time.Now,
	}, nil
}

func (b *CircuitBreaker) Chat(ctx context.Context, request inference.ChatRequest) (inference.ChatResponse, error) {
	generation, err := b.beforeRequest()
	if err != nil {
		return inference.ChatResponse{}, err
	}

	response, err := b.provider.Chat(ctx, request)
	b.afterRequest(generation, err)
	return response, err
}

func (b *CircuitBreaker) StreamChat(
	ctx context.Context,
	request inference.ChatRequest,
	handle inference.StreamHandler,
) error {
	streamingProvider, ok := b.provider.(StreamingProvider)
	if !ok {
		return ErrStreamingUnsupported
	}

	generation, err := b.beforeRequest()
	if err != nil {
		return err
	}

	err = streamingProvider.StreamChat(ctx, request, handle)
	b.afterRequest(generation, err)
	return err
}

func (b *CircuitBreaker) beforeRequest() (uint64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case breakerOpen:
		if b.now().Sub(b.openedAt) < b.openDuration {
			return 0, ErrCircuitOpen
		}

		b.state = breakerHalfOpen
		b.generation++
		// The transition from open to half-open owns the only probe. Any later
		// caller observes half-open and fails fast.
		return b.generation, nil
	case breakerHalfOpen:
		return 0, ErrCircuitOpen
	}

	return b.generation, nil
}

func (b *CircuitBreaker) afterRequest(generation uint64, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if generation != b.generation {
		return
	}

	failure := err != nil && b.isFailure(err)
	switch b.state {
	case breakerClosed:
		if !failure {
			b.consecutiveFailures = 0
			return
		}

		b.consecutiveFailures++
		if b.consecutiveFailures >= b.failureThreshold {
			b.open()
		}
	case breakerHalfOpen:
		if failure {
			b.open()
			return
		}

		b.state = breakerClosed
		b.consecutiveFailures = 0
		b.generation++
	}
}

func (b *CircuitBreaker) open() {
	b.state = breakerOpen
	b.openedAt = b.now()
	b.consecutiveFailures = 0
	b.generation++
}
