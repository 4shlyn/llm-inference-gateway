package routing

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/4shlyn/llm-inference-gateway/internal/inference"
)

var errUnavailable = errors.New("provider unavailable")

func TestCircuitBreakerOpensAfterConsecutiveFailures(t *testing.T) {
	t.Parallel()

	var calls atomic.Int64
	provider := providerFunc(func(context.Context, inference.ChatRequest) (inference.ChatResponse, error) {
		calls.Add(1)
		return inference.ChatResponse{}, errUnavailable
	})
	breaker := newTestCircuitBreaker(t, provider, 2)

	for i := 0; i < 2; i++ {
		if _, err := breaker.Chat(context.Background(), inference.ChatRequest{}); !errors.Is(err, errUnavailable) {
			t.Fatalf("failure %d error = %v, want provider error", i+1, err)
		}
	}
	if _, err := breaker.Chat(context.Background(), inference.ChatRequest{}); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("open circuit error = %v, want ErrCircuitOpen", err)
	}
	if got := calls.Load(); got != 2 {
		t.Errorf("provider calls = %d, want 2", got)
	}
}

func TestCircuitBreakerSuccessResetsConsecutiveFailures(t *testing.T) {
	t.Parallel()

	var calls atomic.Int64
	provider := providerFunc(func(context.Context, inference.ChatRequest) (inference.ChatResponse, error) {
		if calls.Add(1) == 2 {
			return inference.ChatResponse{ID: "ok"}, nil
		}
		return inference.ChatResponse{}, errUnavailable
	})
	breaker := newTestCircuitBreaker(t, provider, 2)

	for i := 0; i < 3; i++ {
		_, _ = breaker.Chat(context.Background(), inference.ChatRequest{})
	}
	_, _ = breaker.Chat(context.Background(), inference.ChatRequest{})
	if _, err := breaker.Chat(context.Background(), inference.ChatRequest{}); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("error = %v, want ErrCircuitOpen after two failures following success", err)
	}
}

func TestCircuitBreakerAllowsOneHalfOpenProbe(t *testing.T) {
	t.Parallel()

	probeStarted := make(chan struct{})
	releaseProbe := make(chan struct{})
	var calls atomic.Int64
	provider := providerFunc(func(context.Context, inference.ChatRequest) (inference.ChatResponse, error) {
		switch calls.Add(1) {
		case 1:
			return inference.ChatResponse{}, errUnavailable
		case 2:
			close(probeStarted)
			<-releaseProbe
		}
		return inference.ChatResponse{ID: "recovered"}, nil
	})
	breaker := newTestCircuitBreaker(t, provider, 1)
	now := time.Unix(1_000, 0)
	breaker.now = func() time.Time { return now }

	_, _ = breaker.Chat(context.Background(), inference.ChatRequest{})
	now = now.Add(time.Minute)

	probeDone := make(chan error, 1)
	go func() {
		_, err := breaker.Chat(context.Background(), inference.ChatRequest{})
		probeDone <- err
	}()
	<-probeStarted

	if _, err := breaker.Chat(context.Background(), inference.ChatRequest{}); !errors.Is(err, ErrCircuitOpen) {
		t.Errorf("second half-open call error = %v, want ErrCircuitOpen", err)
	}
	close(releaseProbe)
	if err := <-probeDone; err != nil {
		t.Fatalf("half-open probe: %v", err)
	}

	if _, err := breaker.Chat(context.Background(), inference.ChatRequest{}); err != nil {
		t.Fatalf("call after successful probe: %v", err)
	}
}

func TestCircuitBreakerFailedProbeRestartsOpenDuration(t *testing.T) {
	t.Parallel()

	provider := providerFunc(func(context.Context, inference.ChatRequest) (inference.ChatResponse, error) {
		return inference.ChatResponse{}, errUnavailable
	})
	breaker := newTestCircuitBreaker(t, provider, 1)
	now := time.Unix(1_000, 0)
	breaker.now = func() time.Time { return now }

	_, _ = breaker.Chat(context.Background(), inference.ChatRequest{})
	now = now.Add(time.Minute)
	_, _ = breaker.Chat(context.Background(), inference.ChatRequest{})

	if _, err := breaker.Chat(context.Background(), inference.ChatRequest{}); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("error = %v, want ErrCircuitOpen after failed probe", err)
	}
}

func TestCircuitBreakerIgnoresNonAvailabilityErrors(t *testing.T) {
	t.Parallel()

	requestError := errors.New("invalid request")
	provider := providerFunc(func(context.Context, inference.ChatRequest) (inference.ChatResponse, error) {
		return inference.ChatResponse{}, requestError
	})
	breaker, err := NewCircuitBreaker(provider, 1, time.Minute, func(err error) bool {
		return errors.Is(err, errUnavailable)
	})
	if err != nil {
		t.Fatalf("create circuit breaker: %v", err)
	}

	for i := 0; i < 2; i++ {
		if _, err := breaker.Chat(context.Background(), inference.ChatRequest{}); !errors.Is(err, requestError) {
			t.Fatalf("call %d error = %v, want request error", i+1, err)
		}
	}
}

func TestCircuitBreakerProtectsStreamingProvider(t *testing.T) {
	t.Parallel()

	var calls atomic.Int64
	provider := &streamingProviderStub{
		providerFunc: func(context.Context, inference.ChatRequest) (inference.ChatResponse, error) {
			return inference.ChatResponse{}, nil
		},
		stream: func(context.Context, inference.ChatRequest, inference.StreamHandler) error {
			calls.Add(1)
			return errUnavailable
		},
	}
	breaker := newTestCircuitBreaker(t, provider, 1)

	_ = breaker.StreamChat(context.Background(), inference.ChatRequest{}, func(inference.StreamEvent) error { return nil })
	err := breaker.StreamChat(context.Background(), inference.ChatRequest{}, func(inference.StreamEvent) error { return nil })
	if !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("error = %v, want ErrCircuitOpen", err)
	}
	if got := calls.Load(); got != 1 {
		t.Errorf("provider calls = %d, want 1", got)
	}
}

func TestNewCircuitBreakerValidatesConfiguration(t *testing.T) {
	t.Parallel()

	provider := providerFunc(func(context.Context, inference.ChatRequest) (inference.ChatResponse, error) {
		return inference.ChatResponse{}, nil
	})
	classifier := func(error) bool { return true }
	tests := []struct {
		name       string
		provider   Provider
		threshold  int
		duration   time.Duration
		classifier func(error) bool
	}{
		{name: "nil provider", threshold: 1, duration: time.Second, classifier: classifier},
		{name: "zero threshold", provider: provider, duration: time.Second, classifier: classifier},
		{name: "zero duration", provider: provider, threshold: 1, classifier: classifier},
		{name: "nil classifier", provider: provider, threshold: 1, duration: time.Second},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			if _, err := NewCircuitBreaker(test.provider, test.threshold, test.duration, test.classifier); err == nil {
				t.Fatal("NewCircuitBreaker error = nil, want an error")
			}
		})
	}
}

func newTestCircuitBreaker(t *testing.T, provider Provider, threshold int) *CircuitBreaker {
	t.Helper()

	breaker, err := NewCircuitBreaker(provider, threshold, time.Minute, func(err error) bool {
		return errors.Is(err, errUnavailable)
	})
	if err != nil {
		t.Fatalf("create circuit breaker: %v", err)
	}
	return breaker
}
