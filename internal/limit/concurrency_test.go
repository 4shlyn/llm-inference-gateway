package limit

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestNewConcurrencyRejectsInvalidMaximum(t *testing.T) {
	t.Parallel()

	if _, err := NewConcurrency(0); err == nil {
		t.Fatal("NewConcurrency error = nil, want an error")
	}
}

func TestConcurrencyLimitsActiveWork(t *testing.T) {
	t.Parallel()

	limiter, err := NewConcurrency(2)
	if err != nil {
		t.Fatalf("create limiter: %v", err)
	}

	if err := limiter.Acquire(context.Background()); err != nil {
		t.Fatalf("acquire first slot: %v", err)
	}
	if err := limiter.Acquire(context.Background()); err != nil {
		t.Fatalf("acquire second slot: %v", err)
	}

	thirdAcquired := make(chan error, 1)
	go func() {
		thirdAcquired <- limiter.Acquire(context.Background())
	}()

	select {
	case err := <-thirdAcquired:
		t.Fatalf("third acquire returned before release: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	limiter.Release()

	select {
	case err := <-thirdAcquired:
		if err != nil {
			t.Fatalf("third acquire: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("third acquire remained blocked after release")
	}

	limiter.Release()
	limiter.Release()
}

func TestConcurrencyAcquireRespectsCancellation(t *testing.T) {
	t.Parallel()

	limiter, err := NewConcurrency(1)
	if err != nil {
		t.Fatalf("create limiter: %v", err)
	}
	if err := limiter.Acquire(context.Background()); err != nil {
		t.Fatalf("fill limiter: %v", err)
	}
	defer limiter.Release()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := limiter.Acquire(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("acquire error = %v, want context.Canceled", err)
	}
}
