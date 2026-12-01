package limit

import (
	"errors"
	"math"
	"sync"
	"time"
)

var ErrLimitExceeded = errors.New("rate limit exceeded")

type TokenBucket struct {
	mu              sync.Mutex
	capacity        float64
	available       float64
	refillPerSecond float64
	lastRefill      time.Time
	now             func() time.Time
}

func NewTokenBucket(capacity int, refillPerSecond float64) (*TokenBucket, error) {
	return newTokenBucket(capacity, refillPerSecond, time.Now)
}

func newTokenBucket(
	capacity int,
	refillPerSecond float64,
	now func() time.Time,
) (*TokenBucket, error) {
	if capacity < 1 {
		return nil, errors.New("token bucket capacity must be greater than zero")
	}
	if refillPerSecond <= 0 || math.IsNaN(refillPerSecond) || math.IsInf(refillPerSecond, 0) {
		return nil, errors.New("token bucket refill rate must be greater than zero")
	}
	if now == nil {
		return nil, errors.New("clock is required")
	}

	currentTime := now()
	return &TokenBucket{
		capacity:        float64(capacity),
		available:       float64(capacity),
		refillPerSecond: refillPerSecond,
		lastRefill:      currentTime,
		now:             now,
	}, nil
}

func (b *TokenBucket) Take(cost int) error {
	if cost < 1 {
		return errors.New("token cost must be greater than zero")
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	b.refill()
	if float64(cost) > b.available {
		return ErrLimitExceeded
	}

	b.available -= float64(cost)
	return nil
}

func (b *TokenBucket) refill() {
	currentTime := b.now()
	elapsed := currentTime.Sub(b.lastRefill).Seconds()
	if elapsed <= 0 {
		return
	}

	b.available = math.Min(
		b.capacity,
		b.available+(elapsed*b.refillPerSecond),
	)
	b.lastRefill = currentTime
}
