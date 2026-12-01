package limit

import (
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestTokenBucketTakesWeightedCost(t *testing.T) {
	t.Parallel()

	bucket, err := newTokenBucket(10, 1, func() time.Time { return time.Time{} })
	if err != nil {
		t.Fatalf("create token bucket: %v", err)
	}

	if err := bucket.Take(7); err != nil {
		t.Fatalf("take 7 tokens: %v", err)
	}
	if err := bucket.Take(4); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("take 4 tokens error = %v, want ErrLimitExceeded", err)
	}
	if err := bucket.Take(3); err != nil {
		t.Fatalf("take remaining 3 tokens: %v", err)
	}
}

func TestTokenBucketRefillsOverTime(t *testing.T) {
	t.Parallel()

	currentTime := time.Unix(1_000, 0)
	bucket, err := newTokenBucket(10, 2, func() time.Time { return currentTime })
	if err != nil {
		t.Fatalf("create token bucket: %v", err)
	}
	if err := bucket.Take(10); err != nil {
		t.Fatalf("empty bucket: %v", err)
	}

	currentTime = currentTime.Add(2 * time.Second)
	if err := bucket.Take(4); err != nil {
		t.Fatalf("take 4 refilled tokens: %v", err)
	}
	if err := bucket.Take(1); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("take beyond refill error = %v, want ErrLimitExceeded", err)
	}
}

func TestTokenBucketRefillStopsAtCapacity(t *testing.T) {
	t.Parallel()

	currentTime := time.Unix(1_000, 0)
	bucket, err := newTokenBucket(5, 10, func() time.Time { return currentTime })
	if err != nil {
		t.Fatalf("create token bucket: %v", err)
	}
	if err := bucket.Take(5); err != nil {
		t.Fatalf("empty bucket: %v", err)
	}

	currentTime = currentTime.Add(time.Minute)
	if err := bucket.Take(5); err != nil {
		t.Fatalf("take capacity after refill: %v", err)
	}
	if err := bucket.Take(1); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("take beyond capacity error = %v, want ErrLimitExceeded", err)
	}
}

func TestTokenBucketValidatesConfigurationAndCost(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		capacity        int
		refillPerSecond float64
	}{
		{name: "zero capacity", refillPerSecond: 1},
		{name: "negative capacity", capacity: -1, refillPerSecond: 1},
		{name: "zero refill", capacity: 1},
		{name: "negative refill", capacity: 1, refillPerSecond: -1},
		{name: "NaN refill", capacity: 1, refillPerSecond: math.NaN()},
		{name: "infinite refill", capacity: 1, refillPerSecond: math.Inf(1)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			if _, err := NewTokenBucket(test.capacity, test.refillPerSecond); err == nil {
				t.Fatal("NewTokenBucket error = nil, want an error")
			}
		})
	}

	bucket, err := NewTokenBucket(1, 1)
	if err != nil {
		t.Fatalf("create token bucket: %v", err)
	}
	if err := bucket.Take(0); err == nil {
		t.Fatal("Take(0) error = nil, want an error")
	}
}

func TestTokenBucketIsSafeForConcurrentUse(t *testing.T) {
	t.Parallel()

	bucket, err := newTokenBucket(100, 1, func() time.Time { return time.Time{} })
	if err != nil {
		t.Fatalf("create token bucket: %v", err)
	}

	var allowed atomic.Int64
	var workers sync.WaitGroup
	workers.Add(200)
	for range 200 {
		go func() {
			defer workers.Done()
			if err := bucket.Take(1); err == nil {
				allowed.Add(1)
			} else if !errors.Is(err, ErrLimitExceeded) {
				t.Errorf("Take error = %v, want ErrLimitExceeded", err)
			}
		}()
	}
	workers.Wait()

	if got := allowed.Load(); got != 100 {
		t.Errorf("allowed requests = %d, want 100", got)
	}
}
