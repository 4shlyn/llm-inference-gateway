package cohere

import (
	"context"
	"errors"
	"math/rand"
	"net/http"
	"time"
)

const (
	defaultMaxAttempts = 3
	defaultBaseDelay   = 100 * time.Millisecond
	defaultMaxDelay    = 2 * time.Second
)

type retryPolicy struct {
	maxAttempts int
	baseDelay   time.Duration
	maxDelay    time.Duration
	sleep       func(context.Context, time.Duration) error
	jitter      func(time.Duration) time.Duration
}

func defaultRetryPolicy() retryPolicy {
	return retryPolicy{
		maxAttempts: defaultMaxAttempts,
		baseDelay:   defaultBaseDelay,
		maxDelay:    defaultMaxDelay,
		sleep:       sleepWithContext,
		jitter:      fullJitter,
	}
}

func (p retryPolicy) delay(retryNumber int) time.Duration {
	delay := p.baseDelay
	for i := 1; i < retryNumber; i++ {
		if delay >= p.maxDelay/2 {
			delay = p.maxDelay
			break
		}
		delay *= 2
	}
	if delay > p.maxDelay {
		delay = p.maxDelay
	}

	return p.jitter(delay)
}

func isRetryable(err error) bool {
	var apiError *APIError
	if !errors.As(err, &apiError) {
		return false
	}

	return apiError.StatusCode == http.StatusTooManyRequests ||
		apiError.StatusCode == http.StatusServiceUnavailable
}

func sleepWithContext(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func fullJitter(max time.Duration) time.Duration {
	if max <= 0 {
		return 0
	}

	return time.Duration(rand.Int63n(int64(max) + 1))
}
