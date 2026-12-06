package cohere

import (
	"context"
	"errors"
	"net/http"
	"testing"
)

func TestIsAvailabilityFailure(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil"},
		{name: "client canceled", err: context.Canceled},
		{name: "deadline", err: context.DeadlineExceeded, want: true},
		{name: "bad request", err: &APIError{StatusCode: http.StatusBadRequest}},
		{name: "unauthorized", err: &APIError{StatusCode: http.StatusUnauthorized}},
		{name: "rate limited", err: &APIError{StatusCode: http.StatusTooManyRequests}, want: true},
		{name: "server error", err: &APIError{StatusCode: http.StatusInternalServerError}, want: true},
		{name: "transport error", err: errors.New("connection reset"), want: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			if got := IsAvailabilityFailure(test.err); got != test.want {
				t.Errorf("IsAvailabilityFailure(%v) = %t, want %t", test.err, got, test.want)
			}
		})
	}
}
