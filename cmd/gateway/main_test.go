package main

import (
	"testing"
	"time"
)

func TestConfiguredCircuitBreaker(t *testing.T) {
	tests := []struct {
		name          string
		threshold     string
		openDuration  string
		wantThreshold int
		wantDuration  time.Duration
		wantErr       bool
	}{
		{
			name:          "defaults",
			wantThreshold: defaultCircuitBreakerThreshold,
			wantDuration:  defaultCircuitBreakerOpenDuration,
		},
		{name: "configured", threshold: "3", openDuration: "45s", wantThreshold: 3, wantDuration: 45 * time.Second},
		{name: "invalid threshold", threshold: "0", wantErr: true},
		{name: "invalid duration", openDuration: "soon", wantErr: true},
		{name: "zero duration", openDuration: "0s", wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("CIRCUIT_BREAKER_FAILURE_THRESHOLD", test.threshold)
			t.Setenv("CIRCUIT_BREAKER_OPEN_DURATION", test.openDuration)

			threshold, duration, err := configuredCircuitBreaker()
			if test.wantErr {
				if err == nil {
					t.Fatal("configuredCircuitBreaker error = nil, want an error")
				}
				return
			}
			if err != nil {
				t.Fatalf("configuredCircuitBreaker: %v", err)
			}
			if threshold != test.wantThreshold || duration != test.wantDuration {
				t.Errorf("configuration = (%d, %s), want (%d, %s)", threshold, duration, test.wantThreshold, test.wantDuration)
			}
		})
	}
}

func TestConfiguredCohereModels(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		want    []string
		wantErr bool
	}{
		{name: "default", want: []string{defaultCohereModels}},
		{name: "one model", value: "command-example", want: []string{"command-example"}},
		{name: "multiple models", value: "command-one, command-two", want: []string{"command-one", "command-two"}},
		{name: "empty entry", value: "command-one,", wantErr: true},
		{name: "duplicate", value: "command-one,command-one", wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("COHERE_MODELS", test.value)

			got, err := configuredCohereModels()
			if test.wantErr {
				if err == nil {
					t.Fatal("configuredCohereModels error = nil, want an error")
				}
				return
			}
			if err != nil {
				t.Fatalf("configuredCohereModels: %v", err)
			}
			if len(got) != len(test.want) {
				t.Fatalf("models = %v, want %v", got, test.want)
			}
			for i := range test.want {
				if got[i] != test.want[i] {
					t.Errorf("models[%d] = %q, want %q", i, got[i], test.want[i])
				}
			}
		})
	}
}

func TestConfiguredCohereBaseURL(t *testing.T) {
	t.Run("default", func(t *testing.T) {
		t.Setenv("COHERE_BASE_URL", "")
		if got := configuredCohereBaseURL(); got != defaultCohereBaseURL {
			t.Errorf("base URL = %q, want %q", got, defaultCohereBaseURL)
		}
	})

	t.Run("configured", func(t *testing.T) {
		t.Setenv("COHERE_BASE_URL", " http://localhost:9090 ")
		if got := configuredCohereBaseURL(); got != "http://localhost:9090" {
			t.Errorf("base URL = %q, want local mock URL", got)
		}
	})
}

func TestConfiguredMaxConcurrentRequests(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		want    int
		wantErr bool
	}{
		{name: "default", want: defaultMaxConcurrentRequests},
		{name: "configured", value: "3", want: 3},
		{name: "zero", value: "0", wantErr: true},
		{name: "negative", value: "-1", wantErr: true},
		{name: "not a number", value: "many", wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("MAX_CONCURRENT_REQUESTS", test.value)

			got, err := configuredMaxConcurrentRequests()
			if test.wantErr {
				if err == nil {
					t.Fatal("configuredMaxConcurrentRequests error = nil, want an error")
				}
				return
			}
			if err != nil {
				t.Fatalf("configuredMaxConcurrentRequests: %v", err)
			}
			if got != test.want {
				t.Errorf("maximum = %d, want %d", got, test.want)
			}
		})
	}
}

func TestConfiguredQueue(t *testing.T) {
	tests := []struct {
		name       string
		queued     string
		wait       string
		wantQueued int
		wantWait   time.Duration
		wantErr    bool
	}{
		{name: "defaults", wantQueued: defaultMaxQueuedRequests, wantWait: defaultQueueWaitTimeout},
		{name: "configured", queued: "12", wait: "750ms", wantQueued: 12, wantWait: 750 * time.Millisecond},
		{name: "zero queue", queued: "0", wantQueued: 0, wantWait: defaultQueueWaitTimeout},
		{name: "negative queue", queued: "-1", wantErr: true},
		{name: "invalid wait", wait: "later", wantErr: true},
		{name: "zero wait", wait: "0s", wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("MAX_QUEUED_REQUESTS", test.queued)
			t.Setenv("QUEUE_WAIT_TIMEOUT", test.wait)

			queued, wait, err := configuredQueue()
			if test.wantErr {
				if err == nil {
					t.Fatal("configuredQueue error = nil, want an error")
				}
				return
			}
			if err != nil {
				t.Fatalf("configuredQueue: %v", err)
			}
			if queued != test.wantQueued || wait != test.wantWait {
				t.Errorf("configuration = (%d, %s), want (%d, %s)", queued, wait, test.wantQueued, test.wantWait)
			}
		})
	}
}

func TestConfiguredTokenBucket(t *testing.T) {
	tests := []struct {
		name       string
		capacity   string
		refill     string
		wantCap    int
		wantRefill float64
		wantErr    bool
	}{
		{
			name:       "defaults",
			wantCap:    defaultTokenBucketCapacity,
			wantRefill: defaultTokenBucketRefillPerSecond,
		},
		{name: "configured", capacity: "500", refill: "25.5", wantCap: 500, wantRefill: 25.5},
		{name: "invalid capacity", capacity: "0", wantErr: true},
		{name: "invalid refill", refill: "none", wantErr: true},
		{name: "NaN refill", refill: "NaN", wantErr: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("TOKEN_BUCKET_CAPACITY", test.capacity)
			t.Setenv("TOKEN_BUCKET_REFILL_PER_SECOND", test.refill)

			capacity, refill, err := configuredTokenBucket()
			if test.wantErr {
				if err == nil {
					t.Fatal("configuredTokenBucket error = nil, want an error")
				}
				return
			}
			if err != nil {
				t.Fatalf("configuredTokenBucket: %v", err)
			}
			if capacity != test.wantCap {
				t.Errorf("capacity = %d, want %d", capacity, test.wantCap)
			}
			if refill != test.wantRefill {
				t.Errorf("refill = %f, want %f", refill, test.wantRefill)
			}
		})
	}
}
