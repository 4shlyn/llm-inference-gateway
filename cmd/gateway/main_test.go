package main

import "testing"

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
