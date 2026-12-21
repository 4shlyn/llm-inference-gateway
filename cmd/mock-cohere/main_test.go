package main

import (
	"testing"
	"time"
)

func TestConfiguredMock(t *testing.T) {
	t.Setenv("MOCK_PREFILL_DELAY", "120ms")
	t.Setenv("MOCK_TOKEN_DELAY", "8ms")
	t.Setenv("MOCK_OUTPUT_TOKENS", "24")
	t.Setenv("MOCK_CONTEXT_WINDOW_TOKENS", "8192")

	config, err := configuredMock()
	if err != nil {
		t.Fatalf("configuredMock: %v", err)
	}
	if config.PrefillDelay != 120*time.Millisecond || config.TokenDelay != 8*time.Millisecond {
		t.Errorf("delays = (%s, %s), want (120ms, 8ms)", config.PrefillDelay, config.TokenDelay)
	}
	if config.OutputTokens != 24 || config.ContextWindowTokens != 8192 {
		t.Errorf("token configuration = (%d, %d), want (24, 8192)", config.OutputTokens, config.ContextWindowTokens)
	}
}

func TestConfiguredMockRejectsInvalidValues(t *testing.T) {
	t.Setenv("MOCK_PREFILL_DELAY", "soon")
	if _, err := configuredMock(); err == nil {
		t.Fatal("configuredMock error = nil, want an error")
	}
}
