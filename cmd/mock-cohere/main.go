package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/4shlyn/llm-inference-gateway/internal/mockcohere"
)

const (
	defaultPrefillDelay        = 75 * time.Millisecond
	defaultTokenDelay          = 25 * time.Millisecond
	defaultOutputTokens        = 16
	defaultContextWindowTokens = 4096
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		logger.Error("mock Cohere server stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	config, err := configuredMock()
	if err != nil {
		return err
	}
	handler, err := mockcohere.NewHandler(config)
	if err != nil {
		return fmt.Errorf("configure mock Cohere handler: %w", err)
	}
	server := &http.Server{
		Addr:              mockAddress(),
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      0,
		IdleTimeout:       60 * time.Second,
	}

	serverErrors := make(chan error, 1)
	go func() {
		logger.Info("mock Cohere server listening",
			"address", server.Addr,
			"prefill_delay", config.PrefillDelay,
			"token_delay", config.TokenDelay,
			"output_tokens", config.OutputTokens,
		)
		serverErrors <- server.ListenAndServe()
	}()

	shutdownSignal, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	select {
	case err := <-serverErrors:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("serve mock Cohere API: %w", err)
		}
		return nil
	case <-shutdownSignal.Done():
		logger.Info("shutting down mock Cohere server")
	}

	shutdownContext, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownContext); err != nil {
		return fmt.Errorf("shut down mock Cohere server: %w", err)
	}
	return nil
}

func configuredMock() (mockcohere.Config, error) {
	prefill, err := durationSetting("MOCK_PREFILL_DELAY", defaultPrefillDelay)
	if err != nil {
		return mockcohere.Config{}, err
	}
	token, err := durationSetting("MOCK_TOKEN_DELAY", defaultTokenDelay)
	if err != nil {
		return mockcohere.Config{}, err
	}
	outputTokens, err := positiveIntSetting("MOCK_OUTPUT_TOKENS", defaultOutputTokens)
	if err != nil {
		return mockcohere.Config{}, err
	}
	contextWindow, err := positiveIntSetting("MOCK_CONTEXT_WINDOW_TOKENS", defaultContextWindowTokens)
	if err != nil {
		return mockcohere.Config{}, err
	}
	return mockcohere.Config{
		PrefillDelay:        prefill,
		TokenDelay:          token,
		OutputTokens:        outputTokens,
		ContextWindowTokens: contextWindow,
	}, nil
}

func durationSetting(name string, fallback time.Duration) (time.Duration, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}
	duration, err := time.ParseDuration(value)
	if err != nil || duration < 0 {
		return 0, fmt.Errorf("%s must be a non-negative Go duration", name)
	}
	return duration, nil
}

func positiveIntSetting(name string, fallback int) (int, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}
	number, err := strconv.Atoi(value)
	if err != nil || number < 1 {
		return 0, fmt.Errorf("%s must be a positive integer", name)
	}
	return number, nil
}

func mockAddress() string {
	port := os.Getenv("MOCK_PORT")
	if port == "" {
		port = "9090"
	}
	return ":" + port
}
