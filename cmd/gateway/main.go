package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/4shlyn/llm-inference-gateway/internal/api"
	"github.com/4shlyn/llm-inference-gateway/internal/cohere"
	"github.com/4shlyn/llm-inference-gateway/internal/limit"
	"github.com/4shlyn/llm-inference-gateway/internal/observability"
	"github.com/4shlyn/llm-inference-gateway/internal/routing"
	"github.com/4shlyn/llm-inference-gateway/internal/schedule"
)

const defaultMaxConcurrentRequests = 8
const defaultCohereModels = "command-a-03-2025"
const defaultCohereBaseURL = "https://api.cohere.com"

const (
	defaultTokenBucketCapacity        = 10_000
	defaultTokenBucketRefillPerSecond = 1_000.0
	defaultCircuitBreakerThreshold    = 5
	defaultCircuitBreakerOpenDuration = 30 * time.Second
	defaultMaxQueuedRequests          = 64
	defaultQueueWaitTimeout           = 5 * time.Second
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		logger.Error("gateway stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) (runErr error) {
	tracing, err := observability.NewTracing(context.Background())
	if err != nil {
		return fmt.Errorf("configure distributed tracing: %w", err)
	}
	defer func() {
		shutdownContext, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := tracing.Shutdown(shutdownContext); err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("shut down distributed tracing: %w", err))
		}
	}()
	if tracing.Enabled() {
		logger.Info("distributed tracing enabled")
	}

	upstreamTransport := http.DefaultTransport.(*http.Transport).Clone()
	upstreamTransport.ResponseHeaderTimeout = 45 * time.Second
	upstreamHTTPClient := &http.Client{Transport: tracing.Transport(upstreamTransport)}
	cohereClient, err := cohere.NewClientWithBaseURL(
		os.Getenv("COHERE_API_KEY"),
		configuredCohereBaseURL(),
		upstreamHTTPClient,
	)
	if err != nil {
		return fmt.Errorf("configure Cohere client: %w", err)
	}
	breakerThreshold, breakerOpenDuration, err := configuredCircuitBreaker()
	if err != nil {
		return err
	}
	protectedCohere, err := routing.NewCircuitBreaker(
		cohereClient,
		breakerThreshold,
		breakerOpenDuration,
		cohere.IsAvailabilityFailure,
	)
	if err != nil {
		return fmt.Errorf("configure Cohere circuit breaker: %w", err)
	}
	modelNames, err := configuredCohereModels()
	if err != nil {
		return err
	}
	routes := make(map[string]routing.Provider, len(modelNames))
	for _, model := range modelNames {
		routes[model] = protectedCohere
	}
	modelRouter, err := routing.New(routes)
	if err != nil {
		return fmt.Errorf("configure model routes: %w", err)
	}
	maxConcurrentRequests, err := configuredMaxConcurrentRequests()
	if err != nil {
		return err
	}
	maxQueuedRequests, queueWaitTimeout, err := configuredQueue()
	if err != nil {
		return err
	}
	inferenceScheduler, err := schedule.New(maxConcurrentRequests, maxQueuedRequests, queueWaitTimeout)
	if err != nil {
		return fmt.Errorf("configure inference scheduler: %w", err)
	}
	tokenBucketCapacity, tokenBucketRefill, err := configuredTokenBucket()
	if err != nil {
		return err
	}
	tokenBucket, err := limit.NewTokenBucket(tokenBucketCapacity, tokenBucketRefill)
	if err != nil {
		return fmt.Errorf("configure token bucket: %w", err)
	}

	metrics := observability.NewHTTPMetrics()
	rootMux := http.NewServeMux()
	rootMux.Handle("GET /metrics", metrics.Handler())
	rootMux.Handle("/", tracing.Handler(
		metrics.Middleware(
			logger,
			api.NewHandler(modelRouter, inferenceScheduler, tokenBucket),
		),
	))

	server := &http.Server{
		Addr:              address(),
		Handler:           rootMux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		// Streaming responses can outlive a fixed server write timeout. The
		// streaming handler instead applies a fresh deadline to every write.
		WriteTimeout: 0,
		IdleTimeout:  60 * time.Second,
	}

	serverErrors := make(chan error, 1)
	go func() {
		logger.Info("gateway listening", "address", server.Addr)
		serverErrors <- server.ListenAndServe()
	}()

	shutdownSignal, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	select {
	case err := <-serverErrors:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("serve HTTP: %w", err)
		}
		return nil
	case <-shutdownSignal.Done():
		logger.Info("shutting down gateway")
	}

	shutdownContext, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := server.Shutdown(shutdownContext); err != nil {
		return fmt.Errorf("shut down HTTP server: %w", err)
	}

	return nil
}

func configuredCircuitBreaker() (int, time.Duration, error) {
	threshold := defaultCircuitBreakerThreshold
	if value := os.Getenv("CIRCUIT_BREAKER_FAILURE_THRESHOLD"); value != "" {
		configuredThreshold, err := strconv.Atoi(value)
		if err != nil || configuredThreshold < 1 {
			return 0, 0, errors.New("CIRCUIT_BREAKER_FAILURE_THRESHOLD must be a positive integer")
		}
		threshold = configuredThreshold
	}

	openDuration := defaultCircuitBreakerOpenDuration
	if value := os.Getenv("CIRCUIT_BREAKER_OPEN_DURATION"); value != "" {
		configuredDuration, err := time.ParseDuration(value)
		if err != nil || configuredDuration <= 0 {
			return 0, 0, errors.New("CIRCUIT_BREAKER_OPEN_DURATION must be a positive Go duration")
		}
		openDuration = configuredDuration
	}

	return threshold, openDuration, nil
}

func configuredCohereModels() ([]string, error) {
	value := os.Getenv("COHERE_MODELS")
	if value == "" {
		value = defaultCohereModels
	}

	models := make([]string, 0)
	seen := make(map[string]struct{})
	for _, field := range strings.Split(value, ",") {
		model := strings.TrimSpace(field)
		if model == "" {
			return nil, errors.New("COHERE_MODELS must be a comma-separated list of model names")
		}
		if _, exists := seen[model]; exists {
			return nil, fmt.Errorf("COHERE_MODELS contains duplicate model %q", model)
		}
		seen[model] = struct{}{}
		models = append(models, model)
	}

	return models, nil
}

func configuredCohereBaseURL() string {
	if value := strings.TrimSpace(os.Getenv("COHERE_BASE_URL")); value != "" {
		return value
	}
	return defaultCohereBaseURL
}

func configuredMaxConcurrentRequests() (int, error) {
	value := os.Getenv("MAX_CONCURRENT_REQUESTS")
	if value == "" {
		return defaultMaxConcurrentRequests, nil
	}

	max, err := strconv.Atoi(value)
	if err != nil || max < 1 {
		return 0, errors.New("MAX_CONCURRENT_REQUESTS must be a positive integer")
	}

	return max, nil
}

func configuredQueue() (int, time.Duration, error) {
	maxQueued := defaultMaxQueuedRequests
	if value := os.Getenv("MAX_QUEUED_REQUESTS"); value != "" {
		configuredMaximum, err := strconv.Atoi(value)
		if err != nil || configuredMaximum < 0 {
			return 0, 0, errors.New("MAX_QUEUED_REQUESTS must be a non-negative integer")
		}
		maxQueued = configuredMaximum
	}

	waitTimeout := defaultQueueWaitTimeout
	if value := os.Getenv("QUEUE_WAIT_TIMEOUT"); value != "" {
		configuredTimeout, err := time.ParseDuration(value)
		if err != nil || configuredTimeout <= 0 {
			return 0, 0, errors.New("QUEUE_WAIT_TIMEOUT must be a positive Go duration")
		}
		waitTimeout = configuredTimeout
	}

	return maxQueued, waitTimeout, nil
}

func configuredTokenBucket() (int, float64, error) {
	capacity := defaultTokenBucketCapacity
	if value := os.Getenv("TOKEN_BUCKET_CAPACITY"); value != "" {
		configuredCapacity, err := strconv.Atoi(value)
		if err != nil || configuredCapacity < 1 {
			return 0, 0, errors.New("TOKEN_BUCKET_CAPACITY must be a positive integer")
		}
		capacity = configuredCapacity
	}

	refillPerSecond := defaultTokenBucketRefillPerSecond
	if value := os.Getenv("TOKEN_BUCKET_REFILL_PER_SECOND"); value != "" {
		configuredRefill, err := strconv.ParseFloat(value, 64)
		if err != nil || configuredRefill <= 0 || math.IsNaN(configuredRefill) || math.IsInf(configuredRefill, 0) {
			return 0, 0, errors.New("TOKEN_BUCKET_REFILL_PER_SECOND must be a positive number")
		}
		refillPerSecond = configuredRefill
	}

	return capacity, refillPerSecond, nil
}

func address() string {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	return ":" + port
}
