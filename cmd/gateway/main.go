package main

import (
	"context"
	"errors"
	"fmt"
	"log"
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
	"github.com/4shlyn/llm-inference-gateway/internal/routing"
)

const defaultMaxConcurrentRequests = 8
const defaultCohereModels = "command-a-03-2025"

const (
	defaultTokenBucketCapacity        = 10_000
	defaultTokenBucketRefillPerSecond = 1_000.0
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	upstreamHTTPClient := &http.Client{
		Timeout: 45 * time.Second,
	}
	cohereClient, err := cohere.NewClient(os.Getenv("COHERE_API_KEY"), upstreamHTTPClient)
	if err != nil {
		return fmt.Errorf("configure Cohere client: %w", err)
	}
	modelNames, err := configuredCohereModels()
	if err != nil {
		return err
	}
	routes := make(map[string]routing.Provider, len(modelNames))
	for _, model := range modelNames {
		routes[model] = cohereClient
	}
	modelRouter, err := routing.New(routes)
	if err != nil {
		return fmt.Errorf("configure model routes: %w", err)
	}
	maxConcurrentRequests, err := configuredMaxConcurrentRequests()
	if err != nil {
		return err
	}
	concurrencyLimit, err := limit.NewConcurrency(maxConcurrentRequests)
	if err != nil {
		return fmt.Errorf("configure concurrency limit: %w", err)
	}
	tokenBucketCapacity, tokenBucketRefill, err := configuredTokenBucket()
	if err != nil {
		return err
	}
	tokenBucket, err := limit.NewTokenBucket(tokenBucketCapacity, tokenBucketRefill)
	if err != nil {
		return fmt.Errorf("configure token bucket: %w", err)
	}

	server := &http.Server{
		Addr:              address(),
		Handler:           api.NewHandler(modelRouter, concurrencyLimit, tokenBucket),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      50 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	serverErrors := make(chan error, 1)
	go func() {
		log.Printf("gateway listening on %s", server.Addr)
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
		log.Print("shutting down gateway")
	}

	shutdownContext, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := server.Shutdown(shutdownContext); err != nil {
		return fmt.Errorf("shut down HTTP server: %w", err)
	}

	return nil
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
