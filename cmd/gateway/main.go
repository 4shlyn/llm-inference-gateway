package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/4shlyn/llm-inference-gateway/internal/api"
	"github.com/4shlyn/llm-inference-gateway/internal/cohere"
	"github.com/4shlyn/llm-inference-gateway/internal/limit"
)

const defaultMaxConcurrentRequests = 8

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
	maxConcurrentRequests, err := configuredMaxConcurrentRequests()
	if err != nil {
		return err
	}
	concurrencyLimit, err := limit.NewConcurrency(maxConcurrentRequests)
	if err != nil {
		return fmt.Errorf("configure concurrency limit: %w", err)
	}

	server := &http.Server{
		Addr:              address(),
		Handler:           api.NewHandler(cohereClient, concurrencyLimit),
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

func address() string {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	return ":" + port
}
