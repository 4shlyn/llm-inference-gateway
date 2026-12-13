package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/4shlyn/llm-inference-gateway/internal/inference"
	"github.com/4shlyn/llm-inference-gateway/internal/limit"
	"github.com/4shlyn/llm-inference-gateway/internal/schedule"
)

func TestChatReturns503WhenInferenceQueueIsFull(t *testing.T) {
	t.Parallel()

	tokenBucket, err := limit.NewTokenBucket(100, 100)
	if err != nil {
		t.Fatalf("create token bucket: %v", err)
	}
	handler := NewHandler(
		unusedChatService{},
		admissionSchedulerFunc(func(context.Context) (func(), error) {
			return nil, schedule.ErrQueueFull
		}),
		tokenBucket,
	)
	request := httptest.NewRequest(http.MethodPost, "/v1/chat", strings.NewReader(`{
		"model":"example-model",
		"messages":[{"role":"user","content":"Hello"}]
	}`))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("status code = %d, want %d", response.Code, http.StatusServiceUnavailable)
	}
	if got := response.Header().Get("Retry-After"); got != "1" {
		t.Errorf("Retry-After = %q, want 1", got)
	}
	var body errorResponse
	if err := json.NewDecoder(response.Body).Decode(&body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Error != "inference queue is full" {
		t.Errorf("error = %q, want inference queue is full", body.Error)
	}
}

type admissionSchedulerFunc func(context.Context) (func(), error)

func (f admissionSchedulerFunc) Acquire(ctx context.Context) (func(), error) {
	return f(ctx)
}

type unusedChatService struct{}

func (unusedChatService) SupportsModel(string) bool { return true }

func (unusedChatService) Chat(context.Context, inference.ChatRequest) (inference.ChatResponse, error) {
	return inference.ChatResponse{}, nil
}

func (unusedChatService) StreamChat(context.Context, inference.ChatRequest, inference.StreamHandler) error {
	return nil
}
