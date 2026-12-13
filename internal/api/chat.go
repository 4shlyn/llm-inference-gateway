package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"

	"github.com/4shlyn/llm-inference-gateway/internal/inference"
	"github.com/4shlyn/llm-inference-gateway/internal/limit"
	"github.com/4shlyn/llm-inference-gateway/internal/routing"
	"github.com/4shlyn/llm-inference-gateway/internal/schedule"
)

const maxChatRequestBytes = 1 << 20

type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type ChatRequest struct {
	Model    string    `json:"model"`
	Messages []Message `json:"messages"`
}

type ChatResponse struct {
	ID           string     `json:"id"`
	FinishReason string     `json:"finish_reason"`
	Message      Message    `json:"message"`
	Usage        TokenUsage `json:"usage"`
}

type TokenUsage struct {
	InputTokens  int `json:"input_tokens"`
	OutputTokens int `json:"output_tokens"`
}

type errorResponse struct {
	Error string `json:"error"`
}

func chat(
	w http.ResponseWriter,
	r *http.Request,
	chatService ChatService,
	scheduler AdmissionScheduler,
	tokenBucket *limit.TokenBucket,
) {
	request, ok := decodeChatRequest(w, r, chatService)
	if !ok {
		return
	}
	if !takeTokenBudget(w, request, tokenBucket) {
		return
	}

	release, ok := acquireInferenceCapacity(w, r, scheduler)
	if !ok {
		return
	}
	defer release()

	inferenceResponse, err := chatService.Chat(r.Context(), request.toInference())
	if err != nil {
		writeUpstreamError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, ChatResponse{
		ID:           inferenceResponse.ID,
		FinishReason: inferenceResponse.FinishReason,
		Message: Message{
			Role:    inferenceResponse.Message.Role,
			Content: inferenceResponse.Message.Content,
		},
		Usage: TokenUsage{
			InputTokens:  inferenceResponse.Usage.InputTokens,
			OutputTokens: inferenceResponse.Usage.OutputTokens,
		},
	})
}

func acquireInferenceCapacity(
	w http.ResponseWriter,
	r *http.Request,
	scheduler AdmissionScheduler,
) (func(), bool) {
	release, err := scheduler.Acquire(r.Context())
	if err == nil {
		return release, true
	}
	if errors.Is(err, context.Canceled) {
		return nil, false
	}
	if errors.Is(err, schedule.ErrQueueFull) {
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "inference queue is full"})
		return nil, false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		writeJSON(w, http.StatusGatewayTimeout, errorResponse{Error: "request timed out waiting for inference capacity"})
		return nil, false
	}

	writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "inference scheduler rejected request"})
	return nil, false
}

func decodeChatRequest(w http.ResponseWriter, r *http.Request, chatService ChatService) (ChatRequest, bool) {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		writeJSON(w, http.StatusUnsupportedMediaType, errorResponse{Error: "Content-Type must be application/json"})
		return ChatRequest{}, false
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxChatRequestBytes)

	var request ChatRequest
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(&request); err != nil {
		var maxBytesError *http.MaxBytesError
		if errors.As(err, &maxBytesError) {
			writeJSON(w, http.StatusRequestEntityTooLarge, errorResponse{Error: "request body is too large"})
			return ChatRequest{}, false
		}

		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "request body must contain valid JSON"})
		return ChatRequest{}, false
	}

	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "request body must contain one JSON object"})
		return ChatRequest{}, false
	}

	if err := request.validate(); err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: err.Error()})
		return ChatRequest{}, false
	}
	if !chatService.SupportsModel(request.Model) {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "model is not supported"})
		return ChatRequest{}, false
	}

	return request, true
}

func takeTokenBudget(w http.ResponseWriter, request ChatRequest, tokenBucket *limit.TokenBucket) bool {
	if err := tokenBucket.Take(estimatedChatTokens(request)); err != nil {
		if errors.Is(err, limit.ErrLimitExceeded) {
			writeJSON(w, http.StatusTooManyRequests, errorResponse{Error: "token rate limit exceeded"})
			return false
		}

		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "rate limiter rejected request cost"})
		return false
	}
	return true
}

func (r ChatRequest) toInference() inference.ChatRequest {
	inferenceRequest := inference.ChatRequest{
		Model:    r.Model,
		Messages: make([]inference.Message, len(r.Messages)),
	}
	for i, message := range r.Messages {
		inferenceRequest.Messages[i] = inference.Message{
			Role:    message.Role,
			Content: message.Content,
		}
	}
	return inferenceRequest
}

func (r ChatRequest) validate() error {
	if strings.TrimSpace(r.Model) == "" {
		return errors.New("model is required")
	}

	if len(r.Messages) == 0 {
		return errors.New("messages must contain at least one message")
	}

	for i, message := range r.Messages {
		switch message.Role {
		case "system", "user", "assistant":
		default:
			return fmt.Errorf("messages[%d].role must be system, user, or assistant", i)
		}

		if strings.TrimSpace(message.Content) == "" {
			return fmt.Errorf("messages[%d].content is required", i)
		}
	}

	return nil
}

func writeUpstreamError(w http.ResponseWriter, err error) {
	if errors.Is(err, routing.ErrModelNotFound) {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "model is not supported"})
		return
	}
	if errors.Is(err, inference.ErrProviderUnavailable) {
		writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "inference provider is temporarily unavailable"})
		return
	}
	if errors.Is(err, routing.ErrCircuitOpen) {
		writeJSON(w, http.StatusServiceUnavailable, errorResponse{Error: "inference provider is temporarily unavailable"})
		return
	}
	if errors.Is(err, routing.ErrStreamingUnsupported) {
		writeJSON(w, http.StatusNotImplemented, errorResponse{Error: "inference provider does not support streaming"})
		return
	}
	if errors.Is(err, context.Canceled) {
		return
	}
	if errors.Is(err, context.DeadlineExceeded) {
		writeJSON(w, http.StatusGatewayTimeout, errorResponse{Error: "inference provider timed out"})
		return
	}

	writeJSON(w, http.StatusBadGateway, errorResponse{Error: "inference provider request failed"})
}
