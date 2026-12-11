package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/4shlyn/llm-inference-gateway/internal/inference"
	"github.com/4shlyn/llm-inference-gateway/internal/limit"
)

const streamWriteTimeout = 10 * time.Second

type streamPayload struct {
	ID           string      `json:"id,omitempty"`
	Text         string      `json:"text,omitempty"`
	FinishReason string      `json:"finish_reason,omitempty"`
	Usage        *TokenUsage `json:"usage,omitempty"`
}

func streamChat(
	w http.ResponseWriter,
	r *http.Request,
	chatService ChatService,
	concurrencyLimit *limit.Concurrency,
	tokenBucket *limit.TokenBucket,
) {
	request, ok := decodeChatRequest(w, r, chatService)
	if !ok {
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSON(w, http.StatusInternalServerError, errorResponse{Error: "streaming is not supported by this server"})
		return
	}
	if !takeTokenBudget(w, request, tokenBucket) {
		return
	}
	if err := concurrencyLimit.Acquire(r.Context()); err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		writeJSON(w, http.StatusGatewayTimeout, errorResponse{Error: "request timed out waiting for inference capacity"})
		return
	}
	defer concurrencyLimit.Release()

	started := false
	handle := func(event inference.StreamEvent) error {
		switch event.Type {
		case inference.StreamEventMessageStart,
			inference.StreamEventContentDelta,
			inference.StreamEventMessageEnd:
		default:
			return errors.New("inference provider returned an unknown stream event")
		}

		if !started {
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Cache-Control", "no-cache")
			w.WriteHeader(http.StatusOK)
			started = true
		}

		payload := streamPayload{
			ID:           event.ID,
			Text:         event.Text,
			FinishReason: event.FinishReason,
		}
		if event.Type == inference.StreamEventMessageEnd {
			payload.Usage = &TokenUsage{
				InputTokens:  event.Usage.InputTokens,
				OutputTokens: event.Usage.OutputTokens,
			}
		}
		return writeSSE(w, flusher, string(event.Type), payload)
	}

	err := chatService.StreamChat(r.Context(), request.toInference(), handle)
	if err == nil {
		if !started {
			writeJSON(w, http.StatusBadGateway, errorResponse{Error: "inference provider returned an empty stream"})
		}
		return
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, inference.ErrStreamConsumer) {
		return
	}
	if !started {
		writeUpstreamError(w, err)
		return
	}

	_ = writeSSE(w, flusher, "error", errorResponse{Error: "inference provider stream failed"})
}

func writeSSE(w http.ResponseWriter, flusher http.Flusher, eventType string, payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode stream event: %w", err)
	}

	controller := http.NewResponseController(w)
	if err := controller.SetWriteDeadline(time.Now().Add(streamWriteTimeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return fmt.Errorf("set stream write deadline: %w", err)
	}
	if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", eventType, data); err != nil {
		return fmt.Errorf("write stream event: %w", err)
	}
	flusher.Flush()
	return nil
}
