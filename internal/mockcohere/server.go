// Package mockcohere provides a deterministic Cohere-compatible server for
// load testing the gateway without calling a paid inference API.
package mockcohere

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

const maxRequestBytes = 1 << 20

type Config struct {
	PrefillDelay        time.Duration
	TokenDelay          time.Duration
	OutputTokens        int
	ContextWindowTokens int
}

type server struct {
	config Config
	nextID atomic.Uint64
}

type chatRequest struct {
	Model    string    `json:"model"`
	Messages []message `json:"messages"`
	Stream   bool      `json:"stream"`
}

type message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

func NewHandler(config Config) (http.Handler, error) {
	if config.PrefillDelay < 0 {
		return nil, errors.New("prefill delay must not be negative")
	}
	if config.TokenDelay < 0 {
		return nil, errors.New("token delay must not be negative")
	}
	if config.OutputTokens < 1 {
		return nil, errors.New("output tokens must be positive")
	}
	if config.ContextWindowTokens <= config.OutputTokens {
		return nil, errors.New("context window must be larger than output tokens")
	}

	s := &server{config: config}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.health)
	mux.HandleFunc("POST /v2/chat", s.chat)
	return mux, nil
}

func (s *server) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *server) chat(w http.ResponseWriter, r *http.Request) {
	request, err := decodeRequest(w, r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"message": err.Error()})
		return
	}

	inputTokens := estimateInputTokens(request.Messages)
	if inputTokens+s.config.OutputTokens > s.config.ContextWindowTokens {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"message": "input and output exceed the mock model context window",
		})
		return
	}

	id := fmt.Sprintf("mock-%d", s.nextID.Add(1))
	if request.Stream {
		s.stream(w, r, id, inputTokens)
		return
	}
	s.complete(w, r, id, inputTokens)
}

func decodeRequest(w http.ResponseWriter, r *http.Request) (chatRequest, error) {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBytes)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	var request chatRequest
	if err := decoder.Decode(&request); err != nil {
		return chatRequest{}, fmt.Errorf("invalid JSON request: %w", err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return chatRequest{}, errors.New("request body must contain one JSON object")
	}
	if strings.TrimSpace(request.Model) == "" {
		return chatRequest{}, errors.New("model is required")
	}
	if len(request.Messages) == 0 {
		return chatRequest{}, errors.New("at least one message is required")
	}
	for _, message := range request.Messages {
		if strings.TrimSpace(message.Role) == "" || strings.TrimSpace(message.Content) == "" {
			return chatRequest{}, errors.New("each message needs a role and content")
		}
	}
	return request, nil
}

func (s *server) complete(w http.ResponseWriter, r *http.Request, id string, inputTokens int) {
	if !wait(r.Context(), s.config.PrefillDelay) {
		return
	}

	parts := make([]string, 0, s.config.OutputTokens)
	for i := 0; i < s.config.OutputTokens; i++ {
		if !wait(r.Context(), s.config.TokenDelay) {
			return
		}
		parts = append(parts, token(i))
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"id":            id,
		"finish_reason": "COMPLETE",
		"message": map[string]any{
			"role":    "assistant",
			"content": []map[string]string{{"type": "text", "text": strings.Join(parts, "")}},
		},
		"usage": usage(inputTokens, s.config.OutputTokens),
	})
}

func (s *server) stream(w http.ResponseWriter, r *http.Request, id string, inputTokens int) {
	if !wait(r.Context(), s.config.PrefillDelay) {
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"message": "streaming is unavailable"})
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	if !writeEvent(w, map[string]any{"type": "message-start", "id": id}) {
		return
	}
	flusher.Flush()

	for i := 0; i < s.config.OutputTokens; i++ {
		if !wait(r.Context(), s.config.TokenDelay) {
			return
		}
		event := map[string]any{
			"type": "content-delta",
			"delta": map[string]any{
				"message": map[string]any{
					"content": map[string]string{"text": token(i)},
				},
			},
		}
		if !writeEvent(w, event) {
			return
		}
		flusher.Flush()
	}

	writeEvent(w, map[string]any{
		"type": "message-end",
		"delta": map[string]any{
			"finish_reason": "COMPLETE",
			"usage":         usage(inputTokens, s.config.OutputTokens),
		},
	})
	flusher.Flush()
}

func writeEvent(w io.Writer, event any) bool {
	data, err := json.Marshal(event)
	if err != nil {
		return false
	}
	_, err = fmt.Fprintf(w, "data: %s\n\n", data)
	return err == nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func usage(inputTokens, outputTokens int) map[string]any {
	return map[string]any{
		"tokens": map[string]int{
			"input_tokens":  inputTokens,
			"output_tokens": outputTokens,
		},
	}
}

func estimateInputTokens(messages []message) int {
	tokens := 0
	for _, message := range messages {
		tokens += len(strings.Fields(message.Content))
	}
	if tokens == 0 {
		return 1
	}
	return tokens
}

func token(index int) string {
	if index == 0 {
		return "Mock"
	}
	return fmt.Sprintf(" token-%d", index+1)
}

func wait(ctx context.Context, delay time.Duration) bool {
	if delay == 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
