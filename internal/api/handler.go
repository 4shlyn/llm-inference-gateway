package api

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/4shlyn/llm-inference-gateway/internal/inference"
	"github.com/4shlyn/llm-inference-gateway/internal/limit"
)

type ChatService interface {
	Chat(context.Context, inference.ChatRequest) (inference.ChatResponse, error)
	StreamChat(context.Context, inference.ChatRequest, inference.StreamHandler) error
	SupportsModel(string) bool
}

type AdmissionScheduler interface {
	Acquire(context.Context) (release func(), err error)
}

func NewHandler(
	chatService ChatService,
	scheduler AdmissionScheduler,
	tokenBucket *limit.TokenBucket,
) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", health)
	mux.HandleFunc("POST /v1/chat", func(w http.ResponseWriter, r *http.Request) {
		chat(w, r, chatService, scheduler, tokenBucket)
	})
	mux.HandleFunc("POST /v1/chat/stream", func(w http.ResponseWriter, r *http.Request) {
		streamChat(w, r, chatService, scheduler, tokenBucket)
	})

	return mux
}

func health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
