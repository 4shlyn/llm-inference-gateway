package api

import (
	"encoding/json"
	"net/http"

	"github.com/4shlyn/llm-inference-gateway/internal/cohere"
	"github.com/4shlyn/llm-inference-gateway/internal/limit"
)

func NewHandler(
	cohereClient *cohere.Client,
	concurrencyLimit *limit.Concurrency,
	tokenBucket *limit.TokenBucket,
) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", health)
	mux.HandleFunc("POST /v1/chat", func(w http.ResponseWriter, r *http.Request) {
		chat(w, r, cohereClient, concurrencyLimit, tokenBucket)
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
