// Package inference defines the provider-neutral data exchanged while running
// model inference. Provider-specific wire formats stay in their adapters.
package inference

import "errors"

var ErrProviderUnavailable = errors.New("inference provider is temporarily unavailable")

type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type ChatRequest struct {
	Model    string    `json:"model"`
	Messages []Message `json:"messages"`
}

type ChatResponse struct {
	ID           string
	FinishReason string
	Message      Message
	Usage        TokenUsage
}

type TokenUsage struct {
	InputTokens  int
	OutputTokens int
}
