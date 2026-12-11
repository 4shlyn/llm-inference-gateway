// Package inference defines the provider-neutral data exchanged while running
// model inference. Provider-specific wire formats stay in their adapters.
package inference

import "errors"

var (
	ErrProviderUnavailable = errors.New("inference provider is temporarily unavailable")
	ErrStreamConsumer      = errors.New("stream consumer stopped")
)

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

type StreamEventType string

const (
	StreamEventMessageStart StreamEventType = "message-start"
	StreamEventContentDelta StreamEventType = "content-delta"
	StreamEventMessageEnd   StreamEventType = "message-end"
)

type StreamEvent struct {
	Type         StreamEventType
	ID           string
	Text         string
	FinishReason string
	Usage        TokenUsage
}

type StreamHandler func(StreamEvent) error
