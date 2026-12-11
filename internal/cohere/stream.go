package cohere

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/4shlyn/llm-inference-gateway/internal/inference"
)

const maxStreamEventBytes = 1 << 20

func (c *Client) StreamChat(
	ctx context.Context,
	request inference.ChatRequest,
	handle inference.StreamHandler,
) error {
	if handle == nil {
		return errors.New("stream handler is required")
	}

	payload := struct {
		inference.ChatRequest
		Stream bool `json:"stream"`
	}{
		ChatRequest: request,
		Stream:      true,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode Cohere streaming chat request: %w", err)
	}

	httpRequest, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		c.baseURL+"/v2/chat",
		bytes.NewReader(body),
	)
	if err != nil {
		return fmt.Errorf("create Cohere streaming chat request: %w", err)
	}
	httpRequest.Header.Set("Authorization", "Bearer "+c.apiKey)
	httpRequest.Header.Set("Content-Type", "application/json")
	httpRequest.Header.Set("Accept", "text/event-stream")
	httpRequest.Header.Set("X-Client-Name", "llm-inference-gateway")

	httpResponse, err := c.httpClient.Do(httpRequest)
	if err != nil {
		return fmt.Errorf("send Cohere streaming chat request: %w", err)
	}
	defer httpResponse.Body.Close()

	if httpResponse.StatusCode < http.StatusOK || httpResponse.StatusCode >= http.StatusMultipleChoices {
		responseBody, readErr := io.ReadAll(io.LimitReader(httpResponse.Body, maxResponseBytes+1))
		if readErr != nil {
			return fmt.Errorf("read Cohere streaming error response: %w", readErr)
		}
		if len(responseBody) > maxResponseBytes {
			return errors.New("Cohere streaming error response is too large")
		}

		apiErr := decodeAPIError(httpResponse.StatusCode, responseBody)
		if isRetryable(apiErr) {
			return errors.Join(inference.ErrProviderUnavailable, apiErr)
		}
		return apiErr
	}

	return readStream(ctx, httpResponse.Body, handle)
}

func readStream(ctx context.Context, body io.Reader, handle inference.StreamHandler) error {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 4096), maxStreamEventBytes)

	var dataLines []string
	dataBytes := 0
	messageEnded := false
	dispatch := func() error {
		if len(dataLines) == 0 {
			return nil
		}

		data := strings.Join(dataLines, "\n")
		dataLines = dataLines[:0]
		dataBytes = 0
		event, emit, err := decodeStreamEvent([]byte(data))
		if err != nil {
			return err
		}
		if !emit {
			return nil
		}
		if event.Type == inference.StreamEventMessageEnd {
			messageEnded = true
		}
		if err := handle(event); err != nil {
			return fmt.Errorf("%w: %w", inference.ErrStreamConsumer, err)
		}
		return nil
	}

	for scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}

		line := strings.TrimSuffix(scanner.Text(), "\r")
		if line == "" {
			if err := dispatch(); err != nil {
				return err
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}

		field, value, found := strings.Cut(line, ":")
		if !found {
			value = ""
		}
		value = strings.TrimPrefix(value, " ")
		if field == "data" {
			dataBytes += len(value) + 1
			if dataBytes > maxStreamEventBytes {
				return errors.New("Cohere chat stream event is too large")
			}
			dataLines = append(dataLines, value)
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("read Cohere chat stream: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := dispatch(); err != nil {
		return err
	}
	if !messageEnded {
		return errors.New("Cohere chat stream ended before message-end")
	}

	return nil
}

func decodeStreamEvent(data []byte) (inference.StreamEvent, bool, error) {
	var event struct {
		Type  string `json:"type"`
		ID    string `json:"id"`
		Delta struct {
			Message struct {
				Content struct {
					Text string `json:"text"`
				} `json:"content"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
			Usage        usage  `json:"usage"`
		} `json:"delta"`
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return inference.StreamEvent{}, false, fmt.Errorf("decode Cohere chat stream event: %w", err)
	}

	switch event.Type {
	case "message-start":
		return inference.StreamEvent{
			Type: inference.StreamEventMessageStart,
			ID:   event.ID,
		}, true, nil
	case "content-delta":
		return inference.StreamEvent{
			Type: inference.StreamEventContentDelta,
			Text: event.Delta.Message.Content.Text,
		}, true, nil
	case "message-end":
		return inference.StreamEvent{
			Type:         inference.StreamEventMessageEnd,
			FinishReason: event.Delta.FinishReason,
			Usage: inference.TokenUsage{
				InputTokens:  event.Delta.Usage.Tokens.InputTokens,
				OutputTokens: event.Delta.Usage.Tokens.OutputTokens,
			},
		}, true, nil
	default:
		return inference.StreamEvent{}, false, nil
	}
}
