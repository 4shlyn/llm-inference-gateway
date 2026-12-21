package cohere

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/4shlyn/llm-inference-gateway/internal/inference"
)

const (
	defaultBaseURL        = "https://api.cohere.com"
	defaultRequestTimeout = 45 * time.Second
	maxResponseBytes      = 2 << 20
)

type Client struct {
	apiKey         string
	baseURL        string
	httpClient     *http.Client
	retry          retryPolicy
	requestTimeout time.Duration
}

type APIError struct {
	StatusCode int
	Message    string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("cohere API returned status %d: %s", e.StatusCode, e.Message)
}

func NewClient(apiKey string, httpClient *http.Client) (*Client, error) {
	return newClient(apiKey, defaultBaseURL, httpClient)
}

// NewClientWithBaseURL creates a Cohere client that sends requests to baseURL.
// It is useful for local testing against a Cohere-compatible inference server.
func NewClientWithBaseURL(apiKey, baseURL string, httpClient *http.Client) (*Client, error) {
	return newClient(apiKey, baseURL, httpClient)
}

func newClient(apiKey, baseURL string, httpClient *http.Client) (*Client, error) {
	if strings.TrimSpace(apiKey) == "" {
		return nil, errors.New("Cohere API key is required")
	}
	if httpClient == nil {
		return nil, errors.New("HTTP client is required")
	}

	parsedBaseURL, err := url.ParseRequestURI(baseURL)
	if err != nil || parsedBaseURL.Scheme == "" || parsedBaseURL.Host == "" {
		return nil, errors.New("Cohere base URL is invalid")
	}

	return &Client{
		apiKey:         strings.TrimSpace(apiKey),
		baseURL:        strings.TrimRight(baseURL, "/"),
		httpClient:     httpClient,
		retry:          defaultRetryPolicy(),
		requestTimeout: defaultRequestTimeout,
	}, nil
}

func (c *Client) Chat(ctx context.Context, request inference.ChatRequest) (inference.ChatResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, c.requestTimeout)
	defer cancel()

	payload := struct {
		inference.ChatRequest
		Stream bool `json:"stream"`
	}{
		ChatRequest: request,
		Stream:      false,
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return inference.ChatResponse{}, fmt.Errorf("encode Cohere chat request: %w", err)
	}

	for attempt := 1; attempt <= c.retry.maxAttempts; attempt++ {
		response, err := c.chatOnce(ctx, body)
		if err == nil {
			return response, nil
		}
		if attempt == c.retry.maxAttempts || !isRetryable(err) {
			if isRetryable(err) {
				return inference.ChatResponse{}, errors.Join(inference.ErrProviderUnavailable, err)
			}
			return inference.ChatResponse{}, err
		}

		delay := c.retry.delay(attempt)
		if err := c.retry.sleep(ctx, delay); err != nil {
			return inference.ChatResponse{}, fmt.Errorf("wait before retrying Cohere chat request: %w", err)
		}
	}

	return inference.ChatResponse{}, errors.New("Cohere chat retry loop completed without a result")
}

func (c *Client) chatOnce(ctx context.Context, body []byte) (inference.ChatResponse, error) {
	httpRequest, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		c.baseURL+"/v2/chat",
		bytes.NewReader(body),
	)
	if err != nil {
		return inference.ChatResponse{}, fmt.Errorf("create Cohere chat request: %w", err)
	}

	httpRequest.Header.Set("Authorization", "Bearer "+c.apiKey)
	httpRequest.Header.Set("Content-Type", "application/json")
	httpRequest.Header.Set("Accept", "application/json")
	httpRequest.Header.Set("X-Client-Name", "llm-inference-gateway")

	httpResponse, err := c.httpClient.Do(httpRequest)
	if err != nil {
		return inference.ChatResponse{}, fmt.Errorf("send Cohere chat request: %w", err)
	}
	defer httpResponse.Body.Close()

	responseBody, err := io.ReadAll(io.LimitReader(httpResponse.Body, maxResponseBytes+1))
	if err != nil {
		return inference.ChatResponse{}, fmt.Errorf("read Cohere chat response: %w", err)
	}
	if len(responseBody) > maxResponseBytes {
		return inference.ChatResponse{}, errors.New("Cohere chat response is too large")
	}

	if httpResponse.StatusCode < http.StatusOK || httpResponse.StatusCode >= http.StatusMultipleChoices {
		return inference.ChatResponse{}, decodeAPIError(httpResponse.StatusCode, responseBody)
	}

	var response chatResponse
	if err := json.Unmarshal(responseBody, &response); err != nil {
		return inference.ChatResponse{}, fmt.Errorf("decode Cohere chat response: %w", err)
	}

	content, err := responseText(response.Message.Content)
	if err != nil {
		return inference.ChatResponse{}, err
	}

	return inference.ChatResponse{
		ID:           response.ID,
		FinishReason: response.FinishReason,
		Message: inference.Message{
			Role:    response.Message.Role,
			Content: content,
		},
		Usage: inference.TokenUsage{
			InputTokens:  response.Usage.Tokens.InputTokens,
			OutputTokens: response.Usage.Tokens.OutputTokens,
		},
	}, nil
}

func responseText(blocks []ContentBlock) (string, error) {
	var text strings.Builder
	for _, block := range blocks {
		if block.Type == "text" {
			text.WriteString(block.Text)
		}
	}

	if text.Len() == 0 {
		return "", errors.New("Cohere chat response contains no text")
	}

	return text.String(), nil
}

func decodeAPIError(statusCode int, body []byte) error {
	var response struct {
		Message string `json:"message"`
	}
	if err := json.Unmarshal(body, &response); err != nil || strings.TrimSpace(response.Message) == "" {
		response.Message = http.StatusText(statusCode)
	}

	return &APIError{
		StatusCode: statusCode,
		Message:    response.Message,
	}
}

// IsAvailabilityFailure reports whether an error indicates Cohere could not
// serve inference, as opposed to rejecting a permanent client request.
func IsAvailabilityFailure(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, inference.ErrStreamConsumer) {
		return false
	}

	var apiError *APIError
	if errors.As(err, &apiError) {
		return apiError.StatusCode == http.StatusTooManyRequests ||
			apiError.StatusCode >= http.StatusInternalServerError
	}

	return true
}
