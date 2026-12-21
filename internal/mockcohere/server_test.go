package mockcohere

import (
	"bufio"
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestChatCompletion(t *testing.T) {
	handler := testHandler(t, 3, 100)
	request := httptest.NewRequest(http.MethodPost, "/v2/chat", strings.NewReader(`{
		"model":"command-test",
		"messages":[{"role":"user","content":"hello mock server"}],
		"stream":false
	}`))
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body = %s", recorder.Code, http.StatusOK, recorder.Body.String())
	}
	var response struct {
		ID      string `json:"id"`
		Message struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"message"`
		Usage struct {
			Tokens struct {
				Input  int `json:"input_tokens"`
				Output int `json:"output_tokens"`
			} `json:"tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if response.ID == "" || response.Message.Content[0].Text != "Mock token-2 token-3" {
		t.Errorf("unexpected response: %+v", response)
	}
	if response.Usage.Tokens.Input != 3 || response.Usage.Tokens.Output != 3 {
		t.Errorf("usage = %+v, want 3 input and 3 output", response.Usage.Tokens)
	}
}

func TestStreamingChat(t *testing.T) {
	handler := testHandler(t, 2, 100)
	request := httptest.NewRequest(http.MethodPost, "/v2/chat", strings.NewReader(`{
		"model":"command-test",
		"messages":[{"role":"user","content":"hello"}],
		"stream":true
	}`))
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}
	if contentType := recorder.Header().Get("Content-Type"); contentType != "text/event-stream" {
		t.Errorf("Content-Type = %q, want text/event-stream", contentType)
	}

	var eventTypes []string
	scanner := bufio.NewScanner(bytes.NewReader(recorder.Body.Bytes()))
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var event struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &event); err != nil {
			t.Fatalf("decode event: %v", err)
		}
		eventTypes = append(eventTypes, event.Type)
	}
	want := []string{"message-start", "content-delta", "content-delta", "message-end"}
	if strings.Join(eventTypes, ",") != strings.Join(want, ",") {
		t.Errorf("event types = %v, want %v", eventTypes, want)
	}
}

func TestChatRejectsContextWindowOverflow(t *testing.T) {
	handler := testHandler(t, 3, 4)
	request := httptest.NewRequest(http.MethodPost, "/v2/chat", strings.NewReader(`{
		"model":"command-test",
		"messages":[{"role":"user","content":"too many input tokens"}]
	}`))
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusBadRequest)
	}
}

func TestChatRejectsInvalidRequest(t *testing.T) {
	handler := testHandler(t, 2, 100)
	request := httptest.NewRequest(http.MethodPost, "/v2/chat", strings.NewReader(`{"messages":[]}`))
	recorder := httptest.NewRecorder()

	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusBadRequest)
	}
}

func testHandler(t *testing.T, outputTokens, contextWindow int) http.Handler {
	t.Helper()
	handler, err := NewHandler(Config{
		OutputTokens:        outputTokens,
		ContextWindowTokens: contextWindow,
	})
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}
	return handler
}
