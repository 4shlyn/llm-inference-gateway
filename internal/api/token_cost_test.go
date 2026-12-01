package api

import "testing"

func TestEstimatedChatTokens(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		request ChatRequest
		want    int
	}{
		{
			name: "single message",
			request: ChatRequest{Messages: []Message{
				{Role: "user", Content: "Hello"},
			}},
			want: 9,
		},
		{
			name: "rounds partial token up",
			request: ChatRequest{Messages: []Message{
				{Role: "user", Content: "Hi"},
			}},
			want: 8,
		},
		{
			name: "multiple messages",
			request: ChatRequest{Messages: []Message{
				{Role: "system", Content: "Be brief"},
				{Role: "user", Content: "Hello"},
			}},
			want: 17,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			if got := estimatedChatTokens(test.request); got != test.want {
				t.Errorf("estimated tokens = %d, want %d", got, test.want)
			}
		})
	}
}
