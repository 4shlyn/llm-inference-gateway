package api

const (
	estimatedBytesPerToken = 4
	requestTokenOverhead   = 2
	messageTokenOverhead   = 4
)

func estimatedChatTokens(request ChatRequest) int {
	estimated := requestTokenOverhead
	for _, message := range request.Messages {
		contentBytes := len(message.Role) + len(message.Content)
		estimated += messageTokenOverhead + divideRoundUp(contentBytes, estimatedBytesPerToken)
	}

	return estimated
}

func divideRoundUp(value, divisor int) int {
	return (value + divisor - 1) / divisor
}
