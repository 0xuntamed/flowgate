package edge

import (
	"testing"

	"github.com/openai/openai-go"
	"github.com/openai/openai-go/option"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// T1-10: the official OpenAI Go SDK works through the gateway with only a
// base URL change.
func TestOfficialSDKThroughGateway(t *testing.T) {
	_, mockURL := startMock(t, fastMock())
	g := startGateway(t, mockURL)
	client := openai.NewClient(option.WithBaseURL(g.url+"/v1/"), option.WithAPIKey("unused"), option.WithMaxRetries(0))
	params := openai.ChatCompletionNewParams{
		Model:    "chat-large",
		Messages: []openai.ChatCompletionMessageParamUnion{openai.UserMessage("Say hello")},
	}

	res, err := client.Chat.Completions.New(t.Context(), params)
	require.NoError(t, err)
	require.Len(t, res.Choices, 1)
	assert.NotEmpty(t, res.Choices[0].Message.Content)
	assert.Equal(t, int64(5), res.Usage.CompletionTokens)

	params.StreamOptions = openai.ChatCompletionStreamOptionsParam{IncludeUsage: openai.Bool(true)}
	stream := client.Chat.Completions.NewStreaming(t.Context(), params)
	var acc openai.ChatCompletionAccumulator
	for stream.Next() {
		acc.AddChunk(stream.Current())
	}
	require.NoError(t, stream.Err())
	require.Len(t, acc.Choices, 1)
	assert.NotEmpty(t, acc.Choices[0].Message.Content)
	assert.Equal(t, "stop", acc.Choices[0].FinishReason)
	assert.Equal(t, int64(5), acc.Usage.CompletionTokens)
}
