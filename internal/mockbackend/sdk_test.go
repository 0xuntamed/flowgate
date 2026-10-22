package mockbackend

import (
	"testing"

	"github.com/openai/openai-go"
	"github.com/openai/openai-go/option"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// T0-08: the official OpenAI Go SDK works against the mock, streaming and not.
func TestOfficialSDK(t *testing.T) {
	_, url := start(t, fast())
	client := openai.NewClient(
		option.WithBaseURL(url+"/v1/"),
		option.WithAPIKey("test"),
		option.WithMaxRetries(0),
	)
	params := openai.ChatCompletionNewParams{
		Model:    "mock-model",
		Messages: []openai.ChatCompletionMessageParamUnion{openai.UserMessage("Say hello to the gateway")},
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
	// The body differs (stream, stream_options), so the seed and text differ too.
	assert.NotEmpty(t, acc.Choices[0].Message.Content)
	assert.Equal(t, "stop", acc.Choices[0].FinishReason)
	assert.Equal(t, int64(5), acc.Usage.CompletionTokens)
}
