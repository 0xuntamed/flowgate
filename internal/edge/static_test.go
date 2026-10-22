package edge

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// T1-15 (edge part): the static backend's URL and aliases.
func TestNewStatic(t *testing.T) {
	s, err := NewStatic("http://mock-a:9000/base", "key", []string{"chat-large=model-v1", " chat-small = model-v2 "})
	require.NoError(t, err)
	assert.Equal(t, []string{"chat-large", "chat-small"}, s.Aliases())

	b, ok := s.Resolve("chat-small")
	require.True(t, ok)
	assert.Equal(t, Backend{ChatURL: "http://mock-a:9000/base/v1/chat/completions", Name: "mock-a:9000", Model: "model-v2", APIKey: "key"}, b)
	_, ok = s.Resolve("model-v2")
	assert.False(t, ok, "backend names are not aliases")
}

func TestNewStaticReportsEveryProblem(t *testing.T) {
	_, err := NewStatic("ftp://mock-a", "", []string{"noequals", "=model", "alias=", "dup=a", "dup=b"})
	require.Error(t, err)
	for _, want := range []string{"want http:// or https://", `"noequals"`, `"=model"`, `"alias="`, `"dup" is defined twice`} {
		assert.ErrorContains(t, err, want)
	}

	_, err = NewStatic("", "", nil)
	assert.ErrorContains(t, err, "backend URL is required")
	assert.ErrorContains(t, err, "at least one model alias")

	_, err = NewStatic("http://mock-a?x=1", "", []string{"a=b"})
	assert.ErrorContains(t, err, "query")
}
