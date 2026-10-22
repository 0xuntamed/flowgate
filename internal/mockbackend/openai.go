package mockbackend

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/0xuntamed/flowgate/internal/platform/httpserver"
)

// chatRequest is the part of an OpenAI chat request the mock reads.
type chatRequest struct {
	Model               string        `json:"model"`
	Messages            []chatMessage `json:"messages"`
	Stream              bool          `json:"stream"`
	StreamOptions       *struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
	MaxTokens           *int `json:"max_tokens"`
	MaxCompletionTokens *int `json:"max_completion_tokens"`
	// Mock is a mock-only extension. Tests and loadgen use it to fix the
	// completion length. It passes through the gateway unchanged (FR-EDG-13).
	Mock *struct {
		CompletionTokens int `json:"completion_tokens"`
	} `json:"mock"`
}

type chatMessage struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

// text returns the message's text. Content is a string or a list of parts;
// only text parts count.
func (m chatMessage) text() (string, error) {
	if len(m.Content) == 0 || string(m.Content) == "null" {
		return "", nil
	}
	var s string
	if err := json.Unmarshal(m.Content, &s); err == nil {
		return s, nil
	}
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(m.Content, &parts); err != nil {
		return "", errors.New("content must be a string or a list of parts")
	}
	var texts []string
	for _, p := range parts {
		if p.Type == "text" {
			texts = append(texts, p.Text)
		}
	}
	return strings.Join(texts, " "), nil
}

// maxTokens returns the completion limit, 0 for none. max_completion_tokens
// wins over the older max_tokens.
func (r chatRequest) maxTokens() (int, error) {
	n := r.MaxTokens
	if r.MaxCompletionTokens != nil {
		n = r.MaxCompletionTokens
	}
	if n == nil {
		return 0, nil
	}
	if *n < 1 {
		return 0, errors.New("max_tokens must be at least 1")
	}
	return *n, nil
}

func (r chatRequest) includeUsage() bool { return r.StreamOptions != nil && r.StreamOptions.IncludeUsage }

func (r chatRequest) completionOverride() int {
	if r.Mock == nil {
		return 0
	}
	return max(r.Mock.CompletionTokens, 0)
}

type chunk struct {
	ID      string        `json:"id"`
	Object  string        `json:"object"`
	Created int64         `json:"created"`
	Model   string        `json:"model"`
	Choices []chunkChoice `json:"choices"`
	Usage   *usage        `json:"usage,omitempty"`
}

type chunkChoice struct {
	Index        int     `json:"index"`
	Delta        delta   `json:"delta"`
	FinishReason *string `json:"finish_reason"`
}

type delta struct {
	Role    string  `json:"role,omitempty"`
	Content *string `json:"content,omitempty"`
}

type usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

func newUsage(prompt, completion int) *usage {
	return &usage{PromptTokens: prompt, CompletionTokens: completion, TotalTokens: prompt + completion}
}

type completion struct {
	ID      string             `json:"id"`
	Object  string             `json:"object"`
	Created int64              `json:"created"`
	Model   string             `json:"model"`
	Choices []completionChoice `json:"choices"`
	Usage   *usage             `json:"usage,omitempty"`
}

type completionChoice struct {
	Index        int     `json:"index"`
	Message      message `json:"message"`
	FinishReason string  `json:"finish_reason"`
}

type message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// writeError writes an error in the OpenAI format.
func writeError(w http.ResponseWriter, status int, typ, code, msg string) {
	httpserver.WriteJSON(w, status, map[string]any{
		"error": map[string]any{"message": msg, "type": typ, "code": code},
	})
}
