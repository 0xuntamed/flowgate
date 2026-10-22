package edge

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// statusBackend answers every request with status and body.
func statusBackend(t *testing.T, status int, body string) string {
	return fakeBackend(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		fmt.Fprint(w, body)
	})
}

// T1-06: every error is in the OpenAI format, and backend failures map to the
// right status (spec 7.1 FR-EDG-10, plan 4.5).
func TestErrors(t *testing.T) {
	_, mockURL := startMock(t, fastMock())
	failing := fastMock()
	failing.ErrorRatePermille = 1000
	_, failingMock := startMock(t, failing)
	clientError := `{"error":{"message":"max_tokens is too large","type":"invalid_request_error","code":null}}`

	cases := []struct {
		name    string
		backend string
		method  string
		path    string
		body    string
		status  int
		typ     string
		code    string
		outcome string
	}{
		{"bad json", mockURL, "POST", "/v1/chat/completions", `{"model":`, 400, "invalid_request_error", "invalid_json", "rejected_invalid"},
		{"no model", mockURL, "POST", "/v1/chat/completions", `{"messages":[]}`, 400, "invalid_request_error", "invalid_model", "rejected_invalid"},
		{"model not a string", mockURL, "POST", "/v1/chat/completions", `{"model":7}`, 400, "invalid_request_error", "invalid_model", "rejected_invalid"},
		{"stream not a bool", mockURL, "POST", "/v1/chat/completions", `{"model":"chat-large","stream":"yes"}`, 400, "invalid_request_error", "invalid_stream", "rejected_invalid"},
		{"unknown alias", mockURL, "POST", "/v1/chat/completions", `{"model":"chat-huge"}`, 404, "invalid_request_error", "model_not_found", "rejected_invalid"},
		{"body too large", mockURL, "POST", "/v1/chat/completions", `{"model":"chat-large","pad":"` + strings.Repeat("x", 2048) + `"}`, 413, "invalid_request_error", "request_too_large", "rejected_invalid"},
		{"unknown path", mockURL, "GET", "/v1/embeddings", ``, 404, "invalid_request_error", "not_found", "rejected_invalid"},
		{"wrong method", mockURL, "GET", "/v1/chat/completions", ``, 405, "invalid_request_error", "method_not_allowed", "rejected_invalid"},
		{"backend unreachable", "http://127.0.0.1:1", "POST", "/v1/chat/completions", streamBody, 502, "server_error", "upstream_error", "failed"},
		{"backend 500", failingMock, "POST", "/v1/chat/completions", streamBody, 502, "server_error", "upstream_error", "failed"},
		{"backend 401", statusBackend(t, 401, `{}`), "POST", "/v1/chat/completions", streamBody, 502, "server_error", "upstream_error", "failed"},
		{"backend 429 is capacity, not quota", statusBackend(t, 429, `{}`), "POST", "/v1/chat/completions", streamBody, 503, "server_error", "backend_overloaded", "failed"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			g := startGateway(t, c.backend, withConfig(func(cfg *Config) { cfg.MaxBodyBytes = 1024 }))
			req, err := http.NewRequest(c.method, g.url+c.path, strings.NewReader(c.body))
			req.Header.Set("Authorization", "Bearer "+keyA)
			require.NoError(t, err)
			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			defer resp.Body.Close()

			assert.Equal(t, c.status, resp.StatusCode)
			assert.Equal(t, "application/json", resp.Header.Get("Content-Type"))
			id := resp.Header.Get("X-Flowgate-Request-Id")
			assert.NotEmpty(t, id, "every error carries the request ID")
			body := must(io.ReadAll(resp.Body))
			assert.NotEmpty(t, gjson.GetBytes(body, "error.message").Str, "%s", body)
			assert.Equal(t, c.typ, gjson.GetBytes(body, "error.type").Str)
			assert.Equal(t, c.code, gjson.GetBytes(body, "error.code").Str)
			assert.Equal(t, c.outcome, g.logLine(t, id)["outcome"])
		})
	}

	t.Run("backend 4xx passes through", func(t *testing.T) {
		g := startGateway(t, statusBackend(t, 400, clientError))
		resp := post(t, t.Context(), g.url, streamBody)
		assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
		assert.Equal(t, clientError, string(must(io.ReadAll(resp.Body))))
		assert.Equal(t, "rejected_invalid", g.logLine(t, resp.Header.Get("X-Flowgate-Request-Id"))["outcome"])
	})
}
