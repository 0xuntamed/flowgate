//go:build smoke

package smoketest

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func url(env, fallback string) string {
	if v := os.Getenv(env); v != "" {
		return v
	}
	return fallback
}

func getJSON(t *testing.T, u string, v any) int {
	t.Helper()
	resp, err := http.Get(u)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	_ = json.NewDecoder(resp.Body).Decode(v)
	return resp.StatusCode
}

func TestStack(t *testing.T) {
	gateway := url("SMOKE_GATEWAY", "http://localhost:8080")

	t.Run("gateway is healthy", func(t *testing.T) {
		var body map[string]any
		assert.Equal(t, http.StatusOK, getJSON(t, gateway+"/healthz", &body))
	})

	t.Run("gateway sees migrated postgres", func(t *testing.T) {
		var body map[string]any
		require.Eventually(t, func() bool {
			return getJSON(t, gateway+"/readyz", &body) == http.StatusOK && body["postgres"] == "ok"
		}, 30*time.Second, 500*time.Millisecond, "last /readyz: %v", body)
		assert.Equal(t, float64(2), body["schema_version"])
	})

	mocks := []struct{ name, url, model string }{
		{"mock-a", url("SMOKE_MOCK_A", "http://localhost:9001"), "model-v1"},
		{"mock-b", url("SMOKE_MOCK_B", "http://localhost:9002"), "model-v2"},
	}
	for _, m := range mocks {
		t.Run(m.name+" streams", func(t *testing.T) {
			body := `{"model":"` + m.model + `","messages":[{"role":"user","content":"smoke"}],` +
				`"stream":true,"stream_options":{"include_usage":true},"mock":{"completion_tokens":5}}`
			resp, err := http.Post(m.url+"/v1/chat/completions", "application/json", strings.NewReader(body))
			require.NoError(t, err)
			defer resp.Body.Close()
			require.Equal(t, http.StatusOK, resp.StatusCode)
			data, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			assert.Contains(t, string(data), `"completion_tokens":5`)
			assert.True(t, strings.HasSuffix(string(data), "data: [DONE]\n\n"))
		})
	}

	t.Run("gateway proxies a stream", func(t *testing.T) {
		body := `{"model":"chat-large","messages":[{"role":"user","content":"smoke"}],"stream":true,"mock":{"completion_tokens":5}}`
		resp, err := http.Post(gateway+"/v1/chat/completions", "application/json", strings.NewReader(body))
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		assert.NotEmpty(t, resp.Header.Get("X-Flowgate-Request-Id"))
		data, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		assert.Equal(t, 5, strings.Count(string(data), `"content":"`)-1, "5 tokens after the role chunk")
		assert.True(t, strings.HasSuffix(string(data), "data: [DONE]\n\n"))
	})

	t.Run("gateway lists its models", func(t *testing.T) {
		var list struct {
			Data []struct{ ID string } `json:"data"`
		}
		require.Equal(t, http.StatusOK, getJSON(t, gateway+"/v1/models", &list))
		require.Len(t, list.Data, 1)
		assert.Equal(t, "chat-large", list.Data[0].ID)
	})

	t.Run("prometheus scrapes every target", func(t *testing.T) {
		prom := url("SMOKE_PROMETHEUS", "http://localhost:9090")
		var targets struct {
			Data struct {
				ActiveTargets []struct {
					ScrapeURL string `json:"scrapeUrl"`
					Health    string `json:"health"`
				} `json:"activeTargets"`
			} `json:"data"`
		}
		require.Eventually(t, func() bool {
			if getJSON(t, prom+"/api/v1/targets", &targets) != http.StatusOK || len(targets.Data.ActiveTargets) != 3 {
				return false
			}
			for _, tg := range targets.Data.ActiveTargets {
				if tg.Health != "up" {
					return false
				}
			}
			return true
		}, 60*time.Second, time.Second, "targets: %+v", targets.Data.ActiveTargets)
	})
}
