//go:build smoke

package smoketest

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// devAdminKey matches FLOWGATE_ADMIN_KEY_SHA256 in docker-compose.yml. It is
// for the local stack only.
const devAdminKey = "fga_dev_only_not_for_production"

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

// call sends a request with a bearer key and returns the status, body and
// headers.
func call(t *testing.T, method, u, key, body string) (int, string, http.Header) {
	t.Helper()
	req, err := http.NewRequest(method, u, strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(b), resp.Header
}

func TestStack(t *testing.T) {
	gateway := url("SMOKE_GATEWAY", "http://localhost:8080")
	adminKey := url("SMOKE_ADMIN_KEY", devAdminKey)

	t.Run("gateway is healthy", func(t *testing.T) {
		var body map[string]any
		assert.Equal(t, http.StatusOK, getJSON(t, gateway+"/healthz", &body))
	})

	t.Run("gateway sees migrated postgres", func(t *testing.T) {
		var body map[string]any
		require.Eventually(t, func() bool {
			return getJSON(t, gateway+"/readyz", &body) == http.StatusOK && body["postgres"] == "ok"
		}, 30*time.Second, 500*time.Millisecond, "last /readyz: %v", body)
		assert.Equal(t, float64(3), body["schema_version"])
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

	// Set up a tenant of its own through the admin API. The alias and price
	// may exist from an earlier run.
	var key, tenantName, tenantID string
	t.Run("admin API sets up a tenant", func(t *testing.T) {
		status, body, _ := call(t, "POST", gateway+"/admin/v1/model-aliases", adminKey, `{"name":"chat-large","backend_model":"model-v1"}`)
		require.Contains(t, []int{http.StatusCreated, http.StatusConflict}, status, body)
		status, body, _ = call(t, "POST", gateway+"/admin/v1/prices", adminKey,
			`{"model":"chat-large","input_pico_usd_per_token":500000,"output_pico_usd_per_token":1500000,"effective_from":"2026-01-01T00:00:00Z"}`)
		require.Contains(t, []int{http.StatusCreated, http.StatusConflict}, status, body)
		tenantName = fmt.Sprintf("smoke-%d", time.Now().UnixNano())
		status, body, _ = call(t, "POST", gateway+"/admin/v1/tenants", adminKey, `{"name":"`+tenantName+`"}`)
		require.Equal(t, http.StatusCreated, status, body)
		tenantID = gjson.Get(body, "id").Str
		status, body, _ = call(t, "POST", gateway+"/admin/v1/tenants/"+tenantID+"/keys", adminKey, `{"name":"smoke"}`)
		require.Equal(t, http.StatusCreated, status, body)
		key = gjson.Get(body, "key").Str
	})
	require.NotEmpty(t, key)

	t.Run("gateway proxies a stream", func(t *testing.T) {
		status, data, hdr := call(t, "POST", gateway+"/v1/chat/completions", key,
			`{"model":"chat-large","messages":[{"role":"user","content":"smoke"}],"stream":true,"mock":{"completion_tokens":5}}`)
		require.Equal(t, http.StatusOK, status, data)
		assert.NotEmpty(t, hdr.Get("X-Flowgate-Request-Id"))
		assert.Equal(t, 5, strings.Count(data, `"content":"`)-1, "5 tokens after the role chunk")
		assert.True(t, strings.HasSuffix(data, "data: [DONE]\n\n"))
	})

	t.Run("gateway lists its models", func(t *testing.T) {
		status, body, _ := call(t, "GET", gateway+"/v1/models", key, "")
		require.Equal(t, http.StatusOK, status)
		assert.Contains(t, body, `"id":"chat-large"`)
	})

	t.Run("gateway rejects a bad key", func(t *testing.T) {
		status, body, _ := call(t, "POST", gateway+"/v1/chat/completions", "fg_wrong", `{}`)
		assert.Equal(t, http.StatusUnauthorized, status)
		assert.Equal(t, "invalid_api_key", gjson.Get(body, "error.code").Str)
	})

	t.Run("the ledger records the request", func(t *testing.T) {
		require.Eventually(t, func() bool {
			status, body, _ := call(t, "GET", gateway+"/admin/v1/usage?group_by=tenant&tenant="+tenantName, adminKey, "")
			return status == http.StatusOK && gjson.Get(body, "data.0.requests").Int() == 2 // the stream and /v1/models
		}, 10*time.Second, 200*time.Millisecond)
	})

	t.Run("gateway enforces quotas", func(t *testing.T) {
		status, body, _ := call(t, "PUT", gateway+"/admin/v1/tenants/"+tenantID+"/quota", adminKey, `{"tokens_per_minute":6000,"burst_tokens":100}`)
		require.Equal(t, http.StatusOK, status, body)
		status, body, hdr := call(t, "POST", gateway+"/v1/chat/completions", key,
			`{"model":"chat-large","messages":[{"role":"user","content":"smoke"}],"max_tokens":500}`)
		assert.Equal(t, http.StatusTooManyRequests, status, body)
		assert.Equal(t, "request_exceeds_quota_capacity", gjson.Get(body, "error.code").Str)
		assert.NotEmpty(t, hdr.Get("X-Flowgate-Queue-Ms"))
		status, body, _ = call(t, "GET", gateway+"/metrics", "", "")
		require.Equal(t, http.StatusOK, status)
		assert.Contains(t, body, `flowgate_inflight{pool="static"}`, "the scheduler's metrics are served")
		assert.Contains(t, body, `flowgate_quota_rejections_total{code="request_exceeds_quota_capacity",tenant="`+tenantName+`"} 1`)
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
