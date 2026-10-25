package edge

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// T1-12: requests are counted by alias and outcome, with timing histograms.
func TestMetrics(t *testing.T) {
	_, mockURL := startMock(t, fastMock())
	g := startGateway(t, mockURL)

	_, err := sseData(post(t, t.Context(), g.url, streamBody).Body)
	require.NoError(t, err)
	_, _ = io.ReadAll(post(t, t.Context(), g.url, nonStream(streamBody)).Body)
	_, _ = io.ReadAll(post(t, t.Context(), g.url, `{"model":"made-up-model"}`).Body)

	require.Eventually(t, func() bool {
		return g.counter(t, "flowgate_requests_total", map[string]string{"model": "unknown"}) == 1
	}, 2e9, 1e6)
	assert.Equal(t, float64(2), g.counter(t, "flowgate_requests_total", map[string]string{"model": "chat-large", "outcome": "completed"}))
	assert.Equal(t, float64(1), g.counter(t, "flowgate_requests_total", map[string]string{"model": "unknown", "outcome": "rejected_invalid"}),
		"an unknown alias is labelled unknown, so clients cannot grow the label set")
	assert.Equal(t, uint64(1), g.histogram(t, "flowgate_ttft_seconds", map[string]string{"model": "chat-large"}).GetSampleCount(), "streams only")
	assert.Equal(t, uint64(1), g.histogram(t, "flowgate_upstream_ttft_seconds", map[string]string{"model": "chat-large"}).GetSampleCount())
	assert.Equal(t, uint64(1), g.histogram(t, "flowgate_proxy_overhead_seconds", nil).GetSampleCount())
	assert.Equal(t, uint64(2), g.histogram(t, "flowgate_request_duration_seconds", map[string]string{"model": "chat-large", "outcome": "completed"}).GetSampleCount())
	assert.Equal(t, float64(0), g.counter(t, "flowgate_http_inflight", nil))
}

// T1-13: request IDs, and which headers reach the backend.
func TestRequestIDAndHeaders(t *testing.T) {
	seen := make(chan http.Header, 4)
	backend := fakeBackend(t, func(w http.ResponseWriter, r *http.Request) {
		seen <- r.Header.Clone()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{}`)
	})

	t.Run("no backend key", func(t *testing.T) {
		g := startGateway(t, backend)
		resp := post(t, t.Context(), g.url, nonStream(streamBody),
			"X-Request-Id", "client-123", "Authorization", "Bearer "+keyA, "Accept-Encoding", "gzip")
		require.Equal(t, http.StatusOK, resp.StatusCode)
		id := resp.Header.Get("X-Flowgate-Request-Id")
		parsed, err := uuid.Parse(id)
		require.NoError(t, err)
		assert.Equal(t, uuid.Version(7), parsed.Version())

		h := recv(t, seen)
		assert.Equal(t, id, h.Get("X-Request-Id"), "the backend gets Flowgate's ID, not the client's")
		assert.Empty(t, h.Get("Authorization"), "the client's key never reaches the backend")
		assert.Empty(t, h.Get("Accept-Encoding"), "the backend must not compress a stream")
		assert.Equal(t, "client-123", g.logLine(t, id)["client_request_id"])

		other := post(t, t.Context(), g.url, nonStream(streamBody))
		recv(t, seen)
		assert.NotEqual(t, id, other.Header.Get("X-Flowgate-Request-Id"))
	})

	t.Run("backend key", func(t *testing.T) {
		g := startGateway(t, backend, withBackendKey("backend-key"))
		post(t, t.Context(), g.url, nonStream(streamBody), "Authorization", "Bearer "+keyA)
		assert.Equal(t, "Bearer backend-key", recv(t, seen).Get("Authorization"))
		assert.NotContains(t, g.logs.String(), "backend-key", "the backend key is never logged")
	})
}

// T1-14: prompt text never reaches logs or metrics (NFR-10).
func TestNoPromptInLogsOrMetrics(t *testing.T) {
	_, mockURL := startMock(t, fastMock())
	g := startGateway(t, mockURL)
	const marker = "SECRET-MARKER-42"
	body := strings.Replace(streamBody, "Say hello", marker, 1)

	_, err := sseData(post(t, t.Context(), g.url, body).Body)
	require.NoError(t, err)
	resp := post(t, t.Context(), g.url, nonStream(body))
	_, _ = io.ReadAll(resp.Body)
	g.logLine(t, resp.Header.Get("X-Flowgate-Request-Id"))

	assert.NotContains(t, g.logs.String(), marker)
	assert.NotContains(t, g.logs.String(), keyA, "nor the API key")
	rec := httptest.NewRecorder()
	promhttp.HandlerFor(g.reg, promhttp.HandlerOpts{}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	assert.NotContains(t, rec.Body.String(), marker)
}
