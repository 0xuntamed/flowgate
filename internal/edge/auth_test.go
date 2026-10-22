package edge

import (
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/0xuntamed/flowgate/internal/tenant"
)

// T2-02: missing, malformed, unknown and revoked keys get 401, are counted
// by reason, and get no ledger row (D-5).
func TestAuthFailures(t *testing.T) {
	_, mockURL := startMock(t, fastMock())
	g := startGateway(t, mockURL)
	unknown, unknownPrefix, _ := tenant.NewKey()

	cases := []struct {
		name, header, reason string
	}{
		{"no header", "", "missing"},
		{"not bearer", "Basic " + keyA, "missing"},
		{"malformed", "Bearer sk-not-a-flowgate-key", "malformed"},
		{"unknown", "Bearer " + unknown, "invalid"},
		{"revoked", "Bearer " + revokedKey, "invalid"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			resp := post(t, t.Context(), g.url, streamBody, "Authorization", c.header)
			assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
			assert.Equal(t, `Bearer realm="flowgate"`, resp.Header.Get("WWW-Authenticate"))
			body := must(io.ReadAll(resp.Body))
			assert.Equal(t, "invalid_api_key", gjson.GetBytes(body, "error.code").Str)
			assert.Equal(t, "invalid_request_error", gjson.GetBytes(body, "error.type").Str)
			line := g.logLine(t, resp.Header.Get("X-Flowgate-Request-Id"))
			assert.Equal(t, c.reason, line["auth_failure"])
			assert.Equal(t, "rejected_auth", line["outcome"])
		})
	}

	assert.Empty(t, g.ledger.all(), "auth failures never reach the ledger")
	assert.Equal(t, float64(2), g.counter(t, "flowgate_auth_failures_total", map[string]string{"reason": "missing"}))
	assert.Equal(t, float64(2), g.counter(t, "flowgate_auth_failures_total", map[string]string{"reason": "invalid"}))
	assert.Equal(t, float64(0), g.counter(t, "flowgate_requests_total", nil), "no tenant, so not a tenant's request")

	assert.Contains(t, g.logs.String(), `"key_prefix":"`+unknownPrefix+`"`, "the log carries the prefix")
	assert.NotContains(t, g.logs.String(), unknown, "never the key")
}

func TestUnknownPathsNeedAKeyToo(t *testing.T) {
	g := startGateway(t, "http://127.0.0.1:1")
	assert.Equal(t, http.StatusUnauthorized, get(t, g.url+"/v1/embeddings", "").StatusCode)
	assert.Equal(t, http.StatusNotFound, get(t, g.url+"/v1/embeddings", keyA).StatusCode)
}

// Before the first directory load, nothing can be authenticated: 503.
func TestNotReadyBeforeTheDirectoryLoads(t *testing.T) {
	g := startGateway(t, "http://127.0.0.1:1", func(_ *Config, _ *Upstream, dir **tenant.Directory) { *dir = nil })
	resp := post(t, t.Context(), g.url, streamBody)
	assert.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	assert.Equal(t, "1", resp.Header.Get("Retry-After"))
	assert.Equal(t, "not_ready", gjson.GetBytes(must(io.ReadAll(resp.Body)), "error.code").Str)
	time.Sleep(10 * time.Millisecond)
	assert.Empty(t, g.ledger.all())
}

// The directory can change between requests; each request uses one snapshot.
func TestNewDirectoryAppliesToTheNextRequest(t *testing.T) {
	_, mockURL := startMock(t, fastMock())
	g := startGateway(t, mockURL)
	require.Equal(t, http.StatusOK, post(t, t.Context(), g.url, nonStream(streamBody)).StatusCode)

	g.dir = tenant.NewDirectory(nil, nil, nil, nil, time.Now()) // every key revoked
	assert.Equal(t, http.StatusUnauthorized, post(t, t.Context(), g.url, nonStream(streamBody)).StatusCode)
}
