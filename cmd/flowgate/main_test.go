package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/0xuntamed/flowgate/internal/mockbackend"
	"github.com/0xuntamed/flowgate/internal/platform/db"
)

func get(t *testing.T, h http.Handler, path string) (int, map[string]any) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	var body map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &body)
	return rec.Code, body
}

// T0-15: /healthz is always 200, and /readyz stays 200 with Postgres down.
func TestHealthEndpoints(t *testing.T) {
	ready := func() bool { return true }
	down := func() db.Status { return db.Status{State: "unreachable", Error: "connection refused"} }
	h := newRouter(ready, down, prometheus.NewRegistry(), nil)

	code, body := get(t, h, "/healthz")
	assert.Equal(t, http.StatusOK, code)
	assert.Equal(t, "ok", body["status"])

	code, body = get(t, h, "/readyz")
	assert.Equal(t, http.StatusOK, code, "Postgres down does not make the gateway unready (FR-CFG-04)")
	assert.Equal(t, "unreachable", body["postgres"])
	assert.Equal(t, "connection refused", body["postgres_error"])

	code, body = get(t, newRouter(ready, nil, prometheus.NewRegistry(), nil), "/readyz")
	assert.Equal(t, http.StatusOK, code)
	assert.Equal(t, "not configured", body["postgres"])

	code, _ = get(t, newRouter(func() bool { return false }, nil, prometheus.NewRegistry(), nil), "/readyz")
	assert.Equal(t, http.StatusServiceUnavailable, code)
}

// T0-15, end to end: serve with an unreachable database, then probe it.
func TestServeWithoutPostgres(t *testing.T) {
	addr := freeAddr(t)
	env := []string{
		"FLOWGATE_LISTEN_ADDR=" + addr,
		"FLOWGATE_DATABASE_URL=postgres://flowgate:x@127.0.0.1:1/flowgate?connect_timeout=1",
		"FLOWGATE_BACKEND_URL=http://127.0.0.1:1",
		"FLOWGATE_MODEL_ALIASES=chat-large=model-v1",
	}
	ctx, cancel := context.WithCancel(t.Context())
	var out bytes.Buffer
	done := make(chan int, 1)
	go func() { done <- run(ctx, []string{"serve"}, env, &out, &out) }()

	require.Eventually(t, func() bool {
		return run(t.Context(), []string{"healthcheck"}, env, &bytes.Buffer{}, &bytes.Buffer{}) == 0
	}, 5*time.Second, 20*time.Millisecond)

	require.Eventually(t, func() bool {
		resp, err := http.Get("http://" + addr + "/readyz")
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		var body map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&body)
		return resp.StatusCode == http.StatusOK && body["postgres"] == "unreachable"
	}, 5*time.Second, 20*time.Millisecond)

	resp, err := http.Get("http://" + addr + "/metrics")
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)

	cancel()
	select {
	case code := <-done:
		assert.Equal(t, 0, code)
	case <-time.After(15 * time.Second):
		t.Fatal("serve did not stop")
	}
	assert.Contains(t, out.String(), `"msg":"database unreachable"`)
	assert.NotContains(t, out.String(), "flowgate:x@", "the database password is never logged")
}

func TestCommandErrors(t *testing.T) {
	cases := []struct {
		args []string
		env  []string
		code int
		msg  string
	}{
		{[]string{"launch"}, nil, 2, "unknown command"},
		{[]string{"migrate"}, nil, 2, "usage"},
		{[]string{"migrate", "sideways"}, []string{"FLOWGATE_DATABASE_URL=postgres://x"}, 2, "unknown migrate command"},
		{[]string{"migrate", "up"}, nil, 2, "DATABASE_URL is required"},
		{[]string{"serve"}, []string{"FLOWGATE_LOG_LEVEL=loud"}, 2, "bad configuration"},
		{[]string{"serve"}, nil, 2, "backend URL is required"},
		{[]string{"serve"}, []string{"FLOWGATE_BACKEND_URL=http://b", "FLOWGATE_MODEL_ALIASES=broken"}, 2, `model alias "broken"`},
		{[]string{"healthcheck", "-listen-addr", "127.0.0.1:1"}, nil, 1, "unhealthy"},
	}
	for _, c := range cases {
		t.Run(strings.Join(c.args, " "), func(t *testing.T) {
			var stderr bytes.Buffer
			assert.Equal(t, c.code, run(t.Context(), c.args, c.env, &bytes.Buffer{}, &stderr))
			assert.Contains(t, stderr.String(), c.msg)
		})
	}
}

// T1-15 (wiring): serve proxies /v1 to the configured backend.
func TestServeProxiesToBackend(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	set := mockbackend.Settings{
		Seed: 1, Models: []string{"model-v1"}, DecodeTPS: 1_000_000, MaxConcurrentDecodes: 4,
		KVCapacityTokens: 65536, KVOverridePermille: -1, CompletionMin: 3, CompletionMax: 3,
	}
	mock := httptest.NewServer(mockbackend.New(ctx, set, slog.New(slog.DiscardHandler)).Handler())
	defer mock.Close()

	addr := freeAddr(t)
	env := []string{
		"FLOWGATE_LISTEN_ADDR=" + addr,
		"FLOWGATE_BACKEND_URL=" + mock.URL,
		"FLOWGATE_MODEL_ALIASES=chat-large=model-v1",
	}
	done := make(chan int, 1)
	go func() { done <- run(ctx, []string{"serve"}, env, io.Discard, io.Discard) }()
	require.Eventually(t, func() bool {
		return run(t.Context(), []string{"healthcheck"}, env, io.Discard, io.Discard) == 0
	}, 5*time.Second, 20*time.Millisecond)

	resp, err := http.Post("http://"+addr+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"model":"chat-large","messages":[{"role":"user","content":"hi"}],"stream":true}`))
	require.NoError(t, err)
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.NotEmpty(t, resp.Header.Get("X-Flowgate-Request-Id"))
	assert.True(t, strings.HasSuffix(string(body), "data: [DONE]\n\n"), "%s", body)

	resp, err = http.Get("http://" + addr + "/metrics")
	require.NoError(t, err)
	metrics, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	assert.Contains(t, string(metrics), `flowgate_requests_total{model="chat-large",outcome="completed"} 1`)

	cancel()
	select {
	case code := <-done:
		assert.Equal(t, 0, code)
	case <-time.After(15 * time.Second):
		t.Fatal("serve did not stop")
	}
}

func TestVersion(t *testing.T) {
	var out bytes.Buffer
	assert.Equal(t, 0, run(t.Context(), []string{"version"}, nil, &out, &out))
	assert.Equal(t, "dev\n", out.String())
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())
	return addr
}
