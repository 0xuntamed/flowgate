package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/0xuntamed/flowgate/internal/admin"
	"github.com/0xuntamed/flowgate/internal/mockbackend"
	"github.com/0xuntamed/flowgate/internal/platform/dbtest"
)

func getLocal(t *testing.T, h http.Handler, path string) (int, map[string]any) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	var body map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &body)
	return rec.Code, body
}

// T0-15 and P2-Q7: /healthz is always 200. /readyz waits for the directory,
// then stays 200 with Postgres down.
func TestHealthEndpoints(t *testing.T) {
	details := func() map[string]any { return map[string]any{"postgres": "unreachable"} }
	h := newRouter(func() bool { return true }, details, prometheus.NewRegistry())

	code, body := getLocal(t, h, "/healthz")
	assert.Equal(t, http.StatusOK, code)
	assert.Equal(t, "ok", body["status"])

	code, body = getLocal(t, h, "/readyz")
	assert.Equal(t, http.StatusOK, code, "Postgres down does not make a loaded gateway unready (FR-CFG-04)")
	assert.Equal(t, "unreachable", body["postgres"])

	code, _ = getLocal(t, newRouter(func() bool { return false }, details, prometheus.NewRegistry()), "/readyz")
	assert.Equal(t, http.StatusServiceUnavailable, code, "not ready before the first directory load")
}

// Without Postgres the gateway runs and answers /healthz, but is not ready
// and turns requests away until it has loaded its tenants.
func TestServeWithoutPostgres(t *testing.T) {
	addr := freeAddr(t)
	env := []string{
		"FLOWGATE_LISTEN_ADDR=" + addr,
		"FLOWGATE_DATABASE_URL=postgres://flowgate:x@127.0.0.1:1/flowgate?connect_timeout=1",
		"FLOWGATE_BACKEND_URL=http://127.0.0.1:1",
	}
	ctx, cancel := context.WithCancel(t.Context())
	var out syncBuffer
	done := make(chan int, 1)
	go func() { done <- run(ctx, []string{"serve"}, env, &out, &out) }()

	require.Eventually(t, func() bool {
		return run(t.Context(), []string{"healthcheck"}, env, io.Discard, io.Discard) == 0
	}, 5*time.Second, 20*time.Millisecond)

	var body map[string]any
	require.Eventually(t, func() bool {
		resp, err := http.Get("http://" + addr + "/readyz")
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		body = map[string]any{}
		_ = json.NewDecoder(resp.Body).Decode(&body)
		return resp.StatusCode == http.StatusServiceUnavailable && body["postgres"] == "unreachable"
	}, 5*time.Second, 20*time.Millisecond)
	assert.Equal(t, "not loaded", body["directory"])

	resp, err := http.Post("http://"+addr+"/v1/chat/completions", "application/json", strings.NewReader(`{}`))
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)

	cancel()
	select {
	case code := <-done:
		assert.Equal(t, 0, code)
	case <-time.After(15 * time.Second):
		t.Fatal("serve did not stop")
	}
	assert.Contains(t, out.String(), `"msg":"database unreachable"`)
	assert.Contains(t, out.String(), "the admin API is off")
	assert.NotContains(t, out.String(), "flowgate:x@", "the database password is never logged")
}

func TestCommandErrors(t *testing.T) {
	db := "FLOWGATE_DATABASE_URL=postgres://x"
	cases := []struct {
		args []string
		env  []string
		code int
		msg  string
	}{
		{[]string{"launch"}, nil, 2, "unknown command"},
		{[]string{"migrate"}, nil, 2, "usage"},
		{[]string{"migrate", "sideways"}, []string{db}, 2, "unknown migrate command"},
		{[]string{"migrate", "up"}, nil, 2, "DATABASE_URL is required"},
		{[]string{"serve"}, []string{"FLOWGATE_LOG_LEVEL=loud"}, 2, "bad configuration"},
		{[]string{"serve"}, nil, 2, "backend URL is required"},
		{[]string{"serve"}, []string{"FLOWGATE_BACKEND_URL=http://b"}, 2, "DATABASE_URL is required"},
		{[]string{"serve"}, []string{db, "FLOWGATE_BACKEND_URL=http://b", "FLOWGATE_ADMIN_KEY_SHA256=xyz"}, 2, "admin key hash"},
		{[]string{"serve"}, []string{"FLOWGATE_DIRECTORY_REFRESH=10s"}, 2, "within 5 s"},
		{[]string{"serve"}, []string{"FLOWGATE_SCHED_POLICY=lottery"}, 2, "drr or fifo"},
		{[]string{"serve"}, []string{"FLOWGATE_POOL_MAX_INFLIGHT=0"}, 2, "POOL_MAX_INFLIGHT"},
		{[]string{"healthcheck", "-listen-addr", "127.0.0.1:1"}, nil, 1, "unhealthy"},
	}
	for _, c := range cases {
		t.Run(strings.Join(c.args, " ")+" "+strings.Join(c.env, " "), func(t *testing.T) {
			var stderr bytes.Buffer
			assert.Equal(t, c.code, run(t.Context(), c.args, c.env, io.Discard, &stderr))
			assert.Contains(t, stderr.String(), c.msg)
		})
	}
}

func TestAdminKeyCommand(t *testing.T) {
	var out bytes.Buffer
	require.Equal(t, 0, run(t.Context(), []string{"admin-key"}, nil, &out, io.Discard))
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	require.Len(t, lines, 2)
	key := lines[0][strings.LastIndex(lines[0], " ")+1:]
	assert.Regexp(t, `^fga_[0-9A-Za-z]{43}$`, key)
	assert.Equal(t, "FLOWGATE_ADMIN_KEY_SHA256="+admin.KeyHash(key), lines[1])
}

// End to end on a real Postgres: set up a tenant through the admin API, call
// the gateway with its key, and find the request in the ledger and the usage
// export (T2-08, T2-15).
func TestServeEndToEnd(t *testing.T) {
	pool, dbURL := dbtest.Pool(t)
	ctx, cancel := context.WithCancel(t.Context())
	set := mockbackend.Settings{
		Seed: 1, Models: []string{"model-v1"}, DecodeTPS: 1_000_000, MaxConcurrentDecodes: 4,
		KVCapacityTokens: 65536, KVOverridePermille: -1, CompletionMin: 3, CompletionMax: 3,
	}
	mock := httptest.NewServer(mockbackend.New(ctx, set, slog.New(slog.DiscardHandler)).Handler())
	defer mock.Close()

	const adminKey = "fga_end-to-end"
	addr := freeAddr(t)
	base := "http://" + addr
	env := []string{
		"FLOWGATE_LISTEN_ADDR=" + addr,
		"FLOWGATE_DATABASE_URL=" + dbURL,
		"FLOWGATE_BACKEND_URL=" + mock.URL,
		"FLOWGATE_ADMIN_KEY_SHA256=" + admin.KeyHash(adminKey),
		"FLOWGATE_LEDGER_FLUSH_EVERY=50ms",
	}
	done := make(chan int, 1)
	go func() { done <- run(ctx, []string{"serve"}, env, io.Discard, io.Discard) }()
	require.Eventually(t, func() bool {
		resp, err := http.Get(base + "/readyz")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 10*time.Second, 20*time.Millisecond)

	call := func(method, path, key, body string) (int, string, http.Header) {
		req, err := http.NewRequest(method, base+path, strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b), resp.Header
	}
	status, body, _ := call("POST", "/admin/v1/model-aliases", adminKey, `{"name":"chat-large","backend_model":"model-v1"}`)
	require.Equal(t, http.StatusCreated, status, body)
	status, body, _ = call("POST", "/admin/v1/prices", adminKey,
		`{"model":"chat-large","input_pico_usd_per_token":500000,"output_pico_usd_per_token":1500000,"effective_from":"2026-01-01T00:00:00Z"}`)
	require.Equal(t, http.StatusCreated, status, body)
	status, body, _ = call("POST", "/admin/v1/tenants", adminKey, `{"name":"team-a"}`)
	require.Equal(t, http.StatusCreated, status, body)
	status, body, _ = call("POST", "/admin/v1/tenants/"+gjson.Get(body, "id").Str+"/keys", adminKey, `{}`)
	require.Equal(t, http.StatusCreated, status, body)
	key := gjson.Get(body, "key").Str

	status, body, hdr := call("POST", "/v1/chat/completions", key,
		`{"model":"chat-large","messages":[{"role":"user","content":"hi"}],"stream":true}`)
	require.Equal(t, http.StatusOK, status, body)
	assert.True(t, strings.HasSuffix(body, "data: [DONE]\n\n"), "a new key works at once on this instance")
	id := hdr.Get("X-Flowgate-Request-Id")

	status, _, _ = call("POST", "/v1/chat/completions", "fg_notarealkey", `{}`)
	assert.Equal(t, http.StatusUnauthorized, status)
	status, _, _ = call("GET", "/admin/v1/tenants", key, "")
	assert.Equal(t, http.StatusUnauthorized, status, "a tenant key does not open the admin API")

	var outcome string
	var completion int
	var cost int64
	require.Eventually(t, func() bool {
		err := pool.QueryRow(t.Context(), `SELECT outcome, completion_tokens, cost_pico_usd FROM request_record WHERE request_id = $1`, id).
			Scan(&outcome, &completion, &cost)
		return err == nil
	}, 5*time.Second, 20*time.Millisecond)
	assert.Equal(t, "completed", outcome)
	assert.Equal(t, 3, completion)
	assert.Positive(t, cost)

	status, body, _ = call("GET", "/admin/v1/usage?group_by=tenant", adminKey, "")
	require.Equal(t, http.StatusOK, status, body)
	assert.Equal(t, "team-a", gjson.Get(body, "data.0.tenant").Str)
	assert.Equal(t, int64(1), gjson.Get(body, "data.0.requests").Int(), "the auth failure is not in the ledger")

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

type syncBuffer struct {
	mu   chan struct{}
	data bytes.Buffer
}

func (s *syncBuffer) lock() {
	if s.mu == nil {
		s.mu = make(chan struct{}, 1)
	}
	s.mu <- struct{}{}
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.lock()
	defer func() { <-s.mu }()
	return s.data.Write(p)
}

func (s *syncBuffer) String() string {
	s.lock()
	defer func() { <-s.mu }()
	return s.data.String()
}

// T3-17 end to end: a quota change through the admin API applies to the
// next request, and the daily cap survives a restart, seeded from the
// ledger (FR-QUO-04, 05).
func TestQuotasEndToEnd(t *testing.T) {
	pool, dbURL := dbtest.Pool(t)
	set := mockbackend.Settings{
		Seed: 1, Models: []string{"model-v1"}, DecodeTPS: 1_000_000, MaxConcurrentDecodes: 4,
		KVCapacityTokens: 65536, KVOverridePermille: -1, CompletionMin: 3, CompletionMax: 3,
	}
	mockCtx, stopMock := context.WithCancel(t.Context())
	defer stopMock()
	mock := httptest.NewServer(mockbackend.New(mockCtx, set, slog.New(slog.DiscardHandler)).Handler())
	defer mock.Close()
	const adminKey = "fga_quotas"

	// serve starts the gateway and returns its base URL and a stop function.
	serve := func() (string, func()) {
		addr := freeAddr(t)
		ctx, cancel := context.WithCancel(t.Context())
		env := []string{"FLOWGATE_LISTEN_ADDR=" + addr, "FLOWGATE_DATABASE_URL=" + dbURL, "FLOWGATE_BACKEND_URL=" + mock.URL,
			"FLOWGATE_ADMIN_KEY_SHA256=" + admin.KeyHash(adminKey), "FLOWGATE_LEDGER_FLUSH_EVERY=50ms"}
		done := make(chan int, 1)
		go func() { done <- run(ctx, []string{"serve"}, env, io.Discard, io.Discard) }()
		base := "http://" + addr
		require.Eventually(t, func() bool {
			resp, err := http.Get(base + "/readyz")
			if err != nil {
				return false
			}
			resp.Body.Close()
			return resp.StatusCode == http.StatusOK
		}, 10*time.Second, 20*time.Millisecond)
		return base, func() {
			cancel()
			select {
			case code := <-done:
				assert.Equal(t, 0, code)
			case <-time.After(15 * time.Second):
				t.Fatal("serve did not stop")
			}
		}
	}
	call := func(base, method, path, key, body string) (int, string, http.Header) {
		req, err := http.NewRequest(method, base+path, strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b), resp.Header
	}
	chat := func(base, key string, maxTokens int) (int, string, http.Header) {
		return call(base, "POST", "/v1/chat/completions", key,
			fmt.Sprintf(`{"model":"chat-large","messages":[{"role":"user","content":"hi"}],"max_tokens":%d}`, maxTokens))
	}

	base, stop := serve()
	status, body, _ := call(base, "POST", "/admin/v1/model-aliases", adminKey, `{"name":"chat-large","backend_model":"model-v1"}`)
	require.Equal(t, http.StatusCreated, status, body)
	status, body, _ = call(base, "POST", "/admin/v1/tenants", adminKey, `{"name":"team-a"}`)
	require.Equal(t, http.StatusCreated, status, body)
	id := gjson.Get(body, "id").Str
	status, body, _ = call(base, "POST", "/admin/v1/tenants/"+id+"/keys", adminKey, `{}`)
	require.Equal(t, http.StatusCreated, status, body)
	key := gjson.Get(body, "key").Str

	status, body, _ = call(base, "PUT", "/admin/v1/tenants/"+id+"/quota", adminKey, `{"tokens_per_minute":6000,"burst_tokens":100}`)
	require.Equal(t, http.StatusOK, status, body)
	status, body, hdr := chat(base, key, 500)
	assert.Equal(t, http.StatusTooManyRequests, status, "the new quota applies at once")
	assert.Equal(t, "request_exceeds_quota_capacity", gjson.Get(body, "error.code").Str)
	assert.Equal(t, "rate_limit_error", gjson.Get(body, "error.type").Str)
	assert.Empty(t, hdr.Get("Retry-After"), "it can never fit: no Retry-After")

	// 900 tokens already used today, then a 1,000-token daily cap.
	_, err := pool.Exec(t.Context(), `INSERT INTO request_record (tenant_id, request_id, model_alias, stream, status_code, outcome,
		prompt_tokens, completion_tokens, arrived_at, total_ms) VALUES ($1, gen_random_uuid(), 'chat-large', false, 200, 'completed', 900, 0, now(), 1)`, id)
	require.NoError(t, err)
	status, body, _ = call(base, "PUT", "/admin/v1/tenants/"+id+"/quota", adminKey, `{"daily_token_cap":1000}`)
	require.Equal(t, http.StatusOK, status, body)
	status, body, _ = chat(base, key, 200)
	require.Equal(t, http.StatusOK, status, "this instance never saw the 900 tokens: %s", body)
	stop()

	base, stop = serve()
	defer stop()
	status, body, hdr = chat(base, key, 200)
	assert.Equal(t, http.StatusTooManyRequests, status, "after the restart, the cap counts the ledger's tokens")
	assert.Equal(t, "daily_quota_exceeded", gjson.Get(body, "error.code").Str, body)
	retry, err := strconv.Atoi(hdr.Get("Retry-After"))
	require.NoError(t, err)
	assert.True(t, retry >= 1 && retry <= 86_400, "Retry-After %d s: until UTC midnight", retry)
	status, body, _ = chat(base, key, 10)
	assert.Equal(t, http.StatusOK, status, "a request that fits the rest of the cap still runs: %s", body)
}
