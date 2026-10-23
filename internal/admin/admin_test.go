package admin

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/0xuntamed/flowgate/internal/platform/dbtest"
	"github.com/0xuntamed/flowgate/internal/record"
	"github.com/0xuntamed/flowgate/internal/tenant"
)

const adminKey = "fga_test-admin-key"

type client struct {
	t       *testing.T
	url     string
	reloads *atomic.Int64
	pg      record.PG
}

func start(t *testing.T) client {
	t.Helper()
	pool, _ := dbtest.Pool(t)
	hash, err := ParseKeyHash(KeyHash(adminKey))
	require.NoError(t, err)
	var reloads atomic.Int64
	api := New(tenant.NewStore(pool), record.PG{Pool: pool}, func(context.Context) error { reloads.Add(1); return nil },
		hash, slog.New(slog.DiscardHandler))
	r := chi.NewRouter()
	api.Mount(r)
	ts := httptest.NewServer(r)
	t.Cleanup(ts.Close)
	return client{t: t, url: ts.URL, reloads: &reloads, pg: record.PG{Pool: pool}}
}

// do sends a request with the admin key (or key, if given) and returns the
// status and body.
func (c client) do(method, path, body string, key ...string) (int, string) {
	c.t.Helper()
	req, err := http.NewRequest(method, c.url+path, strings.NewReader(body))
	require.NoError(c.t, err)
	k := adminKey
	if len(key) > 0 {
		k = key[0]
	}
	if k != "" {
		req.Header.Set("Authorization", "Bearer "+k)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(c.t, err)
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	require.NoError(c.t, err)
	return resp.StatusCode, string(b)
}

func TestParseKeyHash(t *testing.T) {
	_, err := ParseKeyHash("not hex")
	assert.Error(t, err)
	_, err = ParseKeyHash("abcd")
	assert.Error(t, err, "too short")
	h, err := ParseKeyHash(" " + KeyHash("x") + "\n")
	require.NoError(t, err)
	assert.Equal(t, KeyHash("x"), strings.ToLower(strings.TrimSpace(KeyHash("x"))))
	assert.NotEqual(t, [32]byte{}, h)
}

// T2-15: the admin flow, and FR-CFG-05: only the admin key works here.
func TestAdminFlow(t *testing.T) {
	c := start(t)
	tenantKey, _, _ := tenant.NewKey()
	for _, key := range []string{"", "fga_wrong", tenantKey} {
		status, body := c.do("GET", "/admin/v1/tenants", "", key)
		assert.Equal(t, http.StatusUnauthorized, status, "key %q", key)
		assert.Equal(t, "invalid_admin_key", gjson.Get(body, "error.code").Str)
	}

	status, body := c.do("POST", "/admin/v1/model-aliases", `{"name":"chat-large","backend_model":"model-v1"}`)
	require.Equal(t, http.StatusCreated, status, body)
	assert.Equal(t, int64(4000), gjson.Get(body, "chars_per_token_milli").Int(), "the default k")
	status, _ = c.do("POST", "/admin/v1/model-aliases", `{"name":"chat-large","backend_model":"model-v1"}`)
	assert.Equal(t, http.StatusConflict, status)

	status, body = c.do("POST", "/admin/v1/prices", `{"model":"chat-large","input_pico_usd_per_token":37500,"output_pico_usd_per_token":150000}`)
	require.Equal(t, http.StatusCreated, status, body)
	status, body = c.do("GET", "/admin/v1/prices?model=chat-large", "")
	require.Equal(t, http.StatusOK, status)
	assert.Equal(t, int64(37500), gjson.Get(body, "data.0.input_pico_usd_per_token").Int())

	status, body = c.do("POST", "/admin/v1/tenants", `{"name":"team-a","weight":2,"allowed_models":["chat-large"]}`)
	require.Equal(t, http.StatusCreated, status, body)
	id := gjson.Get(body, "id").Str
	assert.Equal(t, "normal", gjson.Get(body, "priority_class").Str)
	status, body = c.do("POST", "/admin/v1/tenants", `{"name":"team-b","allowed_models":["chat-huge"]}`)
	assert.Equal(t, http.StatusBadRequest, status)
	assert.Contains(t, gjson.Get(body, "error.message").Str, "chat-huge")
	status, _ = c.do("POST", "/admin/v1/tenants", `{"name":"team-c","colour":"blue"}`)
	assert.Equal(t, http.StatusBadRequest, status, "unknown fields are rejected")

	status, body = c.do("PATCH", "/admin/v1/tenants/"+id, `{"priority_class":"high"}`)
	require.Equal(t, http.StatusOK, status, body)
	assert.Equal(t, "high", gjson.Get(body, "priority_class").Str)
	assert.Equal(t, int64(2), gjson.Get(body, "weight").Int())
	status, _ = c.do("PATCH", "/admin/v1/tenants/"+uuid.NewString(), `{"weight":3}`)
	assert.Equal(t, http.StatusNotFound, status)
	status, _ = c.do("PATCH", "/admin/v1/tenants/not-a-uuid", `{"weight":3}`)
	assert.Equal(t, http.StatusBadRequest, status)

	status, body = c.do("POST", "/admin/v1/tenants/"+id+"/keys", `{"name":"ci"}`)
	require.Equal(t, http.StatusCreated, status, body)
	plain := gjson.Get(body, "key").Str
	keyID := gjson.Get(body, "id").Str
	prefix, ok := tenant.Prefix(plain)
	require.True(t, ok, "a real tenant key: %s", body)
	assert.Equal(t, prefix, gjson.Get(body, "prefix").Str)

	status, body = c.do("GET", "/admin/v1/tenants/"+id+"/keys", "")
	require.Equal(t, http.StatusOK, status)
	assert.Equal(t, prefix, gjson.Get(body, "data.0.prefix").Str)
	assert.NotContains(t, body, plain, "a key is shown only once (FR-TEN-03)")
	assert.False(t, gjson.Get(body, "data.0.key").Exists())

	status, body = c.do("POST", "/admin/v1/keys/"+keyID+"/revoke", "")
	require.Equal(t, http.StatusOK, status, body)
	assert.True(t, gjson.Get(body, "revoked_at").Exists())
	status, _ = c.do("POST", "/admin/v1/keys/"+uuid.NewString()+"/revoke", "")
	assert.Equal(t, http.StatusNotFound, status)

	// T3-17: quotas.
	status, body = c.do("GET", "/admin/v1/tenants/"+id+"/quota", "")
	require.Equal(t, http.StatusOK, status, body)
	assert.Equal(t, `{"tokens_per_minute":null,"burst_tokens":null,"daily_token_cap":null,"max_concurrent":null,`+
		`"max_queue_depth":1000,"queue_timeout_ms":30000,"default_max_tokens":1024,"max_tokens_limit":null}`,
		strings.TrimSpace(body), "a new tenant gets the defaults")
	status, body = c.do("PUT", "/admin/v1/tenants/"+id+"/quota", `{"tokens_per_minute":6000}`)
	assert.Equal(t, http.StatusBadRequest, status)
	assert.Contains(t, gjson.Get(body, "error.message").Str, "set together")
	status, body = c.do("PUT", "/admin/v1/tenants/"+id+"/quota",
		`{"tokens_per_minute":6000,"burst_tokens":10000,"max_concurrent":4,"queue_timeout_ms":5000}`)
	require.Equal(t, http.StatusOK, status, body)
	assert.Equal(t, int64(10_000), gjson.Get(body, "burst_tokens").Int())
	assert.Equal(t, int64(1000), gjson.Get(body, "max_queue_depth").Int(), "fields left out take the defaults")
	status, _ = c.do("PUT", "/admin/v1/tenants/"+uuid.NewString()+"/quota", `{}`)
	assert.Equal(t, http.StatusNotFound, status)

	assert.Equal(t, int64(7), c.reloads.Load(), "each successful write reloads the directory")
	status, _ = c.do("DELETE", "/admin/v1/tenants", "")
	assert.Equal(t, http.StatusMethodNotAllowed, status)
}

// T2-13 and T2-14: the usage export, filtered by tenant.
func TestUsageExport(t *testing.T) {
	c := start(t)
	_, body := c.do("POST", "/admin/v1/tenants", `{"name":"team-a"}`)
	a := uuid.MustParse(gjson.Get(body, "id").Str)
	_, body = c.do("POST", "/admin/v1/tenants", `{"name":"team-b"}`)
	b := uuid.MustParse(gjson.Get(body, "id").Str)

	at := time.Date(2026, 10, 22, 9, 30, 0, 0, time.UTC)
	tok := func(v int64) *int64 { return &v }
	require.NoError(t, c.pg.Insert(t.Context(), []record.Row{
		{TenantID: a, RequestID: uuid.Must(uuid.NewV7()), ModelAlias: "chat-large", StatusCode: 200, Outcome: "completed",
			PromptTokens: tok(10), CompletionTokens: tok(5), CostPicoUSD: tok(100), ArrivedAt: at},
		{TenantID: b, RequestID: uuid.Must(uuid.NewV7()), ModelAlias: "chat-large", StatusCode: 200, Outcome: "completed",
			PromptTokens: tok(1000), CompletionTokens: tok(500), CostPicoUSD: tok(10_000), ArrivedAt: at},
	}))
	window := "from=2026-10-22T00:00:00Z&to=2026-10-23T00:00:00Z"

	status, body := c.do("GET", "/admin/v1/usage?"+window+"&group_by=tenant,model", "")
	require.Equal(t, http.StatusOK, status, body)
	require.Len(t, gjson.Get(body, "data").Array(), 2)
	assert.Equal(t, "team-a", gjson.Get(body, "data.0.tenant").Str)
	assert.Equal(t, "100", gjson.Get(body, "data.0.cost_pico_usd").Str, "costs are strings")
	assert.Equal(t, "0.000000000100", gjson.Get(body, "data.0.cost_usd").Str)

	status, body = c.do("GET", "/admin/v1/usage?"+window+"&tenant=team-a", "")
	require.Equal(t, http.StatusOK, status, body)
	require.Len(t, gjson.Get(body, "data").Array(), 1)
	assert.Equal(t, int64(10), gjson.Get(body, "data.0.prompt_tokens").Int(), "team-b's usage is not included")

	status, _ = c.do("GET", "/admin/v1/usage?"+window+"&tenant=nobody", "")
	assert.Equal(t, http.StatusNotFound, status)
	status, _ = c.do("GET", "/admin/v1/usage?group_by=colour", "")
	assert.Equal(t, http.StatusBadRequest, status)
	status, _ = c.do("GET", "/admin/v1/usage?from=yesterday", "")
	assert.Equal(t, http.StatusBadRequest, status)
	status, _ = c.do("GET", "/admin/v1/usage?from=2026-10-23T00:00:00Z&to=2026-10-22T00:00:00Z", "")
	assert.Equal(t, http.StatusBadRequest, status)

	status, body = c.do("GET", "/admin/v1/usage", "")
	require.Equal(t, http.StatusOK, status)
	from, err := time.Parse(time.RFC3339, gjson.Get(body, "from").Str)
	require.NoError(t, err)
	to, err := time.Parse(time.RFC3339, gjson.Get(body, "to").Str)
	require.NoError(t, err)
	assert.Equal(t, 24*time.Hour, to.Sub(from), "defaults to the last 24 hours")
	assert.WithinDuration(t, time.Now(), to, time.Minute)
}
