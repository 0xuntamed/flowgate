package edge

import (
	"context"
	"io"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/0xuntamed/flowgate/internal/admission"
	"github.com/0xuntamed/flowgate/internal/record"
	"github.com/0xuntamed/flowgate/internal/tenant"
	"github.com/0xuntamed/flowgate/internal/tokens"
)

func ptr[T any](v T) *T { return &v }

// withQuota is team-a with its quota changed, and team-b as usual.
func withQuota(edit func(*tenant.QuotaPolicy)) gatewayOption {
	a := teamA
	edit(&a.Quota)
	return withTenants(a, teamB)
}

// refused checks one row of the plan's table 4.7: status, code, type,
// Retry-After and the ledger outcome. A refused request has no tokens.
func refused(t *testing.T, g *gateway, resp *http.Response, status int, code, typ, outcome string) (body string, retry string) {
	t.Helper()
	body = string(must(io.ReadAll(resp.Body)))
	require.Equal(t, status, resp.StatusCode, body)
	assert.Equal(t, code, gjson.Get(body, "error.code").Str, body)
	assert.Equal(t, typ, gjson.Get(body, "error.type").Str)
	row := g.row(t, resp.Header.Get(headerRequestID))
	assert.Equal(t, outcome, row.Outcome)
	assert.Equal(t, code, row.ErrorCode)
	assert.Equal(t, status, row.StatusCode)
	assert.Nil(t, row.PromptTokens, "a refused request never reached the backend")
	return body, resp.Header.Get("Retry-After")
}

// slowMock returns a mock whose requests run long enough to hold a slot:
// 10 tokens a second.
func slowMock(t *testing.T) string {
	set := fastMock()
	set.DecodeTPS = 10
	_, u := startMock(t, set)
	return u
}

// hold sends a long stream that takes the tenant's only slot, and returns
// once it is running. Cleanup ends it.
func hold(t *testing.T, g *gateway) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	firstToken(t, post(t, ctx, g.url, withTokens(streamBody, "1000")).Body)
}

// queued waits until team-a has n requests in its queue.
func queued(t *testing.T, g *gateway, n float64) {
	t.Helper()
	require.Eventually(t, func() bool {
		return g.counter(t, "flowgate_queue_depth", map[string]string{"tenant": "team-a"}) == n
	}, 2*time.Second, time.Millisecond)
}

// T3-15, table 4.7 row 1: a bucket in debt refuses with Retry-After from the
// refill rate. The debt comes from a completion longer than the reservation
// (FR-TOK-03), which reserved the tenant's default max tokens (FR-TOK-02).
func TestRateLimitExceeded(t *testing.T) {
	set := fastMock()
	// The mock drops a stream more than 64 tokens behind, and on a coarse
	// timer tick a faster rate can emit that many at once.
	set.DecodeTPS = 2_000
	_, mockURL := startMock(t, set)
	g := startGateway(t, mockURL, withQuota(func(q *tenant.QuotaPolicy) {
		q.TokensPerMinute, q.BurstTokens, q.DefaultMaxTokens = ptr(int64(60)), ptr(int64(100)), 50
	}))

	resp := post(t, t.Context(), g.url, nonStream(withTokens(streamBody, "500")))
	require.Equal(t, http.StatusOK, resp.StatusCode)
	_, _ = io.ReadAll(resp.Body)
	first := g.row(t, resp.Header.Get(headerRequestID))
	require.Equal(t, int64(500), *first.CompletionTokens, "the body is not changed: no max_tokens reaches the backend")

	body, retry := refused(t, g, post(t, t.Context(), g.url, streamBody), 429, "rate_limit_exceeded", "rate_limit_error", "rejected_quota")
	secs, err := strconv.Atoi(retry)
	require.NoError(t, err, "Retry-After %q", retry)
	// The level is about 100 − 503 = −403 tokens; the next 53 come back at 1 token/s.
	assert.True(t, secs > 400 && secs < 600, "Retry-After %d s", secs)
	assert.Contains(t, gjson.Get(body, "error.message").Str, "retry after "+retry+" s")
}

// Table 4.7 row 2: the daily cap.
func TestDailyQuotaExceeded(t *testing.T) {
	_, mockURL := startMock(t, fastMock())
	g := startGateway(t, mockURL, withQuota(func(q *tenant.QuotaPolicy) { q.DailyTokenCap, q.DefaultMaxTokens = ptr(int64(100)), 60 }))

	resp := post(t, t.Context(), g.url, withTokens(streamBody, "50")) // reserves about 63, uses about 53
	require.Equal(t, http.StatusOK, resp.StatusCode)
	_, _ = io.ReadAll(resp.Body)

	_, retry := refused(t, g, post(t, t.Context(), g.url, streamBody), 429, "daily_quota_exceeded", "rate_limit_error", "rejected_quota")
	secs, err := strconv.Atoi(retry)
	require.NoError(t, err)
	untilMidnight := time.Until(time.Now().UTC().Truncate(24 * time.Hour).Add(24 * time.Hour))
	assert.InDelta(t, untilMidnight.Seconds(), secs, 2, "until 00:00 UTC")
}

// Table 4.7 row 3, and the reservation from max_tokens and the limit
// (FR-TOK-02, P3-Q3).
func TestRequestExceedsQuotaCapacity(t *testing.T) {
	_, mockURL := startMock(t, fastMock())
	g := startGateway(t, mockURL, withQuota(func(q *tenant.QuotaPolicy) {
		q.TokensPerMinute, q.BurstTokens = ptr(int64(6_000)), ptr(int64(100))
	}))
	withMax := func(fields string) string {
		return strings.Replace(streamBody, `"stream":true`, `"stream":true,`+fields, 1)
	}

	body, retry := refused(t, g, post(t, t.Context(), g.url, withMax(`"max_tokens":200`)), 429,
		"request_exceeds_quota_capacity", "rate_limit_error", "rejected_quota")
	assert.Empty(t, retry, "permanent: no Retry-After")
	assert.Contains(t, gjson.Get(body, "error.message").Str, "lower max_tokens")

	resp := post(t, t.Context(), g.url, withMax(`"max_tokens":200,"max_completion_tokens":50`))
	assert.Equal(t, http.StatusOK, resp.StatusCode, "max_completion_tokens wins")
	_, _ = io.ReadAll(resp.Body)
	assert.Equal(t, float64(50+promptEstimate), g.logLine(t, resp.Header.Get(headerRequestID))["reserved_tokens"])
}

// promptEstimate is the gateway's estimate for streamBody's prompt.
var promptEstimate = tokens.Estimator{CharsPerTokenMilli: 4000}.Prompt([]string{"Say hello"})

func TestMaxTokensLimitCapsTheReservation(t *testing.T) {
	got := make(chan string, 1)
	backend := fakeBackend(t, func(w http.ResponseWriter, r *http.Request) {
		got <- string(must(io.ReadAll(r.Body)))
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"object":"chat.completion","usage":{"prompt_tokens":3,"completion_tokens":1}}`)
	})
	g := startGateway(t, backend, withQuota(func(q *tenant.QuotaPolicy) {
		q.TokensPerMinute, q.BurstTokens, q.MaxTokensLimit = ptr(int64(6_000)), ptr(int64(100)), ptr(80)
	}))
	resp := post(t, t.Context(), g.url, `{"model":"chat-large","max_tokens":5000,"messages":[{"role":"user","content":"Say hello"}]}`)
	require.Equal(t, http.StatusOK, resp.StatusCode, "5,000 is capped to 80, which fits the bucket")
	assert.Contains(t, recv(t, got), `"max_tokens":5000`, "the body keeps the client's max_tokens (FR-EDG-13)")
	_, _ = io.ReadAll(resp.Body)
	assert.Equal(t, float64(80+promptEstimate), g.logLine(t, resp.Header.Get(headerRequestID))["reserved_tokens"])
}

func TestReservation(t *testing.T) {
	q := tenant.DefaultQuota()
	limited := q
	limited.MaxTokensLimit = ptr(80)
	cases := []struct {
		name string
		q    tenant.QuotaPolicy
		body string
		want int64
	}{
		{"max_tokens", q, `{"max_tokens":500}`, 510},
		{"max_completion_tokens wins", q, `{"max_tokens":500,"max_completion_tokens":300}`, 310},
		{"null max_completion_tokens", q, `{"max_tokens":500,"max_completion_tokens":null}`, 510},
		{"neither: the default", q, `{}`, 1034},
		{"not a number: the default", q, `{"max_tokens":"500"}`, 1034},
		{"zero or less: the default", q, `{"max_tokens":-5}`, 1034},
		{"the limit caps it", limited, `{"max_tokens":500}`, 90},
		{"the limit caps the default", limited, `{}`, 90},
		{"huge: capped, no overflow", q, `{"max_tokens":1e30}`, maxReservation},
		{"int64 max", q, `{"max_tokens":9223372036854775807}`, maxReservation},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, reservation(10, c.q, []byte(c.body)))
		})
	}
}

// Table 4.7 row 4: the tenant's queue is full. Waiting at max_concurrent is
// not a 429 (FR-QUO-03).
func TestQueueFull(t *testing.T) {
	g := startGateway(t, slowMock(t), withQuota(func(q *tenant.QuotaPolicy) { q.MaxConcurrent, q.MaxQueueDepth = ptr(1), 1 }))
	hold(t, g)
	waitingCtx, leave := context.WithCancel(t.Context())
	defer leave()
	go func() {
		if resp, err := http.DefaultClient.Do(chatRequest(t, waitingCtx, g.url)); err == nil {
			resp.Body.Close()
		}
	}()
	queued(t, g, 1)

	_, retry := refused(t, g, post(t, t.Context(), g.url, streamBody), 503, "queue_full", "server_error", "rejected_capacity")
	assert.Equal(t, "1", retry)
}

// Table 4.7 row 5: a request that waits past queue_timeout_ms is shed, and
// its real wait is in the header and the ledger.
func TestQueueTimeout(t *testing.T) {
	g := startGateway(t, slowMock(t), withQuota(func(q *tenant.QuotaPolicy) { q.MaxConcurrent, q.QueueTimeoutMS = ptr(1), 100 }))
	hold(t, g)

	resp := post(t, t.Context(), g.url, streamBody)
	_, retry := refused(t, g, resp, 503, "queue_timeout", "server_error", "shed")
	assert.Equal(t, "1", retry)
	waited, err := strconv.Atoi(resp.Header.Get(headerQueueMs))
	require.NoError(t, err)
	assert.GreaterOrEqual(t, waited, 100)
	assert.Equal(t, waited, g.row(t, resp.Header.Get(headerRequestID)).QueueWaitMS)
	assert.Equal(t, float64(1), g.counter(t, "flowgate_shed_total", map[string]string{"reason": "queue_timeout"}))
}

// T3-15: X-Flowgate-Queue-Ms and the ledger carry the real queue wait.
func TestQueueWaitIsReal(t *testing.T) {
	g := startGateway(t, slowMock(t), withQuota(func(q *tenant.QuotaPolicy) { q.MaxConcurrent = ptr(1) }))
	first := post(t, t.Context(), g.url, withTokens(streamBody, "3")) // about 300 ms
	require.Equal(t, http.StatusOK, first.StatusCode)
	assert.Equal(t, "0", first.Header.Get(headerQueueMs))

	second := make(chan *http.Response, 1)
	go func() {
		resp, err := http.DefaultClient.Do(chatRequest(t, t.Context(), g.url))
		if err == nil {
			second <- resp
		}
	}()
	queued(t, g, 1)
	_, _ = io.ReadAll(first.Body)
	resp := recv(t, second)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	_, _ = io.ReadAll(resp.Body)
	waited, err := strconv.Atoi(resp.Header.Get(headerQueueMs))
	require.NoError(t, err)
	assert.Greater(t, waited, 150, "it waited for the first stream to end")
	assert.Equal(t, waited, g.row(t, resp.Header.Get(headerRequestID)).QueueWaitMS)
	assert.Equal(t, float64(waited), g.logLine(t, resp.Header.Get(headerRequestID))["queue_ms"])
}

// A client that leaves while queued is cancelled; the request never reaches
// the backend and settles nothing.
func TestClientLeavesWhileQueued(t *testing.T) {
	g := startGateway(t, slowMock(t), withQuota(func(q *tenant.QuotaPolicy) { q.MaxConcurrent = ptr(1) }))
	hold(t, g)
	ctx, leave := context.WithCancel(t.Context())
	done := make(chan string, 1)
	go func() {
		resp, err := http.DefaultClient.Do(chatRequest(t, ctx, g.url))
		if err == nil {
			resp.Body.Close()
		}
		done <- ""
	}()
	queued(t, g, 1)
	leave()
	<-done
	queued(t, g, 0)
	var row record.Row
	require.Eventually(t, func() bool {
		for _, r := range g.ledger.all() {
			if r.Outcome == outcomeCancelled {
				row = r
				return true
			}
		}
		return false
	}, 2*time.Second, time.Millisecond)
	assert.Nil(t, row.PromptTokens, "no tokens")
	assert.Empty(t, row.Backend, "never dispatched to a backend")
	assert.Equal(t, float64(0), g.counter(t, "flowgate_settled_tokens_total", map[string]string{"tenant": "team-a"}))
}

// chatRequest is post's request, for goroutines that cannot use require.
func chatRequest(t *testing.T, ctx context.Context, url string) *http.Request {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url+"/v1/chat/completions", strings.NewReader(streamBody))
	if err != nil {
		t.Error(err)
	}
	req.Header.Set("Authorization", "Bearer "+keyA)
	return req
}

// T3-16, INV-8: under load with mixed outcomes, each tenant's settled tokens
// equal its ledger tokens, and no slot or queue entry leaks.
func TestSettledTokensEqualLedgerTokens(t *testing.T) {
	set := fastMock()
	set.DecodeTPS, set.CrashRatePermille, set.CrashAfterTokens = 2_000, 150, 2
	_, mockURL := startMock(t, set)
	a := teamA
	a.Quota.QueueTimeoutMS = 30
	b := teamB
	b.Quota.TokensPerMinute, b.Quota.BurstTokens, b.Quota.DefaultMaxTokens = ptr(int64(60_000)), ptr(int64(300)), 30
	g := startGateway(t, mockURL, withTenants(a, b), withSched(func(s *admission.Settings) { s.PoolMaxInflight = 4 }))

	const n = 300
	rng := rand.New(rand.NewPCG(1, 2))
	var wg sync.WaitGroup
	for i := range n {
		key, body := keyA, withTokens(streamBody, strconv.Itoa(5+rng.IntN(20)))
		if rng.IntN(5) < 2 {
			key, body = keyB, withModel(body, "chat-small")
		}
		if rng.IntN(3) == 0 {
			body = nonStream(body)
		}
		ctx, cancel := context.WithCancel(t.Context())
		if rng.IntN(6) == 0 {
			ctx, cancel = context.WithTimeout(t.Context(), time.Duration(1+rng.IntN(10))*time.Millisecond)
		}
		wg.Go(func() {
			defer cancel()
			time.Sleep(time.Duration(i%50) * time.Millisecond)
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.url+"/v1/chat/completions", strings.NewReader(body))
			if err != nil {
				t.Error(err)
				return
			}
			req.Header.Set("Authorization", "Bearer "+key)
			if resp, err := http.DefaultClient.Do(req); err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
			}
		})
	}
	wg.Wait()

	// Some clients gave up before their request reached the gateway, so wait
	// for the requests it did see: every one ends with a row.
	var ledger map[string]float64
	var outcomes map[string]int
	settled := func(name string) float64 {
		return g.counter(t, "flowgate_settled_tokens_total", map[string]string{"tenant": name})
	}
	require.Eventually(t, func() bool {
		rows := g.ledger.all()
		ledger, outcomes = map[string]float64{}, map[string]int{}
		for _, r := range rows {
			name := map[bool]string{true: "team-a", false: "team-b"}[r.TenantID == a.ID]
			if r.PromptTokens != nil {
				ledger[name] += float64(*r.PromptTokens + *r.CompletionTokens)
			}
			outcomes[r.Outcome]++
		}
		return g.counter(t, "flowgate_http_inflight", nil) == 0 && float64(len(rows)) == g.counter(t, "flowgate_requests_total", nil) &&
			settled("team-a") == ledger["team-a"] && settled("team-b") == ledger["team-b"]
	}, 5*time.Second, 5*time.Millisecond, "settled %v and %v, ledger %v", settled("team-a"), settled("team-b"), ledger)

	t.Logf("%d requests reached the gateway: %v; tokens %v", len(g.ledger.all()), outcomes, ledger)
	assert.GreaterOrEqual(t, len(outcomes), 4, "a real mix: %v", outcomes)
	assert.Positive(t, ledger["team-a"])
	assert.Positive(t, ledger["team-b"])
	for _, name := range []string{"team-a", "team-b"} {
		assert.Equal(t, float64(0), g.counter(t, "flowgate_queue_depth", map[string]string{"tenant": name}))
	}
	assert.Equal(t, float64(0), g.counter(t, "flowgate_inflight", map[string]string{"pool": "static"}), "every slot came back")
}
