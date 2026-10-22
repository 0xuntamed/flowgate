package edge

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/0xuntamed/flowgate/internal/record"
	"github.com/0xuntamed/flowgate/internal/tokens"
)

// T2-08: every authenticated request gets exactly one ledger row, whatever
// its outcome (INV-6, FR-LED-01).
func TestOneLedgerRowPerRequest(t *testing.T) {
	_, mockURL := startMock(t, fastMock())
	crash := fastMock()
	crash.CrashRatePermille, crash.CrashAfterTokens = 1000, 2
	_, crashURL := startMock(t, crash)
	slow := fastMock()
	slow.DecodeTPS = 10
	_, slowURL := startMock(t, slow)

	g := startGateway(t, mockURL, withConfig(func(cfg *Config) { cfg.MaxBodyBytes = 2048 }))
	gCrash := startGateway(t, crashURL)
	gDown := startGateway(t, "http://127.0.0.1:1")
	gSlow := startGateway(t, slowURL)

	type sent struct {
		g       *gateway
		id      string
		outcome string
		status  int
	}
	var all []sent
	send := func(g *gateway, body, outcome string, status int, header ...string) {
		resp := post(t, t.Context(), g.url, body, header...)
		_, _ = io.ReadAll(resp.Body)
		all = append(all, sent{g, resp.Header.Get("X-Flowgate-Request-Id"), outcome, status})
	}

	send(g, streamBody, "completed", 200)
	send(g, nonStream(streamBody), "completed", 200)
	send(g, withModel(streamBody, "chat-huge"), "rejected_invalid", 404)
	send(g, `{"model":`, "rejected_invalid", 400)
	send(g, `{"model":"chat-large","pad":"`+strings.Repeat("x", 4096)+`"}`, "rejected_invalid", 413)
	send(g, streamBody, "rejected_invalid", 404, "Authorization", "Bearer "+keyB) // chat-large is not team-b's
	send(gDown, streamBody, "failed", 502)
	send(gCrash, streamBody, "failed_midstream", 200)

	ctx, leave := context.WithCancel(t.Context())
	resp := post(t, ctx, gSlow.url, withTokens(streamBody, "1000"))
	firstToken(t, resp.Body)
	leave()
	all = append(all, sent{gSlow, resp.Header.Get("X-Flowgate-Request-Id"), "cancelled", 200})

	models := get(t, g.url+"/v1/models", keyA)
	all = append(all, sent{g, models.Header.Get("X-Flowgate-Request-Id"), "completed", 200})

	for _, s := range all {
		r := s.g.row(t, s.id)
		assert.Equal(t, s.outcome, r.Outcome, "request %s", s.id)
		assert.Equal(t, s.status, r.StatusCode, "request %s", s.id)
	}
	time.Sleep(50 * time.Millisecond) // any duplicate would have arrived by now
	total := 0
	for _, gw := range []*gateway{g, gCrash, gDown, gSlow} {
		seen := map[string]int{}
		for _, r := range gw.ledger.all() {
			seen[r.RequestID.String()]++
		}
		for id, n := range seen {
			assert.Equal(t, 1, n, "request %s has one row", id)
		}
		total += len(seen)
	}
	assert.Equal(t, len(all), total, "no request without a row, no row without a request")
}

// Tokens and cost recorded for each kind of request (FR-LED-03, FR-EDG-09).
func TestLedgerTokensAndCost(t *testing.T) {
	_, mockURL := startMock(t, fastMock())
	noUsage := fastMock()
	noUsage.OmitUsage = true
	_, noUsageURL := startMock(t, noUsage)

	g := startGateway(t, mockURL)
	gNoUsage := startGateway(t, noUsageURL)
	gDown := startGateway(t, "http://127.0.0.1:1")

	t.Run("backend usage, priced alias", func(t *testing.T) {
		resp := post(t, t.Context(), g.url, streamBody)
		_, _ = io.ReadAll(resp.Body)
		r := g.row(t, resp.Header.Get("X-Flowgate-Request-Id"))
		require.NotNil(t, r.PromptTokens)
		assert.False(t, r.UsageEstimated)
		assert.Equal(t, int64(5), *r.CompletionTokens)
		want, err := record.Cost(priceLarge, *r.PromptTokens, 5)
		require.NoError(t, err)
		require.NotNil(t, r.CostPicoUSD)
		assert.Equal(t, want, *r.CostPicoUSD)
		assert.Equal(t, teamA.ID, r.TenantID)
		assert.Equal(t, "chat-large", r.ModelAlias)
		assert.Equal(t, "model-v1", r.BackendModel)
		assert.NotNil(t, r.TTFTMS)
		assert.Equal(t, uint64(1), g.histogram(t, "flowgate_token_estimate_error", map[string]string{"model": "chat-large"}).GetSampleCount(),
			"the estimate is compared with the backend's count (FR-TOK-05)")
	})

	t.Run("unpriced alias", func(t *testing.T) {
		resp := post(t, t.Context(), g.url, withModel(nonStream(streamBody), "chat-small"))
		_, _ = io.ReadAll(resp.Body)
		r := g.row(t, resp.Header.Get("X-Flowgate-Request-Id"))
		assert.NotNil(t, r.PromptTokens)
		assert.Nil(t, r.CostPicoUSD, "no price: NULL, not 0")
		assert.Equal(t, float64(1), g.counter(t, "flowgate_unpriced_requests_total", map[string]string{"model": "chat-small"}))
	})

	t.Run("no usage from the backend: estimated (T2-11)", func(t *testing.T) {
		for _, body := range []string{streamBody, nonStream(streamBody)} {
			resp := post(t, t.Context(), gNoUsage.url, body)
			data := string(must(io.ReadAll(resp.Body)))
			r := gNoUsage.row(t, resp.Header.Get("X-Flowgate-Request-Id"))
			assert.True(t, r.UsageEstimated)
			est := tokens.Estimator{CharsPerTokenMilli: 4000}
			assert.Equal(t, est.Prompt([]string{"Say hello"}), *r.PromptTokens)

			var text string
			if gjson.Get(body, "stream").Bool() {
				d, _ := sseData(strings.NewReader(data))
				text = strings.Join(tokensOf(d), "")
			} else {
				text = gjson.Get(data, "choices.0.message.content").Str
			}
			assert.Equal(t, est.Text(text), *r.CompletionTokens, "estimated from the text the client got")
			assert.NotNil(t, r.CostPicoUSD, "an estimate is still priced")
		}
	})

	t.Run("never reached the backend: no tokens", func(t *testing.T) {
		resp := post(t, t.Context(), g.url, withModel(streamBody, "chat-huge"))
		_, _ = io.ReadAll(resp.Body)
		r := g.row(t, resp.Header.Get("X-Flowgate-Request-Id"))
		assert.Nil(t, r.PromptTokens)
		assert.Nil(t, r.CostPicoUSD)
	})

	t.Run("backend failed before any output: zero tokens", func(t *testing.T) {
		resp := post(t, t.Context(), gDown.url, streamBody)
		_, _ = io.ReadAll(resp.Body)
		r := gDown.row(t, resp.Header.Get("X-Flowgate-Request-Id"))
		require.NotNil(t, r.PromptTokens)
		assert.Equal(t, int64(0), *r.PromptTokens)
		assert.Equal(t, int64(0), *r.CompletionTokens)
	})

	assert.Positive(t, g.counter(t, "flowgate_tokens_total", map[string]string{"tenant": "team-a", "kind": "completion"}))
}

// T2-10 (edge part): a nearly full ledger buffer sheds new requests with 503
// before any row could be lost (FR-LED-04).
func TestLedgerBackpressure(t *testing.T) {
	_, mockURL := startMock(t, fastMock())
	g := startGateway(t, mockURL)
	g.ledger.setFill(0.85)

	resp := post(t, t.Context(), g.url, streamBody)
	assert.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	assert.Equal(t, "1", resp.Header.Get("Retry-After"))
	assert.Equal(t, "ledger_backpressure", gjson.GetBytes(must(io.ReadAll(resp.Body)), "error.code").Str)
	r := g.row(t, resp.Header.Get("X-Flowgate-Request-Id"))
	assert.Equal(t, "rejected_capacity", r.Outcome, "the shed request still gets its row")

	g.ledger.setFill(0.5)
	assert.Equal(t, http.StatusOK, post(t, t.Context(), g.url, nonStream(streamBody)).StatusCode)
}

// T2-14 (edge part): requests are recorded under their own tenant only.
func TestTenantIsolationAtTheEdge(t *testing.T) {
	_, mockURL := startMock(t, fastMock())
	g := startGateway(t, mockURL)

	a := post(t, t.Context(), g.url, withModel(nonStream(streamBody), "chat-small"))
	b := post(t, t.Context(), g.url, withModel(nonStream(streamBody), "chat-small"), "Authorization", "Bearer "+keyB)
	require.Equal(t, http.StatusOK, a.StatusCode)
	require.Equal(t, http.StatusOK, b.StatusCode)
	assert.Equal(t, teamA.ID, g.row(t, a.Header.Get("X-Flowgate-Request-Id")).TenantID)
	assert.Equal(t, teamB.ID, g.row(t, b.Header.Get("X-Flowgate-Request-Id")).TenantID)

	denied := post(t, t.Context(), g.url, nonStream(streamBody), "Authorization", "Bearer "+keyB)
	assert.Equal(t, http.StatusNotFound, denied.StatusCode, "team-b cannot use team-a's chat-large")
	assert.Equal(t, `the model "chat-large" does not exist`,
		gjson.GetBytes(must(io.ReadAll(denied.Body)), "error.message").Str, "same answer as for a model that does not exist")
}
