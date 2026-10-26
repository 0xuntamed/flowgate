package loadgen

import (
	"context"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/0xuntamed/flowgate/internal/mockbackend"
)

// T1-16: percentiles on a known list.
func TestSummarize(t *testing.T) {
	var ds []time.Duration
	for i := 100; i >= 1; i-- {
		ds = append(ds, time.Duration(i)*time.Millisecond)
	}
	assert.Equal(t, Summary{Count: 100, P50: 50, P90: 90, P99: 99, Max: 100}, Summarize(ds))
	assert.Equal(t, Summary{}, Summarize(nil))
	assert.Equal(t, time.Duration(100)*time.Millisecond, ds[0], "the input is not reordered")
}

func TestHistogramQuantile(t *testing.T) {
	h := Histogram{Bounds: []float64{0.001, 0.002, 0.005}, Counts: []uint64{10, 20, 30}, Count: 30}
	assert.InDelta(t, 0.0015, h.Quantile(0.5), 1e-12, "rank 15 is halfway through (1 ms, 2 ms]")
	assert.InDelta(t, 0.00491, h.Quantile(0.99), 1e-12)
	assert.InDelta(t, 0.0003, h.Quantile(0.1), 1e-12, "rank 3 is 3/10 through [0, 1 ms]: the first bucket starts at 0")

	over := Histogram{Bounds: []float64{0.001}, Counts: []uint64{1}, Count: 10}
	assert.Equal(t, 0.001, over.Quantile(0.99), "beyond the last bucket: its bound")
	assert.True(t, math.IsNaN(Histogram{}.Quantile(0.5)))
}

func TestScrapeAndSub(t *testing.T) {
	reg := prometheus.NewRegistry()
	hist := prometheus.NewHistogram(prometheus.HistogramOpts{Name: "x_seconds", Buckets: []float64{0.001, 0.01}})
	reg.MustRegister(hist)
	srv := httptest.NewServer(promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	defer srv.Close()

	hist.Observe(0.0005)
	before, err := Scrape(t.Context(), http.DefaultClient, srv.URL, "x_seconds", "missing")
	require.NoError(t, err)
	hist.Observe(0.005)
	hist.Observe(0.005)
	after, err := Scrape(t.Context(), http.DefaultClient, srv.URL, "x_seconds")
	require.NoError(t, err)

	d := after["x_seconds"].Sub(before["x_seconds"])
	assert.Equal(t, uint64(2), d.Count)
	assert.Equal(t, []uint64{0, 2}, d.Counts)
	assert.Equal(t, uint64(0), before["missing"].Count)
}

// T1-16: a short run against the mock.
func TestRunAgainstMock(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	set := mockbackend.Settings{
		Seed: 1, Models: []string{"model-v1"}, DecodeTPS: 200, MaxConcurrentDecodes: 16,
		KVCapacityTokens: 65536, KVOverridePermille: -1, CompletionMin: 1, CompletionMax: 1,
	}
	mock := httptest.NewServer(mockbackend.New(ctx, set, slog.New(slog.DiscardHandler)).Handler())
	defer mock.Close()

	res := Run(t.Context(), Config{URL: mock.URL, Model: "model-v1", Concurrency: 4, Duration: 300 * time.Millisecond,
		CompletionTokens: 5, PromptBytes: 100, Ramp: 20 * time.Millisecond, Warmup: 50 * time.Millisecond}, NewClient(4))
	require.Empty(t, res.Errors)
	require.Positive(t, res.Requests)
	assert.Equal(t, res.Requests, res.TTFT.Count)
	assert.Equal(t, res.Requests, res.Total.Count)
	assert.Equal(t, 4*res.Requests, res.Gap.Count, "4 gaps between 5 tokens")
	// The mock sends every token that is due when it wakes, so a late wake
	// shortens the gaps after it. 5 ms gaps leave room for that under -race.
	assert.InDelta(t, 5.0, res.Gap.P50, 2.5, "200 tok/s is a 5 ms gap")
}

func TestRunCountsErrors(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer backend.Close()
	res := Run(t.Context(), Config{URL: backend.URL, Model: "m", Concurrency: 2, Duration: 50 * time.Millisecond}, NewClient(2))
	assert.Positive(t, res.Errors["status_502"])
	assert.Equal(t, res.Requests, res.Errors["status_502"])
	assert.Zero(t, res.TTFT.Count)
}

func TestRunSendsTheAPIKey(t *testing.T) {
	// authHeader runs loadgen with key against a fresh backend and returns the
	// Authorization header of its first request.
	authHeader := func(key string) string {
		seen := make(chan string, 1)
		backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case seen <- r.Header.Get("Authorization"):
			default:
			}
			w.WriteHeader(http.StatusUnauthorized)
		}))
		defer backend.Close()
		Run(t.Context(), Config{URL: backend.URL, Model: "m", APIKey: key, Concurrency: 1, Duration: 20 * time.Millisecond}, NewClient(1))
		return <-seen
	}
	assert.Equal(t, "Bearer fg_key", authHeader("fg_key"))
	assert.Empty(t, authHeader(""), "no key, no header")
}
