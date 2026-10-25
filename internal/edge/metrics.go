package edge

import "github.com/prometheus/client_golang/prometheus"

// metrics are the edge's Prometheus metrics (NFR-11). The tenant label is
// a tenant name and the model label a known alias or "unknown", so clients
// cannot grow the label sets.
type metrics struct {
	requests      *prometheus.CounterVec
	tokens        *prometheus.CounterVec
	duration      *prometheus.HistogramVec
	ttft          *prometheus.HistogramVec
	upstreamTTFT  *prometheus.HistogramVec
	overhead      prometheus.Histogram
	chunkForward  prometheus.Histogram
	estimateError *prometheus.HistogramVec
	authFailures  *prometheus.CounterVec
	unpriced      *prometheus.CounterVec
	httpInflight  prometheus.Gauge
}

var (
	latencyBuckets  = prometheus.ExponentialBucketsRange(0.001, 600, 24)
	ttftBuckets     = prometheus.ExponentialBucketsRange(0.001, 60, 24)
	overheadBuckets = []float64{0.0001, 0.00025, 0.0005, 0.00075, 0.001, 0.0015, 0.002, 0.003, 0.004, 0.005, 0.0075, 0.01, 0.025, 0.05, 0.1}
	forwardBuckets  = []float64{0.00001, 0.000025, 0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.05}
	errorBuckets    = []float64{-0.5, -0.25, -0.1, -0.05, 0, 0.05, 0.1, 0.25, 0.5, 1}
)

func newMetrics(reg prometheus.Registerer) *metrics {
	m := &metrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "flowgate_requests_total", Help: "Chat completion requests by tenant, model alias and outcome.",
		}, []string{"tenant", "model", "outcome"}),
		tokens: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "flowgate_tokens_total", Help: "Tokens recorded in the ledger, by tenant, model alias and kind (prompt or completion).",
		}, []string{"tenant", "model", "kind"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "flowgate_request_duration_seconds", Help: "Chat completion time from request received to response end.",
			Buckets: latencyBuckets,
		}, []string{"model", "outcome"}),
		ttft: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "flowgate_ttft_seconds", Help: "Time to first token as the client sees it: request received to first token flushed.",
			Buckets: ttftBuckets,
		}, []string{"model"}),
		upstreamTTFT: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "flowgate_upstream_ttft_seconds", Help: "Backend time to first token: request sent to first token received.",
			Buckets: ttftBuckets,
		}, []string{"model"}),
		overhead: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "flowgate_proxy_overhead_seconds", Help: "Time the gateway adds to the time to first token, per stream (NFR-01).",
			Buckets: overheadBuckets,
		}),
		chunkForward: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "flowgate_chunk_forward_seconds", Help: "Time from reading a backend SSE event to flushing it to the client (NFR-04).",
			Buckets: forwardBuckets,
		}),
		estimateError: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "flowgate_token_estimate_error", Help: "Prompt token estimate error, (estimate - actual) / actual, per model alias (FR-TOK-05).",
			Buckets: errorBuckets,
		}, []string{"model"}),
		authFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "flowgate_auth_failures_total", Help: "Requests rejected before a tenant was known, by reason.",
		}, []string{"reason"}),
		unpriced: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "flowgate_unpriced_requests_total", Help: "Requests with tokens but no price for their model alias; their cost is NULL.",
		}, []string{"model"}),
		// flowgate_inflight{pool} is the scheduler's: requests running on a
		// pool. This one also counts requests waiting in a queue.
		httpInflight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "flowgate_http_inflight", Help: "Requests the edge is serving now, queued or running.",
		}),
	}
	reg.MustRegister(m.requests, m.tokens, m.duration, m.ttft, m.upstreamTTFT, m.overhead, m.chunkForward,
		m.estimateError, m.authFailures, m.unpriced, m.httpInflight)
	return m
}
