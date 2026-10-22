package edge

import "github.com/prometheus/client_golang/prometheus"

// metrics are the edge's Prometheus metrics (NFR-11). Phase 2 adds the
// tenant label.
type metrics struct {
	requests     *prometheus.CounterVec
	duration     *prometheus.HistogramVec
	ttft         *prometheus.HistogramVec
	upstreamTTFT *prometheus.HistogramVec
	overhead     prometheus.Histogram
	chunkForward prometheus.Histogram
	inflight     prometheus.Gauge
}

var (
	latencyBuckets  = prometheus.ExponentialBucketsRange(0.001, 600, 24)
	ttftBuckets     = prometheus.ExponentialBucketsRange(0.001, 60, 24)
	overheadBuckets = []float64{0.0001, 0.00025, 0.0005, 0.00075, 0.001, 0.0015, 0.002, 0.003, 0.004, 0.005, 0.0075, 0.01, 0.025, 0.05, 0.1}
	forwardBuckets  = []float64{0.00001, 0.000025, 0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.05}
)

func newMetrics(reg prometheus.Registerer) *metrics {
	m := &metrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "flowgate_requests_total", Help: "Chat completion requests by model alias and outcome.",
		}, []string{"model", "outcome"}),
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
		inflight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "flowgate_inflight", Help: "Requests the edge is serving now.",
		}),
	}
	reg.MustRegister(m.requests, m.duration, m.ttft, m.upstreamTTFT, m.overhead, m.chunkForward, m.inflight)
	return m
}
