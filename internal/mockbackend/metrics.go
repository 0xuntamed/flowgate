package mockbackend

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type metrics struct {
	reg       *prometheus.Registry
	cancelled prometheus.Counter
	slow      prometheus.Counter
	faults    *prometheus.CounterVec
}

func newMetrics(s *Server) *metrics {
	m := &metrics{
		reg: prometheus.NewRegistry(),
		cancelled: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "mock_cancelled_total", Help: "Requests whose client left before the end.",
		}),
		slow: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "mock_slow_client_total", Help: "Streams dropped because the client read too slowly.",
		}),
		faults: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "mock_faults_total", Help: "Injected faults by kind.",
		}, []string{"kind"}),
	}
	m.reg.MustRegister(m.cancelled, m.slow, m.faults, vllmCollector{s: s, descs: vllmDescs()},
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "mock_active_streams", Help: "Chat requests open right now.",
		}, func() float64 { return float64(s.ActiveStreams()) }),
	)
	return m
}

func (m *metrics) handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{})
}

// vllmCollector reports the engine state under vLLM's metric names, so the
// gateway scrapes the mock exactly like a real vLLM backend (FR-HLT-02). The
// model_name label follows the current settings.
type vllmCollector struct {
	s     *Server
	descs [3]*prometheus.Desc
}

func vllmDescs() [3]*prometheus.Desc {
	labels := []string{"model_name"}
	return [3]*prometheus.Desc{
		prometheus.NewDesc("vllm:num_requests_running", "Requests decoding now.", labels, nil),
		prometheus.NewDesc("vllm:num_requests_waiting", "Requests waiting for a decode slot.", labels, nil),
		prometheus.NewDesc("vllm:kv_cache_usage_perc", "KV-cache use, 0 to 1.", labels, nil),
	}
}

func (c vllmCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range c.descs {
		ch <- d
	}
}

func (c vllmCollector) Collect(ch chan<- prometheus.Metric) {
	model := c.s.settings.Load().Models[0]
	d := c.s.driver
	ch <- prometheus.MustNewConstMetric(c.descs[0], prometheus.GaugeValue, float64(d.running.Load()), model)
	ch <- prometheus.MustNewConstMetric(c.descs[1], prometheus.GaugeValue, float64(d.waiting.Load()), model)
	ch <- prometheus.MustNewConstMetric(c.descs[2], prometheus.GaugeValue, float64(d.kvPermille.Load())/1000, model)
}
