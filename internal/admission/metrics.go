package admission

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type metrics struct {
	queueWait       prometheus.Histogram
	shed            *prometheus.CounterVec
	quotaRejections *prometheus.CounterVec
	settled         *prometheus.CounterVec
}

func newMetrics(l *Loop, reg prometheus.Registerer) *metrics {
	m := &metrics{
		queueWait: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "flowgate_queue_wait_seconds", Help: "Time a dispatched request waited in its queue.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60},
		}),
		shed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "flowgate_shed_total", Help: "Queued requests dropped, by reason (FR-SCH-05).",
		}, []string{"reason"}),
		quotaRejections: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "flowgate_quota_rejections_total", Help: "Requests refused with 429 for the tenant's quota, by reason code.",
		}, []string{"tenant", "code"}),
		settled: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "flowgate_settled_tokens_total", Help: "Tokens settled for finished requests; per tenant, equal to the ledger's tokens (INV-8).",
		}, []string{"tenant"}),
	}
	reg.MustRegister(m.queueWait, m.shed, m.quotaRejections, m.settled, gauges{l},
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "flowgate_admission_backlog", Help: "Events waiting for the admission loop.",
		}, func() float64 { return float64(len(l.events)) }))
	return m
}

var (
	queueDepthDesc = prometheus.NewDesc("flowgate_queue_depth", "Requests waiting in the tenant's queues.", []string{"tenant"}, nil)
	bucketDesc     = prometheus.NewDesc("flowgate_bucket_level",
		"Tokens in the tenant's bucket, negative in debt; tenants with no rate limit are left out.", []string{"tenant"}, nil)
	inflightDesc = prometheus.NewDesc("flowgate_inflight", "Requests running on the pool's backends.", []string{"pool"}, nil)
)

// sample is one gauge value, read inside the loop.
type sample struct {
	desc  *prometheus.Desc
	value float64
	label string
}

// samples reads the gauges. It runs on the loop goroutine, at scrape time,
// so the gauges cost nothing per event.
func (l *Loop) samples() []sample {
	var out []sample
	for _, t := range l.s.Tenants() {
		name := l.s.Name(t)
		out = append(out, sample{queueDepthDesc, float64(l.s.Queued(t)), name})
		if level, limited := l.s.BucketLevel(t); limited {
			out = append(out, sample{bucketDesc, float64(level), name})
		}
	}
	for _, p := range l.s.Pools() {
		out = append(out, sample{inflightDesc, float64(l.s.PoolRunning(p)), string(p)})
	}
	return out
}

// gauges asks the loop for its gauges when Prometheus scrapes.
type gauges struct{ l *Loop }

func (g gauges) Describe(ch chan<- *prometheus.Desc) {
	ch <- queueDepthDesc
	ch <- bucketDesc
	ch <- inflightDesc
}

func (g gauges) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	reply := make(chan []sample, 1)
	if g.l.send(ctx, msg{snap: reply}) != nil {
		return
	}
	select {
	case ss := <-reply:
		for _, s := range ss {
			ch <- prometheus.MustNewConstMetric(s.desc, prometheus.GaugeValue, s.value, s.label)
		}
	case <-ctx.Done():
	case <-g.l.stopped:
	}
}
