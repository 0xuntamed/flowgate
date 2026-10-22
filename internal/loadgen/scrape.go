package loadgen

import (
	"context"
	"fmt"
	"math"
	"net/http"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

// Histogram is one scraped Prometheus histogram, summed over its series.
type Histogram struct {
	Bounds []float64 // upper bounds of the finite buckets, ascending
	Counts []uint64  // cumulative count per bound
	Count  uint64    // all observations, +Inf included
}

// Scrape reads the named histograms from a /metrics endpoint. A histogram
// that is absent comes back empty.
func Scrape(ctx context.Context, client *http.Client, url string, names ...string) (map[string]Histogram, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("scrape %s: status %d", url, resp.StatusCode)
	}
	parser := expfmt.NewTextParser(model.UTF8Validation)
	fams, err := parser.TextToMetricFamilies(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("scrape %s: %w", url, err)
	}

	out := map[string]Histogram{}
	for _, name := range names {
		var h Histogram
		if f, ok := fams[name]; ok {
			for _, m := range f.GetMetric() {
				mh := m.GetHistogram()
				if h.Bounds == nil {
					for _, b := range mh.GetBucket() {
						if !math.IsInf(b.GetUpperBound(), 1) {
							h.Bounds = append(h.Bounds, b.GetUpperBound())
						}
					}
					h.Counts = make([]uint64, len(h.Bounds))
				}
				for i, b := range mh.GetBucket() {
					if i < len(h.Counts) {
						h.Counts[i] += b.GetCumulativeCount()
					}
				}
				h.Count += mh.GetSampleCount()
			}
		}
		out[name] = h
	}
	return out, nil
}

// Sub returns the observations made after before was scraped.
func (h Histogram) Sub(before Histogram) Histogram {
	d := Histogram{Bounds: h.Bounds, Counts: make([]uint64, len(h.Counts)), Count: h.Count - before.Count}
	for i := range h.Counts {
		d.Counts[i] = h.Counts[i]
		if i < len(before.Counts) {
			d.Counts[i] -= before.Counts[i]
		}
	}
	return d
}

// Quantile estimates the q-quantile in seconds the way Prometheus's
// histogram_quantile does: linear within the bucket. A rank beyond the last
// finite bucket returns that bucket's bound.
func (h Histogram) Quantile(q float64) float64 {
	if h.Count == 0 || len(h.Bounds) == 0 {
		return math.NaN()
	}
	rank := q * float64(h.Count)
	lower, below := 0.0, uint64(0)
	for i, upper := range h.Bounds {
		if float64(h.Counts[i]) >= rank {
			inBucket := h.Counts[i] - below
			if inBucket == 0 {
				return upper
			}
			return lower + (upper-lower)*(rank-float64(below))/float64(inBucket)
		}
		lower, below = upper, h.Counts[i]
	}
	return h.Bounds[len(h.Bounds)-1]
}
