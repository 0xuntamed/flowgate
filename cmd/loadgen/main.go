// Command loadgen sends streaming chat requests from concurrent workers and
// reports what a client sees. See internal/loadgen.
//
//	loadgen -url http://localhost:8080 -model chat-large -concurrency 1000 -duration 60s \
//	        -scrape http://localhost:8080/metrics
//
// With -scrape it also reports the gateway's own per-request proxy overhead
// and chunk forward time, from its /metrics before and after the run.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"os/signal"
	"slices"
	"time"

	"github.com/0xuntamed/flowgate/internal/loadgen"
	"github.com/0xuntamed/flowgate/internal/platform/config"
)

const envPrefix = "LOADGEN_"

type options struct {
	URL              string        `env:"URL" default:"http://localhost:8080" usage:"base URL of the gateway or a backend"`
	Model            string        `env:"MODEL" default:"chat-large" usage:"model alias (or backend model when calling a backend)"`
	APIKey           string        `env:"API_KEY" usage:"tenant key for the gateway; empty when calling a backend directly"`
	Concurrency      int           `env:"CONCURRENCY" default:"10" usage:"concurrent workers, one request each at a time"`
	Duration         time.Duration `env:"DURATION" default:"10s" usage:"how long to start new requests"`
	CompletionTokens int           `env:"COMPLETION_TOKENS" default:"50" usage:"sets mock.completion_tokens and max_tokens; 0 sets neither"`
	PromptBytes      int           `env:"PROMPT_BYTES" default:"200" usage:"size of the user message"`
	Ramp             time.Duration `env:"RAMP" default:"2s" usage:"workers start evenly spread over this time"`
	Warmup           time.Duration `env:"WARMUP" default:"5s" usage:"requests that start before this are not recorded; the run lasts warmup + duration"`
	Scrape           string        `env:"SCRAPE" usage:"gateway /metrics URL, for its proxy overhead and chunk forward percentiles"`
	JSON             bool          `env:"JSON" usage:"print the result as JSON"`
}

func (o options) Validate() error {
	var p config.Problems
	if o.Concurrency < 1 {
		p.Add("concurrency must be at least 1")
	}
	if o.Duration <= 0 {
		p.Add("duration must be positive")
	}
	return p.Err()
}

var histograms = []string{"flowgate_proxy_overhead_seconds", "flowgate_chunk_forward_seconds"}

type report struct {
	Config  options                    `json:"config"`
	Result  loadgen.Result             `json:"result"`
	Gateway map[string]gatewayQuantile `json:"gateway,omitempty"`
}

type gatewayQuantile struct {
	Count uint64  `json:"count"`
	P50   float64 `json:"p50_ms"`
	P99   float64 `json:"p99_ms"`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Environ(), os.Stdout, os.Stderr))
}

func run(ctx context.Context, args, environ []string, stdout, stderr io.Writer) int {
	var opts options
	_, err := config.Load(envPrefix, args, environ, &opts)
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintf(stderr, "usage: loadgen [flags]\n\n%s", config.Usage(envPrefix, &opts))
		return 0
	}
	if err != nil {
		fmt.Fprintf(stderr, "loadgen: bad configuration:\n%v\n", err)
		return 2
	}

	client := loadgen.NewClient(opts.Concurrency)
	var before map[string]loadgen.Histogram
	if opts.Scrape != "" {
		if before, err = loadgen.Scrape(ctx, client, opts.Scrape, histograms...); err != nil {
			fmt.Fprintln(stderr, "loadgen:", err)
			return 1
		}
	}

	rep := report{Config: opts}
	rep.Result = loadgen.Run(ctx, loadgen.Config{
		URL: opts.URL, Model: opts.Model, APIKey: opts.APIKey, Concurrency: opts.Concurrency, Duration: opts.Duration,
		CompletionTokens: opts.CompletionTokens, PromptBytes: opts.PromptBytes,
		Ramp: opts.Ramp, Warmup: opts.Warmup,
	}, client)

	if opts.Scrape != "" {
		after, err := loadgen.Scrape(context.Background(), client, opts.Scrape, histograms...)
		if err != nil {
			fmt.Fprintln(stderr, "loadgen:", err)
			return 1
		}
		rep.Gateway = map[string]gatewayQuantile{}
		for _, name := range histograms {
			d := after[name].Sub(before[name])
			rep.Gateway[name] = gatewayQuantile{Count: d.Count, P50: d.Quantile(0.5) * 1000, P99: d.Quantile(0.99) * 1000}
		}
	}

	if opts.JSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(rep)
	} else {
		printText(stdout, rep)
	}
	return 0
}

func printText(w io.Writer, rep report) {
	r, o := rep.Result, rep.Config
	fmt.Fprintf(w, "loadgen: %d workers for %s against %s (model %s, %d completion tokens)\n",
		o.Concurrency, o.Duration, o.URL, o.Model, o.CompletionTokens)
	fmt.Fprintf(w, "requests %d in %.1fs (%.1f/s), errors %d\n", r.Requests, r.Seconds, float64(r.Requests)/r.Seconds, sum(r.Errors))
	for _, k := range slices.Sorted(maps.Keys(r.Errors)) {
		fmt.Fprintf(w, "  %-20s %d   e.g. %s\n", k, r.Errors[k], r.Examples[k])
	}
	fmt.Fprintf(w, "\n%-28s %10s %10s %10s %10s %10s\n", "client-side (ms)", "count", "p50", "p90", "p99", "max")
	for _, row := range []struct {
		name string
		s    loadgen.Summary
	}{{"time to first token", r.TTFT}, {"gap between tokens", r.Gap}, {"total", r.Total}} {
		fmt.Fprintf(w, "%-28s %10d %10.2f %10.2f %10.2f %10.2f\n", row.name, row.s.Count, row.s.P50, row.s.P90, row.s.P99, row.s.Max)
	}
	if len(rep.Gateway) > 0 {
		fmt.Fprintf(w, "\n%-28s %10s %10s %10s\n", "gateway-side (ms)", "count", "p50", "p99")
		for _, name := range histograms {
			q := rep.Gateway[name]
			fmt.Fprintf(w, "%-28s %10d %10.3f %10.3f\n", name, q.Count, q.P50, q.P99)
		}
	}
}

func sum(m map[string]int) int {
	n := 0
	for _, v := range m {
		n += v
	}
	return n
}
