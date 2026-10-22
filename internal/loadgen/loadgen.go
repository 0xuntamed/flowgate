// Package loadgen sends streaming chat requests from N concurrent workers and
// measures what a client sees: time to first token, the gaps between tokens
// and the total time.
//
// This is the minimal version that Phase 1 needs to measure proxy overhead.
// Phase 6 adds tenant profiles, open-loop rates and the demo scenarios.
package loadgen

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/tidwall/gjson"
)

// Config describes one run.
type Config struct {
	URL              string        // base URL; requests go to URL/v1/chat/completions
	Model            string        //
	Concurrency      int           // workers; each sends one request at a time
	Duration         time.Duration // no new requests start after this; open ones finish
	CompletionTokens int           // sets mock.completion_tokens and max_tokens; 0 sets neither
	PromptBytes      int           // size of the user message
}

// Summary is a set of durations in milliseconds.
type Summary struct {
	Count int     `json:"count"`
	P50   float64 `json:"p50_ms"`
	P90   float64 `json:"p90_ms"`
	P99   float64 `json:"p99_ms"`
	Max   float64 `json:"max_ms"`
}

// Result is what a run measured.
type Result struct {
	Requests int            `json:"requests"`
	Errors   map[string]int `json:"errors,omitempty"`
	Seconds  float64        `json:"seconds"`
	TTFT     Summary        `json:"ttft"`
	Gap      Summary        `json:"gap"`
	Total    Summary        `json:"total"`
}

// Run sends requests until cfg.Duration has passed or ctx ends, then waits
// for the open requests. Every sample is kept, so memory grows with the run.
func Run(ctx context.Context, cfg Config, client *http.Client) Result {
	url := strings.TrimRight(cfg.URL, "/") + "/v1/chat/completions"
	body := requestBody(cfg)
	start := time.Now()
	deadline := start.Add(cfg.Duration)

	results := make([]samples, cfg.Concurrency)
	var wg sync.WaitGroup
	for i := range results {
		wg.Go(func() {
			s := &results[i]
			for time.Now().Before(deadline) && ctx.Err() == nil {
				s.requests++
				if err := s.one(ctx, client, url, body); err != nil {
					s.fail(err)
				}
			}
		})
	}
	wg.Wait()

	var all samples
	for _, s := range results {
		all.requests += s.requests
		all.ttft = append(all.ttft, s.ttft...)
		all.gaps = append(all.gaps, s.gaps...)
		all.totals = append(all.totals, s.totals...)
		for k, n := range s.errors {
			if all.errors == nil {
				all.errors = map[string]int{}
			}
			all.errors[k] += n
		}
	}
	return Result{
		Requests: all.requests, Errors: all.errors, Seconds: time.Since(start).Seconds(),
		TTFT: Summarize(all.ttft), Gap: Summarize(all.gaps), Total: Summarize(all.totals),
	}
}

// Summarize returns nearest-rank percentiles.
func Summarize(ds []time.Duration) Summary {
	if len(ds) == 0 {
		return Summary{}
	}
	s := slices.Clone(ds)
	slices.Sort(s)
	at := func(p float64) float64 {
		i := max(int(math.Ceil(p*float64(len(s))))-1, 0)
		return float64(s[i].Microseconds()) / 1000
	}
	return Summary{Count: len(s), P50: at(0.50), P90: at(0.90), P99: at(0.99), Max: at(1)}
}

// NewClient returns a client that keeps one connection per worker open.
func NewClient(concurrency int) *http.Client {
	return &http.Client{Transport: &http.Transport{
		MaxIdleConns:        concurrency,
		MaxIdleConnsPerHost: concurrency,
		DisableCompression:  true,
		IdleConnTimeout:     90 * time.Second,
	}}
}

func requestBody(cfg Config) []byte {
	prompt := "hello"
	if cfg.PromptBytes > 0 {
		prompt = strings.Repeat("lorem ", cfg.PromptBytes/6+1)[:cfg.PromptBytes]
	}
	m := map[string]any{
		"model":    cfg.Model,
		"stream":   true,
		"messages": []any{map[string]any{"role": "user", "content": prompt}},
	}
	if cfg.CompletionTokens > 0 {
		m["mock"] = map[string]any{"completion_tokens": cfg.CompletionTokens}
		m["max_tokens"] = cfg.CompletionTokens
	}
	b, _ := json.Marshal(m)
	return b
}

type samples struct {
	requests           int
	ttft, gaps, totals []time.Duration
	errors             map[string]int
}

var (
	errIncomplete  = errors.New("incomplete_stream")
	errStreamError = errors.New("stream_error")
)

type statusError int

func (e statusError) Error() string { return fmt.Sprintf("status_%d", int(e)) }

func (s *samples) fail(err error) {
	if s.errors == nil {
		s.errors = map[string]int{}
	}
	kind := "transport"
	var status statusError
	switch {
	case errors.As(err, &status), errors.Is(err, errIncomplete), errors.Is(err, errStreamError):
		kind = err.Error()
	case errors.Is(err, context.Canceled):
		kind = "cancelled"
	}
	s.errors[kind]++
}

// one sends one streaming request and records its timings.
func (s *samples) one(ctx context.Context, client *http.Client, url string, body []byte) error {
	began := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, resp.Body)
		return statusError(resp.StatusCode)
	}

	br := bufio.NewReaderSize(resp.Body, 64<<10)
	var last time.Time
	var ttft time.Duration
	var gaps []time.Duration
	for {
		line, err := br.ReadSlice('\n')
		if err != nil {
			if errors.Is(err, io.EOF) {
				return errIncomplete
			}
			return err
		}
		data, ok := bytes.CutPrefix(bytes.TrimRight(line, "\r\n"), []byte("data: "))
		if !ok {
			continue
		}
		if bytes.Equal(data, []byte("[DONE]")) {
			break
		}
		if gjson.GetBytes(data, "error").Exists() {
			return errStreamError
		}
		if gjson.GetBytes(data, "choices.0.delta.content").Str == "" {
			continue
		}
		now := time.Now()
		if last.IsZero() {
			ttft = now.Sub(began)
		} else {
			gaps = append(gaps, now.Sub(last))
		}
		last = now
	}
	if last.IsZero() {
		return errIncomplete
	}
	s.ttft = append(s.ttft, ttft)
	s.gaps = append(s.gaps, gaps...)
	s.totals = append(s.totals, time.Since(began))
	return nil
}
