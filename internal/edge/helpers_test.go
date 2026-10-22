package edge

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/0xuntamed/flowgate/internal/mockbackend"
)

// fastMock has no time to first token and a 1 µs gap between tokens.
func fastMock() mockbackend.Settings {
	return mockbackend.Settings{
		Seed: 1, Models: []string{"model-v1"},
		DecodeTPS: 1_000_000, MaxConcurrentDecodes: 64,
		KVCapacityTokens: 65536, KVOverridePermille: -1,
		CompletionMin: 5, CompletionMax: 5, CrashAfterTokens: 2,
	}
}

func startMock(t *testing.T, set mockbackend.Settings) (*mockbackend.Server, string) {
	t.Helper()
	require.NoError(t, set.Validate())
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	s := mockbackend.New(ctx, set, slog.New(slog.DiscardHandler))
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	return s, ts.URL
}

// fakeBackend serves h as the backend, for cases the mock cannot produce.
func fakeBackend(t *testing.T, h http.HandlerFunc) string {
	t.Helper()
	ts := httptest.NewServer(h)
	t.Cleanup(ts.Close)
	return ts.URL
}

func testConfig() Config {
	return Config{
		MaxBodyBytes: 4 << 20, MaxResponseBytes: 16 << 20, MaxEventBytes: 1 << 20,
		StallTimeout: 5 * time.Second, UpstreamTimeout: time.Minute,
	}
}

type gateway struct {
	url  string
	h    *Handler
	reg  *prometheus.Registry
	logs *syncBuffer
}

type gatewayOption func(cfg *Config, apiKey *string, aliases *[]string)

func startGateway(t *testing.T, backendURL string, opts ...gatewayOption) *gateway {
	t.Helper()
	cfg, apiKey, aliases := testConfig(), "", []string{"chat-large=model-v1"}
	for _, o := range opts {
		o(&cfg, &apiKey, &aliases)
	}
	static, err := NewStatic(backendURL, apiKey, aliases)
	require.NoError(t, err)

	g := &gateway{reg: prometheus.NewRegistry(), logs: &syncBuffer{}}
	g.h = New(cfg, static, slog.New(slog.NewJSONHandler(g.logs, nil)), g.reg)
	r := chi.NewRouter()
	g.h.Mount(r)
	ts := httptest.NewServer(r)
	t.Cleanup(ts.Close)
	g.url = ts.URL
	return g
}

// streamBody asks for 5 tokens, without usage.
const streamBody = `{"model":"chat-large","messages":[{"role":"user","content":"Say hello"}],"stream":true,"mock":{"completion_tokens":5}}`

func nonStream(body string) string {
	return strings.Replace(body, `"stream":true`, `"stream":false`, 1)
}

func withTokens(body, n string) string {
	return strings.Replace(body, `"completion_tokens":5`, `"completion_tokens":`+n, 1)
}

func post(t *testing.T, ctx context.Context, url, body string, header ...string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url+"/v1/chat/completions", strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	for i := 0; i+1 < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

// sseData reads SSE data payloads until the stream ends or breaks.
func sseData(r io.Reader) ([]string, error) {
	var data []string
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		if d, ok := strings.CutPrefix(sc.Text(), "data: "); ok {
			data = append(data, d)
		}
	}
	return data, sc.Err()
}

// tokens returns the content of each chunk that carries content.
func tokens(data []string) []string {
	var out []string
	for _, d := range data {
		if c := gjson.Get(d, "choices.0.delta.content"); c.Exists() && c.Str != "" {
			out = append(out, c.Str)
		}
	}
	return out
}

// isContent reports whether an SSE line carries a token.
func isContent(line string) bool {
	d, ok := strings.CutPrefix(strings.TrimSpace(line), "data: ")
	return ok && gjson.Get(d, "choices.0.delta.content").Str != ""
}

// firstToken blocks until the stream sends its first token.
func firstToken(t *testing.T, r io.Reader) *bufio.Reader {
	t.Helper()
	br := bufio.NewReader(r)
	for {
		line, err := br.ReadString('\n')
		require.NoError(t, err)
		if isContent(line) {
			return br
		}
	}
}

// logLine waits for the access log line of the request with this ID.
func (g *gateway) logLine(t *testing.T, id string) map[string]any {
	t.Helper()
	var found map[string]any
	require.Eventually(t, func() bool {
		for line := range strings.SplitSeq(g.logs.String(), "\n") {
			var m map[string]any
			if json.Unmarshal([]byte(line), &m) == nil && m["msg"] == "request" && m["request_id"] == id {
				found = m
				return true
			}
		}
		return false
	}, 2*time.Second, time.Millisecond, "no access log line for %s in:\n%s", id, g.logs.String())
	return found
}

func (g *gateway) family(t *testing.T, name string) *dto.MetricFamily {
	t.Helper()
	fams, err := g.reg.Gather()
	require.NoError(t, err)
	for _, f := range fams {
		if f.GetName() == name {
			return f
		}
	}
	return nil
}

// counter returns the value of the series of name whose labels include want.
func (g *gateway) counter(t *testing.T, name string, want map[string]string) float64 {
	t.Helper()
	f := g.family(t, name)
	if f == nil {
		return 0
	}
	for _, m := range f.GetMetric() {
		if hasLabels(m, want) {
			if m.GetCounter() != nil {
				return m.GetCounter().GetValue()
			}
			return m.GetGauge().GetValue()
		}
	}
	return 0
}

// histogram returns the observations of the series of name whose labels
// include want.
func (g *gateway) histogram(t *testing.T, name string, want map[string]string) *dto.Histogram {
	t.Helper()
	f := g.family(t, name)
	require.NotNil(t, f, "metric %s", name)
	for _, m := range f.GetMetric() {
		if hasLabels(m, want) {
			return m.GetHistogram()
		}
	}
	t.Fatalf("no %s series with labels %v", name, want)
	return nil
}

func hasLabels(m *dto.Metric, want map[string]string) bool {
	got := map[string]string{}
	for _, l := range m.GetLabel() {
		got[l.GetName()] = l.GetValue()
	}
	for k, v := range want {
		if got[k] != v {
			return false
		}
	}
	return true
}

// fractionAtMost is the share of observations at or below le (a bucket bound).
func fractionAtMost(h *dto.Histogram, le float64) float64 {
	for _, b := range h.GetBucket() {
		if b.GetUpperBound() >= le {
			return float64(b.GetCumulativeCount()) / float64(h.GetSampleCount())
		}
	}
	return 1
}

// recv waits up to 5 s for a value from ch.
func recv[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the backend")
		panic("unreachable")
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
