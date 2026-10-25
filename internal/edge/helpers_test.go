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
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/0xuntamed/flowgate/internal/admission"
	"github.com/0xuntamed/flowgate/internal/mockbackend"
	"github.com/0xuntamed/flowgate/internal/record"
	"github.com/0xuntamed/flowgate/internal/sched"
	"github.com/0xuntamed/flowgate/internal/tenant"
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
		StallTimeout: 5 * time.Second, UpstreamTimeout: time.Minute, LedgerHighWater: 0.8,
	}
}

// The test directory: team-a may use every alias; team-b only chat-small.
// chat-large has a price, chat-small has none.
var (
	keyA, _, hashA   = tenant.NewKey()
	keyB, _, hashB   = tenant.NewKey()
	revokedKey, _, _ = tenant.NewKey()
	teamA            = tenant.Tenant{ID: uuid.New(), Name: "team-a", Weight: 1, PriorityClass: tenant.PriorityNormal, Quota: tenant.DefaultQuota()}
	teamB            = tenant.Tenant{ID: uuid.New(), Name: "team-b", Weight: 1, PriorityClass: tenant.PriorityNormal, Quota: tenant.DefaultQuota(),
		AllowedModels: []string{"chat-small"}}
	priceLarge = tenant.Price{Alias: "chat-large", InputPicoUSD: 500_000, OutputPicoUSD: 1_500_000,
		EffectiveFrom: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
)

func testDirectory(tenants ...tenant.Tenant) *tenant.Directory {
	if tenants == nil {
		tenants = []tenant.Tenant{teamA, teamB}
	}
	revoked := time.Now()
	return tenant.NewDirectory(
		tenants,
		[]tenant.Key{
			{TenantID: teamA.ID, Hash: hashA},
			{TenantID: teamB.ID, Hash: hashB},
			{TenantID: teamA.ID, Hash: tenant.HashKey(revokedKey), RevokedAt: &revoked},
		},
		[]tenant.Alias{
			{Name: "chat-large", BackendModel: "model-v1", CharsPerTokenMilli: 4000},
			{Name: "chat-small", BackendModel: "model-v1", CharsPerTokenMilli: 4000},
		},
		[]tenant.Price{priceLarge},
		time.Now(),
	)
}

// fakeLedger collects rows in memory.
type fakeLedger struct {
	mu   sync.Mutex
	rows []record.Row
	fill float64
}

func (f *fakeLedger) Enqueue(r record.Row) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rows = append(f.rows, r)
}

func (f *fakeLedger) Fill() float64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fill
}

func (f *fakeLedger) setFill(v float64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fill = v
}

func (f *fakeLedger) all() []record.Row {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]record.Row(nil), f.rows...)
}

type gateway struct {
	url    string
	h      *Handler
	adm    *admission.Loop
	reg    *prometheus.Registry
	logs   *syncBuffer
	ledger *fakeLedger
	dir    *tenant.Directory
}

// gatewaySetup is what options can change before the gateway starts.
type gatewaySetup struct {
	cfg   Config
	up    Upstream
	dir   *tenant.Directory
	sched admission.Settings
}

type gatewayOption func(*gatewaySetup)

func withConfig(f func(*Config)) gatewayOption {
	return func(s *gatewaySetup) { f(&s.cfg) }
}

func withBackendKey(key string) gatewayOption {
	return func(s *gatewaySetup) { s.up.APIKey = key }
}

// withTenants serves these tenants instead of team-a and team-b. A tenant
// with team-a's or team-b's ID gets keyA or keyB.
func withTenants(ts ...tenant.Tenant) gatewayOption {
	return func(s *gatewaySetup) { s.dir = testDirectory(ts...) }
}

func withDirectory(d *tenant.Directory) gatewayOption {
	return func(s *gatewaySetup) { s.dir = d }
}

func withSched(f func(*admission.Settings)) gatewayOption {
	return func(s *gatewaySetup) { f(&s.sched) }
}

func startGateway(t *testing.T, backendURL string, opts ...gatewayOption) *gateway {
	t.Helper()
	up, err := NewUpstream(backendURL, "")
	require.NoError(t, err)
	s := gatewaySetup{cfg: testConfig(), up: up, dir: testDirectory(), sched: admission.Settings{
		Policy: sched.DRR, QuantumTokens: 4096, AgingAfterMs: 10_000, PoolMaxInflight: 512, EventBuffer: 1024,
	}}
	for _, o := range opts {
		o(&s)
	}

	g := &gateway{reg: prometheus.NewRegistry(), logs: &syncBuffer{}, ledger: &fakeLedger{}, dir: s.dir}
	g.adm = admission.New(s.sched, g.reg)
	g.adm.Configure(s.dir)
	ctx, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	go g.adm.Run(ctx)
	g.h = New(s.cfg, s.up, func() *tenant.Directory { return g.dir }, g.adm, g.ledger, slog.New(slog.NewJSONHandler(g.logs, nil)), g.reg)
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

func withModel(body, model string) string {
	return strings.Replace(body, `"chat-large"`, `"`+model+`"`, 1)
}

// post sends body with team-a's key. Header pairs override that; an empty
// value removes a header.
func post(t *testing.T, ctx context.Context, url, body string, header ...string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url+"/v1/chat/completions", strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+keyA)
	for i := 0; i+1 < len(header); i += 2 {
		if header[i+1] == "" {
			req.Header.Del(header[i])
		} else {
			req.Header.Set(header[i], header[i+1])
		}
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

// get sends a GET with key (or none if key is "").
func get(t *testing.T, url, key string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	require.NoError(t, err)
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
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

// tokensOf returns the content of each chunk that carries content.
func tokensOf(data []string) []string {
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

// row waits for the ledger row of the request with this ID.
func (g *gateway) row(t *testing.T, id string) record.Row {
	t.Helper()
	var found record.Row
	require.Eventually(t, func() bool {
		for _, r := range g.ledger.all() {
			if r.RequestID.String() == id {
				found = r
				return true
			}
		}
		return false
	}, 2*time.Second, time.Millisecond, "no ledger row for %s", id)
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

// counter sums the series of name whose labels include want.
func (g *gateway) counter(t *testing.T, name string, want map[string]string) float64 {
	t.Helper()
	f := g.family(t, name)
	if f == nil {
		return 0
	}
	var sum float64
	for _, m := range f.GetMetric() {
		if hasLabels(m, want) {
			if m.GetCounter() != nil {
				sum += m.GetCounter().GetValue()
			} else {
				sum += m.GetGauge().GetValue()
			}
		}
	}
	return sum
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

// clockStep is the smallest step time.Now takes, measured over 50 ms. On
// Linux it is well under a microsecond; on Windows it is the system timer
// tick, 0.5 to 15.6 ms.
func clockStep() time.Duration {
	start := time.Now()
	last, step, steps := start, 50*time.Millisecond, 0
	for time.Since(start) < 50*time.Millisecond {
		n := time.Now()
		if !n.After(last) {
			continue
		}
		if steps++; steps > 1 { // the first step began mid-tick
			step = min(step, n.Sub(last))
		}
		last = n
	}
	return step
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
