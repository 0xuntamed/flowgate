package admission

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/0xuntamed/flowgate/internal/sched"
	"github.com/0xuntamed/flowgate/internal/tenant"
)

func ptr[T any](v T) *T { return &v }

var settings = Settings{Policy: sched.DRR, QuantumTokens: 4096, AgingAfterMs: 10_000, PoolMaxInflight: 1, EventBuffer: 64}

// team returns a tenant with the default quota, changed by edits.
func team(name string, edits ...func(*tenant.QuotaPolicy)) tenant.Tenant {
	q := tenant.DefaultQuota()
	for _, e := range edits {
		e(&q)
	}
	return tenant.Tenant{ID: uuid.New(), Name: name, Weight: 1, PriorityClass: tenant.PriorityNormal, Quota: q}
}

func dirOf(ts ...tenant.Tenant) *tenant.Directory {
	return tenant.NewDirectory(ts, nil, nil, nil, time.Now())
}

type harness struct {
	*Loop
	reg  *prometheus.Registry
	stop context.CancelFunc
}

// start runs a loop configured with ts.
func start(t *testing.T, st Settings, ts ...tenant.Tenant) harness {
	t.Helper()
	h := newHarness(st, ts...)
	h.run(t)
	return h
}

// newHarness makes a loop but does not run it.
func newHarness(st Settings, ts ...tenant.Tenant) harness {
	reg := prometheus.NewRegistry()
	l := New(st, reg)
	l.Configure(dirOf(ts...))
	return harness{Loop: l, reg: reg}
}

func (h *harness) run(t *testing.T) {
	ctx, stop := context.WithCancel(context.Background())
	h.stop = stop
	go h.Run(ctx)
	t.Cleanup(func() {
		stop()
		<-h.stopped
	})
}

// value returns the metric name's value for the series with labels.
func (h harness) value(t *testing.T, name string, labels map[string]string) (float64, bool) {
	t.Helper()
	families, err := h.reg.Gather()
	require.NoError(t, err)
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
	series:
		for _, m := range f.GetMetric() {
			got := map[string]string{}
			for _, lp := range m.GetLabel() {
				got[lp.GetName()] = lp.GetValue()
			}
			for k, v := range labels {
				if got[k] != v {
					continue series
				}
			}
			switch {
			case m.GetCounter() != nil:
				return m.GetCounter().GetValue(), true
			case m.GetGauge() != nil:
				return m.GetGauge().GetValue(), true
			case m.GetHistogram() != nil:
				return float64(m.GetHistogram().GetSampleCount()), true
			}
		}
	}
	return 0, false
}

func (h harness) metric(t *testing.T, name string, labels map[string]string) float64 {
	t.Helper()
	v, _ := h.value(t, name, labels)
	return v
}

// admitAsync admits r in the background.
func (h harness) admitAsync(ctx context.Context, r Request) <-chan result {
	out := make(chan result, 1)
	go func() {
		a, err := h.Admit(ctx, r)
		out <- result{a, err}
	}()
	return out
}

type result struct {
	act sched.Action
	err error
}

func wait(t *testing.T, ch <-chan result) result {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(5 * time.Second):
		t.Fatal("Admit did not return")
		return result{}
	}
}

// waiting reports that ch has nothing for d.
func waiting(ch <-chan result, d time.Duration) bool {
	select {
	case <-ch:
		return false
	case <-time.After(d):
		return true
	}
}

// T3-14: Admit returns at once when there is a free slot.
func TestAdmitDispatches(t *testing.T) {
	a := team("team-a")
	h := start(t, settings, a)
	act, err := h.Admit(t.Context(), Request{Tenant: a.ID, Tokens: 100})
	require.NoError(t, err)
	assert.Equal(t, sched.Dispatch, act.Kind)
	assert.Zero(t, act.QueueWaitMs)
	assert.Equal(t, float64(1), h.metric(t, "flowgate_inflight", map[string]string{"pool": "static"}))
	h.Done(act.ID, 80)
	require.Eventually(t, func() bool {
		return h.metric(t, "flowgate_inflight", map[string]string{"pool": "static"}) == 0
	}, time.Second, time.Millisecond)
	assert.Equal(t, float64(80), h.metric(t, "flowgate_settled_tokens_total", map[string]string{"tenant": "team-a"}))
	assert.Equal(t, float64(1), h.metric(t, "flowgate_queue_wait_seconds", nil), "one dispatch observed")
}

// T3-14: a request waits for a slot; Done frees the slot for it.
func TestDoneFreesTheSlotForTheNext(t *testing.T) {
	a := team("team-a")
	h := start(t, settings, a)
	first, err := h.Admit(t.Context(), Request{Tenant: a.ID, Tokens: 100})
	require.NoError(t, err)

	second := h.admitAsync(t.Context(), Request{Tenant: a.ID, Tokens: 100})
	require.True(t, waiting(second, 50*time.Millisecond), "no slot: it waits")
	assert.Equal(t, float64(1), h.metric(t, "flowgate_queue_depth", map[string]string{"tenant": "team-a"}))

	h.Done(first.ID, 100)
	r := wait(t, second)
	require.NoError(t, r.err)
	assert.Equal(t, sched.Dispatch, r.act.Kind)
	assert.GreaterOrEqual(t, r.act.QueueWaitMs, int64(45), "the real wait")
	assert.Equal(t, float64(0), h.metric(t, "flowgate_queue_depth", map[string]string{"tenant": "team-a"}))
}

// T3-14: a client that leaves while queued is cancelled and refunded; it
// never runs.
func TestCancelWhileQueued(t *testing.T) {
	a := team("team-a", func(q *tenant.QuotaPolicy) { q.TokensPerMinute, q.BurstTokens = ptr(int64(1)), ptr(int64(1000)) })
	h := start(t, settings, a)
	level := func() float64 { return h.metric(t, "flowgate_bucket_level", map[string]string{"tenant": "team-a"}) }
	first, err := h.Admit(t.Context(), Request{Tenant: a.ID, Tokens: 300})
	require.NoError(t, err)
	assert.Equal(t, float64(700), level())

	ctx, leave := context.WithCancel(t.Context())
	second := h.admitAsync(ctx, Request{Tenant: a.ID, Tokens: 300})
	require.Eventually(t, func() bool { return level() == 400 }, time.Second, time.Millisecond, "queued with its reservation")
	leave()
	r := wait(t, second)
	assert.ErrorIs(t, r.err, context.Canceled)
	require.Eventually(t, func() bool { return level() == 700 }, time.Second, time.Millisecond, "the reservation is back")
	assert.Equal(t, float64(0), h.metric(t, "flowgate_queue_depth", map[string]string{"tenant": "team-a"}))

	h.Done(first.ID, 300)
	third, err := h.Admit(t.Context(), Request{Tenant: a.ID, Tokens: 100})
	require.NoError(t, err)
	assert.Equal(t, sched.Dispatch, third.Kind, "the slot went to the next request, not the cancelled one")
	assert.Equal(t, float64(300), h.metric(t, "flowgate_settled_tokens_total", map[string]string{"tenant": "team-a"}))
}

// T3-14: the timer sheds a queued request when its queue timeout passes,
// with no other event to wake the loop.
func TestTimerShedsOnTime(t *testing.T) {
	a := team("team-a", func(q *tenant.QuotaPolicy) { q.QueueTimeoutMS = 100 })
	h := start(t, settings, a)
	_, err := h.Admit(t.Context(), Request{Tenant: a.ID, Tokens: 1})
	require.NoError(t, err)

	began := time.Now()
	r := wait(t, h.admitAsync(t.Context(), Request{Tenant: a.ID, Tokens: 1}))
	took := time.Since(began)
	require.NoError(t, r.err)
	assert.Equal(t, sched.Shed, r.act.Kind)
	assert.Equal(t, sched.CodeQueueTimeout, r.act.Code)
	assert.Equal(t, 503, r.act.Status)
	assert.GreaterOrEqual(t, r.act.QueueWaitMs, int64(100))
	assert.GreaterOrEqual(t, took, 99*time.Millisecond)
	assert.Less(t, took, 300*time.Millisecond, "shed on time")
	t.Logf("shed after %v", took.Round(time.Millisecond))
	assert.Equal(t, float64(1), h.metric(t, "flowgate_shed_total", map[string]string{"reason": "queue_timeout"}))
}

// Quota rejections reach the caller and the metrics.
func TestRejections(t *testing.T) {
	a := team("team-a", func(q *tenant.QuotaPolicy) {
		q.TokensPerMinute, q.BurstTokens, q.MaxQueueDepth = ptr(int64(6_000)), ptr(int64(10_000)), 1
	})
	h := start(t, settings, a)

	act, err := h.Admit(t.Context(), Request{Tenant: a.ID, Tokens: 10_500})
	require.NoError(t, err)
	assert.Equal(t, sched.Action{Kind: sched.Reject, ID: act.ID, At: act.At, Status: 429, Code: sched.CodeTooLarge, Permanent: true}, act)

	first, err := h.Admit(t.Context(), Request{Tenant: a.ID, Tokens: 2_000})
	require.NoError(t, err)
	require.Equal(t, sched.Dispatch, first.Kind)
	queued := h.admitAsync(t.Context(), Request{Tenant: a.ID, Tokens: 2_000})
	require.True(t, waiting(queued, 20*time.Millisecond))
	act, err = h.Admit(t.Context(), Request{Tenant: a.ID, Tokens: 2_000})
	require.NoError(t, err)
	assert.Equal(t, [2]any{503, sched.CodeQueueFull}, [2]any{act.Status, act.Code}, "the one queue slot is taken")

	act, err = h.Admit(t.Context(), Request{Tenant: a.ID, Tokens: 9_000})
	require.NoError(t, err)
	assert.Equal(t, [2]any{429, sched.CodeRateLimit}, [2]any{act.Status, act.Code})
	assert.Positive(t, act.RetryAfterMs)

	labels := func(code string) map[string]string { return map[string]string{"tenant": "team-a", "code": code} }
	assert.Equal(t, float64(1), h.metric(t, "flowgate_quota_rejections_total", labels(sched.CodeTooLarge)))
	assert.Equal(t, float64(1), h.metric(t, "flowgate_quota_rejections_total", labels(sched.CodeRateLimit)))
	_, found := h.value(t, "flowgate_quota_rejections_total", labels(sched.CodeQueueFull))
	assert.False(t, found, "queue_full is capacity, not quota (FR-QUO-07)")
	h.Done(first.ID, 2_000)
	assert.Equal(t, sched.Dispatch, wait(t, queued).act.Kind)
}

// FR-QUO-05: a quota change applies to the next request.
func TestConfigure(t *testing.T) {
	a := team("team-a")
	h := start(t, Settings{Policy: sched.DRR, QuantumTokens: 4096, PoolMaxInflight: 8, EventBuffer: 8}, a)
	act, err := h.Admit(t.Context(), Request{Tenant: a.ID, Tokens: 5_000})
	require.NoError(t, err)
	assert.Equal(t, sched.Dispatch, act.Kind, "unlimited by default")

	limited := a
	limited.Quota.TokensPerMinute, limited.Quota.BurstTokens = ptr(int64(60)), ptr(int64(1_000))
	h.Configure(dirOf(limited))
	act, err = h.Admit(t.Context(), Request{Tenant: a.ID, Tokens: 5_000})
	require.NoError(t, err)
	assert.Equal(t, sched.CodeTooLarge, act.Code)
	assert.Equal(t, float64(1_000), h.metric(t, "flowgate_bucket_level", map[string]string{"tenant": "team-a"}), "a new bucket starts full")
}

// An unchanged directory sends nothing to the loop.
func TestConfigureSkipsUnchangedDirectories(t *testing.T) {
	a := team("team-a")
	h := newHarness(settings, a)
	require.Len(t, h.events, 1)
	h.Configure(dirOf(a))
	h.Configure(tenant.NewDirectory([]tenant.Tenant{a}, nil, nil, nil, time.Now().Add(time.Hour)))
	assert.Len(t, h.events, 1, "same tenants and quotas: no new Configure")
	b := a
	b.Weight = 3
	h.Configure(dirOf(b))
	assert.Len(t, h.events, 2)
}

// FR-QUO-04: the daily cap starts from the ledger's usage today.
func TestSeedDaily(t *testing.T) {
	a := team("team-a", func(q *tenant.QuotaPolicy) { q.DailyTokenCap = ptr(int64(1_000)) })
	h := start(t, Settings{Policy: sched.DRR, QuantumTokens: 4096, PoolMaxInflight: 8, EventBuffer: 8}, a)
	h.SeedDaily(map[uuid.UUID]int64{a.ID: 900})
	act, err := h.Admit(t.Context(), Request{Tenant: a.ID, Tokens: 200})
	require.NoError(t, err)
	assert.Equal(t, sched.CodeDailyQuota, act.Code)
	assert.Positive(t, act.RetryAfterMs)
	assert.LessOrEqual(t, act.RetryAfterMs, int64(24*time.Hour/time.Millisecond), "until UTC midnight")
	act, err = h.Admit(t.Context(), Request{Tenant: a.ID, Tokens: 100})
	require.NoError(t, err)
	assert.Equal(t, sched.Dispatch, act.Kind)
}

// Done counts settled tokens once, and only for dispatched requests.
func TestSettledTokens(t *testing.T) {
	a := team("team-a")
	h := start(t, Settings{Policy: sched.DRR, QuantumTokens: 4096, PoolMaxInflight: 8, EventBuffer: 8}, a)
	act, err := h.Admit(t.Context(), Request{Tenant: a.ID, Tokens: 100})
	require.NoError(t, err)
	h.Done(act.ID, 42)
	h.Done(act.ID, 42)
	h.Done(999, 7)
	require.Eventually(t, func() bool {
		return h.metric(t, "flowgate_settled_tokens_total", map[string]string{"tenant": "team-a"}) == 42
	}, time.Second, time.Millisecond)
	_, err = h.Admit(t.Context(), Request{Tenant: a.ID, Tokens: 1}) // a full round trip after the Dones
	require.NoError(t, err)
	assert.Equal(t, float64(42), h.metric(t, "flowgate_settled_tokens_total", map[string]string{"tenant": "team-a"}))
}

// T3-14 and NFR-09: the event channel is bounded. When it is full, Admit
// waits, and gives up when its context ends.
func TestChannelIsBounded(t *testing.T) {
	a := team("team-a")
	h := newHarness(Settings{Policy: sched.DRR, QuantumTokens: 4096, PoolMaxInflight: 8, EventBuffer: 2}, a)
	queued := h.admitAsync(t.Context(), Request{Tenant: a.ID, Tokens: 1}) // the Configure and this Submit fill it
	require.Eventually(t, func() bool { return len(h.events) == 2 }, time.Second, time.Millisecond)
	assert.Equal(t, float64(2), h.metric(t, "flowgate_admission_backlog", nil))

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, err := h.Admit(ctx, Request{Tenant: a.ID, Tokens: 1})
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Len(t, h.events, 2, "nothing was added")

	h.run(t)
	assert.Equal(t, sched.Dispatch, wait(t, queued).act.Kind, "the loop drains the channel")
}

// After the loop stops, nothing waits on it.
func TestStopped(t *testing.T) {
	a := team("team-a")
	h := start(t, settings, a)
	act, err := h.Admit(t.Context(), Request{Tenant: a.ID, Tokens: 1})
	require.NoError(t, err)
	queued := h.admitAsync(t.Context(), Request{Tenant: a.ID, Tokens: 1})
	require.True(t, waiting(queued, 20*time.Millisecond))

	h.stop()
	assert.ErrorIs(t, wait(t, queued).err, ErrStopped)
	<-h.stopped
	_, err = h.Admit(t.Context(), Request{Tenant: a.ID, Tokens: 1})
	assert.ErrorIs(t, err, ErrStopped)
	h.Done(act.ID, 1) // returns
	h.Configure(dirOf())
	_, found := h.value(t, "flowgate_inflight", nil)
	assert.False(t, found, "a stopped loop reports no gauges")
}

// The directory maps to the scheduler's settings.
func TestTenantConfig(t *testing.T) {
	a := team("team-a", func(q *tenant.QuotaPolicy) {
		q.TokensPerMinute, q.BurstTokens, q.DailyTokenCap, q.MaxConcurrent = ptr(int64(6_000)), ptr(int64(10_000)), ptr(int64(50_000)), ptr(4)
		q.MaxQueueDepth, q.QueueTimeoutMS = 7, 5_000
	})
	a.Weight, a.PriorityClass = 3, tenant.PriorityHigh
	b := team("team-b")
	b.PriorityClass = tenant.PriorityLow
	cfg := settings.schedConfig(dirOf(a, b))

	byName := map[string]sched.TenantConfig{}
	for _, tc := range cfg.Tenants {
		byName[tc.Name] = tc
	}
	got := byName["team-a"]
	assert.Equal(t, sched.TenantConfig{ID: TenantID(a.ID), Name: "team-a", Weight: 3, Class: sched.High,
		Quota: got.Quota, DailyCap: 50_000, MaxConcurrent: 4, MaxQueueDepth: 7, QueueTimeoutMs: 5_000}, got)
	assert.Equal(t, [2]int64{6_000, 10_000}, [2]int64{got.Quota.TokensPerMinute, got.Quota.BurstTokens})
	assert.Equal(t, sched.Low, byName["team-b"].Class)
	assert.True(t, byName["team-b"].Quota.Unlimited())
	assert.Zero(t, byName["team-b"].MaxConcurrent, "unlimited")
	assert.Equal(t, sched.Normal, cfg.Default.Class)
	assert.Equal(t, 1000, cfg.Default.MaxQueueDepth)
	assert.Equal(t, []sched.PoolConfig{{ID: Pool, MaxInflight: 1}}, cfg.Pools)
}
