package sched

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/0xuntamed/flowgate/internal/limiter"
)

// T3-05: admission checks quota before capacity (FR-QUO-07): too large,
// daily cap, bucket, then queue depth. A rejection takes back whatever the
// earlier checks reserved.
func TestAdmissionOrder(t *testing.T) {
	a := limited(open(ta), 6_000, 10_000) // 0.1 token per ms
	a.MaxQueueDepth = 2
	b := open(tb)
	b.DailyCap = 1_000
	s := New(config(1, a, b), 0)

	r := only(t, s.Step(0, submit(1, ta, 10_001)))
	assert.Equal(t, Action{Kind: Reject, ID: 1, At: 0, Status: 429, Code: CodeTooLarge, Permanent: true}, r)

	assert.Equal(t, Dispatch, only(t, s.Step(0, submit(2, ta, 4_000))).Kind)
	assert.Empty(t, s.Step(0, submit(3, ta, 4_000)), "the pool is full, so it waits")
	assert.Empty(t, s.Step(0, submit(4, ta, 1_000)))
	assert.Equal(t, 2, s.Queued(ta))

	r = only(t, s.Step(0, submit(5, ta, 500)))
	assert.Equal(t, Action{Kind: Reject, ID: 5, At: 0, Status: 503, Code: CodeQueueFull, RetryAfterMs: 1000}, r)
	level, _ := s.BucketLevel(ta)
	assert.Equal(t, int64(1_000), level, "the queue-full request's reservation went back")

	r = only(t, s.Step(0, submit(6, ta, 2_000)))
	assert.Equal(t, Action{Kind: Reject, ID: 6, At: 0, Status: 429, Code: CodeRateLimit, RetryAfterMs: 10_000}, r,
		"(2,000 − 1,000) ÷ 0.1 = 10 s")

	r = only(t, s.Step(0, submit(7, tb, 1_001)))
	assert.Equal(t, CodeTooLarge, r.Code, "above the daily cap can never succeed either")
	assert.True(t, r.Permanent)
	assert.Empty(t, s.Step(0, submit(8, tb, 600)), "queued behind the busy pool")
	r = only(t, s.Step(0, submit(9, tb, 500)))
	assert.Equal(t, Action{Kind: Reject, ID: 9, At: 0, Status: 429, Code: CodeDailyQuota, RetryAfterMs: limiter.DayMs}, r)

	r = only(t, s.Step(0, Submit{ID: 10, Tenant: tb, Pool: "nowhere", Tokens: 1}))
	assert.Equal(t, Action{Kind: Reject, ID: 10, At: 0, Status: 503, Code: CodeNoBackend}, r)
}

// T3-06: concurrency limits queue requests; they never reject them
// (FR-QUO-03).
func TestMaxConcurrentQueues(t *testing.T) {
	a := open(ta)
	a.MaxConcurrent = 1
	s := New(config(10, a), 0)
	assert.Equal(t, []uint64{1}, ids(s.Step(0, submit(1, ta, 100)), Dispatch))
	assert.Empty(t, s.Step(0, submit(2, ta, 100)), "over max_concurrent: queued, not rejected")
	assert.Equal(t, 1, s.Running(ta))
	d := only(t, s.Step(250, Done{ID: 1, Actual: 50}))
	assert.Equal(t, Action{Kind: Dispatch, ID: 2, At: 250, QueueWaitMs: 250}, d)
}

func TestPoolLimit(t *testing.T) {
	s := New(config(2, open(ta), open(tb)), 0)
	var dispatched []uint64
	for id := uint64(1); id <= 3; id++ {
		dispatched = append(dispatched, ids(s.Step(0, submit(id, TenantID([]TenantID{ta, tb}[id%2]), 100)), Dispatch)...)
	}
	assert.Equal(t, []uint64{1, 2}, dispatched)
	assert.Equal(t, 2, s.PoolRunning(pool))
}

func TestQueueTimeoutSheds(t *testing.T) {
	a := limited(open(ta), 1, 1_000) // one token a minute: refill does not hide the refund
	a.QueueTimeoutMs = 1_000
	s := New(config(1, a), 0)
	s.Step(0, submit(1, ta, 100))
	s.Step(200, submit(2, ta, 300))
	next, ok := s.NextDeadline()
	require.True(t, ok)
	assert.Equal(t, int64(1_200), next, "200 + the 1 s timeout")

	assert.Empty(t, s.Step(1_199, Tick{}))
	sh := only(t, s.Step(1_200, Tick{}))
	assert.Equal(t, Action{Kind: Shed, ID: 2, At: 1_200, QueueWaitMs: 1_000, Status: 503, Code: CodeQueueTimeout, RetryAfterMs: 1000}, sh)
	level, _ := s.BucketLevel(ta)
	assert.Equal(t, int64(900), level, "the shed request's 300 tokens went back; the running one still holds 100")
	_, ok = s.NextDeadline()
	assert.False(t, ok, "nothing is queued")
}

func TestCancel(t *testing.T) {
	a := limited(open(ta), 1, 1_000)
	s := New(config(1, a), 0)
	s.Step(0, submit(1, ta, 100))
	s.Step(0, submit(2, ta, 300))

	assert.Empty(t, s.Step(10, Cancel{ID: 2}), "a queued request is removed")
	assert.Equal(t, 0, s.Queued(ta))
	level, _ := s.BucketLevel(ta)
	assert.Equal(t, int64(900), level, "with its whole reservation back")

	s.Step(20, submit(3, ta, 100))
	assert.Equal(t, []uint64{3}, ids(s.Step(30, Cancel{ID: 1}), Dispatch), "cancelling a running request frees its slot")
	assert.Empty(t, s.Step(40, Done{ID: 2}), "unknown or finished IDs are ignored")
	assert.Empty(t, s.Step(40, Cancel{ID: 99}))
}

func TestTimeNeverMovesBackward(t *testing.T) {
	a := open(ta)
	a.QueueTimeoutMs = 100
	s := New(config(1, a), 1_000)
	s.Step(1_000, submit(1, ta, 1))
	s.Step(500, submit(2, ta, 1)) // an earlier now
	sh := only(t, s.Step(1_100, Tick{}))
	assert.Equal(t, int64(100), sh.QueueWaitMs, "the second request arrived at 1,000, not 500")
}
