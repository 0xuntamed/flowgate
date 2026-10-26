package sched

import (
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// backlog submits n requests of tokens each for every tenant at time 0, then
// finishes the running request one at a time and returns the dispatch order.
func backlog(t *testing.T, s *State, n int, tokens int64, tenants ...TenantID) []TenantID {
	t.Helper()
	owner := map[uint64]TenantID{}
	var order []TenantID
	var running []uint64
	record := func(acts []Action) {
		for _, a := range acts {
			if a.Kind == Dispatch {
				order = append(order, owner[a.ID])
				running = append(running, a.ID)
			}
		}
	}
	id := uint64(0)
	for range n {
		for _, tn := range tenants {
			id++
			owner[id] = tn
			record(s.Step(0, submit(id, tn, tokens)))
		}
	}
	for now := int64(1); len(running) > 0; now++ {
		r := running[0]
		running = running[1:]
		record(s.Step(now, Done{ID: r, Actual: tokens}))
	}
	return order
}

func count(order []TenantID, t TenantID) int {
	n := 0
	for _, o := range order {
		if o == t {
			n++
		}
	}
	return n
}

// T3-07: tokens are dispatched in proportion to weight (FR-SCH-02).
func TestDRRFollowsWeights(t *testing.T) {
	a, b := open(ta), open(tb)
	a.Weight = 2
	s := New(config(1, a, b), 0)
	order := backlog(t, s, 300, 1_000, ta, tb)

	first := order[:300] // both tenants still have a backlog here
	na, nb := count(first, ta), count(first, tb)
	t.Logf("first 300 dispatches: tenant-a %d, tenant-b %d", na, nb)
	// One quantum (2 × 4,096 tokens) is at most 9 requests of 1,000 tokens.
	assert.InDelta(t, 2*nb, na, 9, "2:1 weights give 2:1 tokens")
}

// A small request is served in the next round even behind a big backlog
// (spec 9.2).
func TestDRRServesTheQuietTenant(t *testing.T) {
	s := New(config(1, open(ta), open(tb)), 0)
	for id := uint64(1); id <= 100; id++ {
		s.Step(0, submit(id, ta, 8_000))
	}
	s.Step(0, submit(1000, tb, 500))
	acts := s.Step(1, Done{ID: 1, Actual: 8_000})
	assert.Equal(t, []uint64{1000}, ids(acts, Dispatch), "tenant-b goes before the next of tenant-a's 99")
}

// The arithmetic top-up skips rounds in which no one could dispatch. It must
// give exactly the dispatch order of topping up one round at a time.
func TestArithmeticTopUpMatchesRoundByRound(t *testing.T) {
	for seed := uint64(1); seed <= 20; seed++ {
		events := randomWorkload(seed, 400)
		cfg := randomConfig(seed)

		fast := New(cfg, 0)
		slow := New(cfg, 0)
		slow.oneRoundTopUp = true
		require.Equal(t, replay(fast, events), replay(slow, events), "seed %d", seed)
	}
}

func TestEmptyQueueResetsDeficit(t *testing.T) {
	s := New(config(1, open(ta), open(tb)), 0)
	s.Step(0, submit(1, ta, 100)) // dispatched
	s.Step(0, submit(2, ta, 100)) // queued: tenant-a gets a quantum when it is picked
	s.Step(1, Done{ID: 1})        // 2 runs; tenant-a keeps 4,096 − 100 − ... of its quantum
	q := s.pools[pool].queues[ta]
	assert.Zero(t, q.deficit, "the queue emptied, so the leftover is dropped (no saving up)")
}

func TestIneligibleTenantsDoNotSaveUp(t *testing.T) {
	a := open(ta)
	a.MaxConcurrent = 1
	s := New(config(2, a, open(tb)), 0)
	s.Step(0, submit(1, ta, 5_000)) // runs
	s.Step(0, submit(2, ta, 5_000)) // waits: tenant-a is at max_concurrent
	before := s.pools[pool].queues[ta].deficit
	for id := uint64(10); id < 20; id++ {
		s.Step(0, submit(id, tb, 5_000)) // tenant-b gets top-ups as it is served
		s.Step(0, Done{ID: id})
	}
	assert.Equal(t, before, s.pools[pool].queues[ta].deficit, "no quantum while ineligible")
}

// T3-08: strict priority between classes (FR-SCH-03).
func TestPriorityClasses(t *testing.T) {
	h, n, l := open(ta), open(tb), open(tc)
	h.Class, n.Class, l.Class = High, Normal, Low
	s := New(config(1, h, n, l), 0)
	s.Step(0, submit(1, tb, 1)) // takes the only slot
	s.Step(0, submit(2, tc, 1)) // low
	s.Step(0, submit(3, tb, 1)) // normal
	s.Step(0, submit(4, ta, 1)) // high
	var order []uint64
	for _, done := range []uint64{1, 4, 3} {
		order = append(order, ids(s.Step(1, Done{ID: done}), Dispatch)...)
	}
	assert.Equal(t, []uint64{4, 3, 2}, order, "high, then normal, then low")
}

// T3-08: a waiting request moves up one class per aging interval, never past
// high (spec 9.3).
func TestAging(t *testing.T) {
	// setup queues a low request at 0 and a normal one at normalAt, behind a
	// request that holds the only slot.
	setup := func(normalAt int64) *State {
		n, l := open(tb), open(tc)
		n.Class, l.Class = Normal, Low
		cfg := config(1, open(ta), n, l)
		cfg.AgingAfterMs = 1_000
		s := New(cfg, 0)
		s.Step(0, submit(1, ta, 1))
		s.Step(0, submit(2, tc, 1))
		s.Step(normalAt, submit(3, tb, 1))
		return s
	}

	s := setup(0)
	assert.Equal(t, []uint64{3}, ids(s.Step(999, Done{ID: 1}), Dispatch), "before aging, normal goes first")

	s = setup(1_500)
	assert.Equal(t, []uint64{2}, ids(s.Step(2_000, Done{ID: 1}), Dispatch),
		"after 2 s the low request is high; the normal one has waited only 500 ms")

	s = setup(0)
	q := s.pools[pool].queues[tc]
	assert.Equal(t, Low, s.effectiveClass(q))
	assert.Empty(t, s.Step(10_000, Tick{}))
	assert.Equal(t, High, s.effectiveClass(q), "never above high")
	next, ok := s.NextDeadline()
	assert.True(t, ok)
	assert.Greater(t, next, int64(10_000), "no aging deadline left for requests already high")
}

// A tenant that is being served is not starving, so its backlog does not age
// past the other tenants of its class (spec 9.3).
func TestServedTenantDoesNotAge(t *testing.T) {
	cfg := config(1, open(ta), open(tb))
	cfg.AgingAfterMs = 1_000
	s := New(cfg, 0)
	for id := uint64(1); id <= 10; id++ {
		s.Step(0, submit(id, ta, 4_096)) // one quantum each
	}
	// tenant-a runs one request every 600 ms, so it never waits 1 s unserved.
	for id, now := uint64(1), int64(600); now <= 2_400; id, now = id+1, now+600 {
		require.Equal(t, []uint64{id + 1}, ids(s.Step(now, Done{ID: id}), Dispatch))
	}
	s.Step(2_500, submit(100, tb, 4_096))
	assert.Equal(t, []uint64{100}, ids(s.Step(3_000, Done{ID: 5}), Dispatch),
		"tenant-a's head arrived 3 s ago, but tenant-a was served 600 ms ago: DRR gives tenant-b its turn")
}

// A tenant held back by its own max_concurrent is not starving either: its
// aging starts again when it comes back under the limit (spec 9.3).
func TestLimitedTenantDoesNotAge(t *testing.T) {
	setup := func() *State {
		a := open(ta)
		a.MaxConcurrent = 1
		cfg := config(2, a, open(tb))
		cfg.AgingAfterMs = 1_000
		s := New(cfg, 0)
		s.Step(0, submit(1, ta, 1))      // runs
		s.Step(0, submit(2, ta, 10_000)) // waits for tenant-a's own slot
		s.Step(0, submit(3, tb, 1))      // runs
		s.Step(4_500, submit(4, tb, 1))  // waits: the pool is full
		return s
	}

	s := setup()
	assert.Equal(t, []uint64{4}, ids(s.Step(5_000, Done{ID: 1}), Dispatch),
		"request 2 waited 5 s, but only for tenant-a's own slot: DRR gives tenant-b its turn")

	s = setup()
	cfg := s.cfg
	cfg.Tenants = slices.Clone(cfg.Tenants)
	cfg.Tenants[0].MaxConcurrent = 2
	s.Step(5_000, Configure{Config: cfg})
	assert.Equal(t, []uint64{4}, ids(s.Step(5_000, Done{ID: 3}), Dispatch), "a higher limit also starts aging again")
}

// T3-09: the fifo policy ignores tenants, weights and classes (spec 9.5).
func TestFIFO(t *testing.T) {
	a, b := open(ta), open(tb)
	a.Weight, b.Class = 10, High
	cfg := config(1, a, b)
	cfg.Policy = FIFO
	s := New(cfg, 0)
	s.Step(0, submit(1, ta, 9_000))
	s.Step(0, submit(2, tb, 1))
	s.Step(0, submit(3, ta, 9_000))
	s.Step(0, submit(4, tb, 1))
	var order []uint64
	for _, done := range []uint64{1, 2, 3} {
		order = append(order, ids(s.Step(1, Done{ID: done}), Dispatch)...)
	}
	assert.Equal(t, []uint64{2, 3, 4}, order, "strict arrival order")
}

func TestFIFOSkipsTenantsAtTheirLimit(t *testing.T) {
	a := open(ta)
	a.MaxConcurrent = 1
	cfg := config(2, a, open(tb))
	cfg.Policy = FIFO
	s := New(cfg, 0)
	assert.Equal(t, []uint64{1}, ids(s.Step(0, submit(1, ta, 1)), Dispatch))
	assert.Empty(t, s.Step(0, submit(2, ta, 1)), "tenant-a is at max_concurrent")
	assert.Equal(t, []uint64{3}, ids(s.Step(0, submit(3, tb, 1)), Dispatch), "tenant-b's later request goes first")
}

// T3-13: a new configuration applies to waiting requests, never to running
// ones (FR-QUO-05).
func TestConfigure(t *testing.T) {
	a := limited(open(ta), 6_000, 10_000)
	a.MaxConcurrent = 3
	s := New(config(10, a), 0)
	for id := uint64(1); id <= 4; id++ {
		s.Step(0, submit(id, ta, 1_000))
	}
	require.Equal(t, 3, s.Running(ta))

	a.MaxConcurrent = 1
	a.Quota.BurstTokens = 5_000
	cfg := config(10, a)
	assert.Empty(t, s.Step(0, Configure{Config: cfg}))
	assert.Equal(t, 3, s.Running(ta), "running requests keep going")
	level, _ := s.BucketLevel(ta)
	assert.Equal(t, int64(5_000), level, "the level is clamped to the new capacity")

	assert.Empty(t, s.Step(1, Done{ID: 1}), "2 still run, above the new limit of 1")
	assert.Empty(t, s.Step(2, Done{ID: 2}))
	assert.Equal(t, []uint64{4}, ids(s.Step(3, Done{ID: 3}), Dispatch), "below the limit again")
}

func TestSeedDaily(t *testing.T) {
	a := open(ta)
	a.DailyCap = 1_000
	s := New(config(1, a), 0)
	s.Step(0, SeedDaily{Tenant: ta, Used: 900})
	assert.Equal(t, CodeDailyQuota, only(t, s.Step(0, submit(1, ta, 200))).Code)
}

// randomConfig and randomWorkload make reproducible mixed workloads for the
// equivalence and determinism tests.
func randomConfig(seed uint64) Config {
	rng := rand.New(rand.NewPCG(seed, 7))
	cfg := config(1 + rng.IntN(4))
	for _, id := range []TenantID{"t0", "t1", "t2", "t3", "t4"} {
		tc := open(id)
		tc.Weight = 1 + rng.IntN(4)
		tc.Class = Class(rng.IntN(3))
		if rng.IntN(2) == 0 {
			tc.MaxConcurrent = 1 + rng.IntN(3)
		}
		tc.QueueTimeoutMs = int64(5_000 + rng.IntN(20_000))
		cfg.Tenants = append(cfg.Tenants, tc)
	}
	cfg.AgingAfterMs = int64(rng.IntN(3)) * 2_000
	return cfg
}

func randomWorkload(seed uint64, n int) []timed {
	rng := rand.New(rand.NewPCG(seed, 11))
	var evs []timed
	now := int64(0)
	var running []uint64
	for id := uint64(1); id <= uint64(n); id++ {
		now += int64(rng.IntN(300))
		evs = append(evs, timed{now, Submit{ID: id, Tenant: TenantID("t" + string(rune('0'+rng.IntN(5)))), Pool: pool,
			Tokens: int64(1 + rng.IntN(20_000))}})
		running = append(running, id)
		switch rng.IntN(4) {
		case 0:
			evs = append(evs, timed{now, Done{ID: running[0], Actual: int64(rng.IntN(25_000))}})
			running = running[1:]
		case 1:
			evs = append(evs, timed{now, Cancel{ID: uint64(1 + rng.IntN(int(id)))}})
		}
		if rng.IntN(10) == 0 {
			evs = append(evs, timed{now, Tick{}})
		}
	}
	for _, id := range running {
		now += 100
		evs = append(evs, timed{now, Done{ID: id, Actual: 100}})
	}
	return evs
}

type timed struct {
	at int64
	ev Event
}

func replay(s *State, evs []timed) []Action {
	var all []Action
	for _, e := range evs {
		all = append(all, s.Step(e.at, e.ev)...)
	}
	return all
}
