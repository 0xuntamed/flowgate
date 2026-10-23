package sched

import (
	"fmt"
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"

	"github.com/0xuntamed/flowgate/internal/limiter"
)

// T3-10: properties over random event sequences.
//   - INV-4: a tenant never runs more than max_concurrent requests.
//   - INV-5: a pool never runs more than its limit.
//   - INV-6: every request ends in exactly one way: rejected, shed, cancelled
//     while queued, or dispatched; queued requests are all accounted for.
//   - INV-2: no bucket holds more than its capacity.
func TestSchedulerProperties(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		cfg := Config{
			Policy:        rapid.SampledFrom([]Policy{DRR, FIFO}).Draw(rt, "policy"),
			QuantumTokens: rapid.Int64Range(1, 10_000).Draw(rt, "quantum"),
			AgingAfterMs:  rapid.Int64Range(0, 5_000).Draw(rt, "aging"),
			Pools:         []PoolConfig{{ID: "p1", MaxInflight: rapid.IntRange(1, 4).Draw(rt, "p1")}, {ID: "p2", MaxInflight: rapid.IntRange(1, 4).Draw(rt, "p2")}},
			Default:       open(""),
		}
		tenants := []TenantID{"t1", "t2", "t3"}
		for _, id := range tenants {
			tc := TenantConfig{
				ID: id, Name: string(id),
				Weight:         rapid.IntRange(1, 5).Draw(rt, "weight"),
				Class:          Class(rapid.IntRange(0, 2).Draw(rt, "class")),
				MaxConcurrent:  rapid.IntRange(0, 3).Draw(rt, "maxc"),
				MaxQueueDepth:  rapid.IntRange(1, 6).Draw(rt, "depth"),
				QueueTimeoutMs: rapid.Int64Range(1, 10_000).Draw(rt, "timeout"),
				DailyCap:       rapid.Int64Range(0, 50_000).Draw(rt, "daily"),
			}
			if rapid.Bool().Draw(rt, "limited") {
				tc.Quota = limiter.Policy{TokensPerMinute: rapid.Int64Range(1, 600_000).Draw(rt, "tpm"),
					BurstTokens: rapid.Int64Range(1, 20_000).Draw(rt, "burst")}
			}
			cfg.Tenants = append(cfg.Tenants, tc)
		}
		limit := map[TenantID]int{}
		for _, tc := range cfg.Tenants {
			limit[tc.ID] = tc.MaxConcurrent
		}
		s := New(cfg, 0)

		type req struct {
			tenant TenantID
			pool   PoolID
		}
		reqs := map[uint64]req{}
		ended := map[uint64]string{} // how each request ended
		running := map[uint64]bool{}
		poolRunning := map[PoolID]int{}
		now, next := int64(0), uint64(1)

		apply := func(acts []Action) {
			for _, a := range acts {
				r, ok := reqs[a.ID]
				if !ok {
					rt.Fatalf("action for unknown request %d", a.ID)
				}
				if how, done := ended[a.ID]; done {
					rt.Fatalf("INV-6: request %d got %v after it already ended (%s)", a.ID, a.Kind, how)
				}
				switch a.Kind {
				case Dispatch:
					ended[a.ID] = "dispatched"
					running[a.ID] = true
					poolRunning[r.pool]++
				case Reject, Shed:
					ended[a.ID] = fmt.Sprint(a.Kind)
				}
			}
		}

		for range rapid.IntRange(1, 150).Draw(rt, "steps") {
			switch rapid.IntRange(0, 4).Draw(rt, "op") {
			case 0, 1:
				id := next
				next++
				r := req{rapid.SampledFrom(tenants).Draw(rt, "tenant"), rapid.SampledFrom([]PoolID{"p1", "p2"}).Draw(rt, "pool")}
				reqs[id] = r
				apply(s.Step(now, Submit{ID: id, Tenant: r.tenant, Pool: r.pool, Tokens: rapid.Int64Range(0, 25_000).Draw(rt, "tokens")}))
			case 2:
				ids := slices.Sorted(maps.Keys(running))
				if len(ids) == 0 {
					continue
				}
				id := ids[rapid.IntRange(0, len(ids)-1).Draw(rt, "done")]
				delete(running, id)
				poolRunning[reqs[id].pool]--
				apply(s.Step(now, Done{ID: id, Actual: rapid.Int64Range(0, 30_000).Draw(rt, "actual")}))
			case 3:
				id := uint64(rapid.IntRange(1, int(next)).Draw(rt, "cancel"))
				_, wasEnded := ended[id]
				wasRunning := running[id]
				if wasRunning {
					delete(running, id)
					poolRunning[reqs[id].pool]--
				}
				apply(s.Step(now, Cancel{ID: id}))
				if _, known := reqs[id]; known && !wasEnded {
					ended[id] = "cancelled while queued"
				}
			case 4:
				now += rapid.Int64Range(0, 3_000).Draw(rt, "dt")
				apply(s.Step(now, Tick{}))
			}

			for _, tn := range tenants {
				if l := limit[tn]; l > 0 && s.Running(tn) > l {
					rt.Fatalf("INV-4: %s runs %d, limit %d", tn, s.Running(tn), l)
				}
				if lvl, ok := s.BucketLevel(tn); ok {
					for _, tc := range cfg.Tenants {
						if tc.ID == tn && lvl > tc.Quota.BurstTokens {
							rt.Fatalf("INV-2: %s level %d above %d", tn, lvl, tc.Quota.BurstTokens)
						}
					}
				}
			}
			for _, pc := range cfg.Pools {
				if s.PoolRunning(pc.ID) > pc.MaxInflight || s.PoolRunning(pc.ID) != poolRunning[pc.ID] {
					rt.Fatalf("INV-5: pool %s runs %d (we count %d), limit %d", pc.ID, s.PoolRunning(pc.ID), poolRunning[pc.ID], pc.MaxInflight)
				}
			}
		}

		queued := 0
		for _, tn := range tenants {
			queued += s.Queued(tn)
		}
		if waiting := len(reqs) - len(ended); waiting != queued {
			rt.Fatalf("INV-6: %d requests neither ended nor dispatched, but %d queued", waiting, queued)
		}
	})
}

// T3-11: the same events always give the same actions (INV-7, FR-SCH-08).
func TestDeterminism(t *testing.T) {
	for _, policy := range []Policy{DRR, FIFO} {
		cfg := randomConfig(42)
		cfg.Policy = policy
		events := randomWorkload(42, 3_000)
		first := replay(New(cfg, 0), events)
		require.NotEmpty(t, first)
		for range 100 {
			assert.Equal(t, first, replay(New(cfg, 0), events), "policy %s", policy)
		}
	}
}
