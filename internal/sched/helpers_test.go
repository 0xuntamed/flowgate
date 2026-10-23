package sched

import (
	"container/heap"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/0xuntamed/flowgate/internal/limiter"
)

const (
	pool PoolID   = "p"
	ta   TenantID = "tenant-a"
	tb   TenantID = "tenant-b"
	tc   TenantID = "tenant-c"
)

// open is a tenant with no limits that matter.
func open(id TenantID) TenantConfig {
	return TenantConfig{ID: id, Name: string(id), Weight: 1, Class: Normal, MaxQueueDepth: 100_000, QueueTimeoutMs: 1 << 40}
}

func config(poolMax int, tenants ...TenantConfig) Config {
	return Config{
		Policy: DRR, QuantumTokens: 4096, AgingAfterMs: 0,
		Pools:   []PoolConfig{{ID: pool, MaxInflight: poolMax}},
		Tenants: tenants,
		Default: open(""),
	}
}

func submit(id uint64, t TenantID, tokens int64) Submit {
	return Submit{ID: id, Tenant: t, Pool: pool, Tokens: tokens}
}

// only returns the single action of acts, failing otherwise.
func only(t *testing.T, acts []Action) Action {
	t.Helper()
	require.Len(t, acts, 1, "actions: %+v", acts)
	return acts[0]
}

func ids(acts []Action, kind ActionKind) []uint64 {
	var out []uint64
	for _, a := range acts {
		if a.Kind == kind {
			out = append(out, a.ID)
		}
	}
	return out
}

func limited(tc TenantConfig, tpm, burst int64) TenantConfig {
	tc.Quota = limiter.Policy{TokensPerMinute: tpm, BurstTokens: burst}
	return tc
}

// job is one request of a virtual-clock simulation.
type job struct {
	at        int64
	tenant    TenantID
	tokens    int64
	serviceMs int64
}

// simulate runs jobs through a fresh State on a virtual clock. Each
// dispatched job finishes after its service time and settles its tokens.
// Completions come before arrivals at the same time, arrivals before ticks.
// It returns each tenant's queue waits, in dispatch order, and every action.
func simulate(t *testing.T, cfg Config, jobs []job) (map[TenantID][]int64, []Action) {
	t.Helper()
	jobs = slices.Clone(jobs)
	slices.SortStableFunc(jobs, func(a, b job) int { return int(a.at - b.at) })
	s := New(cfg, 0)
	var ends endHeap
	waits := map[TenantID][]int64{}
	var all []Action
	byID := map[uint64]job{}

	for i := 0; ; {
		const inf = int64(1) << 62
		nextJob, nextEnd, nextTick := inf, inf, inf
		if i < len(jobs) {
			nextJob = jobs[i].at
		}
		if len(ends) > 0 {
			nextEnd = ends[0].at
		}
		if d, ok := s.NextDeadline(); ok {
			nextTick = d
		}
		var acts []Action
		switch now := min(nextJob, nextEnd, nextTick); {
		case now == inf:
			return waits, all
		case nextEnd == now:
			e := heap.Pop(&ends).(end)
			acts = s.Step(now, Done{ID: e.id, Actual: byID[e.id].tokens})
		case nextJob == now:
			id := uint64(i + 1)
			byID[id] = jobs[i]
			acts = s.Step(now, Submit{ID: id, Tenant: jobs[i].tenant, Pool: pool, Tokens: jobs[i].tokens})
			i++
		default:
			acts = s.Step(now, Tick{})
		}
		for _, a := range acts {
			if a.Kind == Dispatch {
				j := byID[a.ID]
				waits[j.tenant] = append(waits[j.tenant], a.QueueWaitMs)
				heap.Push(&ends, end{at: a.At + j.serviceMs, id: a.ID})
			}
		}
		all = append(all, acts...)
	}
}

type end struct {
	at int64
	id uint64
}

type endHeap []end

func (h endHeap) Len() int { return len(h) }
func (h endHeap) Less(i, j int) bool {
	return h[i].at < h[j].at || (h[i].at == h[j].at && h[i].id < h[j].id)
}
func (h endHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *endHeap) Push(x any)   { *h = append(*h, x.(end)) }
func (h *endHeap) Pop() any {
	old := *h
	e := old[len(old)-1]
	*h = old[:len(old)-1]
	return e
}

// p99 is the nearest-rank 99th percentile.
func p99(xs []int64) int64 {
	s := slices.Clone(xs)
	slices.Sort(s)
	i := (99*len(s)+99)/100 - 1
	return s[max(i, 0)]
}
