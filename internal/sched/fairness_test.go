package sched

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// T3-12: the noisy neighbor on a virtual clock (Phase 3 acceptance). Tenant
// A sends 1,000 large requests at once; tenant B sends 10 small ones over
// the next 100 s. The pool runs 8 at a time. Under fifo, B waits behind A's
// backlog. Under drr, B's wait is bounded by the longest service time of A's
// requests: a slot frees within that time, and B wins it.
func TestFairness(t *testing.T) {
	const serviceA, serviceB = 2_000, 200 // ms
	var jobs []job
	for range 1_000 {
		jobs = append(jobs, job{at: 0, tenant: ta, tokens: 8_000, serviceMs: serviceA})
	}
	for i := range 10 {
		jobs = append(jobs, job{at: 1_000 + int64(i)*10_000, tenant: tb, tokens: 500, serviceMs: serviceB})
	}

	waitsB := map[Policy][]int64{}
	for _, policy := range []Policy{FIFO, DRR} {
		cfg := config(8, open(ta), open(tb))
		cfg.Policy = policy
		waits, _ := simulate(t, cfg, jobs)
		require.Len(t, waits[tb], 10)
		require.Len(t, waits[ta], 1_000)
		waitsB[policy] = waits[tb]
		t.Logf("%s: tenant-b p99 wait %d ms (max %d), tenant-a p99 wait %d ms",
			policy, p99(waits[tb]), slicesMax(waits[tb]), p99(waits[ta]))
	}

	assert.LessOrEqual(t, p99(waitsB[DRR]), int64(serviceA), "drr: tenant-b waits at most one of tenant-a's service times")
	assert.Greater(t, p99(waitsB[FIFO]), int64(10*serviceA), "fifo: tenant-b waits behind tenant-a's backlog")
}

func slicesMax(xs []int64) int64 {
	m := xs[0]
	for _, x := range xs {
		m = max(m, x)
	}
	return m
}
