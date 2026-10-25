package admission

import (
	"github.com/google/uuid"

	"github.com/0xuntamed/flowgate/internal/limiter"
	"github.com/0xuntamed/flowgate/internal/sched"
	"github.com/0xuntamed/flowgate/internal/tenant"
)

// Pool is the one backend pool, the static backend, until Phase 4's routing.
const Pool sched.PoolID = "static"

// Settings are the scheduler settings. They come from the environment until
// Phase 4's config snapshots (P3-Q4).
type Settings struct {
	Policy          sched.Policy
	QuantumTokens   int64 // per unit of weight
	AgingAfterMs    int64 // 0: no aging
	PoolMaxInflight int   // requests running on the backend at once
	EventBuffer     int   // events waiting for the loop; senders wait when it is full
}

// TenantID is a tenant's ID in the scheduler.
func TenantID(id uuid.UUID) sched.TenantID { return sched.TenantID(id.String()) }

// schedConfig is the scheduler configuration for dir's tenants; dir may be
// nil. A tenant the scheduler has not been told about yet gets a new
// tenant's defaults.
func (st Settings) schedConfig(dir *tenant.Directory) sched.Config {
	cfg := sched.Config{
		Policy: st.Policy, QuantumTokens: st.QuantumTokens, AgingAfterMs: st.AgingAfterMs,
		Pools:   []sched.PoolConfig{{ID: Pool, MaxInflight: st.PoolMaxInflight}},
		Default: tenantConfig(&tenant.Tenant{Weight: 1, PriorityClass: tenant.PriorityNormal, Quota: tenant.DefaultQuota()}),
	}
	if dir != nil {
		for _, t := range dir.Tenants() {
			cfg.Tenants = append(cfg.Tenants, tenantConfig(t))
		}
	}
	return cfg
}

func tenantConfig(t *tenant.Tenant) sched.TenantConfig {
	q := t.Quota
	return sched.TenantConfig{
		ID: TenantID(t.ID), Name: t.Name, Weight: max(t.Weight, 1), Class: class(t.PriorityClass),
		Quota:          limiter.Policy{TokensPerMinute: deref(q.TokensPerMinute), BurstTokens: deref(q.BurstTokens)},
		DailyCap:       deref(q.DailyTokenCap),
		MaxConcurrent:  deref(q.MaxConcurrent),
		MaxQueueDepth:  q.MaxQueueDepth,
		QueueTimeoutMs: int64(q.QueueTimeoutMS),
	}
}

func class(c string) sched.Class {
	switch c {
	case tenant.PriorityHigh:
		return sched.High
	case tenant.PriorityLow:
		return sched.Low
	default:
		return sched.Normal
	}
}

// deref is *p, or 0 (unlimited) for nil.
func deref[T int | int64](p *T) T {
	if p == nil {
		return 0
	}
	return *p
}
