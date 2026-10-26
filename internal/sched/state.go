// Package sched is the scheduler core: a pure state machine,
// Step(now, event) → actions (FR-SCH-07). It admits each request through the
// tenant's quotas (internal/limiter), queues it per (tenant, backend pool),
// and dispatches by weighted DRR within strict priority classes, or in plain
// arrival order under the fifo policy (spec section 9).
//
// It does no I/O, reads no clock and uses no randomness, so the same events
// always give the same actions (INV-7). The admission loop drives it in
// production; replay drives it on a virtual clock.
//
// It must stay pure (spec 14.2 and 16.2). internal/archtest enforces this.
package sched

import (
	"slices"

	"github.com/0xuntamed/flowgate/internal/limiter"
)

// TenantID identifies a tenant. Tenants are always visited in sorted order.
type TenantID string

// PoolID identifies a backend pool.
type PoolID string

// Class is a priority class (FR-SCH-03).
type Class int8

// Priority classes, lowest first.
const (
	Low Class = iota
	Normal
	High
)

// Policy is the scheduling policy (FR-SCH-12).
type Policy string

// Scheduling policies.
const (
	DRR  Policy = "drr"
	FIFO Policy = "fifo"
)

// TenantConfig is one tenant's scheduling and quota settings.
type TenantConfig struct {
	ID             TenantID
	Name           string
	Weight         int // fair share, at least 1
	Class          Class
	Quota          limiter.Policy
	DailyCap       int64 // 0: none
	MaxConcurrent  int   // 0: unlimited; counted across pools
	MaxQueueDepth  int   // counted across pools
	QueueTimeoutMs int64
}

// PoolConfig is one backend pool.
type PoolConfig struct {
	ID          PoolID
	MaxInflight int
}

// Config is the whole scheduler configuration, from one config snapshot.
type Config struct {
	Policy        Policy
	QuantumTokens int64 // per unit of weight (FR-SCH-02)
	AgingAfterMs  int64 // 0: no aging
	Pools         []PoolConfig
	Tenants       []TenantConfig
	Default       TenantConfig // for a tenant that is not in Tenants yet
}

// Event is something that happens to the scheduler.
type Event interface{ event() }

// Submit asks to admit a request. IDs must be unique.
type Submit struct {
	ID     uint64
	Tenant TenantID
	Pool   PoolID
	Tokens int64 // the reservation (FR-TOK-02), and its DRR cost
}

// Done ends a dispatched request; Actual tokens settle its reservation.
type Done struct {
	ID     uint64
	Actual int64
}

// Cancel removes a request whose client left: a queued one gets its whole
// reservation back; a running one ends as Done with no tokens.
type Cancel struct{ ID uint64 }

// Tick only moves time: queue timeouts and aging.
type Tick struct{}

// Configure applies a new configuration. Running requests are not affected
// (FR-QUO-05).
type Configure struct{ Config Config }

// SeedDaily sets a tenant's tokens used today, from the ledger at startup.
type SeedDaily struct {
	Tenant TenantID
	Used   int64
}

func (Submit) event()    {}
func (Done) event()      {}
func (Cancel) event()    {}
func (Tick) event()      {}
func (Configure) event() {}
func (SeedDaily) event() {}

// ActionKind says what an Action does.
type ActionKind uint8

// Action kinds. Every submitted request gets exactly one of them, unless it
// is cancelled while queued (INV-6).
const (
	Dispatch ActionKind = iota + 1 // run it now
	Reject                         // refuse it at admission
	Shed                           // drop it from the queue
)

// Reason codes (FR-SCH-06, FR-QUO-02, 04, 08).
const (
	CodeRateLimit    = "rate_limit_exceeded"
	CodeDailyQuota   = "daily_quota_exceeded"
	CodeTooLarge     = "request_exceeds_quota_capacity"
	CodeQueueFull    = "queue_full"
	CodeQueueTimeout = "queue_timeout"
	CodeNoBackend    = "no_backend"
)

// Action is something the caller must do.
type Action struct {
	Kind         ActionKind
	ID           uint64
	At           int64 // ms
	QueueWaitMs  int64 // Dispatch and Shed
	Status       int   // Reject and Shed: 429 (quota) or 503 (capacity), never mixed (FR-QUO-07)
	Code         string
	RetryAfterMs int64 // 0: none
	Permanent    bool  // the request can never be admitted as it is
}

// State is the scheduler. Step is the only way it changes, and time comes
// only from Step's now argument.
type State struct {
	cfg     Config
	now     int64
	seq     uint64 // arrival sequence: ties go to the earlier arrival
	tenants map[TenantID]*tenant
	order   []TenantID // tenants, sorted: never range over the map (spec 9.4)
	pools   map[PoolID]*poolState
	poolIDs []PoolID // sorted
	reqs    map[uint64]*request

	// oneRoundTopUp makes DRR top up one round at a time: the slow reference
	// that the arithmetic top-up must match (tests only).
	oneRoundTopUp bool
}

type tenant struct {
	cfg     TenantConfig
	bucket  limiter.Bucket
	daily   limiter.Daily
	running int // across pools
	queued  int // across pools
}

type request struct {
	id, seq uint64
	t       *tenant
	pool    *poolState
	tokens  int64
	arrived int64
	running bool
}

type poolState struct {
	cfg     PoolConfig
	running int
	queues  map[TenantID]*queue
	// Per class, DRR's position: the tenant whose turn it is, and whether
	// that tenant was served in its turn yet.
	cursor [High + 1]TenantID
	served [High + 1]bool
}

// queue is one tenant's requests in one pool, oldest first.
type queue struct {
	t       *tenant
	reqs    []*request
	deficit int64
	// since is the queue's last dispatch, or the last time its tenant came
	// back under max_concurrent, whichever is later. Aging counts from it
	// (spec 9.3).
	since int64
}

// New returns a scheduler with cfg at time now.
func New(cfg Config, now int64) *State {
	s := &State{now: now, tenants: map[TenantID]*tenant{}, pools: map[PoolID]*poolState{}, reqs: map[uint64]*request{}}
	s.configure(cfg)
	return s
}

// Step moves time to now, applies ev and returns what to do. An earlier now
// is treated as the last one.
func (s *State) Step(now int64, ev Event) []Action {
	s.now = max(now, s.now)
	acts := s.expire(nil)
	switch ev := ev.(type) {
	case Submit:
		acts = s.submit(ev, acts)
	case Done:
		s.finish(ev.ID, ev.Actual)
	case Cancel:
		s.cancel(ev.ID)
	case Configure:
		s.configure(ev.Config)
	case SeedDaily:
		s.tenant(ev.Tenant).daily.Seed(s.now, ev.Used)
	case Tick:
	}
	for _, id := range s.poolIDs {
		acts = s.dispatch(s.pools[id], acts)
	}
	return acts
}

// NextDeadline is when the next queue timeout or aging step falls due, if
// any request is queued. The caller sends a Tick then.
func (s *State) NextDeadline() (int64, bool) {
	var next int64
	found := false
	consider := func(t int64) {
		if !found || t < next {
			next, found = t, true
		}
	}
	for _, pid := range s.poolIDs {
		p := s.pools[pid]
		for _, tid := range s.order {
			q := p.queues[tid]
			if q == nil || len(q.reqs) == 0 {
				continue
			}
			// Each queue is oldest first, so its head times out and ages first.
			consider(q.reqs[0].arrived + q.t.cfg.QueueTimeoutMs)
			if s.cfg.AgingAfterMs > 0 && s.effectiveClass(q) < High {
				from := agingFrom(q)
				steps := (s.now - from) / s.cfg.AgingAfterMs
				consider(from + (steps+1)*s.cfg.AgingAfterMs)
			}
		}
	}
	return next, found
}

func (s *State) configure(cfg Config) {
	s.cfg = cfg
	for _, tc := range cfg.Tenants {
		s.setTenant(tc)
	}
	for _, pc := range cfg.Pools {
		if p, ok := s.pools[pc.ID]; ok {
			p.cfg = pc
			continue
		}
		s.pools[pc.ID] = &poolState{cfg: pc, queues: map[TenantID]*queue{}}
		s.poolIDs = insertSorted(s.poolIDs, pc.ID)
	}
}

// setTenant applies a tenant's configuration. An existing bucket keeps its
// level, clamped to the new capacity.
func (s *State) setTenant(tc TenantConfig) *tenant {
	if t, ok := s.tenants[tc.ID]; ok {
		t.bucket.SetPolicy(tc.Quota, s.now)
		t.daily.Cap = tc.DailyCap
		limited := atLimit(t)
		t.cfg = tc
		if limited && !atLimit(t) {
			s.resumed(t)
		}
		return t
	}
	t := &tenant{cfg: tc, bucket: limiter.NewBucket(tc.Quota, s.now), daily: limiter.Daily{Cap: tc.DailyCap}}
	s.tenants[tc.ID] = t
	s.order = insertSorted(s.order, tc.ID)
	return t
}

// tenant returns a known tenant, or adds one with the default settings.
func (s *State) tenant(id TenantID) *tenant {
	if t, ok := s.tenants[id]; ok {
		return t
	}
	tc := s.cfg.Default
	tc.ID, tc.Name = id, string(id)
	return s.setTenant(tc)
}

// submit admits a request: quota before capacity (FR-QUO-07). Each check
// gives back what the earlier ones reserved.
func (s *State) submit(ev Submit, acts []Action) []Action {
	if _, dup := s.reqs[ev.ID]; dup {
		return acts
	}
	reject := func(status int, code string, retryAfterMs int64, permanent bool) []Action {
		return append(acts, Action{Kind: Reject, ID: ev.ID, At: s.now, Status: status, Code: code,
			RetryAfterMs: retryAfterMs, Permanent: permanent})
	}
	p, ok := s.pools[ev.Pool]
	if !ok {
		return reject(503, CodeNoBackend, 0, false)
	}
	t := s.tenant(ev.Tenant)
	day := s.now / limiter.DayMs
	if (!t.cfg.Quota.Unlimited() && ev.Tokens > t.cfg.Quota.BurstTokens) || (t.cfg.DailyCap > 0 && ev.Tokens > t.cfg.DailyCap) {
		return reject(429, CodeTooLarge, 0, true)
	}
	if ok, retry := t.daily.Reserve(s.now, ev.Tokens); !ok {
		return reject(429, CodeDailyQuota, retry, false)
	}
	if d := t.bucket.Reserve(s.now, ev.Tokens); !d.OK {
		t.daily.Settle(s.now, day, ev.Tokens, 0)
		return reject(429, CodeRateLimit, d.RetryAfterMs, false)
	}
	if t.queued >= t.cfg.MaxQueueDepth {
		t.bucket.Settle(s.now, ev.Tokens, 0)
		t.daily.Settle(s.now, day, ev.Tokens, 0)
		return reject(503, CodeQueueFull, 1000, false)
	}
	s.seq++
	r := &request{id: ev.ID, seq: s.seq, t: t, pool: p, tokens: ev.Tokens, arrived: s.now}
	s.reqs[ev.ID] = r
	q := p.queue(t)
	q.reqs = append(q.reqs, r)
	t.queued++
	return acts
}

// finish settles a running request and frees its slot.
func (s *State) finish(id uint64, actual int64) {
	r := s.reqs[id]
	if r == nil || !r.running {
		return
	}
	r.t.bucket.Settle(s.now, r.tokens, actual)
	r.t.daily.Settle(s.now, r.arrived/limiter.DayMs, r.tokens, actual)
	limited := atLimit(r.t)
	r.t.running--
	r.pool.running--
	delete(s.reqs, id)
	if limited && !atLimit(r.t) {
		s.resumed(r.t)
	}
}

// resumed restarts the aging of a tenant's queues when it comes back under
// max_concurrent: it was not starving while its own limit held it back.
func (s *State) resumed(t *tenant) {
	for _, pid := range s.poolIDs {
		if q := s.pools[pid].queues[t.cfg.ID]; q != nil {
			q.since = s.now
		}
	}
}

// cancel removes a queued request with its whole reservation back, or ends a
// running one with no tokens.
func (s *State) cancel(id uint64) {
	r := s.reqs[id]
	switch {
	case r == nil:
	case r.running:
		s.finish(id, 0)
	default:
		q := r.pool.queues[r.t.cfg.ID]
		for i, x := range q.reqs {
			if x == r {
				q.reqs = append(q.reqs[:i], q.reqs[i+1:]...)
				break
			}
		}
		s.dequeued(q, r)
	}
}

// expire sheds every queued request that has waited its queue timeout
// (FR-SCH-05).
func (s *State) expire(acts []Action) []Action {
	for _, pid := range s.poolIDs {
		p := s.pools[pid]
		for _, tid := range s.order {
			q := p.queues[tid]
			for q != nil && len(q.reqs) > 0 && s.now-q.reqs[0].arrived >= q.t.cfg.QueueTimeoutMs {
				r := q.reqs[0]
				q.reqs = q.reqs[1:]
				s.dequeued(q, r)
				acts = append(acts, Action{Kind: Shed, ID: r.id, At: s.now, QueueWaitMs: s.now - r.arrived,
					Status: 503, Code: CodeQueueTimeout, RetryAfterMs: 1000})
			}
		}
	}
	return acts
}

// dequeued gives a request removed from its queue its reservation back.
func (s *State) dequeued(q *queue, r *request) {
	r.t.bucket.Settle(s.now, r.tokens, 0)
	r.t.daily.Settle(s.now, r.arrived/limiter.DayMs, r.tokens, 0)
	r.t.queued--
	delete(s.reqs, r.id)
	if len(q.reqs) == 0 {
		q.deficit = 0
	}
}

// effectiveClass is the class of a queue's head request after aging (spec
// 9.3): one class up per aging interval, at most to high. Aging measures how
// long the tenant could have run and was not picked, so a tenant that is
// being served, or is held back by its own max_concurrent, does not age past
// the other tenants of its class.
func (s *State) effectiveClass(q *queue) Class {
	c := q.t.cfg.Class
	if s.cfg.AgingAfterMs > 0 {
		c += Class(min((s.now-agingFrom(q))/s.cfg.AgingAfterMs, int64(High)))
	}
	return min(c, High)
}

// agingFrom is when a queue's head started to age: its arrival or q.since,
// whichever is later.
func agingFrom(q *queue) int64 { return max(q.reqs[0].arrived, q.since) }

func (p *poolState) queue(t *tenant) *queue {
	q, ok := p.queues[t.cfg.ID]
	if !ok {
		q = &queue{t: t}
		p.queues[t.cfg.ID] = q
	}
	return q
}

func insertSorted[T ~string](xs []T, x T) []T {
	i, _ := slices.BinarySearch(xs, x)
	return slices.Insert(xs, i, x)
}

// Tenants returns every tenant the scheduler knows, sorted.
func (s *State) Tenants() []TenantID { return slices.Clone(s.order) }

// Name returns a tenant's name, for metrics.
func (s *State) Name(t TenantID) string {
	if tn, ok := s.tenants[t]; ok {
		return tn.cfg.Name
	}
	return ""
}

// Queued returns a tenant's queued requests, across pools.
func (s *State) Queued(t TenantID) int {
	if tn, ok := s.tenants[t]; ok {
		return tn.queued
	}
	return 0
}

// Running returns a tenant's running requests, across pools.
func (s *State) Running(t TenantID) int {
	if tn, ok := s.tenants[t]; ok {
		return tn.running
	}
	return 0
}

// Pools returns every pool, sorted.
func (s *State) Pools() []PoolID { return slices.Clone(s.poolIDs) }

// PoolRunning returns the running requests of a pool.
func (s *State) PoolRunning(p PoolID) int {
	if ps, ok := s.pools[p]; ok {
		return ps.running
	}
	return 0
}

// BucketLevel returns a tenant's bucket level now, or false if it is
// unlimited.
func (s *State) BucketLevel(t TenantID) (int64, bool) {
	if tn, ok := s.tenants[t]; ok {
		return tn.bucket.Level(s.now)
	}
	return 0, false
}
