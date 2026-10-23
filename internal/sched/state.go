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

import "github.com/0xuntamed/flowgate/internal/limiter"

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
}

// effectiveClass is a request's class after aging (spec 9.3).
func (s *State) effectiveClass(r *request) Class {
	panic("not implemented")
}

// New returns a scheduler with cfg at time now.
func New(cfg Config, now int64) *State {
	panic("not implemented")
}

// Step moves time to now, applies ev and returns what to do. An earlier now
// is treated as the last one.
func (s *State) Step(now int64, ev Event) []Action {
	panic("not implemented")
}

// NextDeadline is when the next queue timeout or aging step falls due, if
// any request is queued. The caller sends a Tick then.
func (s *State) NextDeadline() (int64, bool) {
	panic("not implemented")
}

// Tenants returns every tenant the scheduler knows, sorted.
func (s *State) Tenants() []TenantID { panic("not implemented") }

// Name returns a tenant's name, for metrics.
func (s *State) Name(t TenantID) string { panic("not implemented") }

// Queued returns a tenant's queued requests, across pools.
func (s *State) Queued(t TenantID) int { panic("not implemented") }

// Running returns a tenant's running requests, across pools.
func (s *State) Running(t TenantID) int { panic("not implemented") }

// Pools returns every pool, sorted.
func (s *State) Pools() []PoolID { panic("not implemented") }

// PoolRunning returns the running requests of a pool.
func (s *State) PoolRunning(p PoolID) int { panic("not implemented") }

// BucketLevel returns a tenant's bucket level now, or false if it is
// unlimited.
func (s *State) BucketLevel(t TenantID) (int64, bool) { panic("not implemented") }
