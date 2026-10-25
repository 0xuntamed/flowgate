// Package admission runs the scheduler. One goroutine owns sched.State and
// takes events from a bounded channel (FR-SCH-09, NFR-09). A request's
// goroutine calls Admit and waits for its request's action; when the request
// ends, it calls Done with the tokens its ledger row records, which settles
// the reservation (FR-TOK-03, INV-8).
//
// This is the impure side of scheduling: the loop reads the clock, runs the
// timer for queue timeouts and aging, and publishes metrics. sched itself
// only ever sees a number of milliseconds.
package admission

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/0xuntamed/flowgate/internal/sched"
	"github.com/0xuntamed/flowgate/internal/tenant"
)

// ErrStopped is what Admit returns once the loop has stopped.
var ErrStopped = errors.New("the admission loop has stopped")

// Request is a request to admit.
type Request struct {
	Tenant uuid.UUID
	Tokens int64 // the reservation (FR-TOK-02)
}

// msg is one item on the loop's channel: a scheduler event, or a request
// for a metrics snapshot.
type msg struct {
	ev     sched.Event
	tenant sched.TenantID    // Submit
	reply  chan sched.Action // Submit: gets the request's one action
	snap   chan<- []sample   // a metrics scrape
}

// pending is a submitted request the loop still tracks: queued (reply set)
// or running (reply nil).
type pending struct {
	tenant sched.TenantID
	reply  chan sched.Action
}

// Loop is the admission loop.
type Loop struct {
	st      Settings
	events  chan msg
	stopped chan struct{}
	nextID  atomic.Uint64
	m       *metrics

	cfgMu sync.Mutex
	last  sched.Config // the last configuration sent

	// Only the loop goroutine touches these, once Run has started.
	s     *sched.State
	reqs  map[uint64]*pending
	start time.Time
}

// New returns a loop with no tenants yet; Configure adds them. Its metrics
// are registered on reg.
func New(st Settings, reg prometheus.Registerer) *Loop {
	l := &Loop{st: st, events: make(chan msg, st.EventBuffer), stopped: make(chan struct{}),
		reqs: map[uint64]*pending{}, start: time.Now()}
	l.last = st.schedConfig(nil)
	l.s = sched.New(l.last, l.now())
	l.m = newMetrics(l, reg)
	return l
}

// now is Unix milliseconds that never go backward: the wall clock when the
// loop was made, plus the monotonic time since.
func (l *Loop) now() int64 { return l.start.UnixMilli() + time.Since(l.start).Milliseconds() }

// Run handles events until ctx ends. Admit and Done return at once after
// that.
func (l *Loop) Run(ctx context.Context) {
	defer close(l.stopped)
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case m := <-l.events:
			l.handle(m)
		case <-timer.C:
			l.step(sched.Tick{})
		}
		// Wake for the next queue timeout or aging step. After a step that
		// deadline is always later than the step's time, so this never spins.
		if at, ok := l.s.NextDeadline(); ok {
			timer.Reset(time.Duration(max(at-l.now(), 0)) * time.Millisecond)
		} else {
			timer.Stop()
		}
	}
}

func (l *Loop) handle(m msg) {
	if m.snap != nil {
		m.snap <- l.samples()
		return
	}
	switch ev := m.ev.(type) {
	case sched.Submit:
		l.reqs[ev.ID] = &pending{tenant: m.tenant, reply: m.reply}
	case sched.Cancel:
		delete(l.reqs, ev.ID)
	case sched.Done:
		if p, ok := l.reqs[ev.ID]; ok && p.reply == nil {
			l.m.settled.WithLabelValues(l.s.Name(p.tenant)).Add(float64(ev.Actual))
			delete(l.reqs, ev.ID)
		}
	}
	l.step(m.ev)
}

// step runs one event through the scheduler and hands each action to the
// request it is for.
func (l *Loop) step(ev sched.Event) {
	for _, a := range l.s.Step(l.now(), ev) {
		p := l.reqs[a.ID]
		if p == nil || p.reply == nil {
			continue // cannot happen: every action is for a queued or new request
		}
		switch a.Kind {
		case sched.Dispatch:
			l.m.queueWait.Observe(float64(a.QueueWaitMs) / 1000)
		case sched.Shed:
			l.m.shed.WithLabelValues(a.Code).Inc()
		case sched.Reject:
			if a.Status == 429 {
				l.m.quotaRejections.WithLabelValues(l.s.Name(p.tenant), a.Code).Inc()
			}
		}
		p.reply <- a // buffered for exactly this one action (INV-6)
		if a.Kind == sched.Dispatch {
			p.reply = nil
		} else {
			delete(l.reqs, a.ID)
		}
	}
}

// send puts m on the channel, waiting while it is full.
func (l *Loop) send(ctx context.Context, m msg) error {
	select {
	case l.events <- m:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-l.stopped:
		return ErrStopped
	}
}

// Admit submits r and waits for its action: Dispatch, Reject or Shed. After
// a Dispatch, the caller must call Done with the action's ID exactly once.
// If ctx ends first, the request is cancelled (a queued one gets its whole
// reservation back) and Admit returns ctx's error.
func (l *Loop) Admit(ctx context.Context, r Request) (sched.Action, error) {
	id := l.nextID.Add(1)
	t := TenantID(r.Tenant)
	reply := make(chan sched.Action, 1)
	if err := l.send(ctx, msg{ev: sched.Submit{ID: id, Tenant: t, Pool: Pool, Tokens: r.Tokens}, tenant: t, reply: reply}); err != nil {
		return sched.Action{}, err
	}
	select {
	case a := <-reply:
		return a, nil
	case <-ctx.Done():
		// If it was dispatched meanwhile, Cancel ends it with no tokens.
		_ = l.send(context.Background(), msg{ev: sched.Cancel{ID: id}})
		return sched.Action{}, ctx.Err()
	case <-l.stopped:
		return sched.Action{}, ErrStopped
	}
}

// Done ends a dispatched request. actual must be the tokens of the request's
// ledger row (0 if the row has none), so settled tokens equal ledger tokens
// (INV-8).
func (l *Loop) Done(id uint64, actual int64) {
	_ = l.send(context.Background(), msg{ev: sched.Done{ID: id, Actual: actual}})
}

// Configure applies dir's tenants and quota policies, if they changed
// (FR-QUO-05). Requests already running keep their reservation.
func (l *Loop) Configure(dir *tenant.Directory) {
	cfg := l.st.schedConfig(dir)
	l.cfgMu.Lock()
	defer l.cfgMu.Unlock()
	if reflect.DeepEqual(cfg, l.last) {
		return
	}
	l.last = cfg
	_ = l.send(context.Background(), msg{ev: sched.Configure{Config: cfg}})
}

// SeedDaily sets each tenant's tokens used today, from the ledger, so a
// restart does not reset the daily cap (FR-QUO-04). Call it before serving.
func (l *Loop) SeedDaily(used map[uuid.UUID]int64) {
	ids := make([]uuid.UUID, 0, len(used))
	for id := range used {
		ids = append(ids, id)
	}
	slices.SortFunc(ids, func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) })
	for _, id := range ids {
		_ = l.send(context.Background(), msg{ev: sched.SeedDaily{Tenant: TenantID(id), Used: used[id]}})
	}
}
