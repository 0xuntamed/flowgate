package backendmodel

import "slices"

// Event is something that happens to the engine.
type Event interface{ event() }

// Arrive submits a request. IDs must be unique; lower IDs win ties.
type Arrive struct {
	ID   uint64
	Plan Plan
}

// Cancel removes a request, waiting or running. The client went away.
type Cancel struct{ ID uint64 }

// Wake only moves time forward. Send it at NextDeadline.
type Wake struct{}

func (Arrive) event() {}
func (Cancel) event() {}
func (Wake) event()   {}

// ActionKind says what an Action reports.
type ActionKind uint8

// Action kinds.
const (
	ActStarted  ActionKind = iota + 1 // left the waiting queue; prefill begins
	ActToken                          // token Index is ready (Index 0 is the first token)
	ActFinished                       // all tokens sent; Index is the completion token count
	ActCrashed                        // the backend dies; Index tokens were sent
)

// Action is something the caller must do, at virtual time At.
type Action struct {
	Kind  ActionKind
	ID    uint64
	At    int64 // microseconds
	Index int
}

// Stats is what a vLLM backend reports on /metrics.
type Stats struct {
	Running    int
	Waiting    int
	KVPermille int64
}

// Engine is the state of one backend. It is a pure state machine: Step is the
// only way it changes, and time comes only from Step's now argument.
type Engine struct {
	p       Params
	now     int64
	running []*stream // sorted by ID
	waiting []*stream // in arrival order
}

type stream struct {
	id   uint64
	plan Plan
	next int64 // when the next token (or the crash) is due
	sent int   // tokens sent so far
}

// NewEngine returns an idle engine. p must be valid.
func NewEngine(p Params) *Engine {
	return &Engine{p: p}
}

// SetParams changes the timing settings. Gaps and times to first token that
// are already scheduled keep their old values.
func (e *Engine) SetParams(p Params) { e.p = p }

// Step moves time to now, applies ev and returns the actions that fall due, in
// time order. Ties go to the lower ID. Time never moves backward: an earlier
// now is treated as the last now.
func (e *Engine) Step(now int64, ev Event) []Action {
	now = max(now, e.now)
	acts := e.advance(now, nil)
	switch ev := ev.(type) {
	case Arrive:
		e.waiting = append(e.waiting, &stream{id: ev.ID, plan: ev.Plan})
	case Cancel:
		e.remove(ev.ID)
	}
	acts = e.admit(now, acts)
	acts = e.advance(now, acts)
	e.now = now
	return acts
}

// NextDeadline is the time of the next scheduled action, if there is one.
func (e *Engine) NextDeadline() (int64, bool) {
	if s := e.due(); s != nil {
		return s.next, true
	}
	return 0, false
}

// Stats returns the current running and waiting counts and KV-cache use.
func (e *Engine) Stats() Stats {
	st := Stats{Running: len(e.running), Waiting: len(e.waiting)}
	if e.p.KVOverridePermille >= 0 {
		st.KVPermille = e.p.KVOverridePermille
		return st
	}
	var used int64
	for _, s := range e.running {
		used += int64(s.plan.PromptTokens + s.sent)
	}
	if e.p.KVCapacityTokens > 0 {
		st.KVPermille = min(1000, used*1000/e.p.KVCapacityTokens)
	}
	return st
}

// advance handles every running stream that is due at or before now, in time
// order. Streams that end free their slot at the time they end.
func (e *Engine) advance(now int64, acts []Action) []Action {
	for {
		s := e.due()
		if s == nil || s.next > now {
			return acts
		}
		t := s.next
		switch {
		case s.sent == s.plan.CrashAfter:
			e.remove(s.id)
			acts = append(acts, Action{Kind: ActCrashed, ID: s.id, At: t, Index: s.sent})
			acts = e.admit(t, acts)
		case s.sent+1 == s.plan.CompletionTokens:
			e.remove(s.id)
			s.sent++
			acts = append(acts,
				Action{Kind: ActToken, ID: s.id, At: t, Index: s.sent - 1},
				Action{Kind: ActFinished, ID: s.id, At: t, Index: s.sent})
			acts = e.admit(t, acts)
		default:
			acts = append(acts, Action{Kind: ActToken, ID: s.id, At: t, Index: s.sent})
			s.sent++
			s.next = t + e.gap()
		}
	}
}

// admit starts waiting streams, oldest first, while there are free slots.
func (e *Engine) admit(t int64, acts []Action) []Action {
	for len(e.waiting) > 0 && len(e.running) < e.p.MaxConcurrentDecodes {
		s := e.waiting[0]
		e.waiting = e.waiting[1:]
		s.next = t + e.p.TTFTBaseUS + e.p.TTFTPerPromptTokenUS*int64(s.plan.PromptTokens) + s.plan.SlowStartUS
		i, _ := slices.BinarySearchFunc(e.running, s.id, func(r *stream, id uint64) int {
			switch {
			case r.id < id:
				return -1
			case r.id > id:
				return 1
			}
			return 0
		})
		e.running = slices.Insert(e.running, i, s)
		acts = append(acts, Action{Kind: ActStarted, ID: s.id, At: t})
	}
	return acts
}

// gap is the time between two tokens of one stream, given how many streams
// are running now:
//
//	1,000,000 × (1000 + slowdown‰ × (running − 1)) ÷ (decode_tps × 1000) µs
func (e *Engine) gap() int64 {
	extra := e.p.SlowdownPermille * int64(max(len(e.running)-1, 0))
	return 1_000_000 * (1000 + extra) / (e.p.DecodeTPS * 1000)
}

// due returns the running stream with the earliest next time, or nil. The
// running list is sorted by ID, so the lowest ID wins a tie.
func (e *Engine) due() *stream {
	var best *stream
	for _, s := range e.running {
		if best == nil || s.next < best.next {
			best = s
		}
	}
	return best
}

func (e *Engine) remove(id uint64) {
	match := func(s *stream) bool { return s.id == id }
	e.running = slices.DeleteFunc(e.running, match)
	e.waiting = slices.DeleteFunc(e.waiting, match)
}
