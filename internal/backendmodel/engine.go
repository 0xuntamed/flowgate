package backendmodel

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
	p Params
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
	panic("not implemented")
}

// NextDeadline is the time of the next scheduled action, if there is one.
func (e *Engine) NextDeadline() (int64, bool) {
	panic("not implemented")
}

// Stats returns the current running and waiting counts and KV-cache use.
func (e *Engine) Stats() Stats {
	panic("not implemented")
}
