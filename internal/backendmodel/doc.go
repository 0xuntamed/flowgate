// Package backendmodel is the latency and contention model of one backend. It
// is a pure state machine, Step(state, event, now) → actions, so the mock
// backend drives it with a real clock and replay drives it with a virtual
// clock (FR-TRC-05). All math is integer: see docs/decisions/0001.
//
// It must stay pure (spec 14.2 and 16.2). internal/archtest enforces this.
package backendmodel
