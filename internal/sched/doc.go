// Package sched is the scheduler core: a pure state machine,
// Step(state, event, now) → (state, actions). It is built in Phase 3.
//
// It must stay pure (spec 14.2 and 16.2). internal/archtest enforces this.
package sched
