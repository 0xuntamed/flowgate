package mockbackend

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/0xuntamed/flowgate/internal/backendmodel"
)

// sinkSize bounds the actions buffered for one stream. A client that falls
// this far behind is dropped, so one slow reader never blocks the engine.
const sinkSize = 64

// driver runs the backend model in real time. One goroutine owns the engine;
// handlers talk to it only through bounded channels.
type driver struct {
	start  time.Time
	arrive chan arrival
	cancel chan uint64
	params chan backendmodel.Params
	done   <-chan struct{}
	onSlow func()

	running, waiting, kvPermille atomic.Int64
}

type arrival struct {
	id   uint64
	plan backendmodel.Plan
	sink chan backendmodel.Action
}

func newDriver(ctx context.Context, p backendmodel.Params, onSlow func()) *driver {
	d := &driver{
		start:  time.Now(),
		arrive: make(chan arrival, 256),
		cancel: make(chan uint64, 256),
		params: make(chan backendmodel.Params, 1),
		done:   ctx.Done(),
		onSlow: onSlow,
	}
	go d.run(ctx, p)
	return d
}

// now is the engine's virtual time: microseconds since the driver started.
func (d *driver) now() int64 { return time.Since(d.start).Microseconds() }

func (d *driver) run(ctx context.Context, p backendmodel.Params) {
	eng := backendmodel.NewEngine(p)
	sinks := make(map[uint64]chan backendmodel.Action)
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()

	for {
		if next, ok := eng.NextDeadline(); ok {
			timer.Reset(time.Duration(next-d.now()) * time.Microsecond)
		} else {
			timer.Stop()
		}

		var acts []backendmodel.Action
		select {
		case <-ctx.Done():
			return
		case a := <-d.arrive:
			sinks[a.id] = a.sink
			acts = eng.Step(d.now(), backendmodel.Arrive{ID: a.id, Plan: a.plan})
		case id := <-d.cancel:
			delete(sinks, id)
			acts = eng.Step(d.now(), backendmodel.Cancel{ID: id})
		case p := <-d.params:
			eng.SetParams(p)
			acts = eng.Step(d.now(), backendmodel.Wake{})
		case <-timer.C:
			acts = eng.Step(d.now(), backendmodel.Wake{})
		}

		for len(acts) > 0 {
			a := acts[0]
			acts = acts[1:]
			sink, ok := sinks[a.ID]
			if !ok {
				continue
			}
			select {
			case sink <- a:
				if a.Kind == backendmodel.ActFinished || a.Kind == backendmodel.ActCrashed {
					delete(sinks, a.ID)
				}
			default:
				delete(sinks, a.ID)
				close(sink)
				d.onSlow()
				acts = append(acts, eng.Step(d.now(), backendmodel.Cancel{ID: a.ID})...)
			}
		}

		st := eng.Stats()
		d.running.Store(int64(st.Running))
		d.waiting.Store(int64(st.Waiting))
		d.kvPermille.Store(st.KVPermille)
	}
}

// submit hands a request to the engine. It fails if ctx or the driver ends
// first.
func (d *driver) submit(ctx context.Context, a arrival) bool {
	select {
	case d.arrive <- a:
		return true
	case <-ctx.Done():
	case <-d.done:
	}
	return false
}

// drop tells the engine that a request's client went away.
func (d *driver) drop(id uint64) {
	select {
	case d.cancel <- id:
	case <-d.done:
	}
}

// setParams changes the engine's timing settings.
func (d *driver) setParams(p backendmodel.Params) {
	select {
	case d.params <- p:
	case <-d.done:
	}
}
