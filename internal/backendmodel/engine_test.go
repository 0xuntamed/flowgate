package backendmodel

import (
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// base has no time to first token and no slowdown: tests turn on what they
// measure.
var base = Params{
	DecodeTPS:            50, // one token every 20 ms
	MaxConcurrentDecodes: 4,
	KVCapacityTokens:     1 << 20,
	KVOverridePermille:   -1,
}

func plan(prompt, completion int) Plan {
	return Plan{PromptTokens: prompt, CompletionTokens: completion, CrashAfter: -1}
}

type timed struct {
	at int64
	ev Event
}

// run feeds evs (sorted by time) and wakes the engine at every deadline until
// it is idle. It returns every action in order.
func run(e *Engine, evs ...timed) []Action {
	var acts []Action
	for i := 0; ; {
		next, ok := e.NextDeadline()
		if i < len(evs) && (!ok || evs[i].at <= next) {
			acts = append(acts, e.Step(evs[i].at, evs[i].ev)...)
			i++
			continue
		}
		if !ok {
			return acts
		}
		acts = append(acts, e.Step(next, Wake{})...)
	}
}

func tokenTimes(acts []Action, id uint64) []int64 {
	var ts []int64
	for _, a := range acts {
		if a.Kind == ActToken && a.ID == id {
			ts = append(ts, a.At)
		}
	}
	return ts
}

func TestParamsValidate(t *testing.T) {
	require.NoError(t, base.Validate())
	bad := base
	bad.DecodeTPS, bad.MaxConcurrentDecodes, bad.KVOverridePermille = 0, 0, 1001
	err := bad.Validate()
	assert.ErrorContains(t, err, "decode tokens per second")
	assert.ErrorContains(t, err, "max concurrent decodes")
	assert.ErrorContains(t, err, "KV override")
}

// T0-01: time to first token = base + per-token × prompt tokens.
func TestTimeToFirstToken(t *testing.T) {
	p := base
	p.TTFTBaseUS, p.TTFTPerPromptTokenUS = 100_000, 200

	acts := run(NewEngine(p), timed{0, Arrive{ID: 1, Plan: plan(1000, 3)}})
	assert.Equal(t, []Action{
		{Kind: ActStarted, ID: 1, At: 0},
		{Kind: ActToken, ID: 1, At: 300_000, Index: 0},
		{Kind: ActToken, ID: 1, At: 320_000, Index: 1},
		{Kind: ActToken, ID: 1, At: 340_000, Index: 2},
		{Kind: ActFinished, ID: 1, At: 340_000, Index: 3},
	}, acts)
}

func TestSlowStartAddsToTimeToFirstToken(t *testing.T) {
	p := base
	p.TTFTBaseUS = 100_000
	pl := plan(0, 1)
	pl.SlowStartUS = 2_000_000

	ts := tokenTimes(run(NewEngine(p), timed{0, Arrive{ID: 1, Plan: pl}}), 1)
	assert.Equal(t, []int64{2_100_000}, ts)
}

// T0-02: a stream alone decodes at DecodeTPS.
func TestDecodeRateAlone(t *testing.T) {
	ts := tokenTimes(run(NewEngine(base), timed{0, Arrive{ID: 1, Plan: plan(0, 100)}}), 1)
	require.Len(t, ts, 100)
	for i := 1; i < len(ts); i++ {
		assert.Equal(t, int64(20_000), ts[i]-ts[i-1], "gap before token %d", i)
	}
	assert.Equal(t, int64(99*20_000), ts[99]-ts[0])
}

// T0-02: with slowdown 50‰, each extra running stream adds 5% to the gap.
// Three streams: 20 ms × 1.10 = 22 ms.
func TestDecodeSlowsDownWithConcurrency(t *testing.T) {
	p := base
	p.SlowdownPermille = 50

	acts := run(NewEngine(p),
		timed{0, Arrive{ID: 1, Plan: plan(0, 10)}},
		timed{0, Arrive{ID: 2, Plan: plan(0, 10)}},
		timed{0, Arrive{ID: 3, Plan: plan(0, 10)}},
	)
	for id := uint64(1); id <= 3; id++ {
		ts := tokenTimes(acts, id)
		require.Len(t, ts, 10)
		// The first gap was set before all three were running.
		for i := 2; i < len(ts); i++ {
			assert.Equal(t, int64(22_000), ts[i]-ts[i-1], "stream %d, gap before token %d", id, i)
		}
	}
}

// T0-03: above MaxConcurrentDecodes, requests wait and start in FIFO order
// as slots free up.
func TestWaitingQueueIsFIFO(t *testing.T) {
	p := base
	p.MaxConcurrentDecodes = 2
	e := NewEngine(p)

	var acts []Action
	for id := uint64(1); id <= 4; id++ {
		acts = append(acts, e.Step(0, Arrive{ID: id, Plan: plan(0, 2)})...)
	}
	assert.Equal(t, Stats{Running: 2, Waiting: 2, KVPermille: 0}, e.Stats())

	acts = append(acts, run(e)...)
	var starts []Action
	for _, a := range acts {
		if a.Kind == ActStarted {
			starts = append(starts, a)
		}
	}
	assert.Equal(t, []Action{
		{Kind: ActStarted, ID: 1, At: 0},
		{Kind: ActStarted, ID: 2, At: 0},
		{Kind: ActStarted, ID: 3, At: 20_000},
		{Kind: ActStarted, ID: 4, At: 20_000},
	}, starts)
	assert.Equal(t, Stats{}, e.Stats())
}

// T0-04: KV-cache use counts prompt and generated tokens of running streams.
func TestKVCacheUse(t *testing.T) {
	p := base
	p.KVCapacityTokens = 1000
	e := NewEngine(p)

	e.Step(0, Arrive{ID: 1, Plan: plan(100, 50)}) // first token at once: 100 + 1
	assert.Equal(t, int64(101), e.Stats().KVPermille)
	e.Step(0, Arrive{ID: 2, Plan: plan(100, 50)})
	assert.Equal(t, int64(202), e.Stats().KVPermille)
	e.Step(40_000, Wake{}) // two more tokens each
	assert.Equal(t, int64(206), e.Stats().KVPermille)

	e.Step(40_000, Arrive{ID: 3, Plan: plan(5000, 50)})
	assert.Equal(t, int64(1000), e.Stats().KVPermille, "capped at 100%")

	p.KVOverridePermille = 900
	e.SetParams(p)
	assert.Equal(t, int64(900), e.Stats().KVPermille, "override wins")
}

func TestCancelFreesSlot(t *testing.T) {
	p := base
	p.MaxConcurrentDecodes = 1
	acts := run(NewEngine(p),
		timed{0, Arrive{ID: 1, Plan: plan(0, 100)}},
		timed{0, Arrive{ID: 2, Plan: plan(0, 1)}},
		timed{0, Arrive{ID: 3, Plan: plan(0, 1)}},
		timed{1_000, Cancel{ID: 2}}, // still waiting
		timed{5_000, Cancel{ID: 1}}, // running
	)
	assert.Equal(t, []Action{
		{Kind: ActStarted, ID: 1, At: 0},
		{Kind: ActToken, ID: 1, At: 0, Index: 0},
		{Kind: ActStarted, ID: 3, At: 5_000},
		{Kind: ActToken, ID: 3, At: 5_000, Index: 0},
		{Kind: ActFinished, ID: 3, At: 5_000, Index: 1},
	}, acts)
}

func TestCancelUnknownIDIsIgnored(t *testing.T) {
	e := NewEngine(base)
	assert.Empty(t, e.Step(0, Cancel{ID: 9}))
	_, ok := e.NextDeadline()
	assert.False(t, ok)
}

// The crash fires when the token after CrashAfter is due.
func TestCrashAfterTokens(t *testing.T) {
	pl := plan(0, 5)
	pl.CrashAfter = 2
	acts := run(NewEngine(base), timed{0, Arrive{ID: 1, Plan: pl}})
	assert.Equal(t, []Action{
		{Kind: ActStarted, ID: 1, At: 0},
		{Kind: ActToken, ID: 1, At: 0, Index: 0},
		{Kind: ActToken, ID: 1, At: 20_000, Index: 1},
		{Kind: ActCrashed, ID: 1, At: 40_000, Index: 2},
	}, acts)
}

func TestCrashAfterTheLastTokenNeverFires(t *testing.T) {
	pl := plan(0, 2)
	pl.CrashAfter = 2
	acts := run(NewEngine(base), timed{0, Arrive{ID: 1, Plan: pl}})
	assert.Equal(t, ActFinished, acts[len(acts)-1].Kind)
}

func TestTimeNeverMovesBackward(t *testing.T) {
	e := NewEngine(base)
	e.Step(100_000, Arrive{ID: 1, Plan: plan(0, 2)})
	acts := e.Step(50_000, Wake{})
	assert.Empty(t, acts)
	next, ok := e.NextDeadline()
	require.True(t, ok)
	assert.Equal(t, int64(120_000), next)
}

// T0-05 (engine part): the same events always give the same actions.
func TestEngineIsDeterministic(t *testing.T) {
	p := base
	p.TTFTBaseUS, p.TTFTPerPromptTokenUS, p.SlowdownPermille, p.MaxConcurrentDecodes = 50_000, 100, 40, 8

	rng := rand.New(rand.NewPCG(1, 2))
	var evs []timed
	var at int64
	for id := uint64(1); id <= 300; id++ {
		at += rng.Int64N(30_000)
		pl := plan(rng.IntN(2000), 1+rng.IntN(200))
		if rng.IntN(10) == 0 {
			pl.CrashAfter = rng.IntN(20)
		}
		evs = append(evs, timed{at, Arrive{ID: id, Plan: pl}})
		if rng.IntN(8) == 0 {
			evs = append(evs, timed{at, Cancel{ID: id - uint64(rng.IntN(int(id)))}})
		}
	}

	first := run(NewEngine(p), evs...)
	require.NotEmpty(t, first)
	for range 20 {
		assert.Equal(t, first, run(NewEngine(p), evs...))
	}
}
