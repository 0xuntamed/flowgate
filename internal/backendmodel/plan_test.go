package backendmodel

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var behavior = Behavior{
	Seed:                  7,
	CompletionMin:         10,
	CompletionMax:         100,
	ErrorRatePermille:     100,
	SlowStartRatePermille: 200,
	SlowStartExtraUS:      2_000_000,
	CrashRatePermille:     50,
	CrashAfterTokens:      20,
}

func body(i int) []byte { return fmt.Appendf(nil, `{"messages":[{"content":"request %d"}]}`, i) }

func TestBehaviorValidate(t *testing.T) {
	require.NoError(t, behavior.Validate())
	bad := behavior
	bad.CompletionMin, bad.ErrorRatePermille, bad.CrashAfterTokens = 0, 1001, -1
	err := bad.Validate()
	assert.ErrorContains(t, err, "completion length range")
	assert.ErrorContains(t, err, "error rate")
	assert.ErrorContains(t, err, "crash after tokens")
}

// T0-05 (plan part): the same seed and body give the same plan. A different
// seed or body gives a different one.
func TestPlanIsDeterministic(t *testing.T) {
	r := Request{Body: body(1), PromptTokens: 12}
	first := NewPlan(behavior, r)
	assert.Equal(t, first, NewPlan(behavior, r))

	other := behavior
	other.Seed = 8
	assert.NotEqual(t, first.Seed, NewPlan(other, r).Seed)

	r.Body = body(2)
	assert.NotEqual(t, first.Seed, NewPlan(behavior, r).Seed)
}

func TestCompletionLength(t *testing.T) {
	b := behavior
	b.CompletionMin, b.CompletionMax = 10, 12
	seen := map[int]bool{}
	for i := range 1000 {
		n := NewPlan(b, Request{Body: body(i)}).CompletionTokens
		require.GreaterOrEqual(t, n, 10)
		require.LessOrEqual(t, n, 12)
		seen[n] = true
	}
	assert.Len(t, seen, 3, "every length in the range is drawn")

	p := NewPlan(b, Request{Body: body(1), CompletionOverride: 50})
	assert.Equal(t, 50, p.CompletionTokens, "override wins")
	assert.False(t, p.Truncated)

	p = NewPlan(b, Request{Body: body(1), CompletionOverride: 50, MaxTokens: 20})
	assert.Equal(t, 20, p.CompletionTokens, "max_tokens caps the override")
	assert.True(t, p.Truncated)

	p = NewPlan(b, Request{Body: body(1), MaxTokens: 5})
	assert.Equal(t, 5, p.CompletionTokens, "max_tokens caps the sample")
	assert.True(t, p.Truncated)
}

// T0-06 (plan part): fault rates over 10,000 distinct requests. The counts
// are golden: they change only if the random stream changes, which would also
// change every recorded replay.
func TestFaultRates(t *testing.T) {
	var errs, slow, crash int
	for i := range 10_000 {
		p := NewPlan(behavior, Request{Body: body(i)})
		if p.Error {
			errs++
		}
		if p.SlowStartUS > 0 {
			assert.Equal(t, behavior.SlowStartExtraUS, p.SlowStartUS)
			slow++
		}
		if p.CrashAfter >= 0 {
			assert.Equal(t, behavior.CrashAfterTokens, p.CrashAfter)
			crash++
		}
	}
	assert.InDelta(t, 1000, errs, 100, "error rate 100‰ within ±1%")
	assert.InDelta(t, 2000, slow, 100, "slow start rate 200‰ within ±1%")
	assert.InDelta(t, 500, crash, 100, "crash rate 50‰ within ±1%")
	assert.Equal(t, [3]int{goldenErrors, goldenSlow, goldenCrash}, [3]int{errs, slow, crash}, "golden counts")
}

const goldenErrors, goldenSlow, goldenCrash = 1002, 1952, 477

// Every value is drawn in a fixed order whatever the settings, so changing one
// rate never changes another fault's decisions.
func TestRatesAreIndependent(t *testing.T) {
	louder := behavior
	louder.ErrorRatePermille = 900
	for i := range 1000 {
		r := Request{Body: body(i)}
		a, b := NewPlan(behavior, r), NewPlan(louder, r)
		require.Equal(t, a.SlowStartUS, b.SlowStartUS)
		require.Equal(t, a.CrashAfter, b.CrashAfter)
		require.Equal(t, a.CompletionTokens, b.CompletionTokens)
	}
}

func TestCountPromptTokens(t *testing.T) {
	assert.Equal(t, 0, CountPromptTokens(nil))
	assert.Equal(t, 4+2+2, CountPromptTokens([]string{"hello world"}))
	assert.Equal(t, (4+3)+4, CountPromptTokens([]string{"abcdefghi", ""}))
	assert.Equal(t, 4+1+1, CountPromptTokens([]string{"  a\n\tb  "}))
}

func TestTokenText(t *testing.T) {
	assert.Equal(t, TokenText(42, 3), TokenText(42, 3))
	assert.False(t, strings.HasPrefix(TokenText(42, 0), " "), "first token has no leading space")

	words := map[string]bool{}
	var a, b strings.Builder
	for i := range 1000 {
		tok := TokenText(42, i)
		if i > 0 {
			require.True(t, strings.HasPrefix(tok, " "), "token %d starts with a space", i)
		}
		words[strings.TrimSpace(tok)] = true
		a.WriteString(tok)
		b.WriteString(TokenText(43, i))
	}
	assert.GreaterOrEqual(t, len(words), 20, "tokens vary")
	assert.NotEqual(t, a.String(), b.String(), "different seeds give different text")
}
