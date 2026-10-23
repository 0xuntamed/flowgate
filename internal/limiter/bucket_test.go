package limiter

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
)

const s = 1000 // one second in ms

// T3-01: the worked example of spec section 8, row by row. Tenant B: burst
// 10,000, refill 6,000 tokens per minute (0.1 token per ms).
func TestWorkedExample(t *testing.T) {
	b := NewBucket(Policy{TokensPerMinute: 6_000, BurstTokens: 10_000}, 0)
	level := func(now int64) int64 {
		l, ok := b.Level(now)
		require.True(t, ok)
		return l
	}
	assert.Equal(t, int64(10_000), level(0), "starts full")

	d := b.Reserve(0, 800+1_200)
	require.True(t, d.OK, "reserve 2,000")
	assert.Equal(t, int64(8_000), level(0))

	st := b.Settle(4*s, 2_000, 800+350)
	assert.Equal(t, Settlement{Refund: 850}, st)
	assert.Equal(t, int64(9_250), level(4*s), "refund 850 and refill 400")

	d = b.Reserve(4*s, 8_000+2_000)
	assert.False(t, d.OK, "10,000 is more than the 9,250 in the bucket")
	assert.False(t, d.TooLarge, "but it fits the capacity, so it can succeed later")
	assert.Equal(t, int64(7_500), d.RetryAfterMs, "(10,000 − 9,250) ÷ 0.1")
	assert.Equal(t, int64(8), RetryAfterSeconds(d.RetryAfterMs), "header: 8")
	assert.Equal(t, int64(9_250), level(4*s), "a denied reservation takes nothing")

	d = b.Reserve(4*s, 9_500+1_000)
	assert.True(t, d.TooLarge, "10,500 is above the capacity of 10,000: permanent (FR-QUO-08)")
	assert.False(t, d.OK)
	assert.Zero(t, d.RetryAfterMs, "no Retry-After for a permanent reject")

	assert.True(t, b.Reserve(4*s+7_500, 10_000).OK, "after the Retry-After the reservation fits")
}

func TestRetryAfterSeconds(t *testing.T) {
	assert.Equal(t, int64(0), RetryAfterSeconds(0))
	assert.Equal(t, int64(1), RetryAfterSeconds(1))
	assert.Equal(t, int64(1), RetryAfterSeconds(1000))
	assert.Equal(t, int64(2), RetryAfterSeconds(1001))
}

// T3-02: the rest of the bucket's behavior.
func TestUnlimited(t *testing.T) {
	b := NewBucket(Policy{}, 0)
	for range 100 {
		require.True(t, b.Reserve(0, 1_000_000_000).OK)
	}
	_, ok := b.Level(0)
	assert.False(t, ok, "an unlimited bucket has no level")
	assert.Equal(t, Settlement{Extra: 5}, b.Settle(0, 10, 15), "settlement still reports the correction")
}

func TestRefillStopsAtCapacity(t *testing.T) {
	b := NewBucket(Policy{TokensPerMinute: 60_000, BurstTokens: 1_000}, 0) // 1 token per ms
	require.True(t, b.Reserve(0, 1_000).OK)
	l, _ := b.Level(500)
	assert.Equal(t, int64(500), l)
	l, _ = b.Level(5 * s)
	assert.Equal(t, int64(1_000), l, "capped at capacity")
	b.Settle(5*s, 1_000, 0)
	l, _ = b.Level(5 * s)
	assert.Equal(t, int64(1_000), l, "a refund cannot push past capacity either (INV-2)")
}

func TestDebtDelaysTheNextReservation(t *testing.T) {
	b := NewBucket(Policy{TokensPerMinute: 60_000, BurstTokens: 1_000}, 0)
	require.True(t, b.Reserve(0, 1_000).OK)
	st := b.Settle(0, 1_000, 1_500) // used 500 more than reserved
	assert.Equal(t, Settlement{Extra: 500}, st)
	l, _ := b.Level(0)
	assert.Equal(t, int64(-500), l, "the bucket goes into debt")

	d := b.Reserve(0, 100)
	assert.False(t, d.OK)
	assert.Equal(t, int64(600), d.RetryAfterMs, "the debt is repaid before the 100 tokens refill")
	assert.True(t, b.Reserve(600, 100).OK)
}

func TestFractionalRefillIsExact(t *testing.T) {
	b := NewBucket(Policy{TokensPerMinute: 1, BurstTokens: 1}, 0) // one token per minute
	require.True(t, b.Reserve(0, 1).OK)
	assert.False(t, b.Reserve(59_999, 1).OK, "one ms short")
	d := b.Reserve(59_999, 1)
	assert.Equal(t, int64(1), d.RetryAfterMs)
	assert.True(t, b.Reserve(60_000, 1).OK, "exactly one minute later")
}

func TestPolicyChange(t *testing.T) {
	b := NewBucket(Policy{TokensPerMinute: 6_000, BurstTokens: 10_000}, 0)
	require.True(t, b.Reserve(0, 2_000).OK)
	b.SetPolicy(Policy{TokensPerMinute: 6_000, BurstTokens: 5_000}, 0)
	l, _ := b.Level(0)
	assert.Equal(t, int64(5_000), l, "the level is clamped to the new capacity")

	b.SetPolicy(Policy{TokensPerMinute: 60_000, BurstTokens: 50_000}, 0)
	l, _ = b.Level(0)
	assert.Equal(t, int64(5_000), l, "a larger capacity keeps the level")

	u := NewBucket(Policy{}, 0)
	u.SetPolicy(Policy{TokensPerMinute: 6_000, BurstTokens: 10_000}, 0)
	l, _ = u.Level(0)
	assert.Equal(t, int64(10_000), l, "a bucket that was unlimited starts full")
}

func TestLongIdleDoesNotOverflow(t *testing.T) {
	b := NewBucket(Policy{TokensPerMinute: 1_000_000_000, BurstTokens: MaxBurstTokens}, 0)
	require.True(t, b.Reserve(0, MaxBurstTokens).OK)
	l, _ := b.Level(1 << 60)
	assert.Equal(t, int64(MaxBurstTokens), l)
}

func TestTimeNeverMovesBackward(t *testing.T) {
	b := NewBucket(Policy{TokensPerMinute: 60_000, BurstTokens: 1_000}, 10*s)
	require.True(t, b.Reserve(10*s, 1_000).OK)
	l, _ := b.Level(5 * s)
	assert.Equal(t, int64(0), l, "an earlier now is treated as the last one")
}

// T3-04: properties over random reservations, settlements and time steps.
// INV-2: the level never exceeds capacity. INV-1: reserved − refund + extra =
// actual for every request. INV-3: the tokens used by requests reserved in any
// window are at most capacity + refill × window plus the settle tolerance:
// those requests' overruns, and the refunds settled inside the window (a
// refund of an earlier reservation can be spent again at once).
func TestBucketProperties(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p := Policy{
			TokensPerMinute: rapid.Int64Range(1, 1_000_000).Draw(t, "tpm"),
			BurstTokens:     rapid.Int64Range(1, 1_000_000).Draw(t, "burst"),
		}
		b := NewBucket(p, 0)
		type open struct{ reserved, at int64 }
		var running []open
		type settled struct{ at, settledAt, actual, extra, refund int64 }
		var done []settled
		now := int64(0)

		for range rapid.IntRange(1, 200).Draw(t, "steps") {
			switch rapid.IntRange(0, 2).Draw(t, "op") {
			case 0:
				now += rapid.Int64Range(0, 120_000).Draw(t, "dt")
			case 1:
				tokens := rapid.Int64Range(0, p.BurstTokens+10).Draw(t, "tokens")
				d := b.Reserve(now, tokens)
				if tokens > p.BurstTokens && !d.TooLarge {
					t.Fatalf("reservation %d above capacity %d not refused as too large", tokens, p.BurstTokens)
				}
				if d.OK {
					running = append(running, open{tokens, now})
				}
			case 2:
				if len(running) == 0 {
					continue
				}
				i := rapid.IntRange(0, len(running)-1).Draw(t, "which")
				r := running[i]
				running = append(running[:i], running[i+1:]...)
				actual := rapid.Int64Range(0, 2*r.reserved+1).Draw(t, "actual")
				st := b.Settle(now, r.reserved, actual)
				if r.reserved-st.Refund+st.Extra != actual {
					t.Fatalf("INV-1: reserved %d − refund %d + extra %d ≠ actual %d", r.reserved, st.Refund, st.Extra, actual)
				}
				done = append(done, settled{r.at, now, actual, st.Extra, st.Refund})
			}
			if l, _ := b.Level(now); l > p.BurstTokens {
				t.Fatalf("INV-2: level %d above capacity %d", l, p.BurstTokens)
			}
		}

		// INV-3 over every window [from, to] between two reservation times.
		for i := range done {
			for j := range done {
				from, to := done[i].at, done[j].at
				if to < from {
					continue
				}
				var used, tolerance int64
				for _, d := range done {
					if d.at >= from && d.at <= to {
						used += d.actual
						tolerance += d.extra
					}
					if d.settledAt >= from && d.settledAt <= to {
						tolerance += d.refund
					}
				}
				bound := p.BurstTokens + (p.TokensPerMinute*(to-from)+UnitsPerToken-1)/UnitsPerToken + tolerance
				if used > bound {
					t.Fatalf("INV-3: %d tokens in [%d, %d] above %d", used, from, to, bound)
				}
			}
		}
	})
}
