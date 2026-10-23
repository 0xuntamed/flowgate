// Package limiter holds the per-tenant token bucket (spec section 8) and the
// daily token cap. It is pure: time comes only from the now arguments, in
// milliseconds, and all arithmetic is integer, so the same inputs always give
// the same results.
//
// It must stay pure (spec 14.2 and 16.2). internal/archtest enforces this.
package limiter

// UnitsPerToken is the bucket's fixed-point unit: 1/60,000 of a token. A refill
// of tokens_per_minute is then exactly tokens_per_minute units per
// millisecond, with no rounding.
const UnitsPerToken = 60_000

// MaxBurstTokens bounds BurstTokens so that the level in units fits an int64
// with room to spare.
const MaxBurstTokens = 1_000_000_000_000

// Policy is a tenant's bucket: capacity BurstTokens, refilled at
// TokensPerMinute. Both zero means unlimited (FR-QUO-09).
type Policy struct {
	TokensPerMinute int64
	BurstTokens     int64
}

// Unlimited reports whether the policy limits nothing.
func (p Policy) Unlimited() bool { return p.TokensPerMinute == 0 && p.BurstTokens == 0 }

// Decision is the answer to a reservation.
type Decision struct {
	OK           bool
	TooLarge     bool  // the reservation exceeds the capacity: it can never succeed (FR-QUO-08)
	RetryAfterMs int64 // when !OK and !TooLarge: when the bucket will cover it, if nothing else changes
}

// Settlement says how a finished request's reservation was corrected. For
// every request, reserved − Refund + Extra = actual (INV-1).
type Settlement struct {
	Refund int64 // tokens given back: reserved − actual, if positive
	Extra  int64 // tokens charged on top: actual − reserved, if positive
}

// Bucket is one tenant's token bucket.
type Bucket struct {
	p     Policy
	level int64 // units; negative is debt
	at    int64 // ms of the last refill
}

// NewBucket returns a full bucket.
func NewBucket(p Policy, now int64) Bucket {
	return Bucket{p: p, level: p.BurstTokens * UnitsPerToken, at: now}
}

// SetPolicy changes the policy. The level is kept, clamped to the new
// capacity (FR-QUO-05); a bucket that was unlimited starts full.
func (b *Bucket) SetPolicy(p Policy, now int64) {
	if b.p.Unlimited() {
		*b = NewBucket(p, max(now, b.at))
		return
	}
	b.refill(now)
	b.p = p
	b.level = min(b.level, b.capacity())
}

// Reserve takes tokens from the bucket if it holds enough.
func (b *Bucket) Reserve(now, tokens int64) Decision {
	if b.p.Unlimited() {
		return Decision{OK: true}
	}
	if tokens > b.p.BurstTokens {
		return Decision{TooLarge: true}
	}
	b.refill(now)
	need := tokens * UnitsPerToken
	if b.level >= need {
		b.level -= need
		return Decision{OK: true}
	}
	return Decision{RetryAfterMs: ceilDiv(need-b.level, b.p.TokensPerMinute)}
}

// Settle corrects a finished request's reservation to what it used (FR-TOK-03,
// FR-TOK-04). The level is capped at capacity and may go negative.
func (b *Bucket) Settle(now, reserved, actual int64) Settlement {
	st := Settlement{Refund: max(reserved-actual, 0), Extra: max(actual-reserved, 0)}
	if b.p.Unlimited() {
		return st
	}
	b.refill(now)
	b.level = min(b.level+(st.Refund-st.Extra)*UnitsPerToken, b.capacity())
	return st
}

// Level returns the tokens in the bucket at now, rounded toward −∞, or false
// if the bucket is unlimited.
func (b *Bucket) Level(now int64) (int64, bool) {
	if b.p.Unlimited() {
		return 0, false
	}
	b.refill(now)
	l := b.level / UnitsPerToken
	if b.level%UnitsPerToken < 0 {
		l--
	}
	return l, true
}

// refill adds the tokens earned since the last refill, up to capacity. Time
// never moves backward.
func (b *Bucket) refill(now int64) {
	if now <= b.at {
		return
	}
	elapsed := now - b.at
	b.at = now
	gap := b.capacity() - b.level
	if gap <= 0 {
		return
	}
	// Compare before multiplying: a long idle would overflow tpm × elapsed.
	if elapsed >= ceilDiv(gap, b.p.TokensPerMinute) {
		b.level = b.capacity()
		return
	}
	b.level += b.p.TokensPerMinute * elapsed
}

func (b *Bucket) capacity() int64 { return b.p.BurstTokens * UnitsPerToken }

// RetryAfterSeconds turns a delay in milliseconds into the Retry-After header
// value: whole seconds, rounded up (spec 8).
func RetryAfterSeconds(ms int64) int64 { return ceilDiv(max(ms, 0), 1000) }

// ceilDiv is ⌈a ÷ b⌉ for a ≥ 0 and b > 0.
func ceilDiv(a, b int64) int64 { return (a + b - 1) / b }
