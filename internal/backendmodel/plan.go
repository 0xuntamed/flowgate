package backendmodel

import (
	"hash/fnv"
	"math/bits"
	"strings"
)

// Request is what the model needs to know about one request.
type Request struct {
	Body               []byte // raw request body; it seeds the request's randomness
	PromptTokens       int
	MaxTokens          int // 0 means no limit
	CompletionOverride int // 0 means none; from the body field mock.completion_tokens
}

// Plan is everything decided about a request when it arrives. The same seed
// and body always give the same plan.
type Plan struct {
	Seed             uint64 // per-request seed for the token text
	PromptTokens     int
	CompletionTokens int
	Truncated        bool  // the completion was cut by max_tokens (finish reason "length")
	Error            bool  // fail before any byte is sent
	SlowStartUS      int64 // extra time to first token; 0 if none
	CrashAfter       int   // abort after this many tokens; -1 if no crash
}

// NewPlan decides the plan for request r.
func NewPlan(b Behavior, r Request) Plan {
	h := fnv.New64a()
	h.Write(r.Body)
	seed := mix(b.Seed) ^ h.Sum64()
	rng := splitmix64(seed)

	// Draw every value in a fixed order, whatever the settings, so that
	// changing one rate never shifts another fault's decisions.
	span := uint64(max(b.CompletionMax-b.CompletionMin, 0)) + 1
	sampled := b.CompletionMin + int(rng.below(span))
	errorDraw := int64(rng.below(1000))
	slowDraw := int64(rng.below(1000))
	crashDraw := int64(rng.below(1000))

	p := Plan{Seed: seed, PromptTokens: r.PromptTokens, CompletionTokens: sampled, CrashAfter: -1}
	if r.CompletionOverride > 0 {
		p.CompletionTokens = r.CompletionOverride
	}
	if r.MaxTokens > 0 && p.CompletionTokens > r.MaxTokens {
		p.CompletionTokens, p.Truncated = r.MaxTokens, true
	}
	p.CompletionTokens = max(p.CompletionTokens, 1)
	p.Error = errorDraw < b.ErrorRatePermille
	if slowDraw < b.SlowStartRatePermille {
		p.SlowStartUS = b.SlowStartExtraUS
	}
	if crashDraw < b.CrashRatePermille {
		p.CrashAfter = b.CrashAfterTokens
	}
	return p
}

// CountPromptTokens is the mock's own tokenizer: 4 tokens per message plus
// ⌈bytes ÷ 4⌉ per whitespace-separated word. It deliberately differs from the
// gateway's estimate, so the estimation error (FR-TOK-05) is real.
func CountPromptTokens(messages []string) int {
	n := 0
	for _, m := range messages {
		n += 4
		for w := range strings.FieldsSeq(m) {
			n += (len(w) + 3) / 4
		}
	}
	return n
}

// TokenText returns token i of the request whose plan seed is seed. Every
// token after the first starts with a space, so the tokens join into words.
func TokenText(seed uint64, i int) string {
	rng := splitmix64(seed + uint64(i)*golden)
	w := words[rng.below(uint64(len(words)))]
	if i == 0 {
		return w
	}
	return " " + w
}

const golden = 0x9e3779b97f4a7c15

// splitmix64 is a small, fully specified PRNG. Unlike math/rand, its output
// can never change between Go versions, which golden files and replay hashes
// rely on.
type splitmix64 uint64

func (s *splitmix64) next() uint64 {
	*s += golden
	z := uint64(*s)
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

// below returns a number in [0, n), using the high bits of a 128-bit product.
// The bias is at most n ÷ 2⁶⁴.
func (s *splitmix64) below(n uint64) uint64 {
	hi, _ := bits.Mul64(s.next(), n)
	return hi
}

func mix(x uint64) uint64 {
	s := splitmix64(x)
	return s.next()
}

var words = []string{
	"the", "gateway", "routes", "each", "request", "to", "a", "backend", "pool",
	"and", "keeps", "every", "tenant", "within", "its", "fair", "share", "of",
	"tokens", "while", "streams", "flow", "back", "to", "clients", "without",
	"delay", "queues", "stay", "short", "when", "load", "rises", "so", "latency",
	"remains", "stable", "for", "chat", "users", "batch", "jobs", "wait", "their",
	"turn", "quotas", "refill", "over", "time", "canary", "traffic", "tests",
	"new", "models", "safely", "replay", "shows", "what", "would", "happen",
	"before", "release", "today", "always",
}
