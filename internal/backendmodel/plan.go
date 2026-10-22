package backendmodel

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
	panic("not implemented")
}

// CountPromptTokens is the mock's own tokenizer: 4 tokens per message plus
// ⌈bytes ÷ 4⌉ per whitespace-separated word. It deliberately differs from the
// gateway's estimate, so the estimation error (FR-TOK-05) is real.
func CountPromptTokens(messages []string) int {
	panic("not implemented")
}

// TokenText returns token i of the request whose plan seed is seed. Every
// token after the first starts with a space, so the tokens join into words.
func TokenText(seed uint64, i int) string {
	panic("not implemented")
}
