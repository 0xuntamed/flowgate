package tenant

import (
	"errors"
	"fmt"

	"github.com/0xuntamed/flowgate/internal/limiter"
)

// QuotaPolicy is a tenant's quotas and queue limits (FR-QUO-01 to 04, 09,
// FR-SCH-05, FR-TOK-02). A nil limit is unlimited.
type QuotaPolicy struct {
	TokensPerMinute  *int64 `json:"tokens_per_minute"` // set together with BurstTokens
	BurstTokens      *int64 `json:"burst_tokens"`
	DailyTokenCap    *int64 `json:"daily_token_cap"`
	MaxConcurrent    *int   `json:"max_concurrent"`
	MaxQueueDepth    int    `json:"max_queue_depth"`
	QueueTimeoutMS   int    `json:"queue_timeout_ms"`
	DefaultMaxTokens int    `json:"default_max_tokens"` // reserved when a request sets no max_tokens
	MaxTokensLimit   *int   `json:"max_tokens_limit"`   // caps the max_tokens a reservation uses
}

// DefaultQuota is what a new tenant gets: no token limits, a 1,000-deep
// queue, a 30 s queue timeout and 1,024 default max tokens.
func DefaultQuota() QuotaPolicy {
	return QuotaPolicy{MaxQueueDepth: 1000, QueueTimeoutMS: 30_000, DefaultMaxTokens: 1024}
}

// Validate reports every bad setting.
func (q QuotaPolicy) Validate() error {
	var errs []error
	bad := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	if (q.TokensPerMinute == nil) != (q.BurstTokens == nil) {
		bad("tokens_per_minute and burst_tokens must be set together (both null means unlimited)")
	}
	if v := q.TokensPerMinute; v != nil && (*v < 1 || *v > 1_000_000_000_000) {
		bad("tokens_per_minute must be 1 to 10^12")
	}
	if v := q.BurstTokens; v != nil && (*v < 1 || *v > limiter.MaxBurstTokens) {
		bad("burst_tokens must be 1 to 10^12")
	}
	if v := q.DailyTokenCap; v != nil && *v < 1 {
		bad("daily_token_cap must be at least 1, or null for none")
	}
	if v := q.MaxConcurrent; v != nil && *v < 1 {
		bad("max_concurrent must be at least 1, or null for unlimited")
	}
	if q.MaxQueueDepth < 1 || q.MaxQueueDepth > 1_000_000 {
		bad("max_queue_depth must be 1 to 1,000,000 (queues are always bounded)")
	}
	if q.QueueTimeoutMS < 1 || q.QueueTimeoutMS > 3_600_000 {
		bad("queue_timeout_ms must be 1 to 3,600,000")
	}
	if q.DefaultMaxTokens < 1 || q.DefaultMaxTokens > 10_000_000 {
		bad("default_max_tokens must be 1 to 10,000,000")
	}
	if v := q.MaxTokensLimit; v != nil && *v < 1 {
		bad("max_tokens_limit must be at least 1, or null for none")
	}
	return errors.Join(errs...)
}

// EffectiveMaxTokens is the max_tokens a reservation uses: the request's
// own (0 if it set none), or the default, capped by the limit (FR-TOK-02).
func (q QuotaPolicy) EffectiveMaxTokens(requested int64) int64 {
	n := requested
	if n <= 0 {
		n = int64(q.DefaultMaxTokens)
	}
	if q.MaxTokensLimit != nil {
		n = min(n, int64(*q.MaxTokensLimit))
	}
	return n
}

func (q *QuotaPolicy) scan() []any {
	return []any{&q.TokensPerMinute, &q.BurstTokens, &q.DailyTokenCap, &q.MaxConcurrent, &q.MaxQueueDepth,
		&q.QueueTimeoutMS, &q.DefaultMaxTokens, &q.MaxTokensLimit}
}
