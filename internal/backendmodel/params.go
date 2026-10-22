package backendmodel

import (
	"errors"
	"fmt"
)

// Params are the timing settings of one backend. Times are in microseconds and
// factors in permille (thousandths), so every result is an exact integer on
// every CPU.
type Params struct {
	TTFTBaseUS           int64 // time to first token for an empty prompt
	TTFTPerPromptTokenUS int64 // extra time to first token per prompt token
	DecodeTPS            int64 // tokens per second for a stream running alone
	MaxConcurrentDecodes int   // streams that run at once; the rest wait
	SlowdownPermille     int64 // extra gap per additional running stream, in ‰ of the base gap
	KVCapacityTokens     int64 // KV-cache size in tokens
	KVOverridePermille   int64 // if 0 or more, reported as the KV-cache use instead of the computed value
}

// Validate reports every bad setting.
func (p Params) Validate() error {
	var errs []error
	if p.TTFTBaseUS < 0 || p.TTFTPerPromptTokenUS < 0 {
		errs = append(errs, errors.New("time to first token must not be negative"))
	}
	if p.DecodeTPS < 1 {
		errs = append(errs, fmt.Errorf("decode tokens per second must be at least 1, got %d", p.DecodeTPS))
	}
	if p.MaxConcurrentDecodes < 1 {
		errs = append(errs, fmt.Errorf("max concurrent decodes must be at least 1, got %d", p.MaxConcurrentDecodes))
	}
	if p.SlowdownPermille < 0 {
		errs = append(errs, fmt.Errorf("slowdown must not be negative, got %d", p.SlowdownPermille))
	}
	if p.KVCapacityTokens < 1 {
		errs = append(errs, fmt.Errorf("KV capacity must be at least 1 token, got %d", p.KVCapacityTokens))
	}
	if p.KVOverridePermille < -1 || p.KVOverridePermille > 1000 {
		errs = append(errs, fmt.Errorf("KV override must be -1 (off) or 0 to 1000, got %d", p.KVOverridePermille))
	}
	return errors.Join(errs...)
}

// Behavior sets how long completions are and which faults hit requests.
type Behavior struct {
	Seed                  uint64
	CompletionMin         int // sampled completion length, inclusive
	CompletionMax         int
	ErrorRatePermille     int64 // fail before any byte is sent
	SlowStartRatePermille int64 // add SlowStartExtraUS to the time to first token
	SlowStartExtraUS      int64
	CrashRatePermille     int64 // abort the stream after CrashAfterTokens tokens
	CrashAfterTokens      int
}

// Validate reports every bad setting.
func (b Behavior) Validate() error {
	var errs []error
	if b.CompletionMin < 1 || b.CompletionMax < b.CompletionMin {
		errs = append(errs, fmt.Errorf("completion length range must satisfy 1 <= min <= max, got %d..%d", b.CompletionMin, b.CompletionMax))
	}
	rates := []struct {
		name string
		v    int64
	}{
		{"error rate", b.ErrorRatePermille},
		{"slow start rate", b.SlowStartRatePermille},
		{"crash rate", b.CrashRatePermille},
	}
	for _, r := range rates {
		if r.v < 0 || r.v > 1000 {
			errs = append(errs, fmt.Errorf("%s must be 0 to 1000 permille, got %d", r.name, r.v))
		}
	}
	if b.SlowStartExtraUS < 0 {
		errs = append(errs, fmt.Errorf("slow start extra time must not be negative, got %d", b.SlowStartExtraUS))
	}
	if b.CrashAfterTokens < 0 {
		errs = append(errs, fmt.Errorf("crash after tokens must not be negative, got %d", b.CrashAfterTokens))
	}
	return errors.Join(errs...)
}
