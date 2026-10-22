package mockbackend

import (
	"errors"

	"github.com/0xuntamed/flowgate/internal/backendmodel"
)

// Settings are the mock's timing and fault settings. They load from MOCK_*
// environment variables or flags, and can be changed at runtime with
// PUT /_mock/config. The formulas they feed are in docs/decisions/0001.
type Settings struct {
	Seed                  uint64   `env:"SEED" default:"1" json:"seed" usage:"seeds every request's tokens and faults"`
	Models                []string `env:"MODELS" default:"mock-model" json:"models" usage:"comma-separated model names to serve"`
	TTFTBaseMS            int64    `env:"TTFT_BASE_MS" default:"150" json:"ttft_base_ms" usage:"time to first token for an empty prompt"`
	TTFTPerPromptTokenUS  int64    `env:"TTFT_PER_PROMPT_TOKEN_US" default:"200" json:"ttft_per_prompt_token_us" usage:"extra time to first token per prompt token"`
	DecodeTPS             int64    `env:"DECODE_TPS" default:"50" json:"decode_tps" usage:"tokens per second for one stream alone"`
	MaxConcurrentDecodes  int      `env:"MAX_CONCURRENT_DECODES" default:"16" json:"max_concurrent_decodes" usage:"streams that run at once; the rest wait"`
	SlowdownPermille      int64    `env:"SLOWDOWN_PERMILLE" default:"50" json:"slowdown_permille" usage:"extra gap per additional running stream, in thousandths"`
	KVCapacityTokens      int64    `env:"KV_CAPACITY_TOKENS" default:"65536" json:"kv_capacity_tokens" usage:"simulated KV-cache size"`
	KVOverridePermille    int64    `env:"KV_OVERRIDE_PERMILLE" default:"-1" json:"kv_override_permille" usage:"report this KV-cache use (0 to 1000) instead of the computed one; -1 is off"`
	CompletionMin         int      `env:"COMPLETION_MIN" default:"50" json:"completion_min" usage:"shortest sampled completion"`
	CompletionMax         int      `env:"COMPLETION_MAX" default:"400" json:"completion_max" usage:"longest sampled completion"`
	ErrorRatePermille     int64    `env:"ERROR_RATE_PERMILLE" default:"0" json:"error_rate_permille" usage:"requests that fail with 500 before any byte"`
	SlowStartRatePermille int64    `env:"SLOW_START_RATE_PERMILLE" default:"0" json:"slow_start_rate_permille" usage:"requests whose first token is late"`
	SlowStartExtraMS      int64    `env:"SLOW_START_EXTRA_MS" default:"2000" json:"slow_start_extra_ms" usage:"how late a slow start is"`
	CrashRatePermille     int64    `env:"CRASH_RATE_PERMILLE" default:"0" json:"crash_rate_permille" usage:"requests whose connection drops mid-stream"`
	CrashAfterTokens      int      `env:"CRASH_AFTER_TOKENS" default:"20" json:"crash_after_tokens" usage:"tokens sent before a crash"`
	Outage                bool     `env:"OUTAGE" json:"outage" usage:"answer every request and /health with 503"`
	OmitUsage             bool     `env:"OMIT_USAGE" json:"omit_usage" usage:"never send token usage"`
}

// Validate reports every bad setting.
func (s Settings) Validate() error {
	var errs []error
	if len(s.Models) == 0 {
		errs = append(errs, errors.New("at least one model name is required"))
	}
	errs = append(errs, s.params().Validate(), s.behavior().Validate())
	return errors.Join(errs...)
}

func (s Settings) params() backendmodel.Params {
	return backendmodel.Params{
		TTFTBaseUS:           s.TTFTBaseMS * 1000,
		TTFTPerPromptTokenUS: s.TTFTPerPromptTokenUS,
		DecodeTPS:            s.DecodeTPS,
		MaxConcurrentDecodes: s.MaxConcurrentDecodes,
		SlowdownPermille:     s.SlowdownPermille,
		KVCapacityTokens:     s.KVCapacityTokens,
		KVOverridePermille:   s.KVOverridePermille,
	}
}

func (s Settings) behavior() backendmodel.Behavior {
	return backendmodel.Behavior{
		Seed:                  s.Seed,
		CompletionMin:         s.CompletionMin,
		CompletionMax:         s.CompletionMax,
		ErrorRatePermille:     s.ErrorRatePermille,
		SlowStartRatePermille: s.SlowStartRatePermille,
		SlowStartExtraUS:      s.SlowStartExtraMS * 1000,
		CrashRatePermille:     s.CrashRatePermille,
		CrashAfterTokens:      s.CrashAfterTokens,
	}
}
