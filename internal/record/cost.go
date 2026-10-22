package record

import (
	"errors"
	"math"
	"math/bits"

	"github.com/0xuntamed/flowgate/internal/tenant"
)

// ErrCostOverflow means a cost does not fit in an int64 of pico-USD (MR-5).
var ErrCostOverflow = errors.New("cost overflows int64 pico-USD")

// Cost is prompt × input price + completion × output price, in integer
// pico-USD (MR-1, MR-3). No rounding is needed, and it fails instead of
// overflowing.
func Cost(p tenant.Price, prompt, completion int64) (int64, error) {
	in, ok1 := mul(prompt, p.InputPicoUSD)
	out, ok2 := mul(completion, p.OutputPicoUSD)
	if !ok1 || !ok2 || in > math.MaxInt64-out {
		return 0, ErrCostOverflow
	}
	return in + out, nil
}

// mul multiplies two non-negative int64s, reporting overflow. A negative
// operand is an overflow too: tokens and prices are never negative.
func mul(a, b int64) (int64, bool) {
	if a < 0 || b < 0 {
		return 0, false
	}
	hi, lo := bits.Mul64(uint64(a), uint64(b))
	if hi != 0 || lo > math.MaxInt64 {
		return 0, false
	}
	return int64(lo), true
}
