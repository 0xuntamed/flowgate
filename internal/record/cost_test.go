package record

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/0xuntamed/flowgate/internal/tenant"
)

// T2-06: cost in integer pico-USD (MR-1 to MR-5).
func TestCost(t *testing.T) {
	cases := []struct {
		name               string
		in, out            int64 // pico-USD per token
		prompt, completion int64
		want               int64
	}{
		{"$0.50 per 1M prompt tokens, 1M tokens is $0.50", 500_000, 0, 1_000_000, 0, 500_000_000_000},
		{"$0.0375 per 1M is below one nano-USD per token", 37_500, 150_000, 1_000, 2_000, 37_500_000 + 300_000_000},
		{"one token at one pico-USD", 1, 1, 1, 0, 1},
		{"free model", 0, 0, 5_000, 5_000, 0},
		{"no tokens", 500_000, 1_500_000, 0, 0, 0},
		{"10M tokens at $1000 per 1M still fits", 1_000_000_000, 0, 10_000_000, 0, 10_000_000_000_000_000},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := Cost(tenant.Price{InputPicoUSD: c.in, OutputPicoUSD: c.out}, c.prompt, c.completion)
			require.NoError(t, err)
			assert.Equal(t, c.want, got)
		})
	}
}

func TestCostOverflow(t *testing.T) {
	p := tenant.Price{InputPicoUSD: 2, OutputPicoUSD: 1}
	_, err := Cost(p, math.MaxInt64/2+1, 0)
	assert.ErrorIs(t, err, ErrCostOverflow, "the product overflows")
	_, err = Cost(tenant.Price{InputPicoUSD: 1, OutputPicoUSD: 1}, math.MaxInt64, 1)
	assert.ErrorIs(t, err, ErrCostOverflow, "the sum overflows")
	_, err = Cost(p, -1, 0)
	assert.ErrorIs(t, err, ErrCostOverflow, "negative tokens are rejected")
}
