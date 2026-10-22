// Package clean uses only what pure packages may use. It must pass the check.
package clean

import (
	"fmt"
	"math/rand/v2"
	"time"
)

// Rng owns a seeded generator, which is allowed.
type Rng struct{ r *rand.Rand }

// New returns a generator seeded with seed.
func New(seed uint64) Rng { return Rng{r: rand.New(rand.NewPCG(seed, seed))} }

// Describe uses time.Duration and fmt, which are allowed.
func (g Rng) Describe(d time.Duration) string { return fmt.Sprint(d, g.r.IntN(10)) }
