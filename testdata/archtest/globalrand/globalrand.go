// Package globalrand uses the global, unseeded random source.
package globalrand

import "math/rand/v2"

// Roll returns a die roll.
func Roll() int { return rand.IntN(6) + 1 }
