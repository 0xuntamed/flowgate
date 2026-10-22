// Package aliasrand hides the global random source behind an import alias.
package aliasrand

import mrand "math/rand/v2"

// Pick returns a random number.
func Pick() uint64 { return mrand.Uint64() }
