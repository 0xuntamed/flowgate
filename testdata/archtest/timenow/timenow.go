// Package timenow reads the wall clock, which pure packages must not do.
package timenow

import "time"

// Stamp returns the current time.
func Stamp() int64 { return time.Now().UnixNano() }
