// Package directos does I/O through os.
package directos

import "os"

// Home reads an environment variable.
func Home() string { return os.Getenv("HOME") }
