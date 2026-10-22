// Package migrations holds the SQL schema migrations, embedded in the binary
// so `flowgate migrate up` needs no files on disk.
package migrations

import "embed"

// FS holds every migration file.
//
//go:embed *.sql
var FS embed.FS
