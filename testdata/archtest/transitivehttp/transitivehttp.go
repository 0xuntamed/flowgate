// Package transitivehttp has no banned direct import, but depends on net/http
// through httphelper.
package transitivehttp

import "github.com/0xuntamed/flowgate/testdata/archtest/httphelper"

// OK is 200.
const OK = httphelper.StatusOK
