// Package httphelper imports net/http, so anything that imports it depends on
// net/http transitively.
package httphelper

import "net/http"

// StatusOK is http.StatusOK.
const StatusOK = http.StatusOK
