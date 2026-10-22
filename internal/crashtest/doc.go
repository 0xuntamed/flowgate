// Package crashtest kills a real gateway under load and measures which
// ledger rows are lost (Phase 2 acceptance, T2-16). Its test only builds with
// the crash tag and needs Docker:
//
//	go test -tags crash -count=1 -v ./internal/crashtest
package crashtest
