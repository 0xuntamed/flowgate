// Package smoketest checks a running Compose stack from the outside (T0-17).
// Its test only builds with the smoke tag:
//
//	docker compose up -d --build --wait
//	go test -tags smoke -count=1 ./internal/smoketest
//
// SMOKE_GATEWAY, SMOKE_MOCK_A, SMOKE_MOCK_B and SMOKE_PROMETHEUS override the
// default localhost URLs.
package smoketest
