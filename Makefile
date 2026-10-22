# Each target is one plain command, so it also works typed by hand.
# On Windows, run these with mingw32-make, which comes with WinLibs gcc.

GO ?= go

.PHONY: build test test-short cover lint up down smoke

build:
	$(GO) build ./...

test:
	$(GO) test -race -count=1 ./...

test-short:
	$(GO) test -race -short -count=1 ./...

cover:
	bash scripts/covergate.sh 90 ./internal/sched ./internal/limiter

lint:
	golangci-lint run

up:
	docker compose up -d --build --wait

down:
	docker compose down -v

smoke: up
	$(GO) test -tags smoke -count=1 ./internal/smoketest
