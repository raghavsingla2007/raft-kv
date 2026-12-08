# raft-kv developer targets. `make check` is the gate after every task.

GO ?= go
SEEDS ?= 1000
PROFILE ?= chaos

.PHONY: check test lint purity chaos-smoke chaos test-count

## check: run the full check suite (see CLAUDE.md)
check:
	./scripts/check.sh

## test: run all tests with the race detector
test:
	$(GO) test -race -count=1 ./...

## lint: run staticcheck (pinned version, see docs/PLAN.md §12)
lint:
	staticcheck ./...

## purity: check that the pure packages stay pure (docs/PLAN.md §4.1)
purity:
	$(GO) run ./scripts/purity

## chaos-smoke: the 50-seed chaos subset that runs in `make check`
chaos-smoke:
	@test -d cmd/raftkv-sim || { echo "cmd/raftkv-sim does not exist yet (task 4.1)"; exit 1; }
	$(GO) run ./cmd/raftkv-sim -seeds 1-50 -profile smoke

## chaos: the full chaos run, e.g. `make chaos SEEDS=1000 PROFILE=chaos`
chaos:
	@test -d cmd/raftkv-sim || { echo "cmd/raftkv-sim does not exist yet (task 4.1)"; exit 1; }
	$(GO) run ./cmd/raftkv-sim -seeds 1-$(SEEDS) -profile $(PROFILE)

## test-count: count top-level tests and subtests (from go test -json)
test-count:
	$(GO) test -count=1 -json ./... | $(GO) run ./scripts/testcount
