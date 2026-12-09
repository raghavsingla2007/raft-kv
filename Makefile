# raft-kv developer targets. `make check` is the gate after every task.

GO ?= go
SEEDS ?= 1000
TRIALS ?= 30
PROFILE ?= chaos
DATE ?= $(shell date +%Y-%m-%d)

.PHONY: check test lint purity chaos-smoke chaos harness-selftest test-count verify-results proto proto-check bench failover sim-failover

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
	$(GO) run ./cmd/raftkv-sim -seeds 1-50 -profile smoke

## chaos: the full chaos run, e.g. `make chaos SEEDS=1000 PROFILE=chaos`;
## writes bench/results/<date>-chaos-<profile>.json (docs/PLAN.md §15)
chaos:
	$(GO) run ./cmd/raftkv-sim -seeds 1-$(SEEDS) -profile $(PROFILE) -out bench/results/$(DATE)-chaos-$(PROFILE).json

## harness-selftest: every raftbugs knob against the generic profiles over
## 50 seeds; writes bench/results/<date>-selftest.json (docs/PLAN.md §7.6, §15)
harness-selftest:
	$(GO) run -tags raftbugs ./cmd/raftkv-sim -selftest -seeds 1-50 -out bench/results/$(DATE)-selftest.json

## test-count: count top-level tests and subtests (from go test -json)
test-count:
	$(GO) test -count=1 -json ./... | $(GO) run ./scripts/testcount

## verify-results: find the commit(s) whose tree (bench/results/ left out)
## equals a results file's source_tree, e.g.
## `make verify-results FILE=bench/results/2026-12-08-chaos-chaos.json`;
## fails if none exists (CLAUDE.md honesty rules)
verify-results:
	@test -n "$(FILE)" || { echo "usage: make verify-results FILE=bench/results/<file>.json"; exit 2; }
	$(GO) run ./scripts/verify-results $(FILE)

## bench: benchmarks on a 5-process localhost cluster (docs/PLAN.md §8),
## e.g. `make bench WORKLOAD=write CLIENTS=32`; without WORKLOAD and
## CLIENTS the full matrix plus the UNSAFE fsync-off write at C=32.
## FSYNC=off (UNSAFE), WARMUP, DURATION and REPS override the defaults.
bench:
	WORKLOAD="$(WORKLOAD)" CLIENTS="$(CLIENTS)" FSYNC="$(or $(FSYNC),on)" ./scripts/bench.sh

## failover: kill the leader of a 5-process localhost cluster TRIALS times
## (default 30) and measure election and unavailability (docs/PLAN.md §8);
## writes bench/results/<date>-failover.json
failover:
	mkdir -p bin
	$(GO) build -o bin/raftkv-server ./cmd/raftkv-server
	$(GO) build -o bin/raftkv-bench ./cmd/raftkv-bench
	bin/raftkv-bench failover -cluster-bin bin/raftkv-server -nodes 5 -trials $(TRIALS) -out bench/results/$(DATE)-failover.json

## sim-failover: the same measurement in the simulator's virtual time,
## e.g. `make sim-failover SEEDS=10000` ("simulated; no fsync/CPU cost");
## writes bench/results/<date>-sim-failover.json
sim-failover:
	$(GO) run ./cmd/raftkv-sim -failover -seeds 1-$(SEEDS) -out bench/results/$(DATE)-sim-failover.json

## proto: regenerate proto/raftkv/v1/*.pb.go with the generators pinned in
## proto/VERSION (needs protoc; the generated files are committed, D2)
proto:
	./scripts/proto.sh

## proto-check: the generated headers match proto/VERSION (run by CI)
proto-check:
	./scripts/check-proto.sh
