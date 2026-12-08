#!/usr/bin/env bash
# The check suite run after every task (`make check`). Fails fast on the
# first error. Steps that do not apply yet print an explicit SKIP line.
set -euo pipefail
cd "$(dirname "$0")/.."

# Pinned in docs/PLAN.md §12.
STATICCHECK_VERSION="0.8.2"

# step starts a step; each step's wall time is printed when the next one
# starts, and the total at the end (docs/PLAN.md §7.8 records them).
CUR=""
STEP_START=$SECONDS
step() {
	if [ -n "$CUR" ]; then
		printf 'time: %s took %ds\n' "$CUR" $((SECONDS - STEP_START))
	fi
	CUR="$1"
	STEP_START=$SECONDS
	printf '\n==> %s\n' "$1"
}

step "1/8 gofmt"
unformatted="$(gofmt -l .)"
if [ -n "$unformatted" ]; then
	echo "unformatted files:"
	echo "$unformatted"
	exit 1
fi
echo "ok"

step "2/8 go vet (default and raftbugs builds)"
go vet ./...
go vet -tags raftbugs ./...
echo "ok"

step "3/8 staticcheck (default and raftbugs builds)"
SC="$(command -v staticcheck || true)"
if [ -z "$SC" ] && [ -x "$(go env GOPATH)/bin/staticcheck" ]; then
	SC="$(go env GOPATH)/bin/staticcheck"
fi
if [ -z "$SC" ]; then
	echo "staticcheck not found; install the pinned version with:"
	echo "  go install honnef.co/go/tools/cmd/staticcheck@v${STATICCHECK_VERSION}"
	exit 1
fi
if ! "$SC" -version | grep -q "(${STATICCHECK_VERSION})"; then
	echo "staticcheck version mismatch: want ${STATICCHECK_VERSION}, have: $("$SC" -version)"
	exit 1
fi
"$SC" ./...
"$SC" -tags raftbugs ./...
echo "ok"

step "4/8 purity"
go run ./scripts/purity

# The full seed counts are too slow under the race detector (docs/PLAN.md
# §7.8), so the suite runs twice: with -race and -short (smaller seed
# subsets of the end-to-end scenarios), then without -race at full counts.
step "5/8 go test -race -short"
go test -race -short -count=1 ./...

step "6/8 go test (full seed counts, no -race)"
go test -count=1 ./...

step "7/8 harness self-test (raftbugs build)"
go test -tags raftbugs -count=1 -run '^TestHarnessCatches_' ./...

# 50 seeds of the smoke profile (10 s of virtual chaos each) on a process
# pool, without -race for speed. Any non-PASS result fails the step.
step "8/8 chaos smoke"
go run ./cmd/raftkv-sim -seeds 1-50 -profile smoke

step "done"
printf 'check: all steps passed in %ds\n' "$SECONDS"
