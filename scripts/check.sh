#!/usr/bin/env bash
# The check suite run after every task (`make check`). Fails fast on the
# first error. Steps that do not apply yet print an explicit SKIP line.
set -euo pipefail
cd "$(dirname "$0")/.."

# Pinned in docs/PLAN.md §12.
STATICCHECK_VERSION="0.8.2"

step() { printf '\n==> %s\n' "$1"; }

step "1/6 gofmt"
unformatted="$(gofmt -l .)"
if [ -n "$unformatted" ]; then
	echo "unformatted files:"
	echo "$unformatted"
	exit 1
fi
echo "ok"

step "2/6 go vet"
go vet ./...
echo "ok"

step "3/6 staticcheck"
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
echo "ok"

step "4/6 purity"
go run ./scripts/purity

step "5/6 go test -race"
go test -race -count=1 ./...

step "6/6 chaos smoke"
if [ -d cmd/raftkv-sim ]; then
	go run ./cmd/raftkv-sim -seeds 1-50 -profile smoke
else
	echo "SKIP chaos smoke: cmd/raftkv-sim does not exist yet (task 4.1)"
fi

printf '\ncheck: all steps passed\n'
