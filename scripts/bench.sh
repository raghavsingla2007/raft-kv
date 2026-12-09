#!/usr/bin/env bash
# Benchmarks on a real 5-process localhost cluster (docs/PLAN.md §8).
#
#   scripts/bench.sh                         # the full matrix (see below)
#   WORKLOAD=write CLIENTS=32 scripts/bench.sh
#   WORKLOAD=write CLIENTS=32 FSYNC=off scripts/bench.sh   # UNSAFE comparison
#
# It builds raftkv-server and raftkv-bench into bin/, then for every
# (workload, clients) pair runs `raftkv-bench run -cluster-bin`, which
# waits for the host's load to settle (preflight), starts a fresh 5-node
# cluster with its WALs in a temporary directory (fsync ON unless
# FSYNC=off), preloads the keyspace, runs REPS repetitions of WARMUP +
# DURATION, writes bench/results/<date>-<workload>-c<C>-fsync<on|off>.json
# and stops the cluster. With no WORKLOAD and CLIENTS given, the matrix is
# every workload (write, read-log, read-index, mixed) at C in {1, 8, 32,
# 64} with fsync on, plus the write workload at C=32 with fsync OFF as the
# labelled UNSAFE comparison.
set -euo pipefail
cd "$(dirname "$0")/.."

WARMUP="${WARMUP:-10s}"
DURATION="${DURATION:-30s}"
REPS="${REPS:-3}"
NODES="${NODES:-5}"
OUT_DIR="${OUT_DIR:-bench/results}"
FSYNC="${FSYNC:-on}"
ALL_WORKLOADS="write read-log read-index mixed"
ALL_CLIENTS="1 8 32 64"

case "$FSYNC" in
on) fsync=true ;;
off) fsync=false ;;
*)
	echo "FSYNC must be on or off" >&2
	exit 2
	;;
esac

mkdir -p bin
go build -o bin/raftkv-server ./cmd/raftkv-server
go build -o bin/raftkv-bench ./cmd/raftkv-bench

# bench WORKLOAD CLIENTS FSYNC(true|false)
bench() {
	echo
	echo "==> $1, $2 clients, fsync=$3"
	bin/raftkv-bench run -cluster-bin bin/raftkv-server -nodes "$NODES" -fsync="$3" \
		-workload "$1" -clients "$2" -warmup "$WARMUP" -duration "$DURATION" -reps "$REPS" \
		-out-dir "$OUT_DIR"
}

if [ -z "${WORKLOAD:-}" ] && [ -z "${CLIENTS:-}" ]; then
	for w in $ALL_WORKLOADS; do
		for c in $ALL_CLIENTS; do
			bench "$w" "$c" "$fsync"
		done
	done
	# The UNSAFE comparison: write at C=32 with fsync off (docs/PLAN.md §8).
	bench write 32 false
else
	for w in ${WORKLOAD:-$ALL_WORKLOADS}; do
		for c in ${CLIENTS:-$ALL_CLIENTS}; do
			bench "$w" "$c" "$fsync"
		done
	done
fi
