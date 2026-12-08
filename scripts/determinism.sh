#!/usr/bin/env bash
# Cross-process determinism check (docs/PLAN.md §7.2, §10): every seed is
# run twice, each time in its own process, and both runs must print the
# same trace hash. TestDeterminism covers two runs in one process; this
# catches what only differs between processes (map iteration seeds,
# addresses, anything read from the environment).
#
# usage: scripts/determinism.sh <raftkv-sim binary> <profile> <first-seed> <last-seed>
set -euo pipefail
bin="$1" profile="$2" lo="$3" hi="$4"

hash_of() {
	# A failing run still prints its trace hash; its exit status is
	# irrelevant here (the chaos jobs judge results).
	local out
	out="$("$bin" -seed "$1" -profile "$profile" -failures "" || true)"
	sed -n 's/^trace hash \([0-9a-f]*\),.*/\1/p' <<<"$out"
}

fail=0
for seed in $(seq "$lo" "$hi"); do
	a="$(hash_of "$seed")"
	b="$(hash_of "$seed")"
	if [ -z "$a" ] || [ "$a" != "$b" ]; then
		echo "NONDETERMINISTIC: seed $seed profile $profile: trace hashes '$a' vs '$b'"
		fail=1
	else
		echo "ok seed $seed profile $profile: $a"
	fi
done
exit "$fail"
