#!/usr/bin/env bash
# Failover demo on the docker compose cluster (docs/PLAN.md §14, task 6.8):
# show the leader, `docker kill` it (SIGKILL: a crash), show the new leader
# and its term, make a write, restart the old node from its volume and show
# it catching up. Timings printed here are a demo, not a benchmark (the
# measured failover is `make failover`, docs/PLAN.md §8).
#
#   deploy/kill-leader.sh
set -euo pipefail
source "$(dirname "$0")/lib.sh"

say "starting the 5-node cluster (docker compose up --wait)"
up
cli put demo/before "written before the failover" >/dev/null
status
read -r old term < <(leader)
say "leader is n$old in term $term; killing its container (docker kill = SIGKILL)"
t0=$(now_ms)
"${COMPOSE[@]}" kill n"$old"
read -r new newterm < <(wait_leader_above "$term")
t1=$(now_ms)
say "new leader: n$new in term $newterm (seen about $((t1 - t0)) ms after the kill; demo timing, not a benchmark)"
cli put demo/after "written after the failover"
printf 'demo/before = %s\n' "$(cli get demo/before)"
printf 'demo/after  = %s\n' "$(cli get demo/after)"
status
say "restarting n$old from its volume"
"${COMPOSE[@]}" start n"$old"
deadline=$((SECONDS + 30))
until caught_up "$old"; do
	if ((SECONDS > deadline)); then
		echo "n$old did not catch up within 30s" >&2
		status
		exit 1
	fi
	sleep 0.2
done
say "n$old is back and has applied the leader's commit index"
status
