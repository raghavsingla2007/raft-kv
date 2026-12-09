#!/usr/bin/env bash
# Partition demo on the docker compose cluster (task 6.8): disconnect the
# leader's container from the cluster network. While isolated, the old
# leader may still believe it leads, but a write sent to it cannot commit
# (no majority); the other four elect a new leader and keep serving. After
# the network is reconnected, the old leader hears the higher term and
# steps down. Demo output, not a benchmark.
#
#   deploy/partition-leader.sh
set -euo pipefail
source "$(dirname "$0")/lib.sh"

say "starting the 5-node cluster (docker compose up --wait)"
up
status
read -r old term < <(leader)
ctr="$("${COMPOSE[@]}" ps -q n"$old")"
net="raftkv_raft"
# inside runs the CLI in the isolated container against the node itself
# (its published port is unreachable once it leaves the network).
inside() { docker exec "$ctr" /usr/local/bin/raftkv -servers "$old=127.0.0.1:7000" "$@"; }

say "isolating the leader n$old (docker network disconnect)"
docker network disconnect "$net" "$ctr"
say "n$old's own view while isolated"
inside status "$old" || true
say "a write sent only to n$old cannot commit without a majority (3 s deadline)"
if inside -timeout 3s put demo/isolated "should not commit"; then
	echo "UNEXPECTED: the isolated leader acknowledged a write" >&2
	exit 1
fi
echo "(as expected: no acknowledgment; the outcome is unknown to the client, and the entry is never committed)"
read -r new newterm < <(wait_leader_above "$term")
say "the majority elected n$new in term $newterm; writes go on"
cli put demo/partition "written during the partition"
status
say "healing (docker network connect)"
docker network connect "$net" "$ctr"
deadline=$((SECONDS + 30))
until inside status "$old" 2>/dev/null | awk -v t="$term" '$3 == "Follower" && $4 > t { ok = 1 } END { exit !ok }'; do
	if ((SECONDS > deadline)); then
		echo "n$old did not step down within 30s" >&2
		inside status "$old" || true
		exit 1
	fi
	sleep 0.2
done
say "n$old stepped down to follower in the new term"
until caught_up "$old"; do sleep 0.2; done
status
printf 'demo/isolated = %s\n' "$(cli get demo/isolated)"
