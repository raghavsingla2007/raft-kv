# Shared helpers of the docker compose demos (deploy/*.sh). Sourced, not run.
# The demos use the raftkv CLI built on the host against the published
# ports; timings they print are demo output, never benchmarks.

cd "$(dirname "${BASH_SOURCE[0]}")/.."
COMPOSE=(docker compose -f deploy/docker-compose.yml)
SERVERS="1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003,4=127.0.0.1:7004,5=127.0.0.1:7005"
mkdir -p bin
go build -o bin/raftkv ./cmd/raftkv

# now_ms prints the wall clock in milliseconds (macOS date has no %N).
now_ms() { python3 -c 'import time; print(int(time.time() * 1000))'; }
say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
cli() { bin/raftkv -servers "$SERVERS" "$@"; }
# status prints every node's state; it does not fail the demo.
status() { cli status || true; }
# leader prints "ID TERM" of the node that reports itself leader with the
# highest term, or nothing.
leader() {
	cli status 2>/dev/null | awk '$3 == "Leader" { print $1, $4 }' | sort -k2,2n | tail -1
}
# wait_leader_above TERM [SECONDS]: wait for a leader of a higher term and
# print "ID TERM".
wait_leader_above() {
	local deadline=$((SECONDS + ${2:-15})) l
	while ((SECONDS < deadline)); do
		l="$(leader)"
		if [ -n "$l" ] && [ "${l#* }" -gt "$1" ]; then
			echo "$l"
			return 0
		fi
		sleep 0.1
	done
	echo "no leader above term $1 within ${2:-15}s" >&2
	return 1
}
# up starts the cluster (building the image if needed) and waits until
# every node is healthy and a leader exists.
up() {
	"${COMPOSE[@]}" up -d --build --wait
	wait_leader_above 0 30 >/dev/null
}
# caught_up ID: node ID has applied the leader's commit index.
caught_up() {
	cli status 2>/dev/null | awk -v id="$1" '
		$3 == "Leader" { commit = $6 }
		$1 == id && $3 != "unreachable:" { applied = $7 }
		END { exit !(commit != "" && applied != "" && applied + 0 >= commit + 0) }'
}
