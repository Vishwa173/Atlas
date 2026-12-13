#!/usr/bin/env bash
# Runs a local Atlas cluster of 3 processes on ports 7001-7003.
#
#   deploy/cluster.sh start        build and start every node
#   deploy/cluster.sh stop         stop every node (SIGTERM)
#   deploy/cluster.sh kill N       kill node N with SIGKILL, as if it crashed
#   deploy/cluster.sh kill-leader  kill whichever node currently leads
#   deploy/cluster.sh restart N    start node N again from its state
#   deploy/cluster.sh status       show which nodes are running
#   deploy/cluster.sh clean        stop every node and delete all state
#
# Node N keeps its state in data/nodeN, logs to data/nodeN.log and records
# its process id in data/nodeN.pid. Extra atlas-server flags can be passed
# in ATLAS_SERVER_FLAGS, e.g. ATLAS_SERVER_FLAGS=-log-reads. With ATLAS_PPROF=1
# node N serves net/http/pprof on localhost:606N.
set -euo pipefail

cd "$(dirname "$0")/.."

N=3
BASE_PORT=7001
DATA=data
PEERS=$(for ((i = 0; i < N; i++)); do printf '127.0.0.1:%d,' $((BASE_PORT + i)); done)
PEERS=${PEERS%,}

pid_of() {
	local f="$DATA/node$1.pid"
	[[ -f $f ]] && kill -0 "$(cat "$f")" 2>/dev/null && cat "$f"
}

check_id() {
	if ! [[ ${1:-} =~ ^[0-9]+$ ]] || (($1 >= N)); then
		echo "node id must be 0..$((N - 1))" >&2
		exit 2
	fi
}

start_node() {
	if pid=$(pid_of "$1"); then
		echo "node $1 already running (pid $pid)"
		return
	fi
	mkdir -p "$DATA"
	local flags=${ATLAS_SERVER_FLAGS:-}
	if [[ ${ATLAS_PPROF:-} == 1 ]]; then
		flags+=" -pprof localhost:$((6060 + $1))"
	fi
	# shellcheck disable=SC2086 # flags holds several words
	bin/atlas-server -id "$1" -peers "$PEERS" -dir "$DATA/node$1" $flags >>"$DATA/node$1.log" 2>&1 &
	echo $! >"$DATA/node$1.pid"
	echo "node $1 started (pid $!, port $((BASE_PORT + $1)))"
}

stop_node() {
	local sig=$2
	if pid=$(pid_of "$1"); then
		kill "-$sig" "$pid"
		while kill -0 "$pid" 2>/dev/null; do sleep 0.05; done
		echo "node $1 stopped ($sig)"
	else
		echo "node $1 not running"
	fi
	rm -f "$DATA/node$1.pid"
}

case "${1:-}" in
start)
	go build -o bin/ ./cmd/...
	for ((i = 0; i < N; i++)); do start_node "$i"; done
	echo "try: bin/atlas-cli put hello world && bin/atlas-cli get hello"
	;;
stop)
	for ((i = 0; i < N; i++)); do stop_node "$i" TERM; done
	;;
kill)
	check_id "${2:-}"
	stop_node "$2" KILL
	;;
kill-leader)
	leader=$(bin/atlas-cli -servers "$PEERS" status | awk '/ leader /{print $4}')
	if [[ -z $leader ]]; then
		echo "no leader found" >&2
		exit 1
	fi
	stop_node "$leader" KILL
	;;
restart)
	check_id "${2:-}"
	start_node "$2"
	;;
status)
	for ((i = 0; i < N; i++)); do
		if pid=$(pid_of "$i"); then
			echo "node $i: running (pid $pid, port $((BASE_PORT + i)))"
		else
			echo "node $i: down"
		fi
	done
	;;
clean)
	for ((i = 0; i < N; i++)); do stop_node "$i" TERM; done
	rm -rf "$DATA"
	;;
*)
	sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//'
	exit 2
	;;
esac
