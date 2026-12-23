#!/usr/bin/env bash
# Echo throughput benchmark (the original one, README TL;DR): every client
# keeps CONNECTIONS connections to uWebSockets' ws_echo_server busy and counts
# echoed messages per second. Also records the CPU use of server and client, to
# tell which one set the pace (near 100% of one core = the limit).
#
#   CONNECTIONS=500 PAYLOAD=1024 ./scripts/run_echo.sh
#   CONNECTIONS="2 500" PAYLOAD="512 1024" REPEAT=3 ./scripts/run_echo.sh
#
# Results go to results/echo-<timestamp>/: env.txt, one log per run and
# summary.md (median Msg/sec over the intervals after the first, per run).

set -euo pipefail

BUILD_DIR=${BUILD_DIR:-build}
SERVER_CPU=${SERVER_CPU:-2}
CLIENT_CPU=${CLIENT_CPU:-4}
CONNECTIONS=${CONNECTIONS:-"2 500"}
PAYLOAD=${PAYLOAD:-"512 1024"}
DURATION=${DURATION:-12}  # seconds per run; the first 2 s interval is dropped
REPEAT=${REPEAT:-3}
CLIENTS=${CLIENTS:-"uws wspp beast beast_coro lws libhv"}
PORT=9001  # ws_echo_server's fixed port

declare -A BIN=(
  [uws]=uwebsockets/load_test_websocket
  [wspp]=wspp/wspp_client
  [beast]=boost_beast/beast_client
  [beast_coro]=boost_beast/beast_coro_client
  [lws]=libwebsockets/lws_client
  [libhv]=libhv/hv_client
)

OUT=results/echo-$(date +%Y%m%d-%H%M%S)
mkdir -p "$OUT"
{
  echo "date: $(date -Is)"
  echo "git: $(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
  echo "kernel: $(uname -r)"
  echo "boost: $(cat /sys/devices/system/cpu/cpufreq/boost 2>/dev/null || echo n/a)"
  echo "load: $(cat /proc/loadavg)"
  echo "settings: SERVER_CPU=$SERVER_CPU CLIENT_CPU=$CLIENT_CPU CONNECTIONS=$CONNECTIONS PAYLOAD=$PAYLOAD DURATION=$DURATION REPEAT=$REPEAT"
} >"$OUT/env.txt"

ticks() {  # utime + stime of a process, in clock ticks
  awk '{print $14 + $15}' "/proc/$1/stat" 2>/dev/null || echo 0
}
HZ=$(getconf CLK_TCK)

SERVER_PID=
CLIENT_PID=
cleanup() {
  for p in $CLIENT_PID $SERVER_PID; do kill "$p" 2>/dev/null || true; done
}
trap cleanup EXIT

echo "| client | connections | payload | rep | Msg/sec | client cpu | server cpu |" >"$OUT/summary.md"
echo "|---|---:|---:|---:|---:|---:|---:|" >>"$OUT/summary.md"

for rep in $(seq 1 "$REPEAT"); do
  for conns in $CONNECTIONS; do
  for payload in $PAYLOAD; do
  for name in $CLIENTS; do
    tag=$name-c$conns-p$payload-r$rep
    echo "== $tag"
    taskset -c "$SERVER_CPU" "$BUILD_DIR/uwebsockets/ws_echo_server" >"$OUT/$tag.server.log" 2>&1 &
    SERVER_PID=$!
    for _ in $(seq 1 50); do
      grep -q "Listening" "$OUT/$tag.server.log" && break
      sleep 0.1
    done
    if [[ $name == uws ]]; then
      args=("$conns" 127.0.0.1 "$PORT" 0 0 "$payload")  # prints every second
    else
      args=(--connections "$conns" --payload "$payload" --interval 2)
    fi
    stdbuf -oL taskset -c "$CLIENT_CPU" "$BUILD_DIR/${BIN[$name]}" "${args[@]}" >"$OUT/$tag.log" 2>&1 &
    CLIENT_PID=$!
    sleep 2  # connect and warm up
    s0=$(ticks "$SERVER_PID")
    c0=$(ticks "$CLIENT_PID")
    sleep "$((DURATION - 2))"
    s1=$(ticks "$SERVER_PID")
    c1=$(ticks "$CLIENT_PID")
    kill -INT "$CLIENT_PID" 2>/dev/null || true
    sleep 0.5
    kill -KILL "$CLIENT_PID" 2>/dev/null || true  # load_test_websocket ignores SIGINT
    wait "$CLIENT_PID" 2>/dev/null || true
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
    CLIENT_PID=
    SERVER_PID=
    rate=$(grep -oP 'Msg/sec: \K[\d.,]+' "$OUT/$tag.log" | tr -d , | tail -n +2 | sort -g |
      awk '{v[NR]=$1} END {if (NR == 0) print "-"; else printf "%.0f", (NR % 2 ? v[(NR+1)/2] : (v[NR/2] + v[NR/2+1]) / 2)}')
    secs=$((DURATION - 2))
    ccpu=$(awk -v a="$c0" -v b="$c1" -v hz="$HZ" -v s="$secs" 'BEGIN {printf "%.0f%%", 100 * (b - a) / hz / s}')
    scpu=$(awk -v a="$s0" -v b="$s1" -v hz="$HZ" -v s="$secs" 'BEGIN {printf "%.0f%%", 100 * (b - a) / hz / s}')
    echo "| $name | $conns | $payload | $rep | $rate | $ccpu | $scpu |" | tee -a "$OUT/summary.md"
  done
  done
  done
done

echo "results: $OUT"
