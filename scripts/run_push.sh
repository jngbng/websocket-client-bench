#!/usr/bin/env bash
# Receive-latency benchmark: push_server sends timestamped TEXT frames on a
# fixed schedule, each client records receive latency in an HdrHistogram.
#
# Every setting is an environment variable, e.g.:
#   RATE=50000 PAYLOAD=1024 REPEAT=5 ./scripts/run_push.sh
#   CLIENTS="beast lws" BURST=10 ./scripts/run_push.sh
#   POLL_MODES=busy ./scripts/run_push.sh      # only --busy-poll runs
#   TRANSPORTS="ws wss" ./scripts/run_push.sh  # also over TLS (runs tagged <client>-wss)
#   ACK_MODES="quick delayed" ./scripts/run_push.sh  # same ACK timing for every client (--tcp-ack)
#   REPLAY=recordings/upbit.rec SPEED=1 ./scripts/run_push.sh  # recorded stream, looped; RATE etc. unused
#   RXSTAMP=1 ./scripts/run_push.sh  # also split latency at the kernel receive time (build/rxstamp)
#   FLOOD=1 ./scripts/run_push.sh  # most messages per second a client takes; RATE unused
#
# Results go to results/<timestamp>/: env.txt, one log and .hgrm per run,
# and summary.txt with the "total" line of every run.

set -euo pipefail

BUILD_DIR=${BUILD_DIR:-build}
SERVER_CPU=${SERVER_CPU:-2}  # pick different physical cores (see lscpu -e)
CLIENT_CPU=${CLIENT_CPU:-4}
PORT=${PORT:-9002}
CONNECTIONS=${CONNECTIONS:-1}
RATE=${RATE:-10000}  # msg/s per connection
PAYLOAD=${PAYLOAD:-512}
FLOOD=${FLOOD:-0}
# FLOOD=1: 128 frames per write (~66 KB). With 16 (~8 KB) each write could leave as its own
# TCP segment or be merged into ~56 KB ones, and runs flipped between the two (2x apart).
BURST=${BURST:-$([[ $FLOOD == 1 ]] && echo 128 || echo 1)}
REPLAY=${REPLAY:-}  # recording to replay instead of RATE/PAYLOAD/BURST
SPEED=${SPEED:-1}
WARMUP=${WARMUP:-2}
DURATION=${DURATION:-30}
REPEAT=${REPEAT:-3}
CLIENTS=${CLIENTS:-"beast beast_coro wspp lws libhv rawws"}
PERF=${PERF:-0}  # 1: wrap clients in `perf stat`
# sleep: wait in epoll/poll (default event loop), busy: --busy-poll
POLL_MODES=${POLL_MODES:-"sleep busy"}
# ws: plain TCP, wss: TLS (--secure, self-signed certificate made by push_server)
TRANSPORTS=${TRANSPORTS:-ws}
# wss only: force this TLS 1.3 cipher suite, so that every TLS library uses the same one
CIPHER=${CIPHER:-}
# default: kernel decides when to ACK, quick / delayed: --tcp-ack (runs tagged <client>-quick etc.)
ACK_MODES=${ACK_MODES:-default}
# 1: preload librxstamp.so into the client: "to_kernel" and "in_client" lines next to "total"
RXSTAMP=${RXSTAMP:-0}
# FLOOD=1 (above): push_server --flood, BURST frames per write; read the "throughput" line, not the latency

declare -A BIN=(
  [beast]=boost_beast/beast_client
  [beast_coro]=boost_beast/beast_coro_client
  [wspp]=wspp/wspp_client
  [lws]=libwebsockets/lws_client
  [libhv]=libhv/hv_client
  [rawws]=rawws/rawws_client
  [beast_exec]=boost_beast/beast_exec_client  # not in the default CLIENTS
  [beast_tuned]=boost_beast/beast_tuned_client
  # cmake -DWITH_BORINGSSL=ON
  [rawws_boring]=boringssl/rawws_boring_client
  [beast_boring]=boringssl/beast_boring_client
  [beast_tuned_boring]=boringssl/beast_tuned_boring_client
)

server_args=(--rate "$RATE" --payload "$PAYLOAD" --burst "$BURST")
if [[ $FLOOD == 1 ]]; then
  server_args=(--flood --payload "$PAYLOAD" --burst "$BURST")
fi
if [[ -n $REPLAY ]]; then
  [[ -r $REPLAY ]] || { echo "cannot read REPLAY=$REPLAY" >&2; exit 1; }
  server_args=(--replay "$REPLAY" --speed "$SPEED" --loop)
fi

preload=()
if [[ $RXSTAMP == 1 ]]; then
  shim=$BUILD_DIR/rxstamp/librxstamp.so
  [[ -r $shim ]] || { echo "RXSTAMP=1 needs $shim (ninja -C $BUILD_DIR rxstamp)" >&2; exit 1; }
  preload=(env "LD_PRELOAD=$(realpath "$shim")")
fi

if [[ -n $CIPHER ]]; then
  server_args+=(--cipher "$CIPHER")
fi

OUT=results/$(date +%Y%m%d-%H%M%S)
mkdir -p "$OUT"

{
  echo "date: $(date -Is)"
  echo "git: $(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
  echo "kernel: $(uname -r)"
  echo "cmdline: $(cat /proc/cmdline)"
  echo "compiler: $(${CXX:-g++} --version | head -1)"
  echo "governor: $(cat /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor 2>/dev/null | sort | uniq -c | tr -s ' ' | tr '\n' ';')"
  echo "boost: $(cat /sys/devices/system/cpu/cpufreq/boost 2>/dev/null || echo n/a)"
  echo "load: $(cat /proc/loadavg)"
  # Its periodic cleanup scans the whole table and stalls a core for ~3 ms (README).
  echo "nf_conntrack_buckets: $(cat /proc/sys/net/netfilter/nf_conntrack_buckets 2>/dev/null || echo n/a)"
  echo "settings: SERVER_CPU=$SERVER_CPU CLIENT_CPU=$CLIENT_CPU CONNECTIONS=$CONNECTIONS RATE=$RATE PAYLOAD=$PAYLOAD BURST=$BURST WARMUP=$WARMUP DURATION=$DURATION REPEAT=$REPEAT POLL_MODES=$POLL_MODES TRANSPORTS=$TRANSPORTS ACK_MODES=$ACK_MODES REPLAY=$REPLAY SPEED=$SPEED CIPHER=$CIPHER RXSTAMP=$RXSTAMP FLOOD=$FLOOD"
  echo
  lscpu -e 2>/dev/null || true
} >"$OUT/env.txt"

SERVER_PID=
cleanup() {
  if [[ -n $SERVER_PID ]]; then kill "$SERVER_PID" 2>/dev/null || true; fi
}
trap cleanup EXIT

for rep in $(seq 1 "$REPEAT"); do
  for name in $CLIENTS; do
  for transport in $TRANSPORTS; do
  for ack in $ACK_MODES; do
  for poll_mode in $POLL_MODES; do
    bin=$BUILD_DIR/${BIN[$name]}
    tls=()
    label=$name
    if [[ $transport == wss ]]; then
      tls=(--secure)
      label=$name-wss  # summarize.py shows it as its own client row
    fi
    if [[ $ack != default ]]; then
      label=$label-$ack
    fi
    tag=$label-$poll_mode-r$rep
    extra=("${tls[@]}" --tcp-ack "$ack")
    if [[ $poll_mode == busy ]]; then
      if [[ $name == libhv ]]; then
        echo "== $tag skipped (libhv has no busy-poll mode)"
        continue
      fi
      extra+=(--busy-poll)
    fi
    echo "== $tag"
    # Interrupt counts per CPU before/after: which ones hit SERVER_CPU during a stall.
    cat /proc/interrupts /proc/softirqs >"$OUT/$tag.irq.before" 2>/dev/null || true

    taskset -c "$SERVER_CPU" "$BUILD_DIR/push_server/push_server" \
      --port "$PORT" --connections "$CONNECTIONS" "${server_args[@]}" "${tls[@]}" \
      >"$OUT/$tag.server.log" 2>&1 &
    SERVER_PID=$!
    # Loading a recording takes a while: wait until the server listens.
    for _ in $(seq 1 600); do
      grep -q "waiting for" "$OUT/$tag.server.log" && break
      kill -0 "$SERVER_PID" 2>/dev/null || break
      sleep 0.1
    done

    # The client exits on its own (or after a 5 s stall); timeout is the last resort.
    client=("${preload[@]}" timeout $((WARMUP + DURATION + 60)) taskset -c "$CLIENT_CPU" "$bin" --mode push --port "$PORT" --connections "$CONNECTIONS"
      --payload "$PAYLOAD" --warmup "$WARMUP" --duration "$DURATION" --hgrm "$OUT/$tag.hgrm" "${extra[@]}")
    if [[ $PERF == 1 ]]; then
      client=(perf stat -e task-clock,cycles,instructions,cache-misses,context-switches -o "$OUT/$tag.perf" "${client[@]}")
    fi
    status=0
    "${client[@]}" >"$OUT/$tag.log" 2>&1 || status=$?
    # Non-zero: the run ended early (connection lost, timeout, crash); its numbers are partial.
    mark=""
    if [[ $status != 0 ]]; then
      mark="[FAILED exit=$status] "
      echo "  client exited with $status, see $OUT/$tag.log"
    fi

    # The server stops by itself once the client disconnects; signal it only if it lingers.
    # Either way it prints "done, ticks N, late ticks M" before exiting.
    for _ in $(seq 1 20); do
      kill -0 "$SERVER_PID" 2>/dev/null || break
      sleep 0.1
    done
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
    SERVER_PID=
    cat /proc/interrupts /proc/softirqs >"$OUT/$tag.irq.after" 2>/dev/null || true

    grep -h "total" "$OUT/$tag.log" | sed "s/^/$mark[$transport $ack $poll_mode] /" | tee -a "$OUT/summary.txt" ||
      echo "${mark}[$transport $ack $poll_mode] [$name] no summary, see $OUT/$tag.log" | tee -a "$OUT/summary.txt"
    grep -h "late ticks\|stalls >=\|stall at" "$OUT/$tag.server.log" | sed "s/^/[$tag] /" | tee -a "$OUT/summary.txt" || true
  done
  done
  done
  done
done

echo
echo "results: $OUT"
