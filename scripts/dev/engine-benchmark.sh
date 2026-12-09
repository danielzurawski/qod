#!/usr/bin/env bash
# The distributed engine's benchmark over TPC-H (EngineBenchmark), outside `sbt test`, every run
# appending to one CSV. Two modes:
#
#   scripts/dev/engine-benchmark.sh [<scale factor> ...]   local (default: 1)
#     EngineBenchmarkSpec: one manager in-process per scale factor, profile and partition size, over
#     TPC-H it loads into a fresh DuckLake database (about 1 GB of disk per scale factor unit), a split
#     pool against a one-node pool. Needs the local test Postgres and
#     QOD_NODE_BIN                a qod-node that serves the exchange
#     PROFILES                    the split settings to run, in turn (default: "forced default")
#     RTTS_MS                     round trips between nodes, comma-separated (default: "0,2,10"),
#                                 under the forced profile only
#     PARTITION_BYTES             targetPartitionBytes values under the forced profile, in turn
#                                 (default: "product", the engine's own)
#     and QOD_BENCH_RUNS, QOD_BENCH_NODES, QOD_BENCH_STATEMENTS (EngineBenchmark.Settings).
#
#   scripts/dev/engine-benchmark.sh remote
#     EngineBenchmarkRemoteSpec: one pass over one pool of a running manager, each statement
#     distributed and then on one node (the pool's split turned off, and back on at the end). Needs
#     QOD_BENCH_URL               one manager's REST address (not a load balancer: /metrics is per
#                                 manager)
#     QOD_BENCH_TOKEN             a personal access token of a tenant admin of the pool's tenant,
#                                 read from the environment only, never echoed
#     QOD_BENCH_TENANT, QOD_BENCH_DATABASE, QOD_BENCH_POOL
#     and optionally QOD_BENCH_FLIGHT, QOD_BENCH_FLIGHT_TLS, QOD_BENCH_FLIGHT_VERIFY,
#     QOD_BENCH_SCHEMA, QOD_BENCH_EXPECT, QOD_BENCH_PASS, QOD_BENCH_SF, QOD_BENCH_RUNS,
#     QOD_BENCH_WARMUPS, QOD_BENCH_ONE_NODE_BOUND_SEC, QOD_BENCH_STATEMENTS, QOD_BENCH_ONE_NODE,
#     QOD_BENCH_ONE_NODE_BASELINE (EngineBenchmark.Remote).
#     The runbook (scripts/dev/engine-benchmark.md) runs it once per schema and pass.
#
# Both: QOD_BENCH_OUT, the CSV (default: target/engine-benchmark/<date>.csv). Times depend on the
# host's load, so run on an idle machine: <CSV>-machine.txt, beside the CSV, records the machine and
# its load average before and after each run.
set -euo pipefail

cd "$(git rev-parse --show-toplevel)"
export QOD_BENCH_OUT="${QOD_BENCH_OUT:-$PWD/target/engine-benchmark/$(date +%Y%m%d-%H%M%S).csv}"
mkdir -p "$(dirname "$QOD_BENCH_OUT")"
log_dir="$(dirname "$QOD_BENCH_OUT")"
machine="${QOD_BENCH_OUT%.csv}-machine.txt"
status=0

cpu() {
  if [[ "$(uname -s)" == Darwin ]]; then
    sysctl -n machdep.cpu.brand_string
  else
    sed -n 's/^model name[[:space:]]*: //p' /proc/cpuinfo | head -1
  fi
}
load() { uptime | sed 's/.*load average[s]*: //'; }
sbt_run() {
  env -u AI_AGENT SBT_OPTS="${SBT_OPTS:--Xss8M -Xmx4G}" sbt -no-colors "testOnly $1"
}
echo "machine: $(uname -sm), $(cpu), $(getconf _NPROCESSORS_ONLN) cores" >> "$machine"

if [[ "${1:-}" == remote ]]; then
  : "${QOD_BENCH_URL:?set QOD_BENCH_URL to the REST address of one manager}"
  : "${QOD_BENCH_TOKEN:?set QOD_BENCH_TOKEN to a personal access token of a tenant admin}"
  export QOD_BENCH_TOKEN
  label="remote-${QOD_BENCH_SCHEMA:-by_key}-${QOD_BENCH_PASS:-learn-off}"
  log="$log_dir/$label.log"
  echo "$label: log $log"
  echo "$label: load before $(load)" >> "$machine"
  sbt_run ai.starlake.quack.it.EngineBenchmarkRemoteSpec > "$log" 2>&1 || status=1
  echo "$label: load after $(load)" >> "$machine"
  grep -E '^\[info\]   \+ |FAILED|CANCELED' "$log" || true
else
  : "${QOD_NODE_BIN:?set QOD_NODE_BIN to a qod-node that serves the exchange}"
  export QOD_NODE_BIN QOD_BENCH_ENGINE=1
  scales=("$@")
  [[ ${#scales[@]} -gt 0 ]] || scales=(1)
  read -r -a profiles <<< "${PROFILES:-forced default}"
  read -r -a partitions <<< "${PARTITION_BYTES:-product}"
  for sf in "${scales[@]}"; do
    for profile in "${profiles[@]}"; do
      if [[ "$profile" == forced ]]; then
        sizes=("${partitions[@]}")
        rtts="${RTTS_MS:-0,2,10}"
      else
        sizes=(product)
        rtts=0
      fi
      for size in "${sizes[@]}"; do
        log="$log_dir/sf$sf-$profile-$size.log"
        echo "sf $sf, $profile, partitions $size, rtt $rtts ms: log $log"
        echo "sf $sf $profile $size: load before $(load)" >> "$machine"
        (
          export QOD_BENCH_SF="$sf" QOD_BENCH_PROFILE="$profile" QOD_BENCH_RTT_MS="$rtts"
          if [[ "$size" == product ]]; then
            unset QOD_BENCH_TARGET_PARTITION_BYTES
          else
            export QOD_BENCH_TARGET_PARTITION_BYTES="$size"
          fi
          sbt_run ai.starlake.quack.it.EngineBenchmarkSpec
        ) > "$log" 2>&1 || status=1
        echo "sf $sf $profile $size: load after $(load)" >> "$machine"
        grep -E '^\[info\]   \+ |FAILED|CANCELED' "$log" || true
      done
    done
  done
fi
cat "$machine"
echo "CSV: $QOD_BENCH_OUT"
exit "$status"
