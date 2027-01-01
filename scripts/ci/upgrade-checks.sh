#!/usr/bin/env bash
# upgrade-checks.sh: a fleet is upgraded from one image to another, rolled back and upgraded again
# while a client reads through a load balancer, and no read may fail. Run by
# .github/workflows/upgrade.yml and runnable on a laptop from the repository root (Docker, curl, jq,
# and a Python with adbc-driver-flightsql and pyarrow as $PYTHON).
#
#   upgrade-checks.sh NEW_IMAGE [OLD_IMAGE]
#
# A held connection may sign in again once for each manager just retired, never otherwise. Where both images run the same node
# protocol, they share nodes and the run does not cover node ownership: the output says which.
#
# OLD_IMAGE defaults to the image of the latest published release of $GH_REPO (default
# starlake-ai/qod). Container logs and the client's output land in $LOG_DIR (default: a new temporary
# directory). Each phase must finish within $PHASE_TIMEOUT seconds (default 300).
#
# The fleet: Postgres, two managers in HA mode, two fleet servers, HAProxy. HAProxy sends queries to
# the managers whose /ready/nodes answers 200 and heartbeats to those whose /ready does. When a manager
# first answers 200 there, the pool must be whole on it. A release without /ready/nodes answers 404 and
# is admitted once it shows the pool whole.
#
#   upgrade    new managers and servers start beside the old ones; the old managers are retired
#   rollback   old managers return to the old servers, still running; the new fleet is retired
#   upgrade    again, and this time the old servers are retired too
set -euo pipefail

NEW_IMAGE="${1:?usage: upgrade-checks.sh NEW_IMAGE [OLD_IMAGE]}"
OLD_IMAGE="${2:-}"
GH_REPO="${GH_REPO:-starlake-ai/qod}"
IMAGE_REPO="${IMAGE_REPO:-starlakeai/quack-on-demand}"
PYTHON="${PYTHON:-python3}"
PHASE_TIMEOUT="${PHASE_TIMEOUT:-300}"
LB_DRAIN_SEC=20
MIN_READS=3
HEALTH_CHECK_SEC=5
POOL_SIZE=2
POOL_STATUS=/api/pool/acme/acme_sales/sales/status
ADMIN_PASSWORD=upgrade-check-admin
PG_PASSWORD=upgrade-check-pg
JOIN_TOKEN=upgrade-check-join
NAME=qod-upgrade-check
HERE="$(cd "$(dirname "$0")" && pwd)"
LOG_DIR="${LOG_DIR:-$(mktemp -d)}"
LOAD_PID=""
ACTIVE=()
SERVERS=()

say() { printf 'upgrade-checks: %s %s\n' "$(date -u +%H:%M:%S)" "$*" >&2; }
die() { say "FAIL: $*"; exit 1; }

latest_release_image() {
  local url
  url="$(curl -fsSLI --retry 3 --max-time 30 -o /dev/null -w '%{url_effective}' \
    "https://github.com/$GH_REPO/releases/latest")" || die "cannot reach the releases of $GH_REPO"
  [[ "$url" == */releases/tag/v* ]] || die "$GH_REPO has no published release"
  printf '%s:%s\n' "$IMAGE_REPO" "${url##*/releases/tag/v}"
}

node_protocol() {
  docker run --rm --label "$NAME" --entrypoint /opt/qod-node/bin/qod-node "$1" --build-info |
    sed -n 's/.*protocol=\([0-9]*\).*/\1/p'
}

report_coverage() {
  local old new coverage
  old="$(node_protocol "$OLD_IMAGE")"
  new="$(node_protocol "$NEW_IMAGE")"
  [[ -n "$old" && -n "$new" ]] || die "cannot read the node protocol of the images"
  if [[ "$old" == "$new" ]]; then
    coverage="both images run node protocol $old: this run covers shared nodes, not node ownership"
  else
    coverage="node protocol $old to $new: this run covers node ownership"
  fi
  say "$coverage"
  [[ -z "${GITHUB_STEP_SUMMARY:-}" ]] || printf -- '- %s\n' "$coverage" >> "$GITHUB_STEP_SUMMARY"
}

run() {
  local container="$1"
  shift
  docker run -d --name "$NAME-$container" --network "$NAME" --network-alias "$container" --label "$NAME" "$@" >/dev/null
}

published() { docker port "$NAME-$1" "$2/tcp" | head -1; }

# retry WHAT COMMAND...: until the command succeeds, at most PHASE_TIMEOUT seconds.
retry() {
  local what="$1" deadline=$((SECONDS + PHASE_TIMEOUT))
  shift
  until "$@"; do
    ((SECONDS < deadline)) || die "not within ${PHASE_TIMEOUT}s: $what"
    sleep 1
  done
  say "$what"
}

http_code() { curl -s -o /dev/null -w '%{http_code}' --max-time 5 "http://$(published "$1" 20900)$2" || true; }

api() {
  local manager="$1" path="$2" url token
  shift 2
  url="http://$(published "$manager" 20900)"
  token="$(curl -fsS --max-time 10 -H 'Content-Type: application/json' \
    -d "{\"username\":\"admin\",\"password\":\"$ADMIN_PASSWORD\"}" "$url/api/auth/login" | jq -r .token)" || return 1
  curl -fsS --max-time 30 -H "X-API-Key: $token" -H 'Content-Type: application/json' "$@" "$url$path"
}

# healthy_nodes MANAGER [SERVER...]: the pool's healthy nodes; with servers named, only those on them.
healthy_nodes() {
  local manager="$1"
  shift
  api "$manager" "$POOL_STATUS" | jq '[.nodes[]
    | select(.healthy and (.quarantined | not))
    | select($ARGS.positional == [] or (.serverName as $server | $ARGS.positional | index($server)))] | length' \
    --args "$@"
}

is_ready() { [[ "$(http_code "$1" /ready)" == 200 ]]; }

pool_whole_on() {
  local nodes
  nodes="$(healthy_nodes "$1")" || return 1
  ((nodes >= POOL_SIZE))
}

# answers_ready_nodes MANAGER OLD|NEW: sets READY_NODES. Only the old release may lack the path.
answers_ready_nodes() {
  READY_NODES="$(http_code "$1" /ready/nodes)"
  [[ "$READY_NODES" == 200 || ("$READY_NODES" == 404 && "$2" == old) ]]
}

# A 200 promises the pool: its API view gets one health check interval to show it, no more.
wait_serving() {
  local manager="$1" release="$2" deadline
  retry "$manager answers /ready/nodes" answers_ready_nodes "$manager" "$release"
  if [[ "$READY_NODES" == 404 ]]; then
    retry "$manager serves the pool" pool_whole_on "$manager"
    return
  fi
  deadline=$((SECONDS + HEALTH_CHECK_SEC))
  until pool_whole_on "$manager"; do
    ((SECONDS < deadline)) ||
      die "$manager answered /ready/nodes 200 before the pool was whole: still under $POOL_SIZE healthy nodes on it ${HEALTH_CHECK_SEC}s later"
    sleep 1
  done
  say "$manager serves the pool"
}

lb_command() { docker exec "$NAME-lb" sh -c "echo '$1' | nc -w1 127.0.0.1 9999"; }

lb_up() { lb_command "show stat" | awk -F, -v b="$1" -v s="$2" '$1 == b && $2 == s && $18 ~ /^UP/ {up = 1} END {exit !up}'; }

# The health is forced down first, so that UP means HAProxy's own checks passed.
lb_admit() {
  lb_command "set server $1/$2 health down" >/dev/null
  lb_command "set server $1/$2 state ready" >/dev/null
  retry "load balancer: $2 takes $1" lb_up "$1" "$2"
}

lb_drain() { lb_command "set server $1/$2 state drain" >/dev/null; }

haproxy_config() {
  cat <<'CFG'
global
  stats socket ipv4@127.0.0.1:9999 level admin
defaults
  mode tcp
  timeout connect 2s
  timeout client 5m
  timeout server 5m
resolvers docker
  nameserver dns 127.0.0.11:53
  hold valid 1s
frontend flight
  bind :31338
  default_backend queries
frontend rest
  bind :20900
  default_backend heartbeats
CFG
  local backend port check expect generation side
  while read -r backend port check expect; do
    printf 'backend %s\n  balance roundrobin\n  option httpchk GET %s\n  http-check expect status %s\n' \
      "$backend" "$check" "$expect"
    printf '  default-server check port 20900 inter 1s fall 2 rise 2 init-addr none resolvers docker disabled\n'
    for generation in 1 2 3 4; do
      for side in a b; do
        printf '  server m%s%s m%s%s:%s\n' "$generation" "$side" "$generation" "$side" "$port"
      done
    done
  done <<'BACKENDS'
queries 31338 /ready/nodes 200,404
heartbeats 20900 /ready 200
BACKENDS
}

start_infrastructure() {
  docker network create --label "$NAME" "$NAME" >/dev/null
  run db -e POSTGRES_USER=qod -e POSTGRES_PASSWORD="$PG_PASSWORD" postgres:17-alpine -c max_connections=300
  retry "Postgres accepts connections" docker exec "$NAME-db" pg_isready -q -h 127.0.0.1 -U qod
  haproxy_config > "$LOG_DIR/haproxy.cfg"
  chmod 0644 "$LOG_DIR/haproxy.cfg"
  run lb -p 127.0.0.1::31338 -v "$LOG_DIR/haproxy.cfg:/usr/local/etc/haproxy/haproxy.cfg:ro" haproxy:3.0-alpine
}

start_manager() {
  local manager="$1" image="$2" subnet bootstrap=()
  # The first manager of all imports the control plane; the others find it.
  [[ "$manager" != m1a ]] || bootstrap=(-v "$HERE/upgrade-bootstrap.yaml:/app/bootstrap/upgrade.yaml:ro"
    -e QOD_BOOTSTRAP_YAML=/app/bootstrap/upgrade.yaml)
  subnet="$(docker network inspect "$NAME" --format '{{(index .IPAM.Config 0).Subnet}}')"
  run "$manager" -p 127.0.0.1::20900 ${bootstrap[@]+"${bootstrap[@]}"} \
    -e JAVA_OPTS=-Xmx1g -e PROXY_TLS_ENABLED=false \
    -e QOD_ADMIN_USERNAME=admin -e QOD_ADMIN_PASSWORD="$ADMIN_PASSWORD" -e QOD_AUTH_DB_ENABLED=true \
    -e QOD_PG_HOST=db -e QOD_PG_USER=qod -e QOD_PG_PASSWORD="$PG_PASSWORD" -e QOD_PG_DBNAME=qod \
    -e QOD_HA_ENABLED=true -e QOD_INTERNAL_URL="http://$manager:20901" -e QOD_INTERNAL_PORT=20901 \
    -e QOD_RUNTIME_TYPE=fleet -e QOD_FLEET_JOIN_TOKEN="$JOIN_TOKEN" -e QOD_FLEET_AUTO_APPROVE="$subnet" \
    "$image"
}

# The first manager of a pair creates or migrates the schema before the second one starts.
start_managers() {
  local generation="$1" image="$2" side
  for side in a b; do
    start_manager "m$generation$side" "$image"
    retry "m$generation$side is ready" is_ready "m$generation$side"
    lb_admit heartbeats "m$generation$side"
  done
}

start_servers() {
  local generation="$1" image="$2" side server
  for side in a b; do
    server="w$generation$side"
    run "$server" -e QOD_FLEET_NAME="$server" -e QOD_FLEET_ADVERTISE_HOST="$server" \
      -e QOD_FLEET_INSECURE=true -e QOD_MANAGER_URL=http://lb:20900 -e QOD_FLEET_JOIN_TOKEN="$JOIN_TOKEN" \
      "$image" worker
    SERVERS+=("$server")
  done
}

admit_managers() {
  local generation="$1" release="$2" side
  for side in a b; do
    wait_serving "m$generation$side" "$release"
    lb_admit queries "m$generation$side"
  done
  ACTIVE=("m${generation}a" "m${generation}b")
}

retire() {
  local grace="$1" container
  shift
  for container in "$@"; do
    docker stop -t "$grace" "$NAME-$container" >/dev/null
    docker logs "$NAME-$container" > "$LOG_DIR/$container.log" 2>&1
    docker rm "$NAME-$container" >/dev/null
    say "$container stopped"
  done
}

retire_managers() {
  local managers=("m${1}a" "m${1}b") manager
  for manager in "${managers[@]}"; do
    lb_drain queries "$manager"
    lb_drain heartbeats "$manager"
  done
  sleep "$LB_DRAIN_SEC"
  # Each retirement allows each held connection one new sign-in, until the next checkpoint.
  if [[ -n "$LOAD_PID" ]]; then
    for manager in "${managers[@]}"; do
      echo "RETIRE $manager" >> "$LOG_DIR/load.log"
    done
  fi
  retire 90 "${managers[@]}"
}

pool_whole_on_staying_servers() {
  local manager nodes
  for manager in "${ACTIVE[@]}"; do
    nodes="$(healthy_nodes "$manager" "${SERVERS[@]}")" || return 1
    ((nodes >= POOL_SIZE)) || return 1
  done
}

# One server at a time: drain it, wait until the pool is whole on the other servers, stop it.
retire_servers() {
  local server staying other
  for server in "w${1}a" "w${1}b"; do
    api "${ACTIVE[0]}" /api/fleet/server/drain -d "{\"name\":\"$server\"}" >/dev/null || die "cannot drain $server"
    staying=()
    for other in "${SERVERS[@]}"; do
      [[ "$other" == "$server" ]] || staying+=("$other")
    done
    SERVERS=("${staying[@]}")
    retry "the pool is whole without $server" pool_whole_on_staying_servers
    retire 70 "$server"
  done
}

pool_at_target() {
  local manager
  for manager in "${ACTIVE[@]}"; do
    api "$manager" "$POOL_STATUS" | jq -e --argjson size "$POOL_SIZE" \
      '(.nodes | length) == $size
         and all(.nodes[]; .healthy and (.serverName as $server | $ARGS.positional | index($server)))' \
      --args "${SERVERS[@]}" >/dev/null || return 1
  done
}

read_counts() { grep '^COUNT ' "$LOG_DIR/load.log" | tail -1; }

# readers_advanced MARK: every thread of the client has MIN_READS good reads more than in MARK.
readers_advanced() {
  kill -0 "$LOAD_PID" 2>/dev/null || die "the client stopped: $(tail -5 "$LOG_DIR/load.log")"
  ! grep -q READFAIL "$LOG_DIR/load.log" ||
    die "$(grep -c READFAIL "$LOG_DIR/load.log") failed reads: $(grep -m5 READFAIL "$LOG_DIR/load.log")"
  awk -v mark="$1" -v now="$(read_counts)" -v min="$MIN_READS" 'BEGIN {
    split(mark, before); threads = split(now, after)
    for (i = 2; i <= threads; i++) if (after[i] - before[i] < min) exit 1
    exit threads < 2
  }'
}

check_sign_ins() {
  local excess
  excess="$(awk '$1 == "RETIRE" {open++}
    $1 == "CHECKPOINT" {open = 0; split("", used)}
    $1 == "SIGNIN" && ++used[$2] > open {print $2; exit}' "$LOG_DIR/load.log")"
  [[ -z "$excess" ]] || die "$excess signed in again without a manager retirement to explain it"
}

no_failed_read() {
  retry "no failed read $1, every reader still reads" readers_advanced "$(read_counts)"
  check_sign_ins
  echo CHECKPOINT >> "$LOG_DIR/load.log"
  say "$(read_counts) (good reads per thread)"
}

upgrade() {
  local from="$1" to="$2"
  say "upgrade: generation $from to $to"
  start_managers "$to" "$NEW_IMAGE"
  start_servers "$to" "$NEW_IMAGE"
  admit_managers "$to" new
  no_failed_read "with both releases running"
  retire_managers "$from"
  no_failed_read "after the upgrade"
}

rollback() {
  local from="$1" to="$2"
  say "rollback: generation $from to $to, on the old servers"
  start_managers "$to" "$OLD_IMAGE"
  admit_managers "$to" old
  retire_managers "$from"
  retire_servers "$from"
  no_failed_read "after the rollback"
}

cleanup() {
  local status=$? container
  trap - EXIT
  [[ -z "$LOAD_PID" ]] || kill "$LOAD_PID" 2>/dev/null || true
  for container in $(docker ps -a --filter "label=$NAME" --format '{{.Names}}'); do
    docker logs "$container" > "$LOG_DIR/${container#"$NAME"-}.log" 2>&1 || true
    docker rm -f -v "$container" >/dev/null || true
  done
  docker network rm "$NAME" >/dev/null 2>&1 || true
  say "logs in $LOG_DIR"
  exit "$status"
}

[[ -n "$OLD_IMAGE" ]] || OLD_IMAGE="$(latest_release_image)"
mkdir -p "$LOG_DIR"
LOG_DIR="$(cd "$LOG_DIR" && pwd)"
[[ -z "$(docker ps -aq --filter "label=$NAME")" ]] || die "containers of an earlier run exist (docker ps -a --filter label=$NAME)"
trap cleanup EXIT
say "old $OLD_IMAGE, new $NEW_IMAGE"
report_coverage

start_infrastructure
start_managers 1 "$OLD_IMAGE"
start_servers 1 "$OLD_IMAGE"
# A first fleet has no release before it to take over from: it comes up before its readiness is judged.
retry "the first pool is up" pool_whole_on m1a
admit_managers 1 old

: > "$LOG_DIR/load.log"
"$PYTHON" "$HERE/upgrade-load.py" "$(published lb 31338)" >> "$LOG_DIR/load.log" 2>&1 &
LOAD_PID=$!
sleep 15
no_failed_read "before the upgrade"

upgrade 1 2
rollback 2 3
upgrade 3 4
retire_servers 1
no_failed_read "with the old servers gone"
retry "the pool is at its target of $POOL_SIZE nodes" pool_at_target

kill "$LOAD_PID"
status=0
wait "$LOAD_PID" || status=$?
LOAD_PID=""
tail -1 "$LOG_DIR/load.log" >&2
check_sign_ins
((status == 0)) || die "$(grep -m5 READFAIL "$LOG_DIR/load.log" || tail -5 "$LOG_DIR/load.log")"
# shellcheck disable=SC2016  # the backticks are Markdown, not a command substitution
[[ -z "${GITHUB_STEP_SUMMARY:-}" ]] ||
  printf -- '- upgrade `%s` to `%s`, rollback, upgrade: `%s`\n' "$OLD_IMAGE" "$NEW_IMAGE" \
    "$(tail -1 "$LOG_DIR/load.log")" >> "$GITHUB_STEP_SUMMARY"
say "PASS"
