#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
ROOT_DIR=$(cd -- "$SCRIPT_DIR/.." && pwd)
RAFTKV_ROOT=${RAFTKV_ROOT:-"$ROOT_DIR/../KV-store"}
RPD_BUILD_DIR=${RPD_BUILD_DIR:-"$ROOT_DIR/build"}
KV_BUILD_DIR=${KV_BUILD_DIR:-"$RAFTKV_ROOT/build"}
PD_NODE_COUNT=${PD_NODE_COUNT:-3}
KV_NODE_COUNT=${KV_NODE_COUNT:-4}
PD_PORT_BASE=${PD_PORT_BASE:-19001}
KV_PORT_BASE=${KV_PORT_BASE:-20001}
WAIT_TIMEOUT_SECONDS=${WAIT_TIMEOUT_SECONDS:-30}
AUTO_BUILD=${AUTO_BUILD:-1}

PD_SERVER_BIN=${PD_SERVER_BIN:-"$RPD_BUILD_DIR/raftpd_server"}
AGENT_BIN=${AGENT_BIN:-"$RPD_BUILD_DIR/pd_kv_agent"}
BENCH_BIN=${BENCH_BIN:-"$RPD_BUILD_DIR/pd_bench"}
KV_SERVER_BIN=${KV_SERVER_BIN:-"$KV_BUILD_DIR/raftkv_server"}
KV_CLI_BIN=${KV_CLI_BIN:-"$KV_BUILD_DIR/raftkv_cli"}

if [[ "$PD_NODE_COUNT" != "3" ]]; then
  echo "PD_NODE_COUNT must be 3" >&2
  exit 2
fi
if [[ "$KV_NODE_COUNT" != "4" ]]; then
  echo "KV_NODE_COUNT must be 4" >&2
  exit 2
fi

if [[ "$AUTO_BUILD" == "1" ]]; then
  cmake --build "$KV_BUILD_DIR" \
    --target raftkv_server raftkv_cli >/dev/null
  cmake --build "$RPD_BUILD_DIR" \
    --target raftpd_server pd_kv_agent pd_bench >/dev/null
fi

for binary in \
  "$PD_SERVER_BIN" "$AGENT_BIN" "$BENCH_BIN" \
  "$KV_SERVER_BIN" "$KV_CLI_BIN"; do
  if [[ ! -x "$binary" ]]; then
    echo "binary is not executable: $binary" >&2
    exit 2
  fi
done

if [[ -n "${RUN_DIR:-}" ]]; then
  if [[ -d "$RUN_DIR" &&
        -n "$(find "$RUN_DIR" -mindepth 1 -maxdepth 1 -print -quit)" ]]; then
    echo "RUN_DIR must be empty: $RUN_DIR" >&2
    exit 2
  fi
  mkdir -p "$RUN_DIR"
else
  mkdir -p "$RPD_BUILD_DIR"
  RUN_DIR=$(mktemp -d "$RPD_BUILD_DIR/cluster-up.XXXXXX")
fi

PD_DATA_DIR="$RUN_DIR/pd-data"
KV_DATA_DIR="$RUN_DIR/kv-data"
LOG_DIR="$RUN_DIR/logs"
WORK_DIR="$RUN_DIR/work"
PID_DIR="$RUN_DIR/pids"
mkdir -p "$PD_DATA_DIR" "$KV_DATA_DIR" \
  "$LOG_DIR" "$WORK_DIR" "$PID_DIR"

declare -A PD_PIDS=()
declare -A KV_PIDS=()
AGENT_PID=""
INITIAL_LEADER=""
CLEANED=0

timestamp() {
  date -u +"%Y-%m-%dT%H:%M:%SZ"
}

log() {
  echo "[$(timestamp)] $*"
}

die() {
  echo "[$(timestamp)] ERROR: $*" >&2
  echo "run directory: $RUN_DIR" >&2
  exit 1
}

owned_process() {
  local pid=$1
  local marker=$2
  [[ -n "$pid" && -r "/proc/$pid/cmdline" ]] || return 1
  tr '\0' '\n' <"/proc/$pid/cmdline" |
    grep -Fq -- "$marker"
}

stop_pid() {
  local pid=$1
  local marker=$2
  if owned_process "$pid" "$marker"; then
    kill -TERM "$pid" 2>/dev/null || true
  fi
}

cleanup() {
  if (( CLEANED )); then
    return
  fi
  CLEANED=1
  if [[ -n "$AGENT_PID" ]]; then
    stop_pid "$AGENT_PID" "$AGENT_BIN"
  fi
  local node_id
  for ((node_id = 1; node_id <= KV_NODE_COUNT; ++node_id)); do
    stop_pid "${KV_PIDS[$node_id]:-}" \
      "--data-dir=$KV_DATA_DIR/node$node_id"
  done
  for ((node_id = 1; node_id <= PD_NODE_COUNT; ++node_id)); do
    stop_pid "${PD_PIDS[$node_id]:-}" \
      "--data-dir=$PD_DATA_DIR/node$node_id"
  done
}
trap cleanup EXIT INT TERM

port_is_used() {
  local port=$1
  (echo >"/dev/tcp/127.0.0.1/$port") >/dev/null 2>&1
}

pd_port() {
  echo $((PD_PORT_BASE + $1 - 1))
}

kv_port() {
  echo $((KV_PORT_BASE + $1 - 1))
}

pd_endpoint() {
  echo "127.0.0.1:$(pd_port "$1")"
}

kv_endpoint() {
  echo "127.0.0.1:$(kv_port "$1")"
}

for ((node_id = 1; node_id <= PD_NODE_COUNT; ++node_id)); do
  port=$(pd_port "$node_id")
  if port_is_used "$port"; then
    die "PD port $port is already in use"
  fi
done
for ((node_id = 1; node_id <= KV_NODE_COUNT; ++node_id)); do
  port=$(kv_port "$node_id")
  if port_is_used "$port"; then
    die "KV port $port is already in use"
  fi
done

PD_PEERS=""
PD_ENDPOINTS=""
for ((node_id = 1; node_id <= PD_NODE_COUNT; ++node_id)); do
  [[ -z "$PD_PEERS" ]] || PD_PEERS+=","
  PD_PEERS+="$node_id@$(pd_endpoint "$node_id")"
  [[ -z "$PD_ENDPOINTS" ]] || PD_ENDPOINTS+=","
  PD_ENDPOINTS+="$(pd_endpoint "$node_id")"
done

KV_PEERS=""
for ((node_id = 1; node_id <= KV_NODE_COUNT; ++node_id)); do
  [[ -z "$KV_PEERS" ]] || KV_PEERS+=","
  KV_PEERS+="$node_id@$(kv_endpoint "$node_id")"
done

start_pd() {
  local node_id=$1
  local data_dir="$PD_DATA_DIR/node$node_id"
  mkdir -p "$data_dir"
  "$PD_SERVER_BIN" \
    --node-id="$node_id" \
    --listen="$(pd_endpoint "$node_id")" \
    --peers="$PD_PEERS" \
    --data-dir="$data_dir" \
    --max-replicas=3 \
    --schedule-interval-ms=100 \
    --store-heartbeat-timeout-ms=1500 \
    --max-pending-operators=64 \
    --tso-lease-window-ms=3000 \
    --balance-tolerance=0 \
    --max-region-size-bytes=1073741824 \
    --max-region-write-qps=0 \
    >"$LOG_DIR/pd-$node_id.log" 2>&1 &
  local pid=$!
  PD_PIDS[$node_id]=$pid
  echo "$pid" >"$PID_DIR/pd-$node_id.pid"
  log "started PD node$node_id pid=$pid endpoint=$(pd_endpoint "$node_id")"
}

start_kv() {
  local node_id=$1
  local data_dir="$KV_DATA_DIR/node$node_id"
  mkdir -p "$data_dir"
  "$KV_SERVER_BIN" \
    --id="$node_id" \
    --addr="$(kv_endpoint "$node_id")" \
    --listen-ip=127.0.0.1 \
    --peers="$KV_PEERS" \
    --voters=1,2,3 \
    --data-dir="$data_dir" \
    --rpc-io-threads=2 \
    >"$LOG_DIR/kv-$node_id.log" 2>&1 &
  local pid=$!
  KV_PIDS[$node_id]=$pid
  echo "$pid" >"$PID_DIR/kv-$node_id.pid"
  log "started KV node$node_id pid=$pid endpoint=$(kv_endpoint "$node_id")"
}

kv_status_line() {
  local endpoint=$1
  local output_file=$2
  "$KV_CLI_BIN" \
    --endpoints="$endpoint" \
    --commands="$WORK_DIR/status.cmd" \
    --timeout-ms=500 \
    --max-retries=1 >"$output_file" 2>&1
}

wait_for_kv_cluster() {
  printf 'status\n' >"$WORK_DIR/status.cmd"
  local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
  while (( SECONDS < deadline )); do
    local leaders=0
    local all_running=1
    local leader_id=0
    local node_id output_file
    for ((node_id = 1; node_id <= KV_NODE_COUNT; ++node_id)); do
      output_file="$WORK_DIR/kv-$node_id.status"
      if ! owned_process "${KV_PIDS[$node_id]:-}" \
          "--data-dir=$KV_DATA_DIR/node$node_id" ||
          ! kv_status_line "$(kv_endpoint "$node_id")" "$output_file" ||
          ! grep -Fq "running=true" "$output_file"; then
        all_running=0
        break
      fi
      if grep -Fq "role=leader" "$output_file"; then
        leaders=$((leaders + 1))
        leader_id=$node_id
      fi
    done
    if (( all_running && leaders == 1 )); then
      INITIAL_LEADER=$leader_id
      log "RaftKV cluster ready, leader=node$leader_id"
      return 0
    fi
    sleep 0.2
  done
  return 1
}

wait_for_new_kv_leader() {
  local old_leader=$1
  local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
  while (( SECONDS < deadline )); do
    local leaders=0
    local leader_id=0
    local node_id output_file
    for ((node_id = 1; node_id <= 3; ++node_id)); do
      output_file="$WORK_DIR/kv-$node_id.leader-check"
      if ! kv_status_line "$(kv_endpoint "$node_id")" "$output_file"; then
        continue
      fi
      if grep -Fq "role=leader" "$output_file"; then
        leaders=$((leaders + 1))
        leader_id=$node_id
      fi
    done
    if (( leaders == 1 && leader_id != old_leader )); then
      echo "$leader_id"
      return 0
    fi
    sleep 0.2
  done
  return 1
}

start_agent() {
  local phase=$1
  local nodes=$2
  "$AGENT_BIN" \
    --pd-endpoints="$PD_ENDPOINTS" \
    --kv-nodes="$nodes" \
    --region-id=1 \
    --interval-ms=200 \
    --timeout-ms=1000 \
    --capacity-bytes=1073741824 \
    >"$LOG_DIR/agent-$phase.log" 2>&1 &
  AGENT_PID=$!
  echo "$AGENT_PID" >"$PID_DIR/agent-$phase.pid"
  log "started agent phase=$phase pid=$AGENT_PID"
}

stop_agent() {
  if [[ -z "$AGENT_PID" ]]; then
    return
  fi
  stop_pid "$AGENT_PID" "$AGENT_BIN"
  wait "$AGENT_PID" 2>/dev/null || true
  AGENT_PID=""
}

wait_log() {
  local path=$1
  local pattern=$2
  local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
  while (( SECONDS < deadline )); do
    if [[ -f "$path" ]] && grep -Fq -- "$pattern" "$path"; then
      return 0
    fi
    sleep 0.2
  done
  return 1
}

wait_for_pd_route() {
  local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
  while (( SECONDS < deadline )); do
    local node_id
    for ((node_id = 1; node_id <= PD_NODE_COUNT; ++node_id)); do
      if "$BENCH_BIN" \
        --address="$(pd_endpoint "$node_id")" \
        --threads=1 \
        --warmup-ms=50 \
        --duration-ms=100 \
        --workload=get-region \
        --key-count=1 \
        --key-prefix=cluster-up \
        >"$WORK_DIR/pd-route-$node_id.out" 2>&1; then
        cp "$WORK_DIR/pd-route-$node_id.out" "$WORK_DIR/pd-route.out"
        return 0
      fi
    done
    sleep 0.2
  done
  return 1
}

log "starting $PD_NODE_COUNT-node RaftPD and $KV_NODE_COUNT-node RaftKV"
for ((node_id = 1; node_id <= PD_NODE_COUNT; ++node_id)); do
  start_pd "$node_id"
done
for ((node_id = 1; node_id <= KV_NODE_COUNT; ++node_id)); do
  start_kv "$node_id"
done

wait_for_kv_cluster || die "RaftKV cluster did not become ready"

start_agent before "1@$(kv_endpoint 1),2@$(kv_endpoint 2),3@$(kv_endpoint 3)"
wait_log "$LOG_DIR/agent-before.log" "voters=1,2,3" ||
  die "agent did not report the initial Raft voters"
wait_for_pd_route ||
  die "PD did not expose the registered Region route"
log "PD automatic registration and Region heartbeat passed"

wait_log "$LOG_DIR/agent-before.log" "applied step_down" ||
  die "PD did not trigger a Leader change"
new_leader=$(wait_for_new_kv_leader "$INITIAL_LEADER") ||
  die "RaftKV did not move the Leader away from node$INITIAL_LEADER"
log "PD-driven Leader adjustment passed: node$INITIAL_LEADER -> node$new_leader"

stop_agent

log "stopping RaftKV voter node2 to trigger replacement"
kill -TERM "${KV_PIDS[2]}" 2>/dev/null || true
wait "${KV_PIDS[2]}" 2>/dev/null || true
KV_PIDS[2]=""

start_agent after \
  "1@$(kv_endpoint 1),2@$(kv_endpoint 2),3@$(kv_endpoint 3),4@$(kv_endpoint 4)"

wait_log "$LOG_DIR/agent-after.log" "applied add_voter store=4" ||
  die "PD did not add spare store 4"
wait_log "$LOG_DIR/agent-after.log" "applied remove_voter store=2" ||
  die "PD did not remove failed store 2"
wait_log "$LOG_DIR/agent-after.log" "voters=1,3,4" ||
  die "RaftKV did not converge to voters 1,3,4"
kv_status_line "$(kv_endpoint 1)" "$WORK_DIR/final-voters.status" ||
  die "cannot query repaired RaftKV cluster"
grep -Fq "voters=1,3,4" "$WORK_DIR/final-voters.status" ||
  die "RaftKV final voters are not 1,3,4"
log "PD-driven failed replica replacement passed"
stop_agent

printf 'put cluster-up-key cluster-up-value\nget cluster-up-key\n' \
  >"$WORK_DIR/smoke.cmd"
"$KV_CLI_BIN" \
  --endpoints="$(kv_endpoint 1),$(kv_endpoint 3),$(kv_endpoint 4)" \
  --commands="$WORK_DIR/smoke.cmd" \
  --timeout-ms=2000 \
  --max-retries=50 >"$WORK_DIR/smoke.out" 2>&1 ||
  die "post-repair KV workload failed"
grep -Fqx "OK" "$WORK_DIR/smoke.out" ||
  die "post-repair put did not succeed"
grep -Fqx "cluster-up-value" "$WORK_DIR/smoke.out" ||
  die "post-repair get did not return the expected value"

log "real RaftKV workload passed after repair"
log "F6.3 PASS"
log "logs: $LOG_DIR"
log "run directory: $RUN_DIR"
