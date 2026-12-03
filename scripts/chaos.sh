#!/usr/bin/env bash
# Chaos test on a running cluster (EKS, or kind in CI).
#
#   1. pause the live poller, replay a simulated weekday into Kafka as fast as it goes
#      (so the detector falls behind and KEDA has something to scale on)
#   2. while the detector catches up, SIGKILL a random detector pod N times (a real crash,
#      not a graceful delete) and drain one node once
#   3. wait until the detector and writer have no lag, then compare DynamoDB with the
#      offline ground truth: missing, extra and duplicate arrivals
#
# Usage: scripts/chaos.sh [--kills 20] [--routes 40] [--start-h 5] [--end-h 25]
#                         [--image IMG] [--no-drain] [--no-poller] [--strict]
set -euo pipefail
KILLS=20; ROUTES=40; START_H=5; END_H=25; IMAGE=""; DRAIN=1; POLLER=1; STRICT=""
while [ $# -gt 0 ]; do
  case $1 in
    --kills) KILLS=$2; shift ;;
    --routes) ROUTES=$2; shift ;;
    --start-h) START_H=$2; shift ;;
    --end-h) END_H=$2; shift ;;
    --image) IMAGE=$2; shift ;;
    --no-drain) DRAIN=0 ;;
    --no-poller) POLLER=0 ;;
    --strict) STRICT=--strict ;;
    *) echo "unknown arg $1"; exit 2 ;;
  esac
  shift
done
cd "$(dirname "$0")/.."
NS=pipeline
SIM=(--routes "$ROUTES" --start-h "$START_H" --end-h "$END_H")
[ -n "$IMAGE" ] || IMAGE=$(kubectl -n $NS get deploy arrival-detector -o jsonpath='{.spec.template.spec.containers[0].image}')
mkdir -p results
log() { echo "[$(date +%H:%M:%S)] $*"; }

lag() { # total lag of one consumer group
  kubectl -n kafka exec bus-kafka-dual-0 -- /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 --describe --group "$1" 2>/dev/null \
    | awk 'NR>1 && $6 ~ /^[0-9]+$/ {s+=$6} END {print s+0}'
}

kill_one() { # SIGKILL the python process in a random running detector pod
  local pod
  pod=$(kubectl -n $NS get pods -l app.kubernetes.io/name=arrival-detector --field-selector=status.phase=Running \
        -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' | shuf -n 1)
  [ -n "$pod" ] || return 0
  kubectl -n $NS exec "$pod" -- python -c "
import os, signal
for p in os.listdir('/proc'):
    if p.isdigit() and int(p) > 1:
        try:
            if b'detector_service' in open(f'/proc/{p}/cmdline', 'rb').read():
                os.kill(int(p), signal.SIGKILL)
        except OSError:
            pass" || true
  log "killed detector in $pod"
}

drain_one() { # drain a node running detector pods but not Kafka or Redis (their PDBs block it)
  local busy node
  busy=$(kubectl get pods -A -o wide --no-headers | awk '$2 ~ /^(bus-kafka-dual-0|redis-0)$/ {print $8}' | sort -u)
  for node in $(kubectl -n $NS get pods -l app.kubernetes.io/name=arrival-detector -o jsonpath='{range .items[*]}{.spec.nodeName}{"\n"}{end}' | sort -u); do
    if ! grep -qx "$node" <<<"$busy"; then
      log "draining $node"
      kubectl drain "$node" --ignore-daemonsets --delete-emptydir-data --timeout=300s >/dev/null || log "drain timed out"
      kubectl uncordon "$node" >/dev/null
      log "uncordoned $node"
      return
    fi
  done
  log "no node to drain without touching Kafka or Redis; skipped"
}

if [ "$POLLER" = 1 ]; then
  log "pausing the live poller"
  kubectl -n $NS scale deploy poller --replicas=0
  trap 'kubectl -n $NS scale deploy poller --replicas=1' EXIT
fi

log "replaying the simulated day"
scripts/chaos_job.sh chaos-replay "$IMAGE" replay "${SIM[@]}" > results/chaos_replay.log 2>&1 &
replay_pid=$!

started=$(date +%s); max_replicas=0; kills=0; drained=0
sleep 20
while :; do
  r=$(kubectl -n $NS get deploy arrival-detector -o jsonpath='{.status.replicas}')
  [ "${r:-0}" -gt "$max_replicas" ] && max_replicas=$r
  if [ "$kills" -lt "$KILLS" ]; then
    kill_one; kills=$((kills + 1))
    if [ "$DRAIN" = 1 ] && [ "$drained" = 0 ] && [ "$kills" -ge $((KILLS / 2)) ]; then drain_one; drained=1; fi
    sleep $((5 + RANDOM % 6))
    continue
  fi
  if ! kill -0 $replay_pid 2>/dev/null; then
    dl=$(lag arrival-detector); wl=$(lag arrival-writer)
    log "lag detector=$dl writer=$wl replicas=$r"
    [ "$dl" = 0 ] && [ "$wl" = 0 ] && break
  fi
  sleep 10
done
wait $replay_pid || { cat results/chaos_replay.log; exit 1; }
caught_up=$(( $(date +%s) - started ))
log "caught up ${caught_up}s after the replay started; max detector replicas $max_replicas"

scripts/chaos_job.sh chaos-check "$IMAGE" check "${SIM[@]}" $STRICT | tee results/chaos_check.log
result=$(grep '^{' results/chaos_check.log | tail -1)
python3 - "$result" "$kills" "$drained" "$max_replicas" "$caught_up" <<'PY' | tee results/chaos_eks.json
import json, sys
r = json.loads(sys.argv[1])
r.update(detector_kills=int(sys.argv[2]), node_drains=int(sys.argv[3]),
         max_detector_replicas=int(sys.argv[4]), seconds_to_catch_up=int(sys.argv[5]))
print(json.dumps(r, indent=2))
PY
