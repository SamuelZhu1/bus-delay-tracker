#!/usr/bin/env bash
# N simulated weekdays (same network and schedule, different traffic) as one raw lake.
#   scripts/make_sim_lake.sh 7 /tmp/lake
set -euo pipefail
DAYS=${1:-7}
OUT=${2:-analytics/fixtures/lake}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
WORK=$(mktemp -d)
rm -rf "$OUT"
for i in $(seq 0 $((DAYS - 1))); do
  python -m busdelay.sim "$WORK/d$i" --day "$(date -d "2026-11-17 + $i day" +%F)" --drive-seed "$((100 + i))" > /dev/null
  python "$ROOT/scripts/make_lake_fixture.py" "$WORK/d$i" --out "$OUT"
done
rm -rf "$WORK"
