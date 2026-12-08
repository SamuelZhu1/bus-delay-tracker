#!/usr/bin/env bash
# Times an incremental dbt run against a full refresh on a multi-day simulated lake.
#   scripts/measure_incremental.sh /tmp/lake7 7
# Builds N simulated weekdays (same network, different traffic), full-refreshes the models,
# adds day N+1, then times `dbt run` (incremental) and `dbt run --full-refresh` over N+1 days.
set -euo pipefail
LAKE=${1:-/tmp/lake7}
DAYS=${2:-7}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
WORK=$(mktemp -d)
rm -rf "$LAKE"
day() { date -d "2026-11-17 + $1 day" +%F; }
for i in $(seq 0 "$DAYS"); do
  python -m busdelay.sim "$WORK/d$i" --day "$(day "$i")" --drive-seed "$((100 + i))" > /dev/null
done
for i in $(seq 0 $((DAYS - 1))); do
  python "$ROOT/scripts/make_lake_fixture.py" "$WORK/d$i" --out "$LAKE"
done
export LAKE_DIR=$LAKE DUCKDB_PATH=$WORK/bus.duckdb
cd "$ROOT/analytics"
t() { local s; s=$(date +%s.%N); "$@" > "$WORK/log" || { tail -40 "$WORK/log"; exit 1; }; echo "$(date +%s.%N) - $s" | bc; }
echo "full refresh, $DAYS days: $(t dbt run --profiles-dir . --full-refresh) s"
python "$ROOT/scripts/make_lake_fixture.py" "$WORK/d$DAYS" --out "$LAKE"
echo "incremental, day $((DAYS + 1)) added: $(t dbt run --profiles-dir .) s"
echo "full refresh, $((DAYS + 1)) days: $(t dbt run --profiles-dir . --full-refresh) s"
echo "dbt build (models + tests), $((DAYS + 1)) days: $(t dbt build --profiles-dir .) s"
python - <<PY
import duckdb
c = duckdb.connect("$WORK/bus.duckdb", read_only=True)
for t in ["stg_positions", "stg_predictions", "fct_arrivals"]:
    print(t, c.execute(f"select count(*) from {t}").fetchone()[0])
PY
