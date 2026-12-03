#!/usr/bin/env bash
# Live-feed numbers from Prometheus: peak buses in one feed (weekday 5 PM peak shows up as
# the max), and positions ingested per day after dedupe, for each of the last N days.
# Usage: scripts/fleet_stats.sh [days=7]
set -euo pipefail
DAYS=${1:-7}
kubectl -n monitoring port-forward svc/monitoring-kube-prometheus-prometheus 9090 >/dev/null 2>&1 &
pf=$!; trap 'kill $pf' EXIT; sleep 3
python3 - "$DAYS" <<'PY'
import json, sys, time, urllib.parse, urllib.request
days = int(sys.argv[1])
def q(expr, at):
    url = "http://localhost:9090/api/v1/query?" + urllib.parse.urlencode({"query": expr, "time": at})
    r = json.load(urllib.request.urlopen(url))["data"]["result"]
    return float(r[0]["value"][1]) if r else None
now = time.time()
out = []
for d in range(days, 0, -1):
    end = now - (d - 1) * 86400
    day = time.strftime("%a %Y-%m-%d", time.localtime(end - 1))
    peak = q("max_over_time(max(feed_vehicles)[1d:1m])", end)
    pos = q("sum(increase(positions_ingested_total[1d]))", end)
    out.append({"day_ending": day, "peak_buses": peak, "positions": pos})
    print(f"{day}: peak buses {peak}, positions after dedupe {pos and round(pos):,}")
json.dump(out, open("results/fleet_stats.json", "w"), indent=2)
PY
