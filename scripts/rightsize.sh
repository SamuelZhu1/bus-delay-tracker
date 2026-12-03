#!/usr/bin/env bash
# Prints, per pipeline container: CPU and memory requested, p95 used over the window, and
# a suggested request (p95 + 20%). Also prints VPA's recommendation and the node count.
# Usage: scripts/rightsize.sh [window=7d]
set -euo pipefail
WIN=${1:-7d}
kubectl -n monitoring port-forward svc/monitoring-kube-prometheus-prometheus 9090 >/dev/null 2>&1 &
pf=$!; trap 'kill $pf' EXIT; sleep 3
q() { curl -s --get http://localhost:9090/api/v1/query --data-urlencode "query=$1"; }
python3 - "$WIN" <<'PY'
import json, subprocess, sys, urllib.parse, urllib.request
win = sys.argv[1]
def q(expr):
    url = "http://localhost:9090/api/v1/query?" + urllib.parse.urlencode({"query": expr})
    out = json.load(urllib.request.urlopen(url))["data"]["result"]
    return {(r["metric"].get("namespace"), r["metric"].get("container")): float(r["value"][1]) for r in out}
sel = 'namespace=~"pipeline|kafka|monitoring|keda|argocd",container!="",container!="POD"'
cpu_p95 = q(f'max by (namespace, container) (quantile_over_time(0.95, rate(container_cpu_usage_seconds_total{{{sel}}}[5m])[{win}:5m]))')
mem_p95 = q(f'max by (namespace, container) (quantile_over_time(0.95, container_memory_working_set_bytes{{{sel}}}[{win}:5m]))')
cpu_req = q(f'max by (namespace, container) (kube_pod_container_resource_requests{{resource="cpu",{sel}}})')
mem_req = q(f'max by (namespace, container) (kube_pod_container_resource_requests{{resource="memory",{sel}}})')
rows, tot = [], [0, 0, 0, 0]
for k in sorted(set(cpu_req) | set(cpu_p95)):
    c_req, c_use = cpu_req.get(k, 0) * 1000, cpu_p95.get(k, 0) * 1000
    m_req, m_use = mem_req.get(k, 0) / 2**20, mem_p95.get(k, 0) / 2**20
    rows.append((f"{k[0]}/{k[1]}", c_req, c_use, c_use * 1.2, m_req, m_use, m_use * 1.2))
    tot = [tot[0] + c_req, tot[1] + c_use * 1.2, tot[2] + m_req, tot[3] + m_use * 1.2]
print(f"{'container':42} {'cpu req':>8} {'p95':>7} {'new':>7} {'mem req':>8} {'p95':>7} {'new':>7}  (mCPU, MiB)")
for r in rows:
    print(f"{r[0]:42} {r[1]:8.0f} {r[2]:7.0f} {r[3]:7.0f} {r[4]:8.0f} {r[5]:7.0f} {r[6]:7.0f}")
print(f"{'TOTAL':42} {tot[0]:8.0f} {'':7} {tot[1]:7.0f} {tot[2]:8.0f} {'':7} {tot[3]:7.0f}")
json.dump({"window": win, "cpu_requested_m": tot[0], "cpu_suggested_m": tot[1],
           "mem_requested_mib": tot[2], "mem_suggested_mib": tot[3]}, open("results/rightsize.json", "w"), indent=2)
PY
echo; kubectl get vpa -A -o custom-columns=NAME:.metadata.name,CPU:.status.recommendation.containerRecommendations[0].target.cpu,MEM:.status.recommendation.containerRecommendations[0].target.memory
echo; echo "nodes: $(kubectl get nodes --no-headers | wc -l)"
