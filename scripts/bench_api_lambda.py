"""Cold start and warm latency of the accuracy API: Python Lambda vs Go Lambda.

Both handlers run under the AWS Lambda Runtime Interface Emulator (aws-lambda-rie), the
same emulator SAM uses inside its containers, pinned to one CPU core, against one moto
DynamoDB server seeded with the same route_stats rows. Before timing anything it checks
both return the same JSON for every route.

    go build -tags lambda.norpc -o lambdas/accuracy/dist/bootstrap ./lambdas/accuracy  (see Makefile)
    python scripts/bench_api_lambda.py --rie /usr/local/bin/aws-lambda-rie --cold 30 --warm 1000

Cold start = one fresh emulator + runtime process per run, timed from the first request
to its response (runtime init + first invoke), plus the emulator's INIT REPORT duration.
Warm = requests on one already-initialised process, timed at the client.
"""
import argparse
import http.client
import json
import os
import random
import re
import socket
import statistics
import subprocess
import sys
import time
from decimal import Decimal

import boto3

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from busdelay.tables import create_tables  # noqa: E402

INVOKE = "/2015-03-31/functions/function/invocations"
DBT_FIELDS = ("service_days", "arrivals", "median_delay_s", "n_5m", "median_abs_err_5m_s", "p90_abs_err_5m_s",
              "share_within_60s_5m", "median_abs_err_10m_s")


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_port(port: int, timeout: float = 10) -> None:
    end = time.time() + timeout
    while time.time() < end:
        try:
            socket.create_connection(("127.0.0.1", port), 0.2).close()
            return
        except OSError:
            time.sleep(0.005)
    raise RuntimeError(f"nothing listening on {port}")


def seed(endpoint: str, routes: int, rng: random.Random) -> list[str]:
    ddb = boto3.resource("dynamodb", endpoint_url=endpoint)
    create_tables(ddb)
    t = ddb.Table("route_stats")
    ids = [str(r) for r in range(1, routes + 1)]
    with t.batch_writer(overwrite_by_pkeys=["route_id", "hour"]) as b:
        for i, rid in enumerate(ids):
            for hour in range(5, 25):  # service runs ~5 am to 1 am
                if i % 2:  # rebuilt by dbt
                    item = {"route_id": rid, "hour": hour, "source": "dbt", "built_at": "2026-12-08T09:00:00+00:00"}
                    for k in DBT_FIELDS:
                        if not (k == "median_abs_err_10m_s" and hour > 22):  # null column, left out
                            item[k] = Decimal(str(round(rng.uniform(0, 400), 3)))
                else:  # the writer's running sums
                    n = rng.randint(1, 900)
                    item = {"route_id": rid, "hour": hour, "n": n, "sum_abs_err_5m": n * rng.randint(10, 200) + rng.randint(0, 9)}
                b.put_item(Item=item)
    return ids


def event(route_id: str) -> bytes:
    return json.dumps({"version": "2.0", "routeKey": "GET /routes/{route_id}/accuracy",
                       "rawPath": f"/routes/{route_id}/accuracy", "pathParameters": {"route_id": route_id},
                       "requestContext": {"http": {"method": "GET", "path": f"/routes/{route_id}/accuracy"}}}).encode()


class Runtime:
    """One emulator + runtime process (one Lambda execution environment)."""

    def __init__(self, rie: str, cmd: list[str], env: dict, cpu: str | None):
        self.port = free_port()
        args = [rie, "--log-level", "info", "--runtime-interface-emulator-address", f"127.0.0.1:{self.port}", *cmd]
        if cpu is not None:
            args = ["taskset", "-c", cpu, *args]
        self.log_path = f"/tmp/bench_rie_{self.port}.log"
        self.log = open(self.log_path, "w")
        self.p = subprocess.Popen(args, cwd=ROOT, env=env, stdout=self.log, stderr=subprocess.STDOUT)
        wait_port(self.port)
        self.conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)

    def invoke(self, route_id: str) -> tuple[float, dict]:
        t0 = time.perf_counter()
        self.conn.request("POST", INVOKE, body=event(route_id))
        raw = self.conn.getresponse().read()
        ms = (time.perf_counter() - t0) * 1000
        return ms, json.loads(raw)

    def runtime_rss_kb(self) -> int | None:
        """Peak RSS (VmHWM) of the handler process the emulator started."""
        kids = []
        for d in os.listdir("/proc"):
            if d.isdigit():
                try:
                    if open(f"/proc/{d}/stat").read().rsplit(")", 1)[1].split()[1] == str(self.p.pid):
                        kids.append(d)
                except OSError:
                    pass
        for kid in kids:  # taskset execs the emulator, so the emulator's child is the handler process
            try:
                for line in open(f"/proc/{kid}/status"):
                    if line.startswith("VmHWM"):
                        return int(line.split()[1])
            except OSError:
                pass
        return None

    def logs(self) -> str:
        self.log.flush()
        return open(self.log_path).read()

    def close(self):
        self.conn.close()
        self.p.kill()
        self.p.wait()
        self.log.close()
        os.remove(self.log_path)


def pct(xs: list[float], p: float) -> float:
    xs = sorted(xs)
    return xs[min(len(xs) - 1, round(p / 100 * (len(xs) - 1)))]


def summary(xs: list[float]) -> dict:
    return {"n": len(xs), "p50": round(pct(xs, 50), 2), "p95": round(pct(xs, 95), 2), "p99": round(pct(xs, 99), 2),
            "mean": round(statistics.mean(xs), 2), "max": round(max(xs), 2)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rie", default="aws-lambda-rie")
    ap.add_argument("--go-bootstrap", default=os.path.join(ROOT, "lambdas/accuracy/dist/bootstrap"))
    ap.add_argument("--python", default=sys.executable)
    ap.add_argument("--routes", type=int, default=200)
    ap.add_argument("--cold", type=int, default=30)
    ap.add_argument("--warm", type=int, default=1000)
    ap.add_argument("--cpu", default="1", help="core to pin the Lambda process to ('' = no pinning)")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--out", default=None)
    a = ap.parse_args()
    cpu = a.cpu or None
    rng = random.Random(a.seed)

    moto_port = free_port()
    moto = subprocess.Popen([a.python, "-m", "moto.server", "-p", str(moto_port)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    endpoint = f"http://127.0.0.1:{moto_port}"
    env = {**os.environ, "AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test", "AWS_REGION": "ca-central-1",
           "AWS_DEFAULT_REGION": "ca-central-1", "DYNAMODB_ENDPOINT": endpoint, "TABLE_ROUTE_STATS": "route_stats"}
    os.environ.update({k: env[k] for k in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_DEFAULT_REGION")})
    impls = {
        "python": [a.python, "-m", "awslambdaric", "busdelay.lambdas.api.handler"],
        "go": [a.go_bootstrap],
    }
    try:
        wait_port(moto_port)
        ids = seed(endpoint, a.routes, rng)
        result = {"routes": a.routes, "rows": a.routes * 20, "cpu_pinned": cpu, "impls": {}}

        # 1. Same answer from both, for every route plus one that doesn't exist.
        bodies = {}
        for name, cmd in impls.items():
            rt = Runtime(a.rie, cmd, env, cpu)
            try:
                bodies[name] = {}
                for rid in ids + ["9999"]:
                    _, r = rt.invoke(rid)
                    assert r["statusCode"] == 200, (name, rid, r)
                    bodies[name][rid] = json.loads(r["body"])
            finally:
                rt.close()
        diff = [rid for rid in bodies["go"] if bodies["go"][rid] != bodies["python"][rid]]
        result["parity"] = {"routes_checked": len(bodies["go"]), "mismatches": len(diff), "first_mismatch": diff[:1]}
        print("parity:", result["parity"], flush=True)
        if diff:
            print("python:", bodies["python"][diff[0]], "\ngo:    ", bodies["go"][diff[0]])
            sys.exit(1)

        # 2. Cold starts, alternating so drift on the machine hits both equally.
        cold = {n: {"first_request_ms": [], "init_ms": []} for n in impls}
        for i in range(a.cold):
            for name in (impls if i % 2 == 0 else reversed(list(impls))):
                rt = Runtime(a.rie, impls[name], env, cpu)
                try:
                    ms, r = rt.invoke(rng.choice(ids))
                    assert r["statusCode"] == 200
                    time.sleep(0.05)
                    m = re.search(r"INIT REPORT\(durationMs: ([\d.]+)\)", rt.logs())
                    cold[name]["first_request_ms"].append(ms)
                    if m:
                        cold[name]["init_ms"].append(float(m.group(1)))
                finally:
                    rt.close()

        # 3. Warm requests on one initialised environment each.
        for name, cmd in impls.items():
            rt = Runtime(a.rie, cmd, env, cpu)
            try:
                for _ in range(50):
                    rt.invoke(rng.choice(ids))
                lat = []
                for _ in range(a.warm):
                    ms, r = rt.invoke(rng.choice(ids))
                    assert r["statusCode"] == 200
                    lat.append(ms)
                time.sleep(0.1)
                handler = [float(x) for x in re.findall(r"INVOKE RTDONE\(status: success, produced bytes: \d+, duration: ([\d.]+)ms\)", rt.logs())][50:]
                rss = rt.runtime_rss_kb()
            finally:
                rt.close()
            result["impls"][name] = {
                "cold_first_request_ms": summary(cold[name]["first_request_ms"]),
                "cold_init_ms": summary(cold[name]["init_ms"]) if cold[name]["init_ms"] else None,
                "warm_client_ms": summary(lat),
                "warm_handler_ms": summary(handler) if handler else None,
                "peak_rss_mb": round(rss / 1024, 1) if rss else None,
            }
            print(name, json.dumps(result["impls"][name]), flush=True)
    finally:
        moto.kill()
    if a.out:
        with open(a.out, "w") as f:
            json.dump(result, f, indent=2)


if __name__ == "__main__":
    main()
