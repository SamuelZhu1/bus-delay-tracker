"""Chaos test helpers that run inside the cluster (see scripts/chaos.sh).

  python -m busdelay.chaos replay  --speed 10   simulate a weekday window, load its schedule,
                                                 clear old test data, replay it into Kafka
  python -m busdelay.chaos check                compare DynamoDB with the offline ground truth

The simulated network uses route ids R01..Rnn and trip ids like R01-004, which never clash
with TransLink's numeric ids, so a test can run next to the live feed (pause the poller
anyway, so live traffic doesn't hide lag numbers). Both steps rebuild the same simulated
day from the same seed, so they agree on what the ground truth is.
"""
import argparse
import json
import os
import time
from pathlib import Path

import boto3
import redis
from boto3.dynamodb.conditions import Attr

from .batch import ground_truth
from .config import TABLE_ARRIVALS, Config
from .feed import parse_positions, read_recording
from .gtfs_static import load_schedule
from .replay import replay
from .sim import simulate
from .state import RedisStore
from .tables import create_tables

SIM_DIR = os.getenv("CHAOS_SIM_DIR", "/tmp/chaos-sim")
TRIP_PREFIX = "R"


def _sim(a) -> dict:
    return simulate(SIM_DIR, n_routes=a.routes, start_h=a.start_h, end_h=a.end_h, seed=a.seed)


def _table(cfg: Config):
    ddb = boto3.resource("dynamodb", endpoint_url=cfg.dynamodb_endpoint, region_name=cfg.aws_region)
    return ddb.Table(TABLE_ARRIVALS)


def _sim_items(table) -> list[dict]:
    items, kw = [], {"FilterExpression": Attr("trip_id").begins_with(TRIP_PREFIX)}
    while True:
        page = table.scan(**kw)
        items += page["Items"]
        if "LastEvaluatedKey" not in page:
            return items
        kw["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def cmd_replay(a) -> None:
    cfg = Config()
    sim = _sim(a)
    r = redis.Redis.from_url(cfg.redis_url)
    # Old per-bus state for the simulated buses would make the new run's fixes look stale.
    buses = {p["vehicle_id"] for _, pos_pb, _ in read_recording(sim["recording"]) for p in parse_positions(pos_pb)}
    if buses:
        r.delete(*[f"bus:{v}" for v in buses])
    schedule, _ = load_schedule(sim["gtfs"])
    RedisStore(r).load_schedule(schedule)
    if cfg.dynamodb_endpoint:  # DynamoDB Local in the kind smoke test starts empty
        create_tables(boto3.resource("dynamodb", endpoint_url=cfg.dynamodb_endpoint, region_name=cfg.aws_region))
    if a.clear:
        table = _table(cfg)
        old = _sim_items(table)
        with table.batch_writer() as bw:
            for it in old:
                bw.delete_item(Key={"pk": it["pk"], "sk": it["sk"]})
        print(f"cleared {len(old)} items from an earlier run")
    t0 = time.time()
    rep = replay(sim["recording"], cfg.kafka_bootstrap, speed=a.speed)
    print(json.dumps({"sim": sim, "replay": rep, "replay_seconds": round(time.time() - t0, 1)}))


def cmd_check(a) -> None:
    cfg = Config()
    sim = _sim(a)
    truth = ground_truth(sim["recording"], sim["gtfs"])
    expected = set(truth["arrivals"])
    items = _sim_items(_table(cfg))
    ids = [i["arrival_id"] for i in items]
    got = set(ids)
    result = {
        "expected_arrivals": len(expected),
        "stored_items": len(items),
        "missing": len(expected - got),
        "extra": len(got - expected),
        "duplicate_items": len(ids) - len(got),
        "positions": truth["stats"]["positions"],
        "missing_examples": sorted(expected - got)[:5],
    }
    print(json.dumps(result))
    if a.out:
        Path(a.out).parent.mkdir(parents=True, exist_ok=True)
        Path(a.out).write_text(json.dumps(result, indent=2))
    if a.strict and (result["missing"] or result["extra"] or result["duplicate_items"]):
        raise SystemExit(1)


def main() -> None:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("replay", "check"):
        p = sub.add_parser(name)
        p.add_argument("--routes", type=int, default=40)
        p.add_argument("--start-h", type=int, default=5)
        p.add_argument("--end-h", type=int, default=25)
        p.add_argument("--seed", type=int, default=7)
    sub.choices["replay"].add_argument("--speed", type=float, default=0.0, help="0 = as fast as possible")
    sub.choices["replay"].add_argument("--no-clear", dest="clear", action="store_false")
    sub.choices["check"].add_argument("--out")
    sub.choices["check"].add_argument("--strict", action="store_true")
    a = ap.parse_args()
    {"replay": cmd_replay, "check": cmd_check}[a.cmd](a)


if __name__ == "__main__":
    main()
