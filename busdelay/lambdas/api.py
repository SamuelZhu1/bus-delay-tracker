"""AWS Lambda behind API Gateway.

GET /stops/{stop_id}/next?route=99   next buses at a stop: TransLink's prediction next to
                                     ours (schedule + the delay we last measured on that trip)
GET /routes/{route_id}/accuracy      how far off TransLink's 5-minute predictions run, by hour
"""
import json
import os
import time

import boto3
from boto3.dynamodb.conditions import Key

from ..config import TABLE_ROUTE_STATS
from ..gtfs_static import from_json

_ddb = None
_redis = None


def _ddb_resource():
    global _ddb
    if _ddb is None:
        _ddb = boto3.resource("dynamodb", endpoint_url=os.getenv("DYNAMODB_ENDPOINT") or None, region_name=os.getenv("AWS_REGION", "ca-central-1"))
    return _ddb


def _redis_client():
    # Only the next-bus route needs Redis. The accuracy route runs in AWS Lambda outside the
    # cluster with nothing but boto3, so redis is imported here instead of at the top.
    global _redis
    if _redis is None:
        import redis

        _redis = redis.Redis.from_url(os.getenv("REDIS_URL", "redis://localhost:6379/0"))
    return _redis


def _now() -> int:
    return int(time.time())


def _resp(code: int, body) -> dict:
    return {"statusCode": code, "headers": {"content-type": "application/json"}, "body": json.dumps(body)}


def next_buses(r, stop_id: str, route: str | None, now: int, prefix: str = "") -> list[dict]:
    from ..detector import midnight_ts, pick_service_date  # needs tzdata; not loaded for /accuracy

    out = []
    for trip_id, raw in r.hgetall(f"{prefix}stoppred:{stop_id}").items():
        trip_id = trip_id.decode() if isinstance(trip_id, bytes) else trip_id
        p = json.loads(raw)
        if route and p["route_id"] != route:
            continue
        if p["predicted_ts"] < now - 60:
            continue  # already gone
        ours = None
        stops_raw = r.get(f"{prefix}stops:{trip_id}")
        delay = r.get(f"{prefix}tripdelay:{trip_id}")
        if stops_raw and delay is not None:
            stops = from_json(stops_raw)
            match = [s for s in stops if s.stop_seq == p["stop_seq"]]
            if match:
                sd = pick_service_date(stops[0].sched_s, now)
                ours = midnight_ts(sd) + match[0].sched_s + int(delay)
        out.append({"trip_id": trip_id, "route_id": p["route_id"], "translink_eta_ts": p["predicted_ts"], "our_eta_ts": ours})
    return sorted(out, key=lambda b: b["translink_eta_ts"])[:5]


DBT_FIELDS = ("service_days", "arrivals", "median_delay_s", "n_5m", "median_abs_err_5m_s", "p90_abs_err_5m_s",
              "share_within_60s_5m", "median_abs_err_10m_s")


def _hour_row(i: dict) -> dict:
    if i.get("source") == "dbt":
        # Rebuilt by dbt from the raw lake after a passing build (busdelay/export_route_stats.py).
        row = {"hour": int(i["hour"]), "source": "dbt", "built_at": i.get("built_at")}
        row.update({k: float(i[k]) for k in DBT_FIELDS if k in i})
        return row
    return {"hour": int(i["hour"]), "n": int(i["n"]), "mean_abs_err_5m_s": round(float(i["sum_abs_err_5m"]) / int(i["n"]), 1)}


def route_accuracy(stats_table, route_id: str) -> list[dict]:
    items = stats_table.query(KeyConditionExpression=Key("route_id").eq(route_id))["Items"]
    return [_hour_row(i) for i in sorted(items, key=lambda i: int(i["hour"]))]


def handler(event, context=None):
    path = event.get("rawPath") or event.get("path", "")
    params = event.get("pathParameters") or {}
    query = event.get("queryStringParameters") or {}
    prefix = os.getenv("REDIS_PREFIX", "")
    if path.startswith("/stops/") and path.endswith("/next"):
        return _resp(200, {"stop_id": params["stop_id"], "buses": next_buses(_redis_client(), params["stop_id"], query.get("route"), _now(), prefix)})
    if path.startswith("/routes/") and path.endswith("/accuracy"):
        return _resp(200, {"route_id": params["route_id"], "by_hour": route_accuracy(_ddb_resource().Table(TABLE_ROUTE_STATS), params["route_id"])})
    return _resp(404, {"error": f"no route for {path}"})
