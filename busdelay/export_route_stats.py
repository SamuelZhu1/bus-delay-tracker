"""Copies the dbt mart `mart_route_accuracy` into DynamoDB `route_stats`, which the accuracy
API reads. Run it only after `dbt build` passed, so the API never serves numbers from a
build whose tests failed (the CI workflow runs it as the step after the build).

    python -m busdelay.export_route_stats --duckdb analytics/target/bus_delay.duckdb
    python -m busdelay.export_route_stats --databricks      # DATABRICKS_HOST / _HTTP_PATH / _TOKEN

Set ROUTE_STATS_SOURCE=dbt on the arrival writer so it stops adding to its running average.
"""
import argparse
import os
from datetime import datetime, timezone
from decimal import Decimal

import boto3

from .config import TABLE_ROUTE_STATS

COLUMNS = ["route_id", "local_hour", "service_days", "arrivals", "median_delay_s", "n_5m", "median_abs_err_5m_s",
           "p90_abs_err_5m_s", "share_within_60s_5m", "median_abs_err_10m_s"]
QUERY = f"select {', '.join(COLUMNS)} from {{schema}}mart_route_accuracy"


def read_duckdb(path: str) -> list[dict]:
    import duckdb

    con = duckdb.connect(path, read_only=True)
    try:
        return [dict(zip(COLUMNS, r)) for r in con.execute(QUERY.format(schema="")).fetchall()]
    finally:
        con.close()


def read_databricks() -> list[dict]:
    from databricks import sql

    catalog = os.getenv("DATABRICKS_CATALOG", "workspace")
    with sql.connect(server_hostname=os.environ["DATABRICKS_HOST"].removeprefix("https://"),
                     http_path=os.environ["DATABRICKS_HTTP_PATH"],
                     access_token=os.environ["DATABRICKS_TOKEN"]) as conn, conn.cursor() as cur:
        cur.execute(QUERY.format(schema=f"{catalog}.bus_delay."))
        return [dict(zip(COLUMNS, r)) for r in cur.fetchall()]


def to_item(row: dict, built_at: str) -> dict:
    item = {"route_id": str(row["route_id"]), "hour": int(row["local_hour"]), "source": "dbt", "built_at": built_at}
    for k in COLUMNS[2:]:
        v = row[k]
        if v is not None:
            item[k] = Decimal(str(round(float(v), 3)))
    return item


def export(rows: list[dict], table) -> int:
    built_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    with table.batch_writer(overwrite_by_pkeys=["route_id", "hour"]) as batch:
        for r in rows:
            batch.put_item(Item=to_item(r, built_at))
    return len(rows)


def main():
    ap = argparse.ArgumentParser()
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--duckdb")
    src.add_argument("--databricks", action="store_true")
    a = ap.parse_args()
    rows = read_databricks() if a.databricks else read_duckdb(a.duckdb)
    ddb = boto3.resource("dynamodb", endpoint_url=os.getenv("DYNAMODB_ENDPOINT") or None,
                         region_name=os.getenv("AWS_REGION", "ca-central-1"))
    print({"exported": export(rows, ddb.Table(TABLE_ROUTE_STATS))})


if __name__ == "__main__":
    main()
