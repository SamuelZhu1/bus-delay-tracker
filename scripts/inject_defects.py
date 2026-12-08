"""Fault injection for the dbt tests: corrupt a copy of the raw lake on purpose, one kind of
defect at a time, run `dbt build` on each copy, and record which kinds fail the build.

    python scripts/inject_defects.py --lake analytics/fixtures/lake --out /tmp/bad --kinds all --run-dbt

Each defect is something that can really happen in this pipeline. The clean lake must pass
first, or the run means nothing. Untouched topics are hard-linked, not copied.
"""
import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
ANALYTICS = ROOT / "analytics"
N = 20  # rows or trips hit per defect

KINDS = {
    "resent_conflict": "a re-sent arrival disagrees with the first copy (+90 s)",
    "out_of_order": "an arrival earlier than the stop before it on the same trip",
    "fake_behind_bus": "bus first seen mid-trip gets an invented arrival at the stop behind it (bug 1)",
    "null_stop_id": "arrival with no stop id",
    "unknown_stop": "arrival at a stop that isn't in the GTFS schedule",
    "clock_skew_1h": "an hour of arrivals stamped an hour late (daylight saving slip)",
    "prediction_after_arrival": "prediction published 10 min after the bus reached the stop",
    "dropped_hour": "an hour of arrivals never landed in the lake",
    "duplicated_hour": "an hour of arrival files uploaded a second time under new names",
    "clock_skew_45s": "whole trips stamped 45 s late",
}


def _read(con, lake: Path, topic: str, name: str) -> None:
    con.execute(f"create or replace table {name} as select * from read_parquet('{lake}/{topic}/**/*.parquet', union_by_name = true)")


def _write(con, sql: str, dest: Path) -> None:
    dest.mkdir(parents=True, exist_ok=True)
    con.execute(f"copy ({sql}) to '{dest}/injected.parquet' (format parquet)")


def _link(src: Path, dest: Path) -> None:
    shutil.copytree(src, dest, copy_function=os.link)


# Picks N trips that reached stop 6, the same ones every run.
PICK_TRIPS = f"""
    select trip_id, service_date, actual_ts as t6 from a where stop_seq = 6
    order by md5(trip_id || service_date) limit {N}
"""
PICK_ROWS = f"select arrival_id from a order by md5(arrival_id) limit {N}"
LOCAL_HOUR = "extract(hour from to_timestamp(actual_ts) at time zone 'America/Vancouver')"


def inject(lake: Path, out: Path, kind: str) -> Path:
    dest = out / kind
    if dest.exists():
        shutil.rmtree(dest)
    dest.mkdir(parents=True)
    con = duckdb.connect()
    _read(con, lake, "arrivals", "a")
    changed = {"arrivals"}
    a_sql = None

    if kind == "resent_conflict":
        a_sql = f"""select * from a union all by name
                   select * replace (actual_ts + 90 as actual_ts, kafka_offset + 10000000 as kafka_offset,
                                     loaded_at + interval 5 minute as loaded_at)
                   from a where arrival_id in ({PICK_ROWS})"""
    elif kind == "out_of_order":
        a_sql = f"""select * replace (case when stop_seq = 6 and trip_id || service_date in
                       (select trip_id || service_date from ({PICK_TRIPS})) then actual_ts - 300 else actual_ts end as actual_ts)
                   from a"""
    elif kind == "fake_behind_bus":
        _read(con, lake, "positions", "p")
        changed.add("positions")
        con.execute(f"create table pick as {PICK_TRIPS}")
        # The bus is first seen just before stop 6: drop its earlier fixes and arrivals.
        _write(con, """select p.* from p left join pick k on p.trip_id = k.trip_id
                       where k.trip_id is null or p.ts >= k.t6 - 5 or p.ts < k.t6 - 4 * 3600""", dest / "positions")
        a_sql = """with first_fix as (
                       select p.trip_id, min(p.ts) as ts from p join pick k on p.trip_id = k.trip_id
                       where p.ts between k.t6 - 5 and k.t6 + 4 * 3600 group by p.trip_id)
                   select a.* from a left join pick k on a.trip_id = k.trip_id and a.service_date = k.service_date
                   where k.trip_id is null or a.stop_seq >= 6
                   union all by name
                   select a.* replace ('interpolated' as method, least(f.ts, k.t6) as actual_ts,
                                       a.kafka_offset + 20000000 as kafka_offset,
                                       a.trip_id || ':5:' || a.service_date as arrival_id)
                   from a join pick k on a.trip_id = k.trip_id and a.service_date = k.service_date
                   join first_fix f on a.trip_id = f.trip_id
                   where a.stop_seq = 5"""
    elif kind == "null_stop_id":
        a_sql = f"select * replace (case when arrival_id in ({PICK_ROWS}) then null else stop_id end as stop_id) from a"
    elif kind == "unknown_stop":
        a_sql = f"select * replace (case when arrival_id in ({PICK_ROWS}) then 'X9999' else stop_id end as stop_id) from a"
    elif kind == "clock_skew_1h":
        a_sql = f"select * replace (case when {LOCAL_HOUR} = 9 then actual_ts + 3600 else actual_ts end as actual_ts) from a"
    elif kind == "prediction_after_arrival":
        changed = {"predictions"}
        _read(con, lake, "predictions", "pr")
        _write(con, f"""select * from pr union all by name
                        select 1 as v, trip_id, route_id, stop_id, stop_seq,
                               actual_ts + 700 as predicted_arrival_ts, actual_ts + 600 as feed_ts,
                               0 as kafka_partition, 30000000 + row_number() over () as kafka_offset,
                               kafka_ts, loaded_at, '' as payload
                        from a where arrival_id in ({PICK_ROWS})""", dest / "predictions")
    elif kind == "dropped_hour":
        a_sql = f"select * from a where {LOCAL_HOUR} <> 10"
    elif kind == "duplicated_hour":
        changed = set()
        folders = sorted((lake / "arrivals").glob("dt=*/hour=*"))
        busiest = max(folders, key=lambda f: len(list(f.glob("*.parquet"))))
        _link(lake / "arrivals", dest / "arrivals")
        for f in (dest / "arrivals" / busiest.relative_to(lake / "arrivals")).glob("*.parquet"):
            shutil.copy(f, f.with_name(f.stem + "-again.parquet"))
        changed.add("arrivals")
    elif kind == "clock_skew_45s":
        a_sql = f"""select * replace (case when trip_id || service_date in
                       (select trip_id || service_date from ({PICK_TRIPS})) then actual_ts + 45 else actual_ts end as actual_ts)
                   from a"""
    else:
        raise ValueError(kind)

    if a_sql is not None:
        _write(con, a_sql, dest / "arrivals")
    for topic in (p.name for p in lake.iterdir() if p.is_dir()):
        if topic not in changed and not (dest / topic).exists():
            _link(lake / topic, dest / topic)
    return dest


def run_dbt(lake: Path, work: Path, name: str) -> dict:
    env = dict(os.environ, LAKE_DIR=str(lake.resolve()), DUCKDB_PATH=str((work / f"{name}.duckdb").resolve()))
    target = work / f"target_{name}"
    t0 = time.time()
    proc = subprocess.run(
        ["dbt", "build", "--profiles-dir", ".", "--target-path", str(target.resolve()), "--no-partial-parse"],
        cwd=ANALYTICS, env=env, capture_output=True, text=True,
    )
    results = json.loads((target / "run_results.json").read_text())["results"]
    failed = sorted(r["unique_id"].split(".")[2] for r in results if r["status"] in ("fail", "error"))
    return {"exit": proc.returncode, "failed": failed, "seconds": round(time.time() - t0, 1),
            "log": proc.stdout[-3000:] if proc.returncode and not failed else ""}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lake", default=str(ANALYTICS / "fixtures" / "lake"))
    ap.add_argument("--out", default="/tmp/bad")
    ap.add_argument("--kinds", default="all", help="comma list or 'all'")
    ap.add_argument("--run-dbt", action="store_true")
    ap.add_argument("--report", help="write a markdown table here")
    ap.add_argument("--expect-caught", type=int, help="exit 1 if fewer kinds fail the build")
    a = ap.parse_args()
    lake, out = Path(a.lake), Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    kinds = list(KINDS) if a.kinds == "all" else a.kinds.split(",")

    rows = []
    if a.run_dbt:
        base = run_dbt(lake, out, "clean")
        print(f"clean lake: exit {base['exit']}, failed {base['failed']} ({base['seconds']} s)")
        if base["exit"] != 0:
            print(base["log"])
            sys.exit("the clean lake must pass before defects mean anything")
    for k in kinds:
        d = inject(lake, out, k)
        if not a.run_dbt:
            print(f"{k}: {d}")
            continue
        r = run_dbt(d, out, k)
        caught = r["exit"] != 0 and bool(r["failed"])
        rows.append((k, caught, r["failed"]))
        print(f"{k:26s} {'CAUGHT' if caught else 'missed'}  {', '.join(r['failed'])}  ({r['seconds']} s)")
        if r["log"]:
            print(r["log"])
        shutil.rmtree(d)
    if not a.run_dbt:
        return
    n = sum(c for _, c, _ in rows)
    print(f"\n{n} of {len(rows)} defect kinds failed the build")
    if a.report:
        lines = ["| Defect | What it simulates | Result | Tests that failed |", "|---|---|---|---|"]
        lines += [f"| {k} | {KINDS[k]} | {'caught' if c else 'missed'} | {', '.join(f) or '-'} |" for k, c, f in rows]
        lines.append(f"\n{n} of {len(rows)} defect kinds failed the build.")
        Path(a.report).write_text("\n".join(lines) + "\n")
    if a.expect_caught is not None and n < a.expect_caught:
        sys.exit(f"expected at least {a.expect_caught} kinds caught, got {n}")


if __name__ == "__main__":
    main()
