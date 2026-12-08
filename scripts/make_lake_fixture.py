"""Builds a raw lake folder from a recording, the way the live pipeline would fill it.

Runs the recording through the poller's parsing and duplicate filter and the real arrival
detector (no Kafka needed), gives each record a Kafka partition and offset, and writes it
with the same LakeWriter the lake_loader uses, on the recording's own clock. Also lands
the static GTFS files as Parquet, all columns as text (staging casts them).

    python scripts/make_lake_fixture.py data/sim --out analytics/fixtures/lake

Run it again with another day's recording and the same --out to add a day; offsets carry on
from where the last run stopped.
"""
import argparse
import json
import sys
import zlib
from pathlib import Path

import pyarrow.csv as pacsv
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from busdelay.config import TOPIC_ARRIVALS, TOPIC_POSITIONS, TOPIC_PREDICTIONS  # noqa: E402
from busdelay.detector import ArrivalDetector  # noqa: E402
from busdelay.feed import DedupFilter, parse_positions, parse_predictions, read_recording  # noqa: E402
from busdelay.gtfs_static import load_schedule  # noqa: E402
from busdelay.lake import LakeWriter, LocalSink  # noqa: E402
from busdelay.messages import BadMessage, decode_position, encode  # noqa: E402
from busdelay.state import DictStore  # noqa: E402

PARTITIONS = 3
STATE = "_fixture_offsets.json"


def land_gtfs(gtfs_dir: Path, out: Path, dt: str) -> None:
    for name in ("stops", "trips", "stop_times"):
        src = gtfs_dir / f"{name}.txt"
        cols = src.open(encoding="utf-8-sig").readline().strip().split(",")
        table = pacsv.read_csv(src, convert_options=pacsv.ConvertOptions(column_types={c: "string" for c in cols}))
        dest = out / f"gtfs_{name}" / f"dt={dt}"
        dest.mkdir(parents=True, exist_ok=True)
        pq.write_table(table, dest / f"{name}.parquet", compression="zstd")


def build(day_dir: str, out: str, dt: str | None = None) -> dict:
    day = Path(day_dir)
    out_p = Path(out)
    out_p.mkdir(parents=True, exist_ok=True)
    state_path = out_p / STATE
    offsets = json.loads(state_path.read_text()) if state_path.exists() else {}

    now = [0.0]
    writer = LakeWriter(LocalSink(out), clock=lambda: now[0])
    schedule, _ = load_schedule(day / "gtfs")
    det = ArrivalDetector(DictStore(schedule))
    dedup = DedupFilter()
    counts = {"positions": 0, "predictions": 0, "arrivals": 0}

    def send(topic: str, key: str, value: bytes, ts: float):
        part = zlib.crc32(key.encode()) % PARTITIONS
        k = f"{topic}:{part}"
        off = offsets.get(k, 0)
        offsets[k] = off + 1
        writer.add(topic, part, off, int(ts * 1000), value)

    first_ts = None
    for fetched_at, pos_pb, trips_pb in read_recording(day / "day.jsonl.gz"):
        first_ts = first_ts or fetched_at
        now[0] = fetched_at + 2  # files land a couple of seconds after the poll
        for d in dedup.new_only(parse_positions(pos_pb)):
            raw = json.dumps(d).encode()
            send(TOPIC_POSITIONS, d["vehicle_id"], raw, fetched_at)
            counts["positions"] += 1
            try:
                p = decode_position(raw)
            except BadMessage:
                continue
            for a in det.process(p):
                send(TOPIC_ARRIVALS, a.trip_id, encode(a), fetched_at + 1)
                counts["arrivals"] += 1
        for d in parse_predictions(trips_pb) if trips_pb else []:
            send(TOPIC_PREDICTIONS, d["trip_id"], json.dumps(d).encode(), fetched_at)
            counts["predictions"] += 1
        writer.flush_due()
    writer.flush_all()
    state_path.write_text(json.dumps(offsets))

    if dt is None:
        from datetime import datetime
        from zoneinfo import ZoneInfo

        dt = datetime.fromtimestamp(first_ts + 3600, ZoneInfo("America/Vancouver")).date().isoformat()
    land_gtfs(day / "gtfs", out_p, dt)
    counts["files"] = writer.files_written
    return counts


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("day_dir", help="folder from busdelay.sim (day.jsonl.gz + gtfs/)")
    ap.add_argument("--out", required=True)
    ap.add_argument("--dt", help="GTFS snapshot date (default: the recording's service date)")
    a = ap.parse_args()
    print(json.dumps(build(a.day_dir, a.out, a.dt)))


if __name__ == "__main__":
    main()
