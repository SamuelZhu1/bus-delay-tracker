"""Crash test for the lake_loader against a real Kafka broker.

Runs `python -m busdelay.lake` over whatever is in the topics (run scripts/crash_test.py
first to fill them), kills it with SIGKILL N times at random points and restarts it, then
reads every Parquet file back and checks each Kafka record landed exactly once:
  missing    = offsets in Kafka that no file holds
  duplicates = (topic, partition, offset) held by more than one row

    python scripts/lake_crash_test.py --out /tmp/lake --kills 5
Needs KAFKA_BOOTSTRAP.
"""
import argparse
import json
import os
import random
import shutil
import signal
import subprocess
import sys
import time
import uuid
from collections import Counter
from pathlib import Path

import pyarrow.parquet as pq
from confluent_kafka import Consumer, TopicPartition

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from busdelay.config import Config  # noqa: E402
from busdelay.lake import TOPICS  # noqa: E402


def watermarks(bootstrap: str) -> dict[tuple[str, int], tuple[int, int]]:
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": "lake-check"})
    try:
        out = {}
        for topic in TOPICS:
            for p in c.list_topics(topic, timeout=10).topics[topic].partitions:
                out[(topic, p)] = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        return out
    finally:
        c.close()


def start(out: str, group: str) -> subprocess.Popen:
    # Small files and a short flush age so kills land between uploads and commits often.
    return subprocess.Popen(
        [sys.executable, "-m", "busdelay.lake", "--out", out, "--group", group,
         "--max-rows", "5000", "--max-age", "3", "--idle-exit", "15"],
        cwd=ROOT,
    )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="/tmp/lake")
    ap.add_argument("--kills", type=int, default=5)
    ap.add_argument("--seed", type=int, default=1)
    a = ap.parse_args()
    rng = random.Random(a.seed)
    bootstrap = Config().kafka_bootstrap
    shutil.rmtree(a.out, ignore_errors=True)
    group = f"lake-crash-{uuid.uuid4().hex[:8]}"
    marks = watermarks(bootstrap)
    total = sum(hi - lo for lo, hi in marks.values())
    print(f"{total} records in Kafka across {len(marks)} partitions")

    for k in range(a.kills):
        proc = start(a.out, group)
        time.sleep(rng.uniform(4, 12))
        if proc.poll() is not None:
            print(f"loader finished before kill {k + 1}")
            break
        proc.send_signal(signal.SIGKILL)
        proc.wait()
        print(f"kill {k + 1}: SIGKILL")
    proc = start(a.out, group)
    if proc.wait(timeout=1800) != 0:
        sys.exit("loader failed")

    seen = Counter()
    files = 0
    folder_of = {t: f for t, (f, _) in TOPICS.items()}
    for topic, folder in folder_of.items():
        for f in Path(a.out, folder).rglob("*.parquet"):
            files += 1
            t = pq.read_table(f, columns=["kafka_partition", "kafka_offset"])
            for p, o in zip(t.column(0).to_pylist(), t.column(1).to_pylist()):
                seen[(topic, p, o)] += 1
    missing = sum(1 for (topic, p), (lo, hi) in marks.items() for o in range(lo, hi) if (topic, p, o) not in seen)
    dupes = sum(n - 1 for n in seen.values() if n > 1)
    result = {"records": total, "files": files, "kills": a.kills, "rows": sum(seen.values()),
              "missing": missing, "duplicates": dupes}
    print(json.dumps(result))
    if missing or dupes:
        sys.exit(1)


if __name__ == "__main__":
    os.environ.setdefault("PYTHONUNBUFFERED", "1")
    main()
