"""Lands every Kafka record in the data lake as Parquet, untouched (ELT: dbt transforms later).

The arrival writer keeps a running average in DynamoDB `route_stats` that can't be
recomputed or checked. Keeping the raw records means every number can be rebuilt after a
logic fix. This consumer (group "lake") reads all three topics and writes one Parquet file
per Kafka partition every 10 minutes or 50k rows, whichever comes first.

Exactly-once into the lake, with at-least-once Kafka:
  - a file is named after its partition and FIRST offset, and its folder comes from the
    first record's Kafka timestamp, so the same records always go to the same key
  - offsets are committed only after the upload succeeds, one file in flight per partition
A crash after the upload but before the commit re-reads from the same first offset and
overwrites the same key instead of adding a second copy. If a duplicate still gets in
(say, a file copied by hand), the dbt source test on (partition, offset) fails the build.
"""
import argparse
import io
import json
import logging
import os
import signal
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from . import metrics
from .config import TOPIC_ARRIVALS, TOPIC_POSITIONS, TOPIC_PREDICTIONS, Config

log = logging.getLogger("lake")

# Kafka topic -> lake folder and the payload fields to lift into typed columns.
# Fields are taken as they come: a missing or wrongly typed field lands as null and the
# untouched JSON stays in `payload`, so dbt tests decide what's bad, not the loader.
TOPICS = {
    TOPIC_POSITIONS: ("positions", {
        "v": pa.int32(), "vehicle_id": pa.string(), "trip_id": pa.string(), "route_id": pa.string(),
        "lat": pa.float64(), "lon": pa.float64(), "bearing": pa.float64(), "speed_mps": pa.float64(),
        "ts": pa.int64(),
    }),
    TOPIC_PREDICTIONS: ("predictions", {
        "v": pa.int32(), "trip_id": pa.string(), "route_id": pa.string(), "stop_id": pa.string(),
        "stop_seq": pa.int32(), "predicted_arrival_ts": pa.int64(), "feed_ts": pa.int64(),
    }),
    TOPIC_ARRIVALS: ("arrivals", {
        "v": pa.int32(), "arrival_id": pa.string(), "trip_id": pa.string(), "route_id": pa.string(),
        "stop_id": pa.string(), "stop_seq": pa.int32(), "service_date": pa.string(),
        "scheduled_ts": pa.int64(), "actual_ts": pa.int64(), "method": pa.string(),
    }),
}
KAFKA_COLS = {
    "kafka_partition": pa.int32(), "kafka_offset": pa.int64(), "kafka_ts": pa.timestamp("ms", tz="UTC"),
    "loaded_at": pa.timestamp("us", tz="UTC"), "payload": pa.string(),
}
_CAST = {pa.int32(): int, pa.int64(): int, pa.float64(): float, pa.string(): str}


def schema_for(topic: str) -> pa.Schema:
    _, cols = TOPICS[topic]
    return pa.schema([(k, t) for k, t in cols.items()] + [(k, t) for k, t in KAFKA_COLS.items()])


def to_row(topic: str, partition: int, offset: int, ts_ms: int, value: bytes) -> dict:
    _, cols = TOPICS[topic]
    text = value.decode("utf-8", "replace")
    try:
        d = json.loads(text)
        if not isinstance(d, dict):
            d = {}
    except ValueError:
        d = {}
    row = {}
    for k, t in cols.items():
        x = d.get(k)
        try:
            row[k] = None if x is None or x == "" and t != pa.string() else _CAST[t](x)
        except (TypeError, ValueError):
            row[k] = None
    row.update(kafka_partition=partition, kafka_offset=offset, kafka_ts=ts_ms, payload=text)
    return row


def object_key(topic: str, partition: int, first_offset: int, first_ts_ms: int) -> str:
    folder, _ = TOPICS[topic]
    t = datetime.fromtimestamp(first_ts_ms / 1000, timezone.utc)
    return f"{folder}/dt={t:%Y-%m-%d}/hour={t:%H}/p{partition}-{first_offset:012d}.parquet"


class LocalSink:
    """Writes to a folder (CI fixture, local runs). Rename makes each file appear whole."""

    def __init__(self, root: str):
        self.root = Path(root)

    def put(self, key: str, data: bytes) -> None:
        path = self.root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        tmp.write_bytes(data)
        tmp.replace(path)


class S3Sink:
    def __init__(self, url: str, client=None):
        import boto3

        bucket, _, prefix = url.removeprefix("s3://").partition("/")
        self.bucket, self.prefix = bucket, prefix.strip("/")
        self.s3 = client or boto3.client("s3")

    def put(self, key: str, data: bytes) -> None:
        full = f"{self.prefix}/{key}" if self.prefix else key
        self.s3.put_object(Bucket=self.bucket, Key=full, Body=data)


def make_sink(url: str):
    return S3Sink(url) if url.startswith("s3://") else LocalSink(url)


@dataclass
class _Buffer:
    first_offset: int
    first_ts_ms: int
    started: float
    rows: list = field(default_factory=list)


class LakeWriter:
    """Buffers records per (topic, partition) and writes them as Parquet files.

    flush methods return the offsets that are now safe to commit: (topic, partition, next_offset).
    """

    def __init__(self, sink, max_rows: int = 50_000, max_age_s: float = 600, clock=time.time):
        self.sink = sink
        self.max_rows = max_rows
        self.max_age_s = max_age_s
        self.clock = clock
        self.buffers: dict[tuple[str, int], _Buffer] = {}
        self.files_written = 0
        self.rows_written = 0

    def add(self, topic: str, partition: int, offset: int, ts_ms: int, value: bytes) -> list[tuple[str, int, int]]:
        b = self.buffers.get((topic, partition))
        if b is None:
            b = self.buffers[(topic, partition)] = _Buffer(offset, ts_ms, self.clock())
        b.rows.append(to_row(topic, partition, offset, ts_ms, value))
        if len(b.rows) >= self.max_rows:
            return [self._write(topic, partition)]
        return []

    def flush_due(self) -> list[tuple[str, int, int]]:
        now = self.clock()
        due = [k for k, b in self.buffers.items() if now - b.started >= self.max_age_s]
        return [self._write(*k) for k in due]

    def flush_all(self) -> list[tuple[str, int, int]]:
        return [self._write(*k) for k in list(self.buffers)]

    def discard(self, topic: str, partition: int) -> None:
        """Partition taken away in a rebalance: drop its buffer unwritten. The new owner
        starts from the committed offset, which is this buffer's first offset, so it writes
        the same file name."""
        self.buffers.pop((topic, partition), None)

    def _write(self, topic: str, partition: int) -> tuple[str, int, int]:
        b = self.buffers.pop((topic, partition))
        loaded_at = datetime.fromtimestamp(self.clock(), timezone.utc)
        for r in b.rows:
            r["loaded_at"] = loaded_at
        table = pa.Table.from_pylist(b.rows, schema=schema_for(topic))
        out = io.BytesIO()
        pq.write_table(table, out, compression="zstd")
        self.sink.put(object_key(topic, partition, b.first_offset, b.first_ts_ms), out.getvalue())
        self.files_written += 1
        self.rows_written += len(b.rows)
        metrics.lake_files_written.labels(topic).inc()
        metrics.lake_rows_written.labels(topic).inc(len(b.rows))
        return topic, partition, b.rows[-1]["kafka_offset"] + 1


def consume_loop(consumer, writer: LakeWriter, should_stop=lambda: False, idle_exit_s: float | None = None) -> None:
    """Reads, writes files, commits. Offsets are committed right after each file is uploaded,
    so a partition never has more than one uploaded-but-uncommitted file. With two, a replay
    whose 10-minute flush fell at a different point would start its second file at a different
    offset than the old one, and the old file would stay next to the new ones (duplicates)."""
    from confluent_kafka import KafkaException, TopicPartition

    def commit(done):
        if done:
            consumer.commit(offsets=[TopicPartition(t, p, o) for t, p, o in done], asynchronous=False)

    last_msg = None
    while not should_stop():
        metrics.beat()
        msgs = consumer.consume(num_messages=1000, timeout=1.0)
        for m in msgs:
            if m.error():
                raise KafkaException(m.error())
            commit(writer.add(m.topic(), m.partition(), m.offset(), m.timestamp()[1], m.value()))
        if msgs:
            last_msg = time.time()
        commit(writer.flush_due())
        if idle_exit_s is not None and last_msg is not None and time.time() - last_msg > idle_exit_s:
            break
    commit(writer.flush_all())  # clean shutdown: write what's buffered


def run(cfg: Config, out: str, group: str = "lake", max_rows: int = 50_000, max_age_s: float = 600,
        idle_exit_s: float | None = None) -> dict:
    from confluent_kafka import Consumer

    writer = LakeWriter(make_sink(out), max_rows=max_rows, max_age_s=max_age_s)
    consumer = Consumer({
        "bootstrap.servers": cfg.kafka_bootstrap,
        "group.id": group,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "session.timeout.ms": 10000,
    })

    def on_revoke(_c, parts):
        for p in parts:
            writer.discard(p.topic, p.partition)

    consumer.subscribe(list(TOPICS), on_revoke=on_revoke)
    stop = False

    def _stop(*_):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    metrics.serve()
    try:
        consume_loop(consumer, writer, lambda: stop, idle_exit_s)
    finally:
        consumer.close()
    log.info("files=%d rows=%d", writer.files_written, writer.rows_written)
    return {"files": writer.files_written, "rows": writer.rows_written}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.getenv("LAKE_URL"), help="s3://bucket/raw or a local folder (default $LAKE_URL)")
    ap.add_argument("--group", default="lake")
    ap.add_argument("--max-rows", type=int, default=50_000)
    ap.add_argument("--max-age", type=float, default=600)
    ap.add_argument("--idle-exit", type=float, default=None)
    a = ap.parse_args()
    if not a.out:
        ap.error("--out or LAKE_URL is required")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    print(run(Config(), a.out, a.group, a.max_rows, a.max_age, a.idle_exit))


if __name__ == "__main__":
    main()
