"""lake_loader: file naming, exactly-once into the lake across a crash, and bad records."""
import io
import json

import boto3
import pyarrow.parquet as pq
from moto import mock_aws

from busdelay.config import TOPIC_ARRIVALS, TOPIC_POSITIONS
from busdelay.lake import LakeWriter, LocalSink, S3Sink, consume_loop, object_key

T0 = 1_763_395_200  # 2025-11-17 16:00 UTC


def pos(i: int) -> bytes:
    return json.dumps({"v": 1, "vehicle_id": "9001", "trip_id": "T1", "route_id": "R1",
                       "lat": 49.26, "lon": -123.1, "ts": T0 + i * 30}).encode()


class Clock:
    def __init__(self):
        self.t = float(T0)

    def __call__(self):
        return self.t


def files(root):
    return sorted(str(p.relative_to(root)) for p in root.rglob("*.parquet"))


def rows(root):
    return sum(pq.read_table(p).num_rows for p in root.rglob("*.parquet"))


def test_file_key_comes_from_partition_first_offset_and_record_time():
    assert object_key(TOPIC_POSITIONS, 2, 1500, T0 * 1000) == "positions/dt=2025-11-17/hour=16/p2-000000001500.parquet"


def test_flushes_on_row_count_and_age_and_returns_offsets_to_commit(tmp_path):
    clock = Clock()
    w = LakeWriter(LocalSink(tmp_path), max_rows=3, max_age_s=600, clock=clock)
    assert w.add(TOPIC_POSITIONS, 0, 0, T0 * 1000, pos(0)) == []
    assert w.add(TOPIC_POSITIONS, 0, 1, T0 * 1000, pos(1)) == []
    assert w.add(TOPIC_POSITIONS, 0, 2, T0 * 1000, pos(2)) == [(TOPIC_POSITIONS, 0, 3)]
    w.add(TOPIC_POSITIONS, 0, 3, T0 * 1000, pos(3))
    assert w.flush_due() == []
    clock.t += 601
    assert w.flush_due() == [(TOPIC_POSITIONS, 0, 4)]
    assert files(tmp_path) == ["positions/dt=2025-11-17/hour=16/p0-000000000000.parquet",
                               "positions/dt=2025-11-17/hour=16/p0-000000000003.parquet"]


def test_crash_after_upload_before_commit_overwrites_instead_of_duplicating(tmp_path):
    # First run writes offsets 0-4 and dies before committing; Kafka redelivers from 0, and by
    # then more records have arrived, so the second file holds 0-7. Same first offset, same key.
    w1 = LakeWriter(LocalSink(tmp_path), clock=Clock())
    for i in range(5):
        w1.add(TOPIC_POSITIONS, 0, i, (T0 + i * 30) * 1000, pos(i))
    w1.flush_all()  # uploaded, never committed
    w2 = LakeWriter(LocalSink(tmp_path), clock=Clock())
    for i in range(8):
        w2.add(TOPIC_POSITIONS, 0, i, (T0 + i * 30) * 1000, pos(i))
    assert w2.flush_all() == [(TOPIC_POSITIONS, 0, 8)]
    assert len(files(tmp_path)) == 1
    assert rows(tmp_path) == 8


def test_rebalance_drops_the_buffer_unwritten(tmp_path):
    w = LakeWriter(LocalSink(tmp_path), clock=Clock())
    w.add(TOPIC_POSITIONS, 1, 10, T0 * 1000, pos(0))
    w.discard(TOPIC_POSITIONS, 1)
    assert w.flush_all() == []
    assert files(tmp_path) == []


def test_bad_records_land_as_is_with_nulls(tmp_path):
    w = LakeWriter(LocalSink(tmp_path), clock=Clock())
    w.add(TOPIC_ARRIVALS, 0, 0, T0 * 1000, b"not json")
    w.add(TOPIC_ARRIVALS, 0, 1, T0 * 1000, json.dumps({"v": 1, "arrival_id": "a", "stop_seq": "x"}).encode())
    w.flush_all()
    t = pq.read_table(next(tmp_path.rglob("*.parquet"))).to_pylist()
    assert t[0]["payload"] == "not json" and t[0]["arrival_id"] is None
    assert t[1]["arrival_id"] == "a" and t[1]["stop_seq"] is None
    assert t[1]["kafka_offset"] == 1 and t[1]["loaded_at"] is not None


@mock_aws
def test_s3_sink_writes_under_the_prefix():
    s3 = boto3.client("s3", region_name="ca-central-1")
    s3.create_bucket(Bucket="lake", CreateBucketConfiguration={"LocationConstraint": "ca-central-1"})
    w = LakeWriter(S3Sink("s3://lake/raw", client=s3), clock=Clock())
    w.add(TOPIC_POSITIONS, 0, 0, T0 * 1000, pos(0))
    w.flush_all()
    keys = [o["Key"] for o in s3.list_objects_v2(Bucket="lake")["Contents"]]
    assert keys == ["raw/positions/dt=2025-11-17/hour=16/p0-000000000000.parquet"]
    body = s3.get_object(Bucket="lake", Key=keys[0])["Body"].read()
    assert pq.read_table(io.BytesIO(body)).num_rows == 1


class Msg:
    def __init__(self, topic, partition, offset, value):
        self._t, self._p, self._o, self._v = topic, partition, offset, value

    def error(self):
        return None

    def topic(self):
        return self._t

    def partition(self):
        return self._p

    def offset(self):
        return self._o

    def timestamp(self):
        return (1, (T0 + self._o * 30) * 1000)

    def value(self):
        return self._v


class Crash(Exception):
    pass


class FakeConsumer:
    """One partition of vehicle.positions. Starts at the committed offset like Kafka does,
    hands out `batch` messages per consume, and can die on the Nth commit."""

    def __init__(self, log, committed, batch, die_on_commit=None, on_batch=None):
        self.log, self.committed, self.batch = log, committed, batch
        self.pos = committed[0]
        self.commits = 0
        self.die_on_commit = die_on_commit
        self.on_batch = on_batch

    def consume(self, num_messages, timeout):
        out = [Msg(TOPIC_POSITIONS, 0, o, self.log[o]) for o in range(self.pos, min(self.pos + self.batch, len(self.log)))]
        self.pos += len(out)
        if self.on_batch:
            self.on_batch()
        return out

    def commit(self, offsets, asynchronous):
        self.commits += 1
        if self.die_on_commit == self.commits:
            raise Crash()
        self.committed[0] = offsets[-1].offset


def test_replay_with_different_flush_points_never_duplicates(tmp_path):
    # Run 1 reads 200 records in one batch: 150 hit the row limit (file A), the other 50 are
    # flushed by age (file B). It dies on its first commit. Run 2 reads 120 at a time, so its
    # files start at 0, 120, 240... and would never overwrite a file B starting at 150.
    # Committing right after each upload means B is never written before A is committed.
    log = [pos(i) for i in range(400)]
    committed = [0]
    w1 = LakeWriter(LocalSink(tmp_path), max_rows=150, max_age_s=0, clock=Clock())
    c1 = FakeConsumer(log, committed, batch=200, die_on_commit=1)
    try:
        consume_loop(c1, w1)
    except Crash:
        pass
    assert committed[0] == 0

    w2 = LakeWriter(LocalSink(tmp_path), max_rows=150, max_age_s=0, clock=Clock())
    c2 = FakeConsumer(log, committed, batch=120)
    consume_loop(c2, w2, should_stop=lambda: c2.pos >= len(log))
    offsets = []
    for p in tmp_path.rglob("*.parquet"):
        offsets += pq.read_table(p, columns=["kafka_offset"]).column(0).to_pylist()
    assert sorted(offsets) == list(range(400))
