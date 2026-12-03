"""The detector service must never save per-bus state for a batch whose arrivals the
broker hasn't acknowledged, and must never commit offsets before saving state."""
import fakeredis
import pytest

from busdelay.detector import ArrivalDetector, midnight_ts
from busdelay.detector_service import process_batch
from busdelay.gtfs_static import TripStop
from busdelay.messages import Position, encode
from busdelay.state import BatchStore, RedisStore

M = midnight_ts("2026-11-17")
STOPS = [TripStop(i + 1, f"S{i + 1}", 49.26, -123.12 + i * 0.0048, 8 * 3600 + i * 70) for i in range(4)]


class Msg:
    def __init__(self, value):
        self._v = value

    def error(self):
        return None

    def value(self):
        return self._v

    def topic(self):
        return "vehicle.positions"


class FakeProducer:
    def __init__(self, ack=True):
        self.ack = ack
        self.queued = []
        self.delivered = []

    def produce(self, topic, key=None, value=None):
        self.queued.append(value)

    def poll(self, _):
        return 0

    def flush(self, _):
        if not self.ack:
            return len(self.queued)  # messages still not acknowledged
        self.delivered += self.queued
        self.queued = []
        return 0


class FakeConsumer:
    def __init__(self, log):
        self.log = log

    def commit(self, asynchronous=True):
        self.log.append("commit")


class LoggingStore(RedisStore):
    def __init__(self, r, log):
        super().__init__(r)
        self.log = log

    def put_buses(self, states):
        self.log.append("state")
        super().put_buses(states)


def pos(lon, ts):
    return Msg(encode(Position(vehicle_id="V1", trip_id="T1", route_id="99", lat=49.26, lon=lon, ts=M + ts)))


@pytest.fixture
def setup():
    r = fakeredis.FakeRedis()
    log = []
    inner = LoggingStore(r, log)
    inner.load_schedule({"T1": STOPS})
    store = BatchStore(inner)
    return r, log, inner, store, ArrivalDetector(store)


def batch():
    # at S1, then past S2 -> two arrivals
    return [pos(-123.12, 8 * 3600), pos(-123.12 + 0.0072, 8 * 3600 + 60)]


def test_state_is_saved_after_flush_and_before_commit(setup):
    r, log, inner, store, det = setup
    producer = FakeProducer()
    n_pos, n_arr, _ = process_batch(batch(), det, store, producer, FakeConsumer(log))
    assert (n_pos, n_arr) == (2, 2)
    assert len(producer.delivered) == 2
    assert log == ["state", "commit"]
    assert inner.get_bus("V1") is not None


def test_unacknowledged_arrivals_leave_state_and_offsets_untouched(setup):
    r, log, inner, store, det = setup
    with pytest.raises(RuntimeError):
        process_batch(batch(), det, store, FakeProducer(ack=False), FakeConsumer(log))
    assert log == []
    assert inner.get_bus("V1") is None  # Redis never saw the advanced state


def test_replay_after_a_crash_re_emits_the_same_arrivals(setup):
    r, log, inner, store, det = setup
    with pytest.raises(RuntimeError):
        process_batch(batch(), det, store, FakeProducer(ack=False), FakeConsumer(log))
    # Restarted consumer: new detector, same Redis, same batch from the last committed offset.
    store2 = BatchStore(inner)
    p2 = FakeProducer()
    _, n_arr, _ = process_batch(batch(), ArrivalDetector(store2), store2, p2, FakeConsumer(log))
    assert n_arr == 2


def test_old_per_message_writes_would_lose_the_arrivals(setup):
    # Same crash with state written straight to Redis (the old behaviour): the replay sees
    # a bus already past S2 and emits nothing. This is the bug the batch store fixes.
    r, log, inner, store, det = setup
    old = ArrivalDetector(inner)
    for m in batch():
        from busdelay.messages import decode_position

        old.process(decode_position(m.value()))
    store2 = BatchStore(inner)
    _, n_arr, _ = process_batch(batch(), ArrivalDetector(store2), store2, FakeProducer(), FakeConsumer(log))
    assert n_arr == 0


def test_batch_store_reads_its_own_pending_writes(setup):
    r, log, inner, store, det = setup
    store.put_bus("V9", {"x": 1})
    assert store.get_bus("V9") == {"x": 1}
    assert inner.get_bus("V9") is None
    store.discard()
    assert store.get_bus("V9") is None
