# Bugs found while building

1. **Bus first seen mid-trip got a fake "interpolated" arrival at the stop behind it.**
   The detector started a new trip at the nearest stop, even when the bus had already
   passed it, so the next segment marked that stop as skipped. Fix: if the bus is closer to
   the following stop than the nearest stop is, start from the following stop
   (`test_bus_first_seen_mid_trip_does_not_invent_earlier_arrivals`).
2. **Replay crashed with `BufferError: Local: Queue full`.** A fast replay (or a big trip
   updates poll) queues more than librdkafka's 100k local buffer. Fix: wait on `poll()` and
   retry instead of failing.
3. **Restarted detector exited before it got its partitions back.** After a `kill -9`, the
   dead consumer kept its partitions until the session timeout (45 s default), and the idle
   timer had started at launch. Fix: 10 s session timeout, idle timer starts at the first message.

4. **Detector lost arrivals after a crash (state saved before the arrivals were sent).**
   The detector wrote each bus's state to Redis per message, while its arrivals were still
   in the producer queue. A `kill -9` in between left Redis saying the bus was past the stop;
   the restarted consumer replayed the fix from the last committed offset, saw nothing new,
   and the arrival was never sent. Measured on the simulated day (193,845 positions, 76,651
   arrivals) with 20 `kill -9`s, two runs: **41 and 59 arrivals missing**, 0 duplicates
   stored. The count depends on where each kill lands in a batch. Fix: keep the batch's state in memory
   (`BatchStore`), flush the producer, write the state in one MULTI/EXEC, then commit
   offsets (`tests/test_batch_ordering.py`). After the fix, two runs of the same test:
   0 missing, 0 extra; in the second run 58 replayed arrivals were re-sent and rejected
   by the DynamoDB conditional put, which is the replay working as designed.
5. **Crash test never finished.** The local writer reset its idle timer to `None` after each
   batch instead of the current time, so `--idle-exit` never fired and the test hung after
   the last arrival was written. Fix: `last = time.time()`.
6. **Lake loader could write a record twice after a crash.** The first version committed
   Kafka offsets once per consumed batch. In one batch a partition could fill a file by row
   count and then flush a second, smaller file by age, so two files were uploaded but not
   committed. After a crash, the replay's age flush landed at a different offset, so its
   second file got a different name and the old one stayed next to it: those rows were in
   the lake twice. Fix: commit right after each upload, so a partition never has more than
   one uncommitted file, and a replay always rewrites it under the same first-offset name
   (`test_replay_with_different_flush_points_never_duplicates`, which fails on the old code
   with 50 rows duplicated).
