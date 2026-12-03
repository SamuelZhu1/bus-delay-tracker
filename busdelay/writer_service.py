"""In-cluster arrival writer: consumes stop.arrivals and stores each arrival in DynamoDB
with the same conditional-put logic as the Lambda (busdelay/lambdas/writer.py).

It replaced the Lambda Kafka trigger on EKS: the trigger would have needed Kafka exposed
through a load balancer, and running it as a consumer puts its lag on the same dashboard.
Offsets are committed after DynamoDB accepts the batch (at-least-once; repeats are rejected
by the conditional put).
"""
import argparse
import logging
import signal
import time

from confluent_kafka import Consumer

from . import metrics
from .config import TOPIC_ARRIVALS, Config
from .lambdas import writer
from .local_lambda import to_event

log = logging.getLogger("writer")


def run(cfg: Config, group: str = "arrival-writer", batch: int = 100, idle_exit_s: float | None = None) -> dict:
    c = Consumer(
        {
            "bootstrap.servers": cfg.kafka_bootstrap,
            "group.id": group,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "session.timeout.ms": 10000,
        }
    )
    c.subscribe([TOPIC_ARRIVALS])
    totals = {"written": 0, "duplicates_rejected": 0, "bad": 0}
    stop = False

    def _stop(*_):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGTERM, _stop)
    last = None
    try:
        while not stop:
            metrics.beat()
            msgs = [m for m in c.consume(num_messages=batch, timeout=1.0) if not m.error()]
            if not msgs:
                if idle_exit_s is not None and last is not None and time.time() - last > idle_exit_s:
                    break
                continue
            last = time.time()
            res = writer.handler(to_event(msgs))
            for k in totals:
                totals[k] += res[k]
            metrics.arrivals_written.labels("stored").inc(res["written"])
            metrics.arrivals_written.labels("duplicate").inc(res["duplicates_rejected"])
            metrics.arrivals_written.labels("bad").inc(res["bad"])
            c.commit(asynchronous=False)
    finally:
        c.close()
        log.info("totals %s", totals)
    return totals


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--group", default="arrival-writer")
    ap.add_argument("--idle-exit", type=float, default=None)
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    metrics.serve()
    print(run(Config(), group=a.group, idle_exit_s=a.idle_exit))


if __name__ == "__main__":
    main()
