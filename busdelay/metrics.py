"""Prometheus metrics and a /healthz endpoint for the pipeline services.

Each service calls `serve()` once and `beat()` every loop. /healthz answers 200 only while
the loop keeps beating, so Kubernetes restarts a service that is alive but stuck.
"""
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

positions_ingested = Counter("positions_ingested_total", "New (deduplicated) positions produced to Kafka")
feed_fetch_seconds = Histogram("feed_fetch_seconds", "Time to fetch both TransLink feeds", buckets=(0.25, 0.5, 1, 2, 4, 8, 16))
feed_fetch_errors = Counter("feed_fetch_errors_total", "Failed TransLink fetches")
last_successful_fetch = Gauge("last_successful_fetch_timestamp", "Unix time of the last successful fetch")
feed_vehicles = Gauge("feed_vehicles", "Distinct vehicles in the latest positions feed")
arrivals_emitted = Counter("arrivals_emitted_total", "Arrivals produced to stop.arrivals", ["method"])
dlq_messages = Counter("dlq_messages_total", "Messages sent to dead.letter")
detector_batch_seconds = Histogram("detector_batch_seconds", "Time to process one consumed batch", buckets=(0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10))
lake_files_written = Counter("lake_files_written_total", "Parquet files the lake_loader uploaded", ["topic"])
lake_rows_written = Counter("lake_rows_written_total", "Records the lake_loader landed", ["topic"])
arrivals_written = Counter("arrivals_written_total", "Arrival writes to DynamoDB by result", ["result"])

_last_beat = 0.0
STALE_AFTER_S = float(os.getenv("HEALTH_STALE_AFTER_S", "120"))


def beat() -> None:
    global _last_beat
    _last_beat = time.time()


def healthy() -> bool:
    return _last_beat > 0 and time.time() - _last_beat < STALE_AFTER_S


class _Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/metrics":
            body, code, ctype = generate_latest(), 200, CONTENT_TYPE_LATEST
        elif self.path == "/healthz":
            ok = healthy()
            body, code, ctype = (b"ok" if ok else b"stalled"), (200 if ok else 503), "text/plain"
        else:
            body, code, ctype = b"not found", 404, "text/plain"
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def serve(port: int | None = None) -> None:
    """Start the metrics server in a daemon thread. No-op if METRICS_PORT is unset or 0."""
    port = port if port is not None else int(os.getenv("METRICS_PORT", "0"))
    if not port:
        return
    srv = ThreadingHTTPServer(("0.0.0.0", port), _Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
