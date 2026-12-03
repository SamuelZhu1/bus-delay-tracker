"""Downloads TransLink's static GTFS zip and loads each trip's stops into Redis for the
detector. Runs as a Kubernetes Job on every deploy and as a nightly CronJob."""
import argparse
import logging
import tempfile
from pathlib import Path

import redis
import requests

from .config import Config
from .gtfs_static import load_schedule
from .state import RedisStore

log = logging.getLogger("load_schedule")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", help="GTFS static zip to download")
    ap.add_argument("--path", help="local GTFS zip or folder instead of --url")
    ap.add_argument("--redis-prefix", default="")
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    if not (a.url or a.path):
        raise SystemExit("give --url or --path")
    with tempfile.TemporaryDirectory() as tmp:
        src = Path(a.path) if a.path else Path(tmp) / "gtfs.zip"
        if a.url:
            with requests.get(a.url, stream=True, timeout=60) as r:
                r.raise_for_status()
                with open(src, "wb") as f:
                    for chunk in r.iter_content(1 << 20):
                        f.write(chunk)
        schedule, _ = load_schedule(src)
    n = RedisStore(redis.Redis.from_url(Config().redis_url), prefix=a.redis_prefix).load_schedule(schedule)
    log.info("loaded %d trips", n)


if __name__ == "__main__":
    main()
