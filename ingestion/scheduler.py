"""Scheduled pipeline: collect -> curate (incremental) -> load MongoDB.

Runs every SCHEDULE_HOURS (default 12). Each cycle is one end-to-end run; a
failed step stops the cycle and the next cycle retries the same window because
the high-water mark only advances after a successful collection.

    python -m ingestion.scheduler            # loop forever (docker-compose service)
    python -m ingestion.scheduler --once     # one cycle (manual trigger, same rules)

Cron alternative (host):  0 */12 * * *  cd /path/to/repo && python -m ingestion.scheduler --once
"""
from __future__ import annotations

import argparse
import logging
import time

from config.settings import get_settings

log = logging.getLogger("ingestion.scheduler")


def cycle() -> int:
    from database import load_mongo
    from ingestion.api_collector import collect
    from processing import spark_curate

    doc = collect()
    if not doc["status"].startswith("success"):
        log.error("collection failed (%s); high-water mark not advanced", doc.get("error"))
        return 1
    rep = spark_curate.run("incremental", [doc["_id"]])
    if rep.get("status") == "fail":
        log.error("quality gate failed; serving layer left unchanged")
        return 2
    return load_mongo.main([])


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    hours = get_settings().schedule_hours
    while True:
        try:
            rc = cycle()
        except Exception:
            log.exception("cycle crashed")
            rc = 1
        if a.once:
            return rc
        log.info("cycle finished rc=%s; sleeping %.1f h", rc, hours)
        time.sleep(hours * 3600)


if __name__ == "__main__":
    raise SystemExit(main())
