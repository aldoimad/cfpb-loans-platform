"""Scheduled incremental collector for the CFPB Complaint Database API.

Window logic (field: date_received)
    start = high_water_mark - API_OVERLAP_DAYS      (overlap re-reads recent days
                                                     to catch late-published records)
    end   = min(today, high_water_mark + API_MAX_WINDOW_DAYS)
The window is split into one-day x one-product slices so that a slice normally
fits in one page (the API returns at most 100 records per request). When a
slice has more hits than one page, it is paged with `search_after` (built from
the last hit's sort values); offset paging (`frm`) is NOT used because the API
returns the same first page for any offset. If a slice cannot be paged to the
end, it is recorded in the run log as an incomplete slice; the monthly
full-archive rebuild reconciles it.

API constraints respected (CFPB ccdb5-api specification, 2026):
  * no `format` parameter: `format` only accepts csv, and json is the default
    response; sending format=json returns HTTP 404 "Not found."
  * size <= 100
  * a non-browser User-Agent with a contact token (the CDN rejects browser and
    empty User-Agents)

Every HTTP response is stored in MinIO BEFORE it is parsed:
    raw/cfpb/api/ingest_date=YYYY-MM-DD/run_id=<id>/response_<slice>_<page>.json
A successful empty slice is stored too (hits = 0) and is recorded as
status=success_empty, which is distinct from a failed request (status=failed).

The high-water mark is advanced to `end` only after every slice completed.
A failed run leaves it untouched, so the next run repeats the same window.

Usage:
    python -m ingestion.api_collector                         # scheduled mode
    python -m ingestion.api_collector --start 2026-11-01 --end 2026-11-07   # bounded manual window

Replay (no HTTP) is done by the processing job, which re-reads the stored raw
responses of a run:  python -m processing.spark_curate --mode incremental --api-run-id <run_id>
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import re
import time
from datetime import date, datetime, timedelta

import requests

from config.settings import API_PRODUCTS, get_settings
from ingestion.common import (RawStore, RunLog, get_high_water_mark, mongo_db, new_run_id,
                              set_high_water_mark, utcnow)

log = logging.getLogger("ingestion.api_collector")

RETRYABLE_STATUS = {429, 500, 502, 503, 504}
API_MAX_PAGE_SIZE = 100


class CollectorError(RuntimeError):
    def __init__(self, msg: str, retries: int = 0):
        super().__init__(msg)
        self.retries = retries


class CFPBApiClient:
    def __init__(self, base_url: str, timeout: int = 60, max_retries: int = 4,
                 backoff_base: float = 2.0, session: requests.Session | None = None):
        self.base_url = base_url
        self.timeout = timeout
        self.max_retries = max_retries
        self.backoff_base = backoff_base
        self.session = session or requests.Session()
        contact = os.environ.get("API_CONTACT", "020IABDM2-student-project")
        self.session.headers.update({
            "User-Agent": f"cfpb-option6-collector/1.1 (+academic project; contact: {contact})",
            "Accept": "application/json"})

    @staticmethod
    def build_params(day_min: str, day_max: str, size: int, products=API_PRODUCTS,
                     search_after: str | None = None, frm: int = 0) -> list:
        # list of tuples so that `product` can repeat; NO `format` parameter (see module doc)
        params = [("date_received_min", day_min), ("date_received_max", day_max),
                  ("size", str(min(size, API_MAX_PAGE_SIZE))), ("sort", "created_date_desc"),
                  ("no_aggs", "true")]
        if search_after:
            params += [("frm", str(frm)), ("search_after", search_after)]
        params += [("product", p) for p in products]
        return params

    def get_page(self, params: list) -> tuple[bytes, int, int]:
        """Returns (raw_body, http_status, retries_used). Raises CollectorError
        after max_retries for timeouts, connection errors and retryable codes;
        raises immediately for other 4xx (a bad request will not fix itself)."""
        retries = 0
        while True:
            try:
                r = self.session.get(self.base_url, params=params, timeout=self.timeout)
                if r.status_code == 200:
                    return r.content, r.status_code, retries
                if r.status_code not in RETRYABLE_STATUS:
                    raise CollectorError(f"non-retryable HTTP {r.status_code}: {r.text[:200]}", retries)
                reason = f"HTTP {r.status_code}"
            except (requests.Timeout, requests.ConnectionError) as exc:
                reason = type(exc).__name__
            if retries >= self.max_retries:
                raise CollectorError(f"giving up after {retries} retries ({reason})", retries)
            retries += 1
            wait = min(60.0, self.backoff_base ** retries)
            log.warning("request failed (%s); retry %d/%d in %.1fs", reason, retries, self.max_retries, wait)
            time.sleep(wait)


def parse_page(body: bytes) -> tuple[list[dict], int, str | None]:
    """Like parse_hits, plus the search_after token built from the last hit's
    sort values (None when the API does not return sort values)."""
    records, total = parse_hits(body)
    payload = json.loads(body)
    token = None
    if isinstance(payload, dict) and isinstance(payload.get("hits"), dict):
        hits = payload["hits"].get("hits", [])
        if hits and isinstance(hits[-1], dict) and hits[-1].get("sort"):
            token = "_".join(str(v) for v in hits[-1]["sort"])
    return records, total, token


def parse_hits(body: bytes) -> tuple[list[dict], int]:
    """Parse an API page. Returns (records, total_hits). Raises ValueError on a
    malformed payload (treated as a failed request, not as an empty one)."""
    payload = json.loads(body)
    if isinstance(payload, dict) and "hits" in payload:
        hits = payload["hits"]
        total = hits.get("total", 0)
        total = total.get("value", 0) if isinstance(total, dict) else int(total)
        return [h.get("_source", h) for h in hits.get("hits", [])], total
    if isinstance(payload, list):  # some API variants return a bare list
        return [h.get("_source", h) for h in payload], len(payload)
    raise ValueError("unexpected API payload shape")


def compute_window(hwm: str | None, today: date, overlap_days: int, max_window_days: int,
                   start: str | None = None, end: str | None = None) -> tuple[date, date]:
    if start and end:
        s, e = date.fromisoformat(start), date.fromisoformat(end)
    else:
        if hwm is None:
            raise CollectorError("no high-water mark: run the historical load first or pass --start/--end")
        h = date.fromisoformat(hwm)
        s = h - timedelta(days=overlap_days)
        e = min(today, h + timedelta(days=max_window_days))
    if e < s:
        raise CollectorError(f"invalid window {s}..{e}")
    return s, e


def daterange(s: date, e: date):
    d = s
    while d <= e:
        yield d
        d += timedelta(days=1)


def collect(start: str | None = None, end: str | None = None, today: date | None = None,
            client: CFPBApiClient | None = None, store: RawStore | None = None, db=None,
            advance_hwm: bool = True) -> dict:
    s = get_settings()
    store = store or RawStore(s)
    db = db if db is not None else mongo_db(s)
    client = client or CFPBApiClient(s.api_url, s.api_timeout_seconds, s.api_max_retries)
    today = today or utcnow().date()
    hwm_doc = get_high_water_mark(db)
    hwm = hwm_doc["value"] if hwm_doc else None
    w_start, w_end = compute_window(hwm, today, s.api_overlap_days, s.api_max_window_days, start, end)

    run_id = new_run_id("api")
    ingest_date = utcnow().strftime("%Y-%m-%d")
    prefix = f"raw/cfpb/api/ingest_date={ingest_date}/run_id={run_id}"
    run = RunLog(db, store, run_id, "api_incremental", source_endpoint=s.api_url,
                 parameters={"products": API_PRODUCTS, "page_size": min(s.api_page_size, API_MAX_PAGE_SIZE),
                             "sort": "created_date_desc", "overlap_days": s.api_overlap_days,
                             "max_window_days": s.api_max_window_days, "date_field": "date_received"},
                 window={"start": w_start.isoformat(), "end": w_end.isoformat()},
                 high_water_mark_before=hwm, raw_prefix=prefix, ingest_date=ingest_date,
                 manual_window=bool(start and end))
    pagination, objects, total_records, total_retries, pages = [], [], 0, 0, 0
    try:
        page_size = min(s.api_page_size, API_MAX_PAGE_SIZE)
        incomplete = []
        for day in daterange(w_start, w_end):
            ds = day.isoformat()
            for product in API_PRODUCTS:
                slug = re.sub(r"[^a-z0-9]+", "-", product.lower()).strip("-")[:40]
                seen, token, page = set(), None, 0
                while True:
                    params = client.build_params(ds, ds, page_size, [product], token, len(seen))
                    body, status, retries = client.get_page(params)
                    total_retries += retries
                    key = f"{prefix}/response_{ds}_{slug}_p{page:04d}.json"
                    store.put_bytes(key, body, "application/json")  # store BEFORE parsing
                    objects.append(key)
                    records, total, next_token = parse_page(body)  # ValueError -> run fails
                    pages += 1
                    new_ids = {str(r.get("complaint_id")) for r in records} - seen
                    seen |= new_ids
                    total_records += len(records)
                    pagination.append({"day": ds, "product": product, "page": page, "returned": len(records),
                                       "new_ids": len(new_ids), "total_hits": total, "http_status": status,
                                       "retries": retries, "key": key, "search_after": token})
                    page += 1
                    if len(records) == 0 or len(seen) >= total:
                        break
                    if not new_ids or not next_token or next_token == token or page >= 100:
                        incomplete.append({"day": ds, "product": product, "collected": len(seen),
                                           "total_hits": total})
                        log.warning("slice %s / %s incomplete: %d of %d records (paging unavailable)",
                                    ds, product, len(seen), total)
                        break
                    token = next_token
        status = "success" if total_records else "success_empty"
        hwm_after = hwm
        if advance_hwm and not (start and end):
            hwm_after = max(hwm or "", w_end.isoformat())
            set_high_water_mark(db, hwm_after, run_id)
        manifest = {"run_id": run_id, "source_endpoint": s.api_url, "window": run.doc["window"],
                    "pages": pages, "records": total_records, "objects": objects, "status": status,
                    "created_at": utcnow().isoformat()}
        store.put_json(f"{prefix}/manifest.json", manifest)
        run.finish(status, pagination_state=pagination, retry_count=total_retries, pages=pages,
                   incomplete_slices=incomplete,
                   record_count=total_records, raw_object_paths=objects + [f"{prefix}/manifest.json"],
                   high_water_mark_after=hwm_after)
        log.info("run %s %s: %d records in %d pages, window %s..%s", run_id, status, total_records,
                 pages, w_start, w_end)
        return run.doc
    except Exception as exc:
        log.error("run %s failed: %s", run_id, exc)
        total_retries += getattr(exc, "retries", 0)
        run.finish("failed", error=repr(exc), pagination_state=pagination, retry_count=total_retries,
                   pages=pages, record_count=total_records, raw_object_paths=objects,
                   high_water_mark_after=hwm)  # HWM NOT advanced
        return run.doc


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--start", help="bounded manual window start (YYYY-MM-DD)")
    ap.add_argument("--end", help="bounded manual window end (YYYY-MM-DD)")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    if bool(args.start) != bool(args.end):
        ap.error("--start and --end must be given together")
    doc = collect(args.start, args.end)
    print(json.dumps({k: doc.get(k) for k in ("run_id", "status", "window", "pages", "record_count",
                                              "retry_count", "high_water_mark_before",
                                              "high_water_mark_after", "raw_prefix")}, default=str, indent=2))
    return 0 if doc["status"].startswith("success") else 1


if __name__ == "__main__":
    raise SystemExit(main())