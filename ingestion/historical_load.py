"""Historical (full) load of the CFPB Consumer Complaint Database.

Downloads the official full CSV ZIP (or registers a ZIP already downloaded with
--from-file), stores the original archive AND an extracted copy in a dated raw
location in MinIO, and writes a manifest:

    raw/cfpb/full_load/ingest_date=YYYY-MM-DD/complaints.csv.zip
    raw/cfpb/full_load/ingest_date=YYYY-MM-DD/complaints.csv
    raw/cfpb/full_load/ingest_date=YYYY-MM-DD/manifest.json

Raw objects are never overwritten. If the dated location already holds a
different archive, the new one is stored under .../ingest_date=D/run_id=<id>/.

Usage:
    python -m ingestion.historical_load                    # download from CFPB
    python -m ingestion.historical_load --from-file complaints_csv.zip
"""
from __future__ import annotations

import argparse
import csv
import logging
import shutil
import sys
import time
import zipfile
from pathlib import Path

import requests

from config.settings import get_settings
from ingestion.common import (RawStore, RunLog, get_high_water_mark, mongo_db, new_run_id,
                              set_high_water_mark, sha256_file, utcnow)

log = logging.getLogger("ingestion.historical_load")
csv.field_size_limit(sys.maxsize)


def download(url: str, dest: Path, timeout: int, max_retries: int) -> int:
    """Stream the archive to disk with bounded retries. Returns attempts used."""
    for attempt in range(1, max_retries + 2):
        try:
            with requests.get(url, stream=True, timeout=timeout) as r:
                r.raise_for_status()
                tmp = dest.with_suffix(".part")
                with open(tmp, "wb") as fh:
                    for chunk in r.iter_content(chunk_size=8 * 1024 * 1024):
                        fh.write(chunk)
                tmp.replace(dest)
            return attempt
        except (requests.Timeout, requests.ConnectionError, requests.HTTPError) as exc:
            if attempt > max_retries:
                raise
            wait = min(60, 2 ** attempt)
            log.warning("download attempt %d failed (%s); retrying in %ss", attempt, exc, wait)
            time.sleep(wait)
    raise RuntimeError("unreachable")


def profile_csv(path: Path) -> dict:
    """Count data rows (CSV-aware, so quoted newlines are handled) and capture the
    header and date_received range."""
    rows, min_d, max_d = 0, None, None
    with open(path, newline="", encoding="utf-8") as fh:
        reader = csv.reader(fh)
        header = next(reader)
        di = header.index("Date received")
        for row in reader:
            rows += 1
            d = row[di] if di < len(row) else ""
            if len(d) == 10:
                if min_d is None or d < min_d:
                    min_d = d
                if max_d is None or d > max_d:
                    max_d = d
    return {"record_count": rows, "header": header, "min_date_received": min_d, "max_date_received": max_d}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--from-file", type=Path, help="register an already-downloaded complaints.csv.zip")
    ap.add_argument("--ingest-date", help="override ingest date (YYYY-MM-DD); default today (UTC)")
    ap.add_argument("--work-dir", type=Path, default=None)
    ap.add_argument("--no-hwm", action="store_true", help="do not initialise the API high-water mark")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    s = get_settings()
    store, db = RawStore(s), mongo_db(s)
    run_id = new_run_id("full")
    ingest_date = args.ingest_date or utcnow().strftime("%Y-%m-%d")
    # The work dir doubles as the local raw mirror that Spark reads (a cache of the MinIO object).
    work = (args.work_dir or s.lake_local_dir / "raw_mirror" / "raw" / "cfpb" / "full_load" / f"ingest_date={ingest_date}")
    work.mkdir(parents=True, exist_ok=True)
    source = str(args.from_file.resolve()) if args.from_file else s.full_csv_zip_url
    run = RunLog(db, store, run_id, "full_load", source=source, ingest_date=ingest_date,
                 source_endpoint=s.full_csv_zip_url)
    try:
        zip_path = work / "complaints.csv.zip"
        attempts = 1
        if args.from_file:
            shutil.copyfile(args.from_file, zip_path)
            acquisition = "registered_local_copy_of_official_zip"
        else:
            attempts = download(s.full_csv_zip_url, zip_path, s.api_timeout_seconds * 10, s.api_max_retries)
            acquisition = "downloaded"
        zip_sha = sha256_file(zip_path)

        with zipfile.ZipFile(zip_path) as zf:
            members = zf.namelist()
            csv_name = next(m for m in members if m.lower().endswith(".csv"))
            zf.extract(csv_name, work)
        csv_path = work / csv_name
        csv_sha = sha256_file(csv_path)
        prof = profile_csv(csv_path)
        log.info("archive profiled: %s rows, dates %s..%s", prof["record_count"],
                 prof["min_date_received"], prof["max_date_received"])

        prefix = f"raw/cfpb/full_load/ingest_date={ingest_date}"
        existing_manifest = store.exists(f"{prefix}/manifest.json")
        if existing_manifest:
            old = store.get_json(f"{prefix}/manifest.json")
            if old["archive"]["sha256"] != zip_sha:
                prefix = f"{prefix}/run_id={run_id}"  # never overwrite a different archive
        status_zip = store.put_file(f"{prefix}/complaints.csv.zip", zip_path, zip_sha, "application/zip")
        status_csv = store.put_file(f"{prefix}/{csv_name}", csv_path, csv_sha, "text/csv")

        manifest = {
            "run_id": run_id,
            "source_url": s.full_csv_zip_url,
            "acquisition": acquisition,
            "local_source_path": source if args.from_file else None,
            "ingest_timestamp_utc": utcnow().isoformat(),
            "ingest_date": ingest_date,
            "download_attempts": attempts,
            "archive": {"key": f"{prefix}/complaints.csv.zip", "size_bytes": zip_path.stat().st_size,
                        "sha256": zip_sha, "write_status": status_zip, "members": members},
            "extracted": {"key": f"{prefix}/{csv_name}", "size_bytes": csv_path.stat().st_size,
                          "sha256": csv_sha, "write_status": status_csv},
            "record_count": prof["record_count"],
            "header": prof["header"],
            "min_date_received": prof["min_date_received"],
            "max_date_received": prof["max_date_received"],
        }
        if not store.exists(f"{prefix}/manifest.json"):
            store.put_json(f"{prefix}/manifest.json", manifest)
        else:
            log.info("identical archive already registered at %s; original manifest kept", prefix)
            manifest = store.get_json(f"{prefix}/manifest.json")
        db.raw_manifests.replace_one({"_id": f"{prefix}/manifest.json"}, {"_id": f"{prefix}/manifest.json", **manifest},
                                     upsert=True)

        zip_path.unlink(missing_ok=True)  # archive is preserved in MinIO; keep only the extracted mirror
        if not args.no_hwm:
            hwm = get_high_water_mark(db)
            if hwm is None or hwm["value"] < prof["max_date_received"]:
                set_high_water_mark(db, prof["max_date_received"], run_id)
        run.finish("success", raw_object_paths=[manifest["archive"]["key"], manifest["extracted"]["key"],
                                                f"{prefix}/manifest.json"],
                   record_count=prof["record_count"], retry_count=attempts - 1, raw_prefix=prefix)
        print(f"full load {run_id}: {prof['record_count']:,} rows -> s3://{s.minio_bucket}/{prefix}/")
        return 0
    except Exception as exc:
        log.exception("full load failed")
        run.finish("failed", error=repr(exc))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
