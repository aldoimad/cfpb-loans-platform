"""Load the curated layer into MongoDB (safe to repeat).

complaints: change-aware upsert keyed by Complaint ID.
  - new id                      -> insert
  - same id, different content  -> replace (newer curated version wins)
  - same id, same content_hash  -> untouched (no write)
  - id no longer curated        -> delete (e.g. complaint moved out of scope)
agg_*: rebuilt from the curated aggregates into a temporary collection and
  swapped in with renameCollection(dropTarget=True), so the dashboard never
  sees a half-loaded aggregate.

Usage: python -m database.load_mongo [--curated-dir lake/curated]
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import math
from datetime import date, datetime, time, timezone
from pathlib import Path

import pandas as pd
import pyarrow.dataset as ds
from bson.int64 import Int64
from pymongo import DeleteOne, ReplaceOne
from pymongo.errors import OperationFailure

from config.settings import get_settings
from database.mongo_schema import AGG_INDEXES, ensure_complaints_collection, ensure_indexes
from ingestion.common import mongo_db, new_run_id, utcnow

log = logging.getLogger("database.load_mongo")
BATCH = 5000
OPTION = 6


def _clean(v):
    if v is None:
        return None
    if isinstance(v, float) and math.isnan(v):
        return None
    if isinstance(v, pd.Timestamp):
        return v.to_pydatetime() if not pd.isna(v) else None
    if isinstance(v, datetime):
        return v if v.tzinfo else v.replace(tzinfo=timezone.utc)
    if isinstance(v, date):
        return datetime.combine(v, time(0, 0), tzinfo=timezone.utc)
    if hasattr(v, "item"):  # numpy scalar
        return v.item()
    return v


INT_FIELDS = {"year", "month", "quarter", "days_to_referral", "days_to_referral_valid", "copies_seen", "option"}


def to_document(rec: dict, load_run_id: str) -> dict:
    doc = {k: _clean(v) for k, v in rec.items()}
    cid = Int64(int(doc["complaint_id"]))
    doc["_id"] = cid
    doc["complaint_id"] = cid
    for k in INT_FIELDS:
        if doc.get(k) is not None:
            doc[k] = int(doc[k])
    for k in ("timely_flag", "timely_valid", "state_valid", "zip_valid", "issue_mapped",
              "tag_older_american", "tag_servicemember"):
        if doc.get(k) is not None:
            doc[k] = bool(doc[k])
    # content_hash covers every curated field (source AND derived), so a change in a
    # derivation rule (e.g. a new validity rule) is propagated on the next load.
    body = {k: v for k, v in doc.items() if k not in ("_id",)}
    doc["content_hash"] = hashlib.sha256(json.dumps(body, sort_keys=True, default=str).encode()).hexdigest()
    doc["load_run_id"] = load_run_id
    return doc


def read_curated(curated_dir: Path) -> pd.DataFrame:
    path = curated_dir / "complaints" / f"option={OPTION}"
    dataset = ds.dataset(str(path), format="parquet", partitioning="hive")
    return dataset.to_table().to_pandas(date_as_object=True)


def load_complaints(db, df: pd.DataFrame, load_run_id: str) -> dict:
    ensure_complaints_collection(db)
    existing = {d["_id"]: d.get("content_hash") for d in db.complaints.find({}, {"content_hash": 1})}
    curated_ids, ops = set(), []
    stats = {"input": len(df), "inserted": 0, "replaced": 0, "unchanged": 0, "deleted": 0}
    now = utcnow()
    for rec in df.to_dict("records"):
        doc = to_document(rec, load_run_id)
        cid = doc["_id"]
        curated_ids.add(cid)
        old = existing.get(cid)
        if cid in existing and old == doc["content_hash"]:
            stats["unchanged"] += 1
            continue
        doc["loaded_at"] = now
        ops.append(ReplaceOne({"_id": cid}, doc, upsert=True))
        stats["inserted" if cid not in existing else "replaced"] += 1
        if len(ops) >= BATCH:
            db.complaints.bulk_write(ops, ordered=False)
            ops = []
    if ops:
        db.complaints.bulk_write(ops, ordered=False)
    stale = [DeleteOne({"_id": i}) for i in existing.keys() - curated_ids]
    if stale:
        db.complaints.bulk_write(stale, ordered=False)
    stats["deleted"] = len(stale)
    stats["collection_count"] = db.complaints.count_documents({})
    return stats


def load_aggregates(db, curated_dir: Path) -> dict:
    out = {}
    for agg_path in sorted((curated_dir / "aggregates").iterdir()):
        if not agg_path.is_dir():
            continue
        name = agg_path.name
        df = ds.dataset(str(agg_path), format="parquet").to_table().to_pandas(date_as_object=True)
        docs = [{k: _clean(v) for k, v in r.items()} for r in df.to_dict("records")]
        tmp = f"{name}__loading"
        db[tmp].drop()
        if docs:
            db[tmp].insert_many(docs, ordered=False)
        try:
            db[tmp].rename(name, dropTarget=True)  # atomic swap where the server allows it
        except OperationFailure:
            # fallback for tiers that restrict renameCollection: replace contents in place
            db[name].delete_many({})
            if docs:
                db[name].insert_many(docs, ordered=False)
            db[tmp].drop()
        if name in AGG_INDEXES:
            db[name].create_indexes(AGG_INDEXES[name])
        out[name] = len(docs)
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--curated-dir", type=Path, default=None)
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    s = get_settings()
    db = mongo_db(s)
    curated_dir = args.curated_dir or s.lake_local_dir / "curated"
    run_id = new_run_id("load")
    started = utcnow()
    latest = db.pipeline_state.find_one({"_id": "latest_curation"}) or {}
    if latest.get("status") == "fail":
        print("latest curation failed its quality gate; refusing to load")
        return 2
    df = read_curated(curated_dir)
    c_stats = load_complaints(db, df, run_id)
    a_stats = load_aggregates(db, curated_dir)
    ensure_indexes(db)
    rep = {"_id": run_id, "started_at": started, "ended_at": utcnow(), "source_curation_run": latest.get("run_id"),
           "complaints": c_stats, "aggregates": a_stats, "status": "success"}
    db.serving_loads.insert_one(rep)
    db.pipeline_state.update_one({"_id": "serving_refresh"}, {"$set": {
        "load_run_id": run_id, "at": rep["ended_at"], "source_curation_run": latest.get("run_id"),
        "latest_date_received": latest.get("latest_date_received"), "complaints": c_stats["collection_count"],
        "quality_status": latest.get("status")}}, upsert=True)
    print(json.dumps(rep, default=str, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
