"""Compare representative dashboard queries before and after indexing.

Same data, same query conditions: the secondary indexes on `complaints` are
dropped, each query is explained (executionStats) and timed over N repetitions,
the indexes are recreated, and the measurements are repeated.

Output: docs/artefacts/index_benchmark.json (and a printed table).
Usage:  python -m database.benchmark_indexes [--reps 7]
"""
from __future__ import annotations

import argparse
import json
import statistics
import time
from datetime import datetime, timezone
from pathlib import Path

from config.settings import REPO_ROOT
from database.mongo_schema import ensure_indexes
from ingestion.common import mongo_db


def _d(s):
    return datetime.fromisoformat(s).replace(tzinfo=timezone.utc)


QUERIES = {
    "Q1 vehicle monthly trend 2024": [
        {"$match": {"loan_group": "Vehicle loan", "date_received": {"$gte": _d("2024-01-01"), "$lte": _d("2024-12-31")}}},
        {"$group": {"_id": "$year_month", "n": {"$sum": 1}}}, {"$sort": {"_id": 1}}],
    "Q2 personal-loan issue mix, last 12 months": [
        {"$match": {"loan_group": "Personal loan", "date_received": {"$gte": _d("2025-11-01"), "$lte": _d("2026-10-31")}}},
        {"$group": {"_id": "$issue", "n": {"$sum": 1}}}, {"$sort": {"n": -1}}],
    "Q3 state filter (TX) response mix 2023+": [
        {"$match": {"state": "TX", "date_received": {"$gte": _d("2023-01-01")}}},
        {"$group": {"_id": {"g": "$loan_group", "r": "$company_response"}, "n": {"$sum": 1}}}],
    "Q4 one company, both groups": [
        {"$match": {"company": "ALLY FINANCIAL INC."}},
        {"$group": {"_id": "$loan_group", "n": {"$sum": 1}}}],
    "Q5 point lookup by Complaint ID": [
        {"$match": {"complaint_id": None}}, {"$project": {"_id": 1}}],
}


def find_stats(node, acc=None):
    """Collect executionStats-like counters anywhere in an explain document."""
    acc = acc if acc is not None else {"docs": 0, "keys": 0, "stages": set()}
    if isinstance(node, dict):
        if "totalDocsExamined" in node:
            acc["docs"] = max(acc["docs"], node["totalDocsExamined"])
        if "totalKeysExamined" in node:
            acc["keys"] = max(acc["keys"], node["totalKeysExamined"])
        st = node.get("stage")
        if st in ("COLLSCAN", "IXSCAN", "EXPRESS_IXSCAN", "IDHACK", "EXPRESS_CLUSTERED_IXSCAN"):
            acc["stages"].add(st + (f"({node.get('indexName')})" if node.get("indexName") else ""))
        for v in node.values():
            find_stats(v, acc)
    elif isinstance(node, list):
        for v in node:
            find_stats(v, acc)
    return acc


def winning_stages(node, out=None):
    out = out if out is not None else set()
    if isinstance(node, dict):
        if "winningPlan" in node:
            out |= find_stats(node["winningPlan"])["stages"]
        for k, v in node.items():
            if k not in ("winningPlan", "rejectedPlans"):
                winning_stages(v, out)
    elif isinstance(node, list):
        for v in node:
            winning_stages(v, out)
    return out


def measure(db, pipeline, reps):
    explain = db.command({"explain": {"aggregate": "complaints", "pipeline": pipeline, "cursor": {}},
                          "verbosity": "executionStats"})
    st = find_stats(explain)
    st["stages"] = winning_stages(explain) or st["stages"]
    times = []
    for _ in range(reps):
        t0 = time.perf_counter()
        list(db.complaints.aggregate(pipeline))
        times.append((time.perf_counter() - t0) * 1000)
    return {"docs_examined": st["docs"], "keys_examined": st["keys"], "plan": sorted(st["stages"]),
            "median_ms": round(statistics.median(times), 2), "min_ms": round(min(times), 2), "reps": reps,
            "result_rows": len(list(db.complaints.aggregate(pipeline)))}


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--reps", type=int, default=7)
    ap.add_argument("--out", type=Path, default=REPO_ROOT / "docs" / "artefacts" / "index_benchmark.json")
    a = ap.parse_args(argv)
    db = mongo_db()
    sample = db.complaints.find_one({}, {"_id": 1}, sort=[("date_received", -1)])
    QUERIES["Q5 point lookup by Complaint ID"][0]["$match"]["complaint_id"] = sample["_id"]
    n_docs = db.complaints.count_documents({})
    keep = {"_id_"}
    dropped = [ix for ix in db.complaints.index_information() if ix not in keep]
    for ix in dropped:
        db.complaints.drop_index(ix)
    before = {name: measure(db, p, a.reps) for name, p in QUERIES.items()}
    ensure_indexes(db)
    after = {name: measure(db, p, a.reps) for name, p in QUERIES.items()}
    res = {"collection": "complaints", "documents": n_docs, "measured_at": datetime.now(timezone.utc).isoformat(),
           "server_version": db.client.server_info()["version"],
           "note": "Before = only the default _id index. Q5 filters on complaint_id (not _id) so it needs ux_complaint_id.",
           "results": {name: {"before": before[name], "after": after[name]} for name in QUERIES}}
    a.out.parent.mkdir(parents=True, exist_ok=True)
    a.out.write_text(json.dumps(res, indent=2), encoding="utf-8")
    print(f"{'query':45} {'docs before':>11} {'docs after':>10} {'keys after':>10} {'ms before':>9} {'ms after':>8}  plan after")
    for name, r in res["results"].items():
        b, af = r["before"], r["after"]
        print(f"{name:45} {b['docs_examined']:>11} {af['docs_examined']:>10} {af['keys_examined']:>10} "
              f"{b['median_ms']:>9} {af['median_ms']:>8}  {','.join(af['plan'])}")


if __name__ == "__main__":
    main()
