"""Spark curation job: raw layer -> curated complaint records, dashboard
aggregates, quarantine and a quality report.

Modes
  full         Rebuild the curated layer from the latest full-load archive plus
               every successful API run (deterministic function of the raw layer).
  incremental  Merge one or more API runs into the existing curated layer.
               --api-run-id may name a run that was already processed: this is a
               REPLAY and must not inflate counts (upsert by complaint_id).

Outputs (local lake, then published to MinIO)
  curated/complaints/option=6/year=YYYY/month=MM/*.parquet
  curated/aggregates/<name>/*.parquet
  quarantine/run_id=<id>/rejected.parquet
  quality/run_id=<id>/quality_report.json

Exit codes: 0 pass/warn, 2 quality gate failed (nothing published), 1 error.
"""
from __future__ import annotations

import argparse
import json
import logging
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config.settings import get_settings, load_scope, load_thresholds
from processing import quality as Q
from processing.schema import CANONICAL
from processing.transforms import (CURATED_COLUMNS, aggregates, apply_scope, deduplicate, derive,
                                   read_api_pages, read_full_csv, record_hash, standardise, validate)

log = logging.getLogger("processing.spark_curate")
OPTION = 6


def spark_session(app: str = "cfpb-option6-curation", memory: str = "4g") -> SparkSession:
    return (SparkSession.builder.appName(app).master("local[*]")
            .config("spark.driver.memory", memory)
            .config("spark.sql.ansi.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.sql.sources.partitionOverwriteMode", "static")
            .config("spark.ui.enabled", "false")
            .getOrCreate())


# ------------------------------------------------------------------ input staging
class Inputs:
    def __init__(self, settings, store, db):
        self.s, self.store, self.db = settings, store, db
        self.mirror = settings.lake_local_dir / "raw_mirror"

    def stage(self, key: str) -> Path:
        """Local read-only mirror of a raw object (downloaded if absent)."""
        local = self.mirror / key
        st = self.store.stat(key) if self.store else None
        if not local.exists() or (st is not None and local.stat().st_size != st.size):
            if self.store is None:
                raise FileNotFoundError(local)
            log.debug("staging %s", key)
            self.store.download(key, local)
        return local

    def latest_full_manifest(self, override: str | None = None) -> dict:
        if override:
            return self.store.get_json(override)
        keys = [k for k in self.store.list("raw/cfpb/full_load/") if k.endswith("manifest.json")]
        if not keys:
            raise RuntimeError("no full-load manifest in the raw layer; run ingestion.historical_load")
        manifests = [self.store.get_json(k) for k in keys]
        return max(manifests, key=lambda m: (m["ingest_date"], m["ingest_timestamp_utc"]))

    def api_runs(self, run_ids: list[str] | None, only_unprocessed: bool) -> list[dict]:
        q = {"run_type": "api_incremental", "status": {"$in": ["success", "success_empty"]}}
        if run_ids:
            q["_id"] = {"$in": run_ids}
        runs = list(self.db.ingestion_runs.find(q).sort("started_at", 1))
        if run_ids and len(runs) != len(set(run_ids)):
            found = {r["_id"] for r in runs}
            raise RuntimeError(f"API run(s) not found or not successful: {set(run_ids) - found}")
        if only_unprocessed and not run_ids:
            done = set(self.db.pipeline_state.find_one({"_id": "processed_api_runs"}, {"runs": 1})
                       .get("runs", []) if self.db.pipeline_state.find_one({"_id": "processed_api_runs"}) else [])
            runs = [r for r in runs if r["_id"] not in done]
        return runs

    def api_pages(self, runs: list[dict]) -> list[tuple[str, str, str, str]]:
        pages = []
        for r in runs:
            for key in r.get("raw_object_paths", []):
                if key.endswith(".json") and "/response_" in key:
                    pages.append((str(self.stage(key)), key, r["_id"], r["started_at"].isoformat()))
        return pages


# ------------------------------------------------------------------------- helpers
def curated_to_canonical(cur: DataFrame) -> DataFrame:
    """Turn existing curated rows back into the raw-like canonical shape so that
    they pass through exactly the same validation, dedup and derivation."""
    cols = []
    for c in CANONICAL:
        if c in ("date_received", "date_sent_to_company"):
            cols.append(F.date_format(c, "yyyy-MM-dd").alias(c))
        else:
            cols.append(F.col(c).cast("string").alias(c))
    return cur.select(*cols, "source_type", "source_run_id", "source_object", "ingested_at", "record_hash")


def write_single_json(obj: dict, path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, indent=2, default=str), encoding="utf-8")


def swap_dirs(next_dir: Path, current: Path, previous: Path):
    if previous.exists():
        shutil.rmtree(previous)
    if current.exists():
        current.rename(previous)
    next_dir.rename(current)


# ---------------------------------------------------------------------------- main
def run(mode: str, api_run_ids: list[str] | None = None, full_manifest: str | None = None,
        publish: bool = True, settings=None, store=None, db=None, spark=None,
        run_date: str | None = None, full_csv_override: tuple[str, str, str, str] | None = None) -> dict:
    s = settings or get_settings()
    scope, thresholds = load_scope(), load_thresholds()
    if store is None and publish:
        from ingestion.common import RawStore
        store = RawStore(s)
    if db is None:
        from ingestion.common import mongo_db
        db = mongo_db(s)
    spark = spark or spark_session(memory=s.spark_driver_memory)
    run_id = f"spark-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{mode}"
    run_date = run_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    lake = s.lake_local_dir
    cur_root = lake / "curated" / "complaints" / f"option={OPTION}"
    inputs = Inputs(s, store, db)
    started = datetime.now(timezone.utc)
    report: dict = {"run_id": run_id, "mode": mode, "option": OPTION, "run_date": run_date,
                    "started_at": started.isoformat()}

    # ---------------- 1. read raw inputs
    frames, input_counts, lineage = [], {}, {}
    if mode == "full":
        if full_csv_override:
            path, key, rid, ts = full_csv_override
        else:
            m = inputs.latest_full_manifest(full_manifest)
            key, rid, ts = m["extracted"]["key"], m["run_id"], m["ingest_timestamp_utc"]
            path = str(inputs.stage(key))
        frames.append(read_full_csv(spark, path, key, rid, ts))
        lineage["full_load"] = {"raw_object": key, "run_id": rid}
        runs = inputs.api_runs(None, only_unprocessed=False)
    else:
        runs = inputs.api_runs(api_run_ids, only_unprocessed=True)
        if not runs:
            log.info("no new API runs to process")
            return {"run_id": run_id, "status": "nothing_to_do"}
    pages = inputs.api_pages(runs)
    api_df = read_api_pages(spark, pages)
    if api_df is not None:
        frames.append(api_df)
    lineage["api_runs"] = [r["_id"] for r in runs]
    lineage["api_pages"] = len(pages)
    report["inputs"] = lineage
    raw = frames[0]
    for f in frames[1:]:
        raw = raw.unionByName(f)

    # ---------------- 2. standardise + scope
    # Pass 1 (cheap) counts every raw row by source and whether its product belongs to
    # the loan family named in the scope rules. Only loan-family rows (~1% of the
    # archive) are standardised and classified; all other products are out of scope.
    family_products = sorted({r["product"] for r in scope["product_rules"]})
    in_family = F.trim(F.col("product")).isin(family_products)
    fam_counts = raw.groupBy("source_type", in_family.alias("fam")).count().collect()
    family = raw.where(in_family)
    scoped = apply_scope(standardise(family), scope).cache()
    scope_counts = [r.asDict() for r in scoped.groupBy("source_type", "scope_status", "exclude_reason").count().collect()]
    for r in fam_counts:
        if not r["fam"]:
            scope_counts.append({"source_type": r["source_type"], "scope_status": "out_of_scope",
                                 "exclude_reason": None, "count": r["count"]})
    for r in scope_counts:
        input_counts.setdefault(r["source_type"], {}).setdefault(r["scope_status"], 0)
        input_counts[r["source_type"]][r["scope_status"]] += r["count"]
    raw_total = sum(r["count"] for r in scope_counts)
    out_of_scope = sum(r["count"] for r in scope_counts if r["scope_status"] == "out_of_scope")
    excluded = {}
    for r in scope_counts:
        if r["scope_status"] == "excluded":
            excluded[r["exclude_reason"]] = excluded.get(r["exclude_reason"], 0) + r["count"]

    # ---------------- 3. existing curated (incremental) + scope exits
    existing_n, scope_exit_removed = 0, 0
    in_scope = scoped.where(F.col("scope_status") == "in_scope")
    if mode == "incremental":
        existing = spark.read.option("basePath", str(cur_root)).parquet(str(cur_root))
        existing_n = existing.count()
        # API versions that moved a complaint OUT of scope remove the old curated row
        exits = (scoped.where(F.col("scope_status") != "in_scope").select("complaint_id")
                 .unionByName(raw.where(~in_family).select("complaint_id"))
                 .select(F.trim(F.col("complaint_id")).cast("long").alias("complaint_id")).distinct())
        kept_existing = existing.join(exits, "complaint_id", "left_anti")
        scope_exit_removed = existing_n - kept_existing.count()
        ex = apply_scope(standardise(curated_to_canonical(kept_existing)), scope)
        in_scope = in_scope.withColumn("record_hash", record_hash()).unionByName(ex)

    # ---------------- 4. validate + quarantine
    checked = validate(in_scope, run_date).cache()
    in_scope_n = checked.count()
    rejected = checked.where(F.col("reject_reason").isNotNull())
    rej_counts = {r["reject_reason"]: r["count"] for r in rejected.groupBy("reject_reason").count().collect()}
    rejected_n = sum(rej_counts.values())
    q_dir = lake / "quarantine" / f"run_id={run_id}"
    rej_examples = [r.asDict() for r in rejected.select("complaint_id", "date_received", "product", "reject_reason",
                                                        "source_object").limit(10).collect()]
    if rejected_n:
        rejected.select(*CANONICAL, "reject_reason", "source_type", "source_run_id", "source_object") \
            .coalesce(1).write.mode("overwrite").parquet(str(q_dir / "rejected.parquet"))
    valid = checked.where(F.col("reject_reason").isNull())

    # ---------------- 5. deduplicate
    dup_before = valid.groupBy("complaint_id_num").count().where("count > 1")
    dup_ids_before = dup_before.count()
    kept, dup_summary = deduplicate(valid)
    dup_stats = dup_summary.agg(F.count("*").alias("ids"), F.sum("copies").alias("rows"),
                                F.sum(F.when(F.col("distinct_versions") > 1, 1).otherwise(0)).alias("conflicting_ids")
                                ).first().asDict()
    dup_by_source = {",".join(sorted(r["sources"])): r["count"] for r in
                     dup_summary.groupBy("sources").count().collect()}

    # ---------------- 6. derive + curated
    curated = derive(kept, scope).select(*CURATED_COLUMNS).cache()
    curated_n = curated.count()
    duplicates_removed = (dup_stats["rows"] or 0) - (dup_stats["ids"] or 0)

    # ---------------- 7. quality metrics
    comp = Q.completeness(curated)
    val = Q.validity(curated)
    cons = Q.consistency(curated)
    ids = curated.agg(F.count("complaint_id").alias("n"), F.countDistinct("complaint_id").alias("d")).first()
    latest = curated.agg(F.max("date_received")).first()[0]
    group_counts = {r["loan_group"]: r["count"] for r in curated.groupBy("loan_group").count().collect()}
    type_counts = {r["loan_type"]: r["count"] for r in curated.groupBy("loan_type").count().collect()}

    if mode == "full":
        lhs = raw_total
        rhs = out_of_scope + sum(excluded.values()) + rejected_n + duplicates_removed + curated_n
    else:
        lhs = existing_n + raw_total
        rhs = out_of_scope + sum(excluded.values()) + scope_exit_removed + rejected_n + duplicates_removed + curated_n
    recon = {
        "equation": ("raw_rows = out_of_scope + excluded + rejected + duplicates_removed + curated" if mode == "full" else
                     "existing_curated + api_rows = out_of_scope + excluded + scope_exit_removed + rejected + duplicates_removed + curated"),
        "existing_curated": existing_n, "raw_rows": raw_total, "raw_rows_by_source": input_counts,
        "out_of_scope": out_of_scope, "excluded_by_reason": excluded, "excluded_total": sum(excluded.values()),
        "scope_exit_removed": scope_exit_removed, "in_scope_candidates": in_scope_n,
        "rejected": rejected_n, "rejected_by_reason": rej_counts,
        "duplicates_removed": duplicates_removed, "duplicate_ids_before_dedup": dup_ids_before,
        "duplicate_ids_with_conflicting_values": dup_stats["conflicting_ids"] or 0,
        "duplicate_id_groups_by_source": dup_by_source,
        "curated": curated_n, "lhs": lhs, "rhs": rhs, "difference": lhs - rhs,
    }
    metrics = {
        "curated_duplicate_ids": ids["n"] - ids["d"], "curated_null_ids": curated_n - ids["n"],
        "curated_bad_dates": curated.where(F.col("date_received").isNull()).count(),
        "reconciliation_difference": lhs - rhs,
        "curated_without_group": curated.where(F.col("loan_group").isNull()).count(),
        "rejected_share": round(rejected_n / max(1, in_scope_n), 6),
        "completeness": comp,
        "timely_valid_share": round(1 - val["timely_invalid_or_missing"]["count"] / max(1, curated_n), 6),
        "state_valid_share": round(1 - val["state_invalid_or_missing"]["count"] / max(1, curated_n), 6),
        "zip_present_share": round(1 - val["zip_missing"] / max(1, curated_n), 6),
        "negative_interval_share": round(val["interval"]["negative"] / max(1, curated_n), 6),
        "unmapped_issue_share": round(sum(cons["unmapped_issues"].values()) / max(1, curated_n), 6),
        "latest_date_received": str(latest), "run_date": run_date,
    }
    gate = Q.evaluate(thresholds, metrics)
    report.update({
        "reconciliation": recon,
        "uniqueness": {"duplicate_ids_before": dup_ids_before, "duplicate_ids_after": metrics["curated_duplicate_ids"],
                       "rows_removed": duplicates_removed},
        "completeness": comp, "validity": val, "consistency": cons,
        "freshness": {"latest_date_received": str(latest), "run_date": run_date,
                      "latest_full_load": lineage.get("full_load"), "api_runs_included": lineage["api_runs"]},
        "curated_by_loan_group": group_counts, "curated_by_loan_type": type_counts,
        "rejected_examples": rej_examples, "quality_gate": gate, "status": gate["overall_status"],
    })

    qr_path = lake / "quality" / f"run_id={run_id}" / "quality_report.json"
    if gate["overall_status"] == "fail":
        report["ended_at"] = datetime.now(timezone.utc).isoformat()
        write_single_json(report, qr_path)
        if store is not None:
            store.put_json(f"quality/run_id={run_id}/quality_report.json", report)
        db.processing_runs.replace_one({"_id": run_id}, {"_id": run_id, **_mongo_safe(report)}, upsert=True)
        log.error("quality gate FAILED: %s", {k: v for k, v in gate["checks"].items() if v["result"] == "fail"})
        return report

    # ---------------- 8. write curated (atomic swap) + aggregates
    nxt = cur_root.parent / f"_next_option={OPTION}"
    if nxt.exists():
        shutil.rmtree(nxt)
    (curated.repartition("year").write.mode("overwrite").partitionBy("year", "month").parquet(str(nxt)))
    swap_dirs(nxt, cur_root, cur_root.parent / f"_previous_option={OPTION}")
    cur_written = spark.read.option("basePath", str(cur_root)).parquet(str(cur_root))
    agg_dir = lake / "curated" / "aggregates"
    agg_counts = {}
    for name, adf in aggregates(cur_written).items():
        adf.coalesce(1).write.mode("overwrite").parquet(str(agg_dir / name))
        agg_counts[name] = adf.count()
    report["aggregates"] = agg_counts
    report["curated_location"] = str(cur_root)
    report["ended_at"] = datetime.now(timezone.utc).isoformat()
    write_single_json(report, qr_path)

    # ---------------- 9. publish to MinIO + record run
    if publish and store is not None:
        store.put_json(f"quality/run_id={run_id}/quality_report.json", report)
        store.remove_prefix(f"curated/complaints/option={OPTION}/")
        n_cur = store.upload_dir(cur_root, f"curated/complaints/option={OPTION}")
        store.remove_prefix("curated/aggregates/")
        n_agg = store.upload_dir(agg_dir, "curated/aggregates")
        if rejected_n:
            store.upload_dir(q_dir, f"quarantine/run_id={run_id}")
        report["published_objects"] = {"curated": n_cur, "aggregates": n_agg}
    db.processing_runs.replace_one({"_id": run_id}, {"_id": run_id, **_mongo_safe(report)}, upsert=True)
    processed = sorted(set(lineage["api_runs"]))
    if processed:
        db.pipeline_state.update_one({"_id": "processed_api_runs"}, {"$addToSet": {"runs": {"$each": processed}}},
                                     upsert=True)
    db.pipeline_state.update_one({"_id": "latest_curation"}, {"$set": {
        "run_id": run_id, "mode": mode, "curated": curated_n, "latest_date_received": str(latest),
        "status": gate["overall_status"], "at": datetime.now(timezone.utc)}}, upsert=True)
    log.info("curation %s finished: %s curated, status %s", run_id, curated_n, gate["overall_status"])
    return report


def _mongo_safe(obj):
    """Mongo keys may not contain '.' or start with '$'."""
    if isinstance(obj, dict):
        return {str(k).replace(".", "．").replace("$", "＄"): _mongo_safe(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_mongo_safe(v) for v in obj]
    if isinstance(obj, (str, int, float, bool)) or obj is None:
        return obj
    return str(obj)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mode", choices=["full", "incremental"], required=True)
    ap.add_argument("--api-run-id", action="append", help="process (or replay) this API run; repeatable")
    ap.add_argument("--full-manifest", help="MinIO key of a specific full-load manifest")
    ap.add_argument("--no-publish", action="store_true", help="do not publish to MinIO")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    try:
        rep = run(args.mode, args.api_run_id, args.full_manifest, publish=not args.no_publish)
    except Exception:
        log.exception("curation failed")
        return 1
    if rep.get("status") == "nothing_to_do":
        print("nothing to do")
        return 0
    r = rep["reconciliation"]
    print(json.dumps({"run_id": rep["run_id"], "status": rep["status"], "reconciliation": r,
                      "by_group": rep["curated_by_loan_group"]}, indent=2, default=str))
    return 2 if rep["status"] == "fail" else 0


if __name__ == "__main__":
    sys.exit(main())
