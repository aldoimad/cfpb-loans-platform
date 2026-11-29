"""Data-quality tests: required fields, valid categories, uniqueness, count
reconciliation and freshness - including the known bad records in the dev sample."""
import json

from config.settings import load_thresholds
from processing import quality as Q
from processing.spark_curate import run

DEV = "tests/fixtures/dev_sample.csv"
BASE_METRICS = {
    "curated_duplicate_ids": 0, "curated_null_ids": 0, "curated_bad_dates": 0, "reconciliation_difference": 0,
    "curated_without_group": 0, "rejected_share": 0.0,
    "completeness": {"issue": {"completeness": 1.0}, "company_response": {"completeness": 1.0}},
    "timely_valid_share": 1.0, "state_valid_share": 0.99, "zip_present_share": 0.99,
    "negative_interval_share": 0.0, "unmapped_issue_share": 0.0,
    "latest_date_received": "2026-11-27", "run_date": "2026-11-29",
}


def test_clean_metrics_pass():
    assert Q.evaluate(load_thresholds(), BASE_METRICS)["overall_status"] == "pass"


def test_duplicate_ids_fail_the_run():
    res = Q.evaluate(load_thresholds(), {**BASE_METRICS, "curated_duplicate_ids": 1})
    assert res["overall_status"] == "fail" and res["checks"]["curated_complaint_id_unique"]["result"] == "fail"


def test_unbalanced_reconciliation_fails():
    assert Q.evaluate(load_thresholds(), {**BASE_METRICS, "reconciliation_difference": 3})["overall_status"] == "fail"


def test_missing_optional_zip_is_only_a_warning():
    res = Q.evaluate(load_thresholds(), {**BASE_METRICS, "zip_present_share": 0.5})
    assert res["overall_status"] == "warn" and res["checks"]["zip_present_share_min"]["result"] == "warn"


def test_stale_data_is_a_freshness_warning():
    res = Q.evaluate(load_thresholds(), {**BASE_METRICS, "latest_date_received": "2026-10-01"})
    assert res["checks"]["freshness_max_lag_days"]["result"] == "warn"


def test_dev_sample_known_bad_records_detected_and_reconciled(env, spark):
    rep = run("full", publish=False, db=env.db, spark=spark, run_date="2026-11-29",
              full_csv_override=(DEV, DEV, "dev", "2026-11-29T00:00:00"))
    r = rep["reconciliation"]
    assert r["difference"] == 0 and r["raw_rows"] == 3008
    # BAD-1, BAD-2, BAD-7, BAD-8 quarantined with reasons
    assert r["rejected_by_reason"] == {"invalid_date_received": 1, "missing_complaint_id": 1,
                                       "date_received_in_future": 1, "invalid_complaint_id": 1}
    # BAD-3 exact + BAD-4 conflicting duplicate of the same ID
    assert r["duplicate_ids_before_dedup"] == 1 and r["duplicates_removed"] == 2
    assert r["duplicate_ids_with_conflicting_values"] == 1
    assert rep["uniqueness"]["duplicate_ids_after"] == 0
    # BAD-5 negative interval, BAD-6 invalid state flagged but kept
    assert rep["validity"]["interval"]["negative"] >= 1
    assert "ZZ" in rep["validity"]["state_invalid_or_missing"]["invalid_examples"]
    # payday excluded, other products out of scope
    assert r["excluded_by_reason"]["excluded_payday"] > 0 and r["out_of_scope"] == 600
    # quality report and quarantine written
    qr = env.lake / "quality" / f"run_id={rep['run_id']}" / "quality_report.json"
    assert json.loads(qr.read_text())["status"] in ("pass", "warn")
    assert (env.lake / "quarantine" / f"run_id={rep['run_id']}" / "rejected.parquet").exists()
    # sub-issue completeness distinguishes not-applicable from missing
    assert "not_applicable_by_design" in rep["completeness"]["sub_issue"]
