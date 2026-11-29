"""Data-quality checks and the run-level quality report."""
from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

OPTIONAL_FIELDS = {"zip_code", "tags", "company_public_response", "sub_issue", "sub_product"}


def _examples(df: DataFrame, cond, cols, n=5) -> list[dict]:
    return [r.asDict() for r in df.where(cond).select(*cols).limit(n).collect()]


def completeness(cur: DataFrame) -> dict:
    """Field-level completeness. sub_issue is 'not applicable' when the
    (product, issue) pair never carries a sub-issue anywhere in the curated data
    (the CFPB defines none for it in that taxonomy), and 'missing' otherwise. Same for sub_product by product."""
    fields = ["date_received", "date_sent_to_company", "product", "sub_product", "issue", "sub_issue",
              "company", "company_response", "company_public_response", "timely", "state", "zip_code",
              "submitted_via", "tags"]
    total = cur.count()
    present = cur.select([F.count(F.col(f)).alias(f) for f in fields]).first().asDict()
    out = {}
    for f in fields:
        out[f] = {"present": present[f], "null": total - present[f],
                  "completeness": round(present[f] / total, 6) if total else None,
                  "optional": f in OPTIONAL_FIELDS}
    # applicability is judged per (product, issue): the same issue label can carry
    # sub-issues in one CFPB taxonomy era and none in another
    issues_with_sub = cur.groupBy("product", "issue").agg(F.count("sub_issue").alias("n_sub"))
    j = cur.join(issues_with_sub, ["product", "issue"], "left")
    na = j.where(F.col("sub_issue").isNull() & (F.col("n_sub") == 0)).count()
    miss = j.where(F.col("sub_issue").isNull() & (F.col("n_sub") > 0)).count()
    out["sub_issue"].update({"not_applicable_by_design": na, "missing_where_defined": miss,
                             "completeness_where_applicable": round(1 - miss / max(1, total - na), 6)})
    return out


def validity(cur: DataFrame) -> dict:
    total = cur.count()
    neg = cur.where(F.col("interval_status") == "negative")
    return {
        "state_invalid_or_missing": {
            "count": cur.where(~F.col("state_valid")).count(),
            "missing": cur.where(F.col("state").isNull()).count(),
            "invalid_examples": [r["state"] for r in cur.where(F.col("state").isNotNull() & ~F.col("state_valid"))
                                 .groupBy("state").count().orderBy(F.desc("count")).limit(10).collect()]},
        "zip_missing": cur.where(F.col("zip_code").isNull()).count(),
        "zip_invalid_format": cur.where(F.col("zip_code").isNotNull() & ~F.coalesce(F.col("zip_valid"), F.lit(False))).count(),
        "timely_invalid_or_missing": {
            "count": cur.where(~F.col("timely_valid")).count(),
            "values": {str(r["timely"]): r["count"] for r in cur.where(~F.col("timely_valid"))
                       .groupBy("timely").count().collect()}},
        "interval": {
            "valid": cur.where(F.col("interval_status") == "valid").count(),
            "negative": neg.count(),
            "missing_date_sent": cur.where(F.col("interval_status") == "missing_date_sent").count(),
            "invalid_date_sent": cur.where(F.col("interval_status") == "invalid_date_sent").count(),
            "negative_examples": [{k: str(v) for k, v in r.asDict().items()} for r in
                                  neg.select("complaint_id", "date_received", "date_sent_to_company",
                                             "days_to_referral").limit(5).collect()]},
        "total": total,
    }


def consistency(cur: DataFrame) -> dict:
    combos = (cur.groupBy("taxonomy_era", "product", "loan_type", "issue").count()
              .orderBy("taxonomy_era", "product", "loan_type", F.desc("count")).collect())
    unmapped = cur.where(~F.col("issue_mapped") & F.col("issue").isNotNull()).groupBy("issue").count().collect()
    by_era = (cur.groupBy("loan_group", "taxonomy_era").agg(F.countDistinct("issue").alias("distinct_issues"),
                                                            F.count("*").alias("records")).collect())
    return {
        "product_issue_combinations": [r.asDict() for r in combos],
        "distinct_product_subproduct_issue_subissue": cur.select("product", "sub_product", "issue", "sub_issue")
                                                       .distinct().count(),
        "unmapped_issues": {r["issue"]: r["count"] for r in unmapped},
        "issues_by_taxonomy_era": [r.asDict() for r in by_era],
    }


def evaluate(thresholds: dict, metrics: dict) -> dict:
    """Return per-check results with pass/warn/fail and an overall status."""
    res = {}

    def put(name, ok, value):
        sev = thresholds[name]["severity"]
        res[name] = {"value": value, "rule": thresholds[name]["rule"], "severity": sev,
                     "result": "pass" if ok else sev}

    t = thresholds
    put("curated_complaint_id_unique", metrics["curated_duplicate_ids"] == 0, metrics["curated_duplicate_ids"])
    put("curated_complaint_id_present", metrics["curated_null_ids"] == 0, metrics["curated_null_ids"])
    put("curated_date_received_valid", metrics["curated_bad_dates"] == 0, metrics["curated_bad_dates"])
    put("reconciliation_balanced", metrics["reconciliation_difference"] == 0, metrics["reconciliation_difference"])
    put("loan_group_assigned", metrics["curated_without_group"] == 0, metrics["curated_without_group"])
    put("rejected_share_max", metrics["rejected_share"] <= t["rejected_share_max"]["max"], metrics["rejected_share"])
    for name, key in [("issue_completeness_min", "issue"), ("company_response_completeness_min", "company_response")]:
        v = metrics["completeness"][key]["completeness"]
        put(name, v >= t[name]["min"], v)
    put("timely_valid_share_min", metrics["timely_valid_share"] >= t["timely_valid_share_min"]["min"],
        metrics["timely_valid_share"])
    put("state_valid_share_min", metrics["state_valid_share"] >= t["state_valid_share_min"]["min"],
        metrics["state_valid_share"])
    put("zip_present_share_min", metrics["zip_present_share"] >= t["zip_present_share_min"]["min"],
        metrics["zip_present_share"])
    put("negative_interval_share_max", metrics["negative_interval_share"] <= t["negative_interval_share_max"]["max"],
        metrics["negative_interval_share"])
    put("unmapped_issue_share_max", metrics["unmapped_issue_share"] <= t["unmapped_issue_share_max"]["max"],
        metrics["unmapped_issue_share"])
    lag = (date.fromisoformat(metrics["run_date"]) - date.fromisoformat(metrics["latest_date_received"])).days
    put("freshness_max_lag_days", lag <= t["freshness_max_lag_days"]["max"], lag)
    overall = "fail" if any(r["result"] == "fail" for r in res.values()) else \
        ("warn" if any(r["result"] == "warn" for r in res.values()) else "pass")
    return {"checks": res, "overall_status": overall}
