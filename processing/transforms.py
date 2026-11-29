"""Pure Spark transformations used by the curation job. Each function takes and
returns DataFrames so it can be unit-tested on small in-memory data."""
from __future__ import annotations

from functools import reduce

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from processing.schema import (API_PAGE_SCHEMA, CANONICAL, CSV_COLUMNS, EXPECTED_HEADER,
                               OPTIONAL_CSV_COLUMNS, VALID_STATES, csv_schema)

NULL_TOKENS = ["", "N/A", "n/a", "NA", "None", "none", "null", "NULL", "-"]
MIN_VALID_DATE = "2011-07-21"  # CFPB opened; the database starts 2011-12-01


class SchemaDriftError(RuntimeError):
    pass


# --------------------------------------------------------------------------- read
def validate_header(header: list[str]) -> None:
    missing = [c for c in EXPECTED_HEADER if c not in header]
    unknown = [c for c in header if c not in EXPECTED_HEADER and c not in OPTIONAL_CSV_COLUMNS]
    if missing or unknown:
        raise SchemaDriftError(f"CSV header drift. missing={missing} unknown={unknown}")


def read_full_csv(spark: SparkSession, path: str, raw_key: str, run_id: str, ingested_at: str) -> DataFrame:
    with open(path, encoding="utf-8") as fh:
        header = next(iter(__import__("csv").reader([fh.readline()])))
    validate_header(header)
    df = (spark.read.option("header", True).option("multiLine", False).option("escape", '"')
          .option("mode", "PERMISSIVE").schema(csv_schema(header)).csv(path))
    df = df.select([F.col(f"`{src}`").alias(dst) for src, dst in CSV_COLUMNS])
    return (df.withColumn("source_type", F.lit("full_load")).withColumn("source_run_id", F.lit(run_id))
              .withColumn("source_object", F.lit(raw_key))
              .withColumn("ingested_at", F.lit(ingested_at).cast("timestamp")))


def read_api_pages(spark: SparkSession, pages: list[tuple[str, str, str, str]]) -> DataFrame | None:
    """pages: list of (local_path, raw_key, run_id, ingested_at_iso)."""
    if not pages:
        return None
    meta = spark.createDataFrame(pages, "local_path string, source_object string, source_run_id string, ingested_at string")
    df = (spark.read.schema(API_PAGE_SCHEMA).option("multiLine", True).json([p[0] for p in pages])
          .withColumn("local_path", F.input_file_name()))
    # input_file_name() returns a file: URI; normalise to match local_path
    df = df.withColumn("local_path", F.regexp_replace("local_path", r"^file:(//)?", ""))
    rec = df.select("local_path", F.explode_outer("hits.hits").alias("h")).where(F.col("h").isNotNull())
    rec = rec.select("local_path", "h._source.*")
    rec = rec.join(F.broadcast(meta), "local_path", "left").drop("local_path")
    rec = (rec.withColumn("date_received", F.substring("date_received", 1, 10))
              .withColumn("date_sent_to_company", F.substring("date_sent_to_company", 1, 10)))
    return rec.select(*CANONICAL, F.lit("api").alias("source_type"), "source_run_id", "source_object",
                      F.col("ingested_at").cast("timestamp").alias("ingested_at"))


# ---------------------------------------------------------------------- standardise
def standardise(df: DataFrame) -> DataFrame:
    """Trim strings, collapse internal whitespace, turn null-like tokens into
    nulls and normalise categorical spellings."""
    out = df
    for c in CANONICAL:
        v = F.regexp_replace(F.trim(F.col(c)), r"\s+", " ")
        out = out.withColumn(c, F.when(v.isin(NULL_TOKENS) | v.isNull(), F.lit(None)).otherwise(v))
    t = F.lower(F.col("timely"))
    out = out.withColumn("timely", F.when(t.isin("yes", "y", "true"), "Yes")
                         .when(t.isin("no", "n", "false"), "No").otherwise(F.col("timely")))
    out = out.withColumn("state", F.upper("state"))
    out = out.withColumn("zip_code", F.upper("zip_code"))
    return out


# --------------------------------------------------------------------------- scope
def _rule_cond(rule: dict) -> Column:
    cond = F.col("product") == rule["product"]
    sp = rule.get("sub_product")
    if sp is None:
        cond = cond & F.col("sub_product").isNull()
    elif sp != "*":
        cond = cond & (F.col("sub_product") == sp)
    return cond


def apply_scope(df: DataFrame, scope: dict) -> DataFrame:
    """Adds scope_status (in_scope | excluded | out_of_scope), exclude_reason,
    loan_group, loan_type and taxonomy_era. First matching rule wins. Source labels
    are left untouched."""
    rules = scope["product_rules"]
    status, reason, group, ltype = F.lit("out_of_scope"), F.lit(None).cast("string"), \
        F.lit(None).cast("string"), F.lit(None).cast("string")
    for r in reversed(rules):  # build nested CASE so the first rule has priority
        c = _rule_cond(r)
        if r.get("exclude_reason"):
            status = F.when(c, F.lit("excluded")).otherwise(status)
            reason = F.when(c, F.lit(r["exclude_reason"])).otherwise(reason)
            group = F.when(c, F.lit(None)).otherwise(group)
            ltype = F.when(c, F.lit(None)).otherwise(ltype)
        else:
            status = F.when(c, F.lit("in_scope")).otherwise(status)
            reason = F.when(c, F.lit(None)).otherwise(reason)
            group = F.when(c, F.lit(r["loan_group"])).otherwise(group)
            ltype = F.when(c, F.lit(r["loan_type"])).otherwise(ltype)
    era = F.lit(None).cast("string")
    for prod, label in scope["product_taxonomy_era"].items():
        era = F.when(F.col("product") == prod, F.lit(label)).otherwise(era)
    return (df.withColumn("scope_status", status).withColumn("exclude_reason", reason)
              .withColumn("loan_group", group).withColumn("loan_type", ltype)
              .withColumn("taxonomy_era", era))


# ------------------------------------------------------------------------ validate
def validate(df: DataFrame, run_date: str) -> DataFrame:
    """Parse ids and dates. Adds reject_reason (records to quarantine) and
    warning flags (records kept but flagged)."""
    cid = F.when(F.col("complaint_id").rlike(r"^\d{1,12}$"), F.col("complaint_id").cast("long"))
    dr = F.when(F.col("date_received").rlike(r"^\d{4}-\d{2}-\d{2}$"), F.to_date("date_received", "yyyy-MM-dd"))
    ds = F.when(F.col("date_sent_to_company").rlike(r"^\d{4}-\d{2}-\d{2}$"),
                F.to_date("date_sent_to_company", "yyyy-MM-dd"))
    out = df.withColumn("complaint_id_num", cid).withColumn("date_received_d", dr) \
            .withColumn("date_sent_d", ds)
    reject = (F.when(F.col("complaint_id").isNull(), "missing_complaint_id")
               .when(F.col("complaint_id_num").isNull(), "invalid_complaint_id")
               .when(F.col("date_received").isNull(), "missing_date_received")
               .when(F.col("date_received_d").isNull(), "invalid_date_received")
               .when(F.col("date_received_d") < F.lit(MIN_VALID_DATE).cast("date"), "date_received_before_cfpb")
               .when(F.col("date_received_d") > F.lit(run_date).cast("date"), "date_received_in_future"))
    out = out.withColumn("reject_reason", reject)
    states = F.array(*[F.lit(s) for s in sorted(VALID_STATES)])
    out = (out.withColumn("state_valid", F.col("state").isNotNull() & F.array_contains(states, F.col("state")))
              .withColumn("zip_valid", F.col("zip_code").rlike(r"^(\d{5}|\d{3}XX|\d{2}XXX|XXXXX)$"))
              .withColumn("timely_valid", F.col("timely").isin("Yes", "No"))
              .withColumn("date_sent_invalid", F.col("date_sent_to_company").isNotNull() & F.col("date_sent_d").isNull()))
    return out


# --------------------------------------------------------------------- deduplicate
def record_hash() -> Column:
    return F.sha2(F.concat_ws("␟", *[F.coalesce(F.col(c), F.lit("∅")) for c in CANONICAL]), 256)


def deduplicate(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """One row per complaint_id. Rule (documented in docs/data_dictionary.md):
    1. latest ingested_at wins (an API re-collection supersedes the archive);
    2. then source rank api > full_load > curated_existing;
    3. then the more complete record (more non-null source fields);
    4. then the later date_sent_to_company; 5. then lowest record_hash (deterministic).
    Returns (deduplicated, per-id duplicate summary)."""
    rank = F.when(F.col("source_type") == "api", 3).when(F.col("source_type") == "full_load", 2).otherwise(1)
    completeness = reduce(lambda a, b: a + b, [F.col(c).isNotNull().cast("int") for c in CANONICAL])
    df = df.withColumn("record_hash", F.coalesce(F.col("record_hash"), record_hash())) \
        if "record_hash" in df.columns else df.withColumn("record_hash", record_hash())
    w = Window.partitionBy("complaint_id_num").orderBy(
        F.col("ingested_at").desc_nulls_last(), rank.desc(), completeness.desc(),
        F.col("date_sent_d").desc_nulls_last(), F.col("record_hash").asc())
    wc = Window.partitionBy("complaint_id_num")
    ranked = (df.withColumn("_rn", F.row_number().over(w))
                .withColumn("_n", F.count(F.lit(1)).over(wc))
                .withColumn("_distinct_versions", F.size(F.collect_set("record_hash").over(wc))))
    dups = (ranked.where(F.col("_n") > 1)
            .groupBy("complaint_id_num")
            .agg(F.first("_n").alias("copies"), F.first("_distinct_versions").alias("distinct_versions"),
                 F.collect_set("source_type").alias("sources")))
    kept = ranked.where(F.col("_rn") == 1).withColumnRenamed("_n", "copies_seen") \
                 .drop("_rn", "_distinct_versions")
    return kept, dups


# --------------------------------------------------------------------------- derive
def derive(df: DataFrame, scope: dict) -> DataFrame:
    fam = F.lit(scope["issue_family_default"])
    for issue, family in scope["issue_family"].items():
        fam = F.when(F.col("issue") == issue, F.lit(family)).otherwise(fam)
    fam = F.when(F.col("issue").isNull(), F.lit("Missing issue")).otherwise(fam)
    outcome = F.lit("Other / missing")
    for resp, label in scope["response_outcome"].items():
        outcome = F.when(F.col("company_response") == resp, F.lit(label)).otherwise(outcome)
    interval = F.datediff("date_sent_d", "date_received_d")
    out = (df.withColumn("complaint_id", F.col("complaint_id_num"))
             .withColumn("date_received", F.col("date_received_d"))
             .withColumn("date_sent_to_company", F.col("date_sent_d"))
             .withColumn("year", F.year("date_received"))
             .withColumn("month", F.month("date_received"))
             .withColumn("quarter", F.quarter("date_received"))
             .withColumn("year_month", F.date_format("date_received", "yyyy-MM"))
             .withColumn("year_quarter", F.concat(F.year("date_received"), F.lit("-Q"), F.quarter("date_received")))
             .withColumn("days_to_referral", interval)
             .withColumn("interval_status",
                         F.when(F.col("date_sent_to_company").isNull() & F.col("date_sent_invalid"), "invalid_date_sent")
                          .when(F.col("date_sent_to_company").isNull(), "missing_date_sent")
                          .when(interval < 0, "negative")
                          .otherwise("valid"))
             .withColumn("days_to_referral_valid",
                         F.when(F.col("interval_status") == "valid", interval))
             .withColumn("issue_family", fam)
             .withColumn("issue_mapped", F.col("issue_family") != scope["issue_family_default"])
             .withColumn("response_outcome", outcome)
             .withColumn("timely_flag", F.when(F.col("timely") == "Yes", True)
                                         .when(F.col("timely") == "No", False))
             .withColumn("tag_older_american", F.coalesce(F.col("tags").contains("Older American"), F.lit(False)))
             .withColumn("tag_servicemember", F.coalesce(F.col("tags").contains("Servicemember"), F.lit(False)))
             .withColumn("option", F.lit(scope["option_number"])))
    return out


CURATED_COLUMNS = [
    "complaint_id", "date_received", "date_sent_to_company", "year", "month", "quarter", "year_month",
    "year_quarter", "loan_group", "loan_type", "taxonomy_era", "product", "sub_product", "issue", "sub_issue",
    "issue_family", "issue_mapped", "company", "company_public_response", "company_response",
    "response_outcome", "timely", "timely_flag", "timely_valid", "state", "state_valid", "zip_code",
    "zip_valid", "submitted_via", "tags", "tag_older_american", "tag_servicemember", "days_to_referral",
    "days_to_referral_valid", "interval_status", "record_hash", "copies_seen", "source_type",
    "source_run_id", "source_object", "ingested_at", "option",
]


# ----------------------------------------------------------------------- aggregates
def aggregates(cur: DataFrame) -> dict[str, DataFrame]:
    cnt = F.countDistinct("complaint_id").alias("complaints")
    resp = [
        F.sum(F.when(F.col("timely") == "Yes", 1).otherwise(0)).alias("timely_yes"),
        F.sum(F.when(F.col("timely") == "No", 1).otherwise(0)).alias("timely_no"),
        F.sum(F.when(~F.col("timely_valid"), 1).otherwise(0)).alias("timely_missing_or_invalid"),
        F.sum(F.when(F.col("company_response") == "Closed with monetary relief", 1).otherwise(0)).alias("monetary_relief"),
        F.sum(F.when(F.col("company_response") == "Closed with non-monetary relief", 1).otherwise(0)).alias("non_monetary_relief"),
        F.sum(F.when(F.col("company_response") == "Closed with explanation", 1).otherwise(0)).alias("explanation"),
        F.sum(F.when(F.col("company_response") == "In progress", 1).otherwise(0)).alias("in_progress"),
    ]
    interval = [
        F.count("days_to_referral_valid").alias("interval_n"),
        F.sum("days_to_referral_valid").alias("interval_sum_days"),
        F.sum(F.when(F.col("interval_status") == "negative", 1).otherwise(0)).alias("interval_negative"),
        F.sum(F.when(F.col("interval_status").isin("missing_date_sent", "invalid_date_sent"), 1).otherwise(0)).alias("interval_missing"),
    ]
    return {
        "agg_monthly": cur.groupBy("year_month", "year", "month", "loan_group", "loan_type")
                          .agg(cnt, *resp, *interval),
        "agg_issue": cur.groupBy("year", "loan_group", "loan_type", "issue_family", "issue", "sub_issue")
                        .agg(cnt),
        "agg_response": cur.groupBy("year", "loan_group", "loan_type", "company_response", "response_outcome",
                                    "timely").agg(cnt),
        "agg_state": cur.groupBy("year", "loan_group", "state", "state_valid").agg(cnt, *resp[:3]),
        "agg_channel": cur.groupBy("year", "loan_group", "submitted_via").agg(cnt),
        "agg_company": cur.groupBy("loan_group", "company").agg(cnt, *resp, *interval[:2]),
    }
