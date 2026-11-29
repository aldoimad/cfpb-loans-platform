"""Spark transformation tests: invalid dates, missing values, domain filters,
historical label handling, duplicate Complaint IDs, intervals, schema drift."""
from datetime import datetime

import pytest
from pyspark.sql import functions as F

from config.settings import load_scope
from processing.schema import CANONICAL
from processing.transforms import (SchemaDriftError, apply_scope, deduplicate, derive, standardise, validate,
                                   validate_header)

SCOPE = load_scope()
BASE = dict(date_received="2024-03-01", product="Vehicle loan or lease", sub_product="Loan",
            issue="Managing the loan or lease", sub_issue="Billing problem", company_public_response=None,
            company="ACME AUTO", state="TX", zip_code="75001", tags=None, submitted_via="Web",
            date_sent_to_company="2024-03-02", company_response="Closed with explanation", timely="Yes",
            complaint_id="1001")


def make(spark, rows, source_type="full_load", ingested="2026-11-01T00:00:00"):
    data = [{**BASE, **r} for r in rows]
    df = spark.createDataFrame([tuple(d[c] for c in CANONICAL) for d in data],
                               ", ".join(f"{c} string" for c in CANONICAL))
    return (df.withColumn("source_type", F.lit(source_type)).withColumn("source_run_id", F.lit("t"))
              .withColumn("source_object", F.lit("test")).withColumn("ingested_at", F.lit(ingested).cast("timestamp")))


def pipeline(spark, rows, run_date="2026-11-29"):
    return validate(apply_scope(standardise(make(spark, rows)), SCOPE), run_date)


def test_standardise_trims_and_normalises(spark):
    out = standardise(make(spark, [{"company": "  ACME   AUTO ", "state": "tx", "timely": "yes", "tags": "N/A",
                                    "zip_code": ""}])).first()
    assert out.company == "ACME AUTO" and out.state == "TX" and out.timely == "Yes"
    assert out.tags is None and out.zip_code is None


@pytest.mark.parametrize("row,reason", [
    ({"date_received": "2023-02-30"}, "invalid_date_received"),
    ({"date_received": "03/01/2024"}, "invalid_date_received"),
    ({"date_received": ""}, "missing_date_received"),
    ({"date_received": "2099-01-01"}, "date_received_in_future"),
    ({"date_received": "2005-01-01"}, "date_received_before_cfpb"),
    ({"complaint_id": ""}, "missing_complaint_id"),
    ({"complaint_id": "AB12"}, "invalid_complaint_id"),
])
def test_invalid_records_are_rejected_with_reason(spark, row, reason):
    assert pipeline(spark, [row]).first().reject_reason == reason


def test_valid_record_not_rejected(spark):
    assert pipeline(spark, [{}]).first().reject_reason is None


@pytest.mark.parametrize("product,sub,status,group,ltype,reason", [
    ("Vehicle loan or lease", "Loan", "in_scope", "Vehicle loan", "Vehicle loan", None),
    ("Vehicle loan or lease", "Lease", "in_scope", "Vehicle loan", "Vehicle lease", None),
    ("Consumer Loan", "Vehicle loan", "in_scope", "Vehicle loan", "Vehicle loan", None),          # 2012-17 label
    ("Consumer Loan", "Installment loan", "in_scope", "Personal loan", "Installment loan", None),
    ("Payday loan, title loan, or personal loan", "Personal line of credit", "in_scope", "Personal loan",
     "Personal line of credit", None),
    ("Payday loan, title loan, personal loan, or advance loan", "Installment loan", "in_scope", "Personal loan",
     "Installment loan", None),
    ("Payday loan, title loan, personal loan, or advance loan", "Payday loan", "excluded", None, None, "excluded_payday"),
    ("Payday loan", None, "excluded", None, None, "excluded_payday"),
    ("Vehicle loan or lease", "Title loan", "excluded", None, None, "excluded_title_loan"),
    ("Payday loan, title loan, or personal loan", None, "excluded", None, None, "excluded_missing_sub_product"),
    ("Payday loan, title loan, personal loan, or advance loan", "Earned wage access", "excluded", None, None,
     "excluded_pawn_or_advance"),
    ("Credit card", "General-purpose credit card or charge card", "out_of_scope", None, None, None),
])
def test_domain_filter_and_historical_labels(spark, product, sub, status, group, ltype, reason):
    r = apply_scope(standardise(make(spark, [{"product": product, "sub_product": sub}])), SCOPE).first()
    assert (r.scope_status, r.loan_group, r.loan_type, r.exclude_reason) == (status, group, ltype, reason)
    assert r.product == product  # source label preserved


def test_taxonomy_era_and_issue_family(spark):
    rows = [{"complaint_id": "1", "product": "Consumer Loan", "sub_product": "Vehicle loan",
             "issue": "Taking out the loan or lease"},
            {"complaint_id": "2", "issue": "Getting a loan or lease"},
            {"complaint_id": "3", "issue": "Some brand new CFPB issue"}]
    out = {r.complaint_id: r for r in derive(pipeline(spark, rows), SCOPE).collect()}
    assert out[1].taxonomy_era == "2012-2017 taxonomy" and out[2].taxonomy_era == "2017+ taxonomy"
    assert out[1].issue_family == out[2].issue_family == "Obtaining the loan"
    assert out[3].issue_family == "Other / unmapped" and out[3].issue_mapped is False
    assert out[1].issue == "Taking out the loan or lease"  # original label preserved


def test_exact_and_conflicting_duplicates(spark):
    rows = [{"complaint_id": "7"}, {"complaint_id": "7"},                                     # exact dup
            {"complaint_id": "8", "company_response": "In progress"}]
    old = pipeline(spark, rows)
    newer = validate(apply_scope(standardise(make(spark, [{"complaint_id": "8",
                                                           "company_response": "Closed with explanation"}],
                                                  source_type="api", ingested="2026-11-20T00:00:00")), SCOPE),
                     "2026-11-29")
    kept, dups = deduplicate(old.unionByName(newer))
    k = {r.complaint_id_num: r for r in kept.collect()}
    assert len(k) == 2
    assert k[8].company_response == "Closed with explanation"  # latest ingestion wins
    d = {r.complaint_id_num: r for r in dups.collect()}
    assert d[7].copies == 2 and d[7].distinct_versions == 1   # exact duplicate
    assert d[8].distinct_versions == 2                          # conflicting duplicate


def test_dedup_tie_break_prefers_more_complete_record(spark):
    rows = [{"complaint_id": "9", "state": None, "zip_code": None}, {"complaint_id": "9"}]
    kept, _ = deduplicate(pipeline(spark, rows))
    r = kept.first()
    assert r.state == "TX" and r.zip_code == "75001"


def test_derived_fields_and_interval_flags(spark):
    rows = [{"complaint_id": "1"},
            {"complaint_id": "2", "date_sent_to_company": "2024-02-25"},
            {"complaint_id": "3", "date_sent_to_company": None},
            {"complaint_id": "4", "date_sent_to_company": "2024-13-01"}]
    out = {r.complaint_id: r for r in derive(pipeline(spark, rows), SCOPE).collect()}
    assert out[1].year == 2024 and out[1].month == 3 and out[1].year_month == "2024-03"
    assert out[1].days_to_referral == 1 and out[1].interval_status == "valid"
    assert out[2].interval_status == "negative" and out[2].days_to_referral_valid is None
    assert out[3].interval_status == "missing_date_sent"
    assert out[4].interval_status == "invalid_date_sent"


def test_state_zip_timely_validity_flags(spark):
    rows = [{"complaint_id": "1", "state": "ZZ", "zip_code": "123", "timely": "maybe"},
            {"complaint_id": "2", "zip_code": "XXXXX"}, {"complaint_id": "3", "zip_code": "750XX"}]
    out = {r.complaint_id_num: r for r in pipeline(spark, rows).collect()}
    assert not out[1].state_valid and not out[1].zip_valid and not out[1].timely_valid
    assert out[2].zip_valid and out[3].zip_valid


def test_header_drift_detected():
    from processing.schema import EXPECTED_HEADER
    validate_header(EXPECTED_HEADER)
    validate_header(EXPECTED_HEADER + ["Consumer complaint narrative"])  # known optional column
    with pytest.raises(SchemaDriftError):
        validate_header(EXPECTED_HEADER[:-1])
    with pytest.raises(SchemaDriftError):
        validate_header(EXPECTED_HEADER + ["Brand new column"])
