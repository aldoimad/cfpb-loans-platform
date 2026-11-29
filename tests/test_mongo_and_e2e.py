"""MongoDB tests (safe upserts, unique index, correct aggregates, index use) and
the end-to-end test: dev sample -> raw store -> Spark -> MongoDB -> dashboard
queries, then an incremental API run and a replay that must not inflate counts."""
from datetime import date

import pandas as pd
import pyarrow.dataset as ds
import pytest
from bson.int64 import Int64
from pymongo.errors import DuplicateKeyError, WriteError

from config.settings import get_settings
from database import queries as Q
from database.load_mongo import load_aggregates, load_complaints, read_curated
from database.mongo_schema import ensure_indexes
from ingestion import api_collector as C
from ingestion.common import set_high_water_mark
from processing.spark_curate import run

DEV = "tests/fixtures/dev_sample.csv"


@pytest.fixture
def curated(env, spark):
    rep = run("full", publish=False, db=env.db, spark=spark, run_date="2026-11-29",
              full_csv_override=(DEV, DEV, "dev", "2026-11-29T00:00:00"))
    return rep


def load(env):
    df = read_curated(env.lake / "curated")
    stats = load_complaints(env.db, df, "test-load")
    load_aggregates(env.db, env.lake / "curated")
    ensure_indexes(env.db)
    return df, stats


def test_safe_repeated_load_and_unique_index(env, curated):
    df, first = load(env)
    assert first["inserted"] == curated["reconciliation"]["curated"] == len(df)
    _, second = load(env)
    assert second["inserted"] == 0 and second["replaced"] == 0 and second["unchanged"] == len(df)
    assert env.db.complaints.count_documents({}) == len(df)
    doc = env.db.complaints.find_one()
    clone = {**doc, "_id": Int64(999999999)}  # same complaint_id, different _id
    with pytest.raises(DuplicateKeyError):
        env.db.complaints.insert_one(clone)


def test_validator_rejects_bad_document(env, curated):
    load(env)
    with pytest.raises(WriteError):
        env.db.complaints.insert_one({"_id": Int64(5), "complaint_id": Int64(5), "date_received": "2024-01-01"})


def test_aggregates_match_curated_counts(env, curated):
    df, _ = load(env)
    monthly = pd.DataFrame(list(env.db.agg_monthly.find()))
    assert monthly.complaints.sum() == len(df)
    head = {r["_id"]: r["complaints"] for r in Q.headline(env.db, Q.Filters())}
    assert head == df.groupby("loan_group").size().to_dict()
    fam = pd.DataFrame(Q.issue_mix(env.db, Q.Filters()))
    assert fam.groupby("loan_group").share_pct.sum().round(6).eq(100).all()
    # timely % definition: yes / (yes + no)
    t = Q.headline(env.db, Q.Filters(loan_groups=["Vehicle loan"]))[0]
    assert abs(t["timely_pct"] - 100 * t["timely_yes"] / (t["timely_yes"] + t["timely_no"])) < 1e-9


def test_representative_query_uses_index(env, curated):
    load(env)
    exp = env.db.command({"explain": {"aggregate": "complaints", "cursor": {}, "pipeline": [
        {"$match": {"loan_group": "Vehicle loan", "date_received": {"$gte": pd.Timestamp("2020-01-01", tz="UTC")}}},
        {"$group": {"_id": "$year_month", "n": {"$sum": 1}}}]}, "verbosity": "queryPlanner"})
    assert "IXSCAN" in str(exp) and "COLLSCAN" not in str(exp.get("queryPlanner", exp))


def test_filters_empty_and_missing_category(env, curated):
    load(env)
    assert Q.headline(env.db, Q.Filters(states=["NO_SUCH_STATE"])) == []
    missing = Q.headline(env.db, Q.Filters(states=["(missing)"]))
    n_missing = env.db.complaints.count_documents({"state": None})
    assert sum(r["complaints"] for r in missing) == n_missing


def test_end_to_end_with_incremental_and_replay(env, spark, mock_api, monkeypatch, tmp_path):
    # ---- full load of the dev sample through Spark into MongoDB
    rep = run("full", publish=False, db=env.db, spark=spark, run_date="2026-11-29",
              full_csv_override=(DEV, DEV, "dev", "2026-11-29T00:00:00"))
    df, _ = load(env)
    n0 = env.db.complaints.count_documents({})
    assert n0 == rep["reconciliation"]["curated"] == len(df)
    dash0 = {r["_id"]: r["complaints"] for r in Q.headline(env.db, Q.Filters())}

    # ---- incremental API run over the same records (served by the mock API)
    in_scope = pd.read_csv(DEV, dtype=str)
    window = in_scope[(in_scope["Date received"] >= "2024-01-01") & (in_scope["Date received"] <= "2024-12-31")]
    api_csv = tmp_path / "api.csv"
    window.to_csv(api_csv, index=False)
    url = mock_api(api_csv, fail_first=1)                       # also exercises a retry
    monkeypatch.setenv("CFPB_API_URL", url)
    set_high_water_mark(env.db, "2024-12-31", "seed")
    client = C.CFPBApiClient(url, timeout=5, max_retries=2, backoff_base=0.01)
    run_doc = C.collect("2024-01-01", "2024-12-31", today=date(2026, 11, 29), client=client,
                        store=env.store, db=env.db)
    assert run_doc["status"] == "success" and run_doc["retry_count"] == 1
    inc = run("incremental", publish=False, db=env.db, spark=spark, run_date="2026-11-29", store=env.store)
    assert inc["reconciliation"]["difference"] == 0
    assert inc["reconciliation"]["curated"] == n0                # overlap did not inflate
    load(env)
    assert env.db.complaints.count_documents({}) == n0

    # ---- replay the same raw responses
    rep2 = run("incremental", [run_doc["_id"]], publish=False, db=env.db, spark=spark, run_date="2026-11-29",
               store=env.store)
    _, st = load(env)
    assert rep2["reconciliation"]["curated"] == n0 and st["inserted"] == 0 and st["replaced"] == 0
    assert {r["_id"]: r["complaints"] for r in Q.headline(env.db, Q.Filters())} == dash0
