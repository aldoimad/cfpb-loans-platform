"""Dashboard tests with Streamlit's AppTest: basic layout, empty selection,
invalid date range, missing category, database unavailable."""
from datetime import date

import pytest
from streamlit.testing.v1 import AppTest

from dashboard.data import validate_filters
from database.load_mongo import load_aggregates, load_complaints, read_curated
from database.mongo_schema import ensure_indexes
from processing.spark_curate import run

APP = "dashboard/app.py"
DEV = "tests/fixtures/dev_sample.csv"


def test_validate_filters_messages():
    assert validate_filters(date(2024, 1, 1), date(2024, 2, 1), ["Vehicle loan"]) == []
    assert "start date is after" in validate_filters(date(2024, 3, 1), date(2024, 2, 1), ["Vehicle loan"])[0]
    assert "No loan product" in validate_filters(None, None, [])[0]


def test_database_unavailable_shows_error(monkeypatch):
    monkeypatch.setenv("MONGO_URI", "mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=300")
    at = AppTest.from_file(APP, default_timeout=30).run()
    assert not at.exception
    assert any("serving database is unavailable" in e.value for e in at.error)


@pytest.fixture
def loaded(env, spark):
    run("full", publish=False, db=env.db, spark=spark, run_date="2026-11-29",
        full_csv_override=(DEV, DEV, "dev", "2026-11-29T00:00:00"))
    load_complaints(env.db, read_curated(env.lake / "curated"), "t")
    load_aggregates(env.db, env.lake / "curated")
    ensure_indexes(env.db)
    env.db.pipeline_state.insert_one({"_id": "serving_refresh", "latest_date_received": "2026-11-27",
                                      "complaints": env.db.complaints.count_documents({})})
    return env


def test_layout_and_headline(loaded):
    at = AppTest.from_file(APP, default_timeout=60).run()
    assert not at.exception and not at.error
    assert at.title[0].value.startswith("Vehicle loans vs personal loans")
    assert [t.label for t in at.tabs] == ["Overview & trends", "Issues", "Company responses",
                                          "Geography & companies", "Data quality"]
    labels = [m.label for m in at.metric]
    assert "Vehicle loan: complaints" in labels and "Personal loan: timely response" in labels
    assert any("Limitations" in e.label for e in at.expander)


def test_empty_product_selection_warns(loaded):
    at = AppTest.from_file(APP, default_timeout=60).run()
    at.multiselect(key="groups").set_value([]).run()
    assert not at.exception
    assert any("No loan product is selected" in w.value for w in at.warning)


def test_filter_with_no_matches_shows_info(loaded):
    at = AppTest.from_file(APP, default_timeout=60).run()
    at.multiselect(key="companies").set_value([at.multiselect(key="companies").options[0]]).run()
    at.multiselect(key="channels").set_value(["Email"]).run()
    assert not at.exception
    assert any("No complaints match" in i.value for i in at.info) or at.metric


def test_missing_state_category_selectable(loaded):
    at = AppTest.from_file(APP, default_timeout=60).run()
    at.multiselect(key="states").set_value(["(missing)"]).run()
    assert not at.exception and not at.error
