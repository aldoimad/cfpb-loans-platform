"""Data access for the dashboard. All figures come from the MongoDB serving
layer through database/queries.py; nothing here touches raw or curated files."""
from __future__ import annotations

from datetime import date

import pandas as pd
from pymongo.errors import PyMongoError

from config.settings import get_settings
from database import queries as Q
from ingestion.common import mongo_db

COLORS = {"Vehicle loan": "#257de0", "Personal loan": "#f47230"}
GROUPS = ["Vehicle loan", "Personal loan"]


class DatabaseUnavailable(RuntimeError):
    pass


def connect(timeout_ms: int = 3000):
    try:
        db = mongo_db(get_settings(), timeout_ms=timeout_ms)
        db.command("ping")
        return db
    except PyMongoError as exc:
        raise DatabaseUnavailable(str(exc)) from exc


def validate_filters(start: date | None, end: date | None, groups: list[str]) -> list[str]:
    """Return user-facing problems with the selection (empty list = OK)."""
    problems = []
    if start and end and start > end:
        problems.append("The start date is after the end date. Choose a valid date range.")
    if not groups:
        problems.append("No loan product is selected. Select at least one loan product.")
    return problems


def freshness(db) -> dict:
    refresh = db.pipeline_state.find_one({"_id": "serving_refresh"}) or {}
    cur = db.pipeline_state.find_one({"_id": "latest_curation"}) or {}
    last_api = db.ingestion_runs.find_one({"run_type": "api_incremental", "status": {"$regex": "^success"}},
                                          sort=[("ended_at", -1)]) or {}
    last_full = db.ingestion_runs.find_one({"run_type": "full_load", "status": "success"},
                                           sort=[("ended_at", -1)]) or {}
    hwm = db.pipeline_state.find_one({"_id": "cfpb_api_high_water_mark"}) or {}
    return {"serving_refreshed_at": refresh.get("at"), "latest_date_received": refresh.get("latest_date_received"),
            "complaints_loaded": refresh.get("complaints"), "quality_status": cur.get("status"),
            "curation_run": cur.get("run_id"), "last_api_run": last_api.get("_id"),
            "last_api_run_at": last_api.get("ended_at"), "last_full_load_at": last_full.get("ended_at"),
            "high_water_mark": hwm.get("value")}


def latest_quality_report(db) -> dict | None:
    return db.processing_runs.find_one({"status": {"$in": ["pass", "warn"]}}, sort=[("ended_at", -1)])


def date_bounds(db) -> tuple[date, date]:
    lo = db.complaints.find_one({}, {"date_received": 1}, sort=[("date_received", 1)])
    hi = db.complaints.find_one({}, {"date_received": 1}, sort=[("date_received", -1)])
    if not lo or not hi:
        return date(2011, 12, 1), date.today()
    return lo["date_received"].date(), hi["date_received"].date()


def options(db) -> dict:
    return {f: Q.distinct_values(db, f) for f in
            ("loan_type", "state", "submitted_via", "issue_family", "company")}


def df(rows) -> pd.DataFrame:
    return pd.DataFrame(rows)
