"""Named MongoDB aggregation queries. The dashboard and the analysis use these
same functions, so a figure on screen can be traced to one pipeline here.

Every function takes a Filters object and returns aggregate rows only (never
individual complaints)."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, time, timezone


@dataclass
class Filters:
    start: date | None = None
    end: date | None = None              # inclusive
    loan_groups: list[str] = field(default_factory=list)
    loan_types: list[str] = field(default_factory=list)
    states: list[str] = field(default_factory=list)
    channels: list[str] = field(default_factory=list)
    issue_families: list[str] = field(default_factory=list)
    companies: list[str] = field(default_factory=list)

    def match(self) -> dict:
        m: dict = {}
        if self.start or self.end:
            rng = {}
            if self.start:
                rng["$gte"] = datetime.combine(self.start, time(0), tzinfo=timezone.utc)
            if self.end:
                rng["$lte"] = datetime.combine(self.end, time(0), tzinfo=timezone.utc)
            m["date_received"] = rng
        for fld, vals in (("loan_group", self.loan_groups), ("loan_type", self.loan_types),
                          ("state", self.states), ("submitted_via", self.channels),
                          ("issue_family", self.issue_families), ("company", self.companies)):
            if vals:
                m[fld] = {"$in": [None if v == "(missing)" else v for v in vals]}
        return m


def _run(db, pipeline):
    # No allowDiskUse: MongoDB Atlas free (M0) clusters reject it, and every
    # pipeline here groups to a few hundred rows, far below the 100 MB stage limit.
    return list(db.complaints.aggregate(pipeline))


# Q1 headline measures -----------------------------------------------------------
def headline(db, f: Filters) -> list[dict]:
    """Total complaints (distinct Complaint IDs; _id is the Complaint ID so a
    document count is a distinct count), timely %, median interval per group."""
    return _run(db, [
        {"$match": f.match()},
        {"$group": {"_id": "$loan_group", "complaints": {"$sum": 1},
                    "timely_yes": {"$sum": {"$cond": [{"$eq": ["$timely", "Yes"]}, 1, 0]}},
                    "timely_no": {"$sum": {"$cond": [{"$eq": ["$timely", "No"]}, 1, 0]}},
                    "first": {"$min": "$date_received"}, "last": {"$max": "$date_received"},
                    "median_days": {"$median": {"input": "$days_to_referral_valid", "method": "approximate"}}}},
        {"$addFields": {"timely_pct": {"$cond": [{"$gt": [{"$add": ["$timely_yes", "$timely_no"]}, 0]},
                                                  {"$multiply": [100, {"$divide": ["$timely_yes",
                                                                 {"$add": ["$timely_yes", "$timely_no"]}]}]}, None]}}},
        {"$sort": {"_id": 1}},
    ])


# Q2 monthly trend ---------------------------------------------------------------
def monthly_trend(db, f: Filters, by: str = "loan_group") -> list[dict]:
    return _run(db, [
        {"$match": f.match()},
        {"$group": {"_id": {"month": "$year_month", "key": f"${by}"}, "complaints": {"$sum": 1}}},
        {"$project": {"_id": 0, "year_month": "$_id.month", by: "$_id.key", "complaints": 1}},
        {"$sort": {"year_month": 1}},
    ])


def yearly_trend(db, f: Filters) -> list[dict]:
    return _run(db, [
        {"$match": f.match()},
        {"$group": {"_id": {"year": "$year", "g": "$loan_group"}, "complaints": {"$sum": 1}}},
        {"$project": {"_id": 0, "year": "$_id.year", "loan_group": "$_id.g", "complaints": 1}},
        {"$sort": {"year": 1, "loan_group": 1}},
    ])


# Q3 issue mix with within-group shares -------------------------------------------
def issue_mix(db, f: Filters, level: str = "issue_family") -> list[dict]:
    return _run(db, [
        {"$match": f.match()},
        {"$group": {"_id": {"g": "$loan_group", "k": f"${level}"}, "complaints": {"$sum": 1}}},
        {"$group": {"_id": "$_id.g", "group_total": {"$sum": "$complaints"},
                    "rows": {"$push": {"k": "$_id.k", "n": "$complaints"}}}},
        {"$unwind": "$rows"},
        {"$project": {"_id": 0, "loan_group": "$_id", level: "$rows.k", "complaints": "$rows.n",
                      "group_total": 1, "share_pct": {"$multiply": [100, {"$divide": ["$rows.n", "$group_total"]}]}}},
        {"$sort": {"loan_group": 1, "complaints": -1}},
    ])


def sub_issue_breakdown(db, f: Filters, issue: str) -> list[dict]:
    m = f.match()
    m["issue"] = issue
    return _run(db, [
        {"$match": m},
        {"$group": {"_id": {"g": "$loan_group", "s": {"$ifNull": ["$sub_issue", "(no sub-issue defined)"]}},
                    "complaints": {"$sum": 1}}},
        {"$project": {"_id": 0, "loan_group": "$_id.g", "sub_issue": "$_id.s", "complaints": 1}},
        {"$sort": {"loan_group": 1, "complaints": -1}},
    ])


# Q4 company response distribution + timely % ------------------------------------
def response_distribution(db, f: Filters) -> list[dict]:
    return _run(db, [
        {"$match": f.match()},
        {"$group": {"_id": {"g": "$loan_group", "r": {"$ifNull": ["$company_response", "(missing)"]}},
                    "complaints": {"$sum": 1}}},
        {"$group": {"_id": "$_id.g", "group_total": {"$sum": "$complaints"},
                    "rows": {"$push": {"r": "$_id.r", "n": "$complaints"}}}},
        {"$unwind": "$rows"},
        {"$project": {"_id": 0, "loan_group": "$_id", "company_response": "$rows.r", "complaints": "$rows.n",
                      "group_total": 1, "share_pct": {"$multiply": [100, {"$divide": ["$rows.n", "$group_total"]}]}}},
        {"$sort": {"loan_group": 1, "complaints": -1}},
    ])


def timely_by_year(db, f: Filters) -> list[dict]:
    """Timely % = valid Yes / (valid Yes + valid No). Missing/invalid reported separately."""
    return _run(db, [
        {"$match": f.match()},
        {"$group": {"_id": {"y": "$year", "g": "$loan_group"},
                    "yes": {"$sum": {"$cond": [{"$eq": ["$timely", "Yes"]}, 1, 0]}},
                    "no": {"$sum": {"$cond": [{"$eq": ["$timely", "No"]}, 1, 0]}},
                    "total": {"$sum": 1}}},
        {"$project": {"_id": 0, "year": "$_id.y", "loan_group": "$_id.g", "yes": 1, "no": 1,
                      "missing_or_invalid": {"$subtract": ["$total", {"$add": ["$yes", "$no"]}]},
                      "timely_pct": {"$cond": [{"$gt": [{"$add": ["$yes", "$no"]}, 0]},
                                               {"$multiply": [100, {"$divide": ["$yes", {"$add": ["$yes", "$no"]}]}]},
                                               None]}}},
        {"$sort": {"year": 1, "loan_group": 1}},
    ])


# Q5 receipt-to-referral interval ------------------------------------------------
def interval_stats(db, f: Filters) -> list[dict]:
    return _run(db, [
        {"$match": f.match()},
        {"$group": {"_id": "$loan_group",
                    "valid": {"$sum": {"$cond": [{"$eq": ["$interval_status", "valid"]}, 1, 0]}},
                    "negative": {"$sum": {"$cond": [{"$eq": ["$interval_status", "negative"]}, 1, 0]}},
                    "missing": {"$sum": {"$cond": [{"$in": ["$interval_status",
                                                            ["missing_date_sent", "invalid_date_sent"]]}, 1, 0]}},
                    "mean_days": {"$avg": "$days_to_referral_valid"},
                    "pct": {"$percentile": {"input": "$days_to_referral_valid", "p": [0.5, 0.9, 0.99],
                                            "method": "approximate"}},
                    "same_day": {"$sum": {"$cond": [{"$eq": ["$days_to_referral_valid", 0]}, 1, 0]}}}},
        {"$project": {"_id": 0, "loan_group": "$_id", "valid": 1, "negative": 1, "missing": 1, "mean_days": 1,
                      "median_days": {"$arrayElemAt": ["$pct", 0]}, "p90_days": {"$arrayElemAt": ["$pct", 1]},
                      "p99_days": {"$arrayElemAt": ["$pct", 2]},
                      "same_day_pct": {"$multiply": [100, {"$divide": ["$same_day", {"$max": [1, "$valid"]}]}]}}},
        {"$sort": {"loan_group": 1}},
    ])


# Q6 geography / channel / company -------------------------------------------------
def distribution(db, f: Filters, field_name: str) -> list[dict]:
    return _run(db, [
        {"$match": f.match()},
        {"$group": {"_id": {"g": "$loan_group", "k": {"$ifNull": [f"${field_name}", "(missing)"]}},
                    "complaints": {"$sum": 1}}},
        {"$group": {"_id": "$_id.g", "group_total": {"$sum": "$complaints"},
                    "rows": {"$push": {"k": "$_id.k", "n": "$complaints"}}}},
        {"$unwind": "$rows"},
        {"$project": {"_id": 0, "loan_group": "$_id", field_name: "$rows.k", "complaints": "$rows.n",
                      "group_total": 1, "share_pct": {"$multiply": [100, {"$divide": ["$rows.n", "$group_total"]}]}}},
        {"$sort": {"loan_group": 1, "complaints": -1}},
    ])


def top_companies(db, f: Filters, n: int = 10) -> list[dict]:
    return _run(db, [
        {"$match": f.match()},
        {"$group": {"_id": {"g": "$loan_group", "c": "$company"}, "complaints": {"$sum": 1},
                    "relief": {"$sum": {"$cond": [{"$in": ["$company_response",
                               ["Closed with monetary relief", "Closed with non-monetary relief"]]}, 1, 0]}},
                    "yes": {"$sum": {"$cond": [{"$eq": ["$timely", "Yes"]}, 1, 0]}},
                    "no": {"$sum": {"$cond": [{"$eq": ["$timely", "No"]}, 1, 0]}}}},
        {"$sort": {"complaints": -1}},
        {"$group": {"_id": "$_id.g", "group_total": {"$sum": "$complaints"},
                    "rows": {"$push": {"company": "$_id.c", "n": "$complaints", "relief": "$relief",
                                       "yes": "$yes", "no": "$no"}}}},
        {"$project": {"group_total": 1, "rows": {"$slice": ["$rows", n]}}},
        {"$unwind": "$rows"},
        {"$project": {"_id": 0, "loan_group": "$_id", "company": "$rows.company", "complaints": "$rows.n",
                      "share_of_group_pct": {"$multiply": [100, {"$divide": ["$rows.n", "$group_total"]}]},
                      "relief_pct": {"$multiply": [100, {"$divide": ["$rows.relief", "$rows.n"]}]},
                      "timely_pct": {"$cond": [{"$gt": [{"$add": ["$rows.yes", "$rows.no"]}, 0]},
                                               {"$multiply": [100, {"$divide": ["$rows.yes",
                                                              {"$add": ["$rows.yes", "$rows.no"]}]}]}, None]}}},
        {"$sort": {"loan_group": 1, "complaints": -1}},
    ])


def relief_by_issue_family(db, f: Filters) -> list[dict]:
    """Share of complaints closed with any relief, by loan group and issue family."""
    return _run(db, [
        {"$match": f.match()},
        {"$group": {"_id": {"g": "$loan_group", "k": "$issue_family"}, "complaints": {"$sum": 1},
                    "monetary": {"$sum": {"$cond": [{"$eq": ["$company_response", "Closed with monetary relief"]}, 1, 0]}},
                    "non_monetary": {"$sum": {"$cond": [{"$eq": ["$company_response", "Closed with non-monetary relief"]}, 1, 0]}}}},
        {"$project": {"_id": 0, "loan_group": "$_id.g", "issue_family": "$_id.k", "complaints": 1, "monetary": 1,
                      "non_monetary": 1,
                      "relief_pct": {"$multiply": [100, {"$divide": [{"$add": ["$monetary", "$non_monetary"]},
                                                                     "$complaints"]}]}}},
        {"$sort": {"loan_group": 1, "complaints": -1}},
    ])


def distinct_values(db, field_name: str) -> list:
    return sorted(v for v in db.complaints.distinct(field_name) if v is not None)


# Example queries listed in the report / README (query name -> function)
CATALOGUE = {
    "headline": headline, "monthly_trend": monthly_trend, "yearly_trend": yearly_trend,
    "issue_mix": issue_mix, "response_distribution": response_distribution, "timely_by_year": timely_by_year,
    "interval_stats": interval_stats, "top_companies": top_companies, "relief_by_issue_family": relief_by_issue_family,
}
