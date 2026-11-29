"""MongoDB collections, validator and indexes for the serving layer.

Collections
  complaints        one document per curated complaint (_id = Complaint ID)
  agg_monthly       month x loan_group x loan_type measures (overview, trends)
  agg_issue         year x loan_group x loan_type x issue_family x issue x sub_issue
  agg_response      year x loan_group x loan_type x company_response x timely
  agg_state         year x loan_group x state
  agg_channel       year x loan_group x submitted_via
  agg_company       loan_group x company
  ingestion_runs    collector / full-load run log (written by ingestion)
  processing_runs   Spark run reports (written by processing)
  serving_loads     MongoDB load reports (written here)
  pipeline_state    high-water mark, processed API runs, latest refresh
  raw_manifests     copy of raw-layer manifests

Date type: date_received and date_sent_to_company are BSON Date values at
00:00 UTC. The CFPB publishes calendar dates without a time or time zone, so
midnight UTC is a convention; it enables native range queries and $dateTrunc.
"""
from pymongo import ASCENDING, IndexModel
from pymongo.errors import OperationFailure

COMPLAINTS_VALIDATOR = {
    "$jsonSchema": {
        "bsonType": "object",
        "required": ["_id", "complaint_id", "date_received", "loan_group", "loan_type", "product",
                     "year", "year_month", "record_hash"],
        "properties": {
            "_id": {"bsonType": "long"},
            "complaint_id": {"bsonType": "long"},
            "date_received": {"bsonType": "date"},
            "date_sent_to_company": {"bsonType": ["date", "null"]},
            "year": {"bsonType": "int"},
            "month": {"bsonType": "int"},
            "year_month": {"bsonType": "string", "pattern": "^[0-9]{4}-[0-9]{2}$"},
            "loan_group": {"enum": ["Vehicle loan", "Personal loan"]},
            "loan_type": {"enum": ["Vehicle loan", "Vehicle lease", "Installment loan", "Personal line of credit"]},
            "timely": {"bsonType": ["string", "null"]},
            "timely_flag": {"bsonType": ["bool", "null"]},
            "days_to_referral": {"bsonType": ["int", "null"]},
            "days_to_referral_valid": {"bsonType": ["int", "null"]},
            "interval_status": {"enum": ["valid", "negative", "missing_date_sent", "invalid_date_sent"]},
            "record_hash": {"bsonType": "string"},
        },
    }
}

COMPLAINT_INDEXES = [
    IndexModel([("complaint_id", ASCENDING)], unique=True, name="ux_complaint_id"),
    IndexModel([("date_received", ASCENDING)], name="ix_date"),
    IndexModel([("loan_group", ASCENDING), ("date_received", ASCENDING)], name="ix_group_date"),
    IndexModel([("loan_type", ASCENDING), ("date_received", ASCENDING)], name="ix_type_date"),
    IndexModel([("loan_group", ASCENDING), ("issue_family", ASCENDING), ("date_received", ASCENDING)],
               name="ix_group_issuefamily_date"),
    IndexModel([("state", ASCENDING), ("date_received", ASCENDING)], name="ix_state_date"),
    IndexModel([("submitted_via", ASCENDING), ("date_received", ASCENDING)], name="ix_channel_date"),
    IndexModel([("company", ASCENDING), ("loan_group", ASCENDING)], name="ix_company_group"),
]

AGG_INDEXES = {
    "agg_monthly": [IndexModel([("loan_group", ASCENDING), ("year_month", ASCENDING)], name="ix_group_month")],
    "agg_issue": [IndexModel([("loan_group", ASCENDING), ("year", ASCENDING)], name="ix_group_year")],
    "agg_response": [IndexModel([("loan_group", ASCENDING), ("year", ASCENDING)], name="ix_group_year")],
    "agg_state": [IndexModel([("loan_group", ASCENDING), ("state", ASCENDING)], name="ix_group_state")],
    "agg_channel": [IndexModel([("loan_group", ASCENDING), ("year", ASCENDING)], name="ix_group_year")],
    "agg_company": [IndexModel([("loan_group", ASCENDING), ("complaints", -1)], name="ix_group_count")],
}


def ensure_complaints_collection(db):
    if "complaints" not in db.list_collection_names():
        db.create_collection("complaints", validator=COMPLAINTS_VALIDATOR, validationLevel="strict")
    else:
        try:
            db.command("collMod", "complaints", validator=COMPLAINTS_VALIDATOR, validationLevel="strict")
        except OperationFailure:
            pass  # some managed tiers restrict collMod; the validator set at creation stays in force


def ensure_indexes(db):
    db.complaints.create_indexes(COMPLAINT_INDEXES)
    for coll, idx in AGG_INDEXES.items():
        if coll in db.list_collection_names():
            db[coll].create_indexes(idx)
    db.ingestion_runs.create_index([("run_type", ASCENDING), ("started_at", -1)], name="ix_type_started")
