"""Explicit schemas for the two raw inputs and the canonical column names."""
from pyspark.sql.types import (ArrayType, LongType, StringType, StructField, StructType)

# Official CSV header (2026 export) -> canonical snake_case name.
CSV_COLUMNS = [
    ("Date received", "date_received"),
    ("Product", "product"),
    ("Sub-product", "sub_product"),
    ("Issue", "issue"),
    ("Sub-issue", "sub_issue"),
    ("Company public response", "company_public_response"),
    ("Company", "company"),
    ("State", "state"),
    ("ZIP code", "zip_code"),
    ("Tags", "tags"),
    ("Submitted via", "submitted_via"),
    ("Date sent to company", "date_sent_to_company"),
    ("Company response to consumer", "company_response"),
    ("Timely response?", "timely"),
    ("Complaint ID", "complaint_id"),
]
# Columns the CFPB has published in other releases. If present they are
# tolerated (and dropped) rather than silently shifting positions.
OPTIONAL_CSV_COLUMNS = {"Consumer complaint narrative", "Consumer consent provided?", "Consumer disputed?"}

EXPECTED_HEADER = [c for c, _ in CSV_COLUMNS]
CANONICAL = [n for _, n in CSV_COLUMNS]

# Every raw field is read as a string so that invalid values can be detected and
# reported instead of being turned into nulls by the CSV reader.
def csv_schema(header: list[str]) -> StructType:
    return StructType([StructField(h, StringType(), True) for h in header])


API_SOURCE_SCHEMA = StructType([
    StructField("complaint_id", StringType()),
    StructField("date_received", StringType()),
    StructField("date_sent_to_company", StringType()),
    StructField("product", StringType()),
    StructField("sub_product", StringType()),
    StructField("issue", StringType()),
    StructField("sub_issue", StringType()),
    StructField("company", StringType()),
    StructField("company_public_response", StringType()),
    StructField("company_response", StringType()),
    StructField("state", StringType()),
    StructField("zip_code", StringType()),
    StructField("tags", StringType()),
    StructField("submitted_via", StringType()),
    StructField("timely", StringType()),
])

API_PAGE_SCHEMA = StructType([
    StructField("hits", StructType([
        StructField("hits", ArrayType(StructType([StructField("_source", API_SOURCE_SCHEMA)]))),
    ])),
])

LINEAGE = ["source_type", "source_run_id", "source_object", "ingested_at"]

VALID_STATES = set("""AL AK AZ AR CA CO CT DE DC FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV NH NJ
NM NY NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY AS GU MP PR VI UM FM MH PW AA AE AP""".split())
