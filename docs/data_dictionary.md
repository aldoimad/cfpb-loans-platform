# Data dictionary and schema

## 1. Raw layer

| Object | Path (MinIO bucket `cfpb-lake`) | Format |
|---|---|---|
| Historical archive (original) | `raw/cfpb/full_load/ingest_date=YYYY-MM-DD/complaints.csv.zip` | ZIP, byte-identical to the CFPB download |
| Historical extract | `raw/cfpb/full_load/ingest_date=YYYY-MM-DD/complaints.csv` | CSV, 15 columns, header row |
| Full-load manifest | `.../manifest.json` | source URL, ingest timestamp, sizes, SHA-256 of zip and csv, record count, header, date range |
| API responses | `raw/cfpb/api/ingest_date=YYYY-MM-DD/run_id=<id>/response_<day>_p<page>.json` | JSON exactly as returned |
| API run manifest | `.../run_id=<id>/manifest.json` | window, pages, records, object list |
| Run logs | `logs/run_type=<type>/ingest_date=D/<run_id>.json` and MongoDB `ingestion_runs` | run metadata |

Raw objects are **write-once**. A key is never overwritten with different content.

### Source fields (CSV header → canonical name)

| CSV column | Canonical | Raw type | Notes |
|---|---|---|---|
| Date received | `date_received` | string `YYYY-MM-DD` | parsed to date; invalid, future or pre-CFPB dates are quarantined |
| Product | `product` | string | label preserved; drives scope rules |
| Sub-product | `sub_product` | string | label preserved |
| Issue | `issue` | string | label preserved |
| Sub-issue | `sub_issue` | string | some issues have no sub-issue by design |
| Company public response | `company_public_response` | string | optional |
| Company | `company` | string | |
| State | `state` | string | upper-cased; validity checked against 50 states, DC, territories and military codes |
| ZIP code | `zip_code` | string | optional; CFPB masks some ZIPs as `123XX` or `XXXXX` |
| Tags | `tags` | string | "Older American", "Servicemember" or both |
| Submitted via | `submitted_via` | string | Web, Phone, Referral, Postal mail, Fax, Email |
| Date sent to company | `date_sent_to_company` | string | parsed to date |
| Company response to consumer | `company_response` | string | |
| Timely response? | `timely` | string | normalised to Yes/No |
| Complaint ID | `complaint_id` | string | must be 1–12 digits; cast to long |

API `_source` fields use the canonical snake_case names, except `company_response` and `timely`, which map directly. API dates are timestamps, truncated to `YYYY-MM-DD`.

## 2. Curated layer

The curated layer is Parquet at `curated/complaints/option=6/year=YYYY/month=MM/`, one row per Complaint ID.

| Field | Type | Description |
|---|---|---|
| complaint_id | long | stable business key (unique) |
| date_received, date_sent_to_company | date | parsed dates |
| year, month, quarter | int | derived from date_received |
| year_month, year_quarter | string | `2026-11`, `2026-Q4` |
| loan_group | string | **analytical**: Vehicle loan / Personal loan |
| loan_type | string | **analytical**: Vehicle loan, Vehicle lease, Installment loan, Personal line of credit |
| taxonomy_era | string | 2012-2017 / 2017-2023 / 2023+ / 2017+ taxonomy, from product label |
| product, sub_product, issue, sub_issue | string | **original CFPB labels** |
| issue_family | string | **analytical** harmonised issue family (mapping in `config/scope_option6.json`) |
| issue_mapped | bool | false if the issue is not in the mapping (quality check) |
| company, company_public_response, company_response | string | source values |
| response_outcome | string | readable grouping of company_response |
| timely | string | Yes / No |
| timely_flag | bool | true = Yes, false = No, null = missing/invalid |
| timely_valid, state_valid, zip_valid | bool | validity flags |
| state, zip_code, submitted_via, tags | string | source values |
| tag_older_american, tag_servicemember | bool | parsed tags |
| days_to_referral | int | date_sent − date_received (may be negative) |
| days_to_referral_valid | int | as above, null unless `interval_status = valid` |
| interval_status | string | valid, negative, missing_date_sent, invalid_date_sent |
| record_hash | string | SHA-256 of the 15 standardised source fields |
| copies_seen | int | number of raw copies of this ID merged by deduplication |
| source_type, source_run_id, source_object, ingested_at | lineage | which raw object and run supplied the retained version |
| option | int | 6 |

**Deduplication rule.** When the same Complaint ID appears more than once, these tie-breaks are applied in order:

1. The latest `ingested_at` wins.
2. Then API beats the full archive.
3. Then the record with more non-null fields wins.
4. Then the later `date_sent_to_company` wins.
5. Then the lowest `record_hash` wins, which makes the result deterministic.

The retained row records `copies_seen`. Conflicting versions are counted in the quality report as `duplicate_ids_with_conflicting_values`.

**Quarantine.** In-scope rows with a missing or invalid Complaint ID, or an invalid, future or pre-CFPB `date_received`, are written to `quarantine/run_id=<id>/rejected.parquet` with a `reject_reason`. They are counted in the reconciliation and never curated.

## 3. Serving layer (MongoDB)

`complaints` documents hold the curated fields plus `_id` (= complaint_id, Int64), `content_hash`, `load_run_id` and `loaded_at`. Dates are BSON `Date` at 00:00 UTC. A `$jsonSchema` validator enforces types and enums (`database/mongo_schema.py`).

| Collection | Grain | Used by |
|---|---|---|
| complaints | one complaint | all filtered dashboard views (aggregation pipelines only) |
| agg_monthly | year_month × loan_group × loan_type | overview, trend checks |
| agg_issue | year × loan_group × loan_type × issue_family × issue × sub_issue | issue composition |
| agg_response | year × loan_group × loan_type × company_response × timely | responses |
| agg_state / agg_channel | year × loan_group × state / channel | geography / channel |
| agg_company | loan_group × company | company comparison |
| ingestion_runs, processing_runs, serving_loads, pipeline_state, raw_manifests | operational | freshness indicator, lineage, high-water mark |

Indexes on `complaints`:

| Index | Fields |
|---|---|
| `ux_complaint_id` | complaint_id, unique |
| `ix_date` | date_received |
| `ix_group_date` | loan_group, date_received |
| `ix_type_date` | loan_type, date_received |
| `ix_group_issuefamily_date` | loan_group, issue_family, date_received |
| `ix_state_date` | state, date_received |
| `ix_channel_date` | submitted_via, date_received |
| `ix_company_group` | company, loan_group |

Each index matches one dashboard filter combination. Equality fields come first and the date range last.
