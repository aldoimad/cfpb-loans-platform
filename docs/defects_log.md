# Defects found and corrected

| # | Found by | Symptom | Cause | Fix | Evidence |
|---|---|---|---|---|---|
| D1 | First full run on 19.5 M rows | Spark job projected to run longer than 30 minutes (4 of 45 tasks after ~3 min) | Every raw row was standardised (15 regex/trim operations) before the scope filter | Filter on trimmed `product` first. Only the ~220k loan-family rows are standardised; the other rows are counted as out of scope in one cheap pass | Full curation now finishes in about 1.5–2 minutes on 2 cores (`docs/artefacts/logs/spark_full_run.log`) |
| D2 | Index benchmark output | The "plan after" column listed indexes the optimiser had rejected | The explain parser collected stages from `rejectedPlans` as well | Read stages only from `winningPlan` | `docs/artefacts/index_benchmark.json` |
| D3 | Quality report review | 3,686 ZIP codes counted as invalid | The CFPB fully masks some ZIPs as `XXXXX`; the regex accepted only partial masks | Accept `XXXXX` as a valid masked value | `zip_invalid_format` fell from 3,687 to 1 |
| D4 | Re-loading after D3 | MongoDB loader reported all documents "unchanged", so the corrected `zip_valid` flags never reached the serving layer | The change detector compared `record_hash`, which covers source fields only | Compare a `content_hash` over every curated field | Reload replaced 192,869 documents once, then 0 on the next run (`mongo_reload_idempotence.log`) |
| D5 | Failure-path demo | A failed API run reported `retry_count: 0` after 2 retries | Retries were lost when `get_page` raised | `CollectorError` carries its retry count, and the run log adds it | Demo step 5b in `incremental_demo.log` |
| D6 | Completeness review | 20,484 sub-issues reported "missing where defined" | Applicability was judged per issue label, but the same label (e.g. *Managing the loan or lease*) had no sub-issues under the 2012-17 taxonomy | Judge applicability per (product, issue) | `missing_where_defined` = 0, `not_applicable_by_design` = 77,743 |
| D7 | Dashboard screenshot review | Legend order differed between charts (Personal loan before Vehicle loan) | Plotly orders by first appearance | Fixed `category_orders` for loan_group | `docs/screenshots/` |

## Known bad test records (development sample)

`tests/fixtures/dev_sample.csv` contains 8 deliberately bad rows, built by `ingestion/make_dev_sample.py`. `tests/test_quality.py::test_dev_sample_known_bad_records_detected_and_reconciled` asserts that each one is caught:

| Row | Defect | Detected as |
|---|---|---|
| BAD-1 | date 2023-02-30 | quarantined `invalid_date_received` |
| BAD-2 | empty Complaint ID | quarantined `missing_complaint_id` |
| BAD-3 | exact duplicate | removed by dedup (`duplicates_removed`) |
| BAD-4 | conflicting duplicate | removed by dedup and counted in `duplicate_ids_with_conflicting_values` |
| BAD-5 | sent before received | kept and flagged `interval_status = negative` |
| BAD-6 | state "ZZ", timely "yes" | state flagged invalid; timely normalised to "Yes" |
| BAD-7 | received 2099-01-01 | quarantined `date_received_in_future` |
| BAD-8 | Complaint ID "ABC123" | quarantined `invalid_complaint_id` |
