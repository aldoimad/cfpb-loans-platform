# Public Banking Complaints Data Platform: Option 6, Vehicle loans vs personal loans

020IABDM2 Big Data Frameworks, hands-on Master's project.

This platform collects the public **CFPB Consumer Complaint Database**, preserves the source data, curates it with **Apache Spark**, serves it from **MongoDB** (Atlas or local) and presents it in **Streamlit**. The project compares **vehicle loans and leases** with **personal loans** (installment loans and personal lines of credit), excluding payday loans, by **issue profile** and **company response**.

![architecture](docs/architecture.png)

| Layer | Tool | Code | Output |
|---|---|---|---|
| Collection | Python (`requests`) | `ingestion/historical_load.py`, `ingestion/api_collector.py`, `ingestion/scheduler.py` | raw objects, manifests, run log, high-water mark |
| Raw storage | MinIO | `ingestion/common.py` (`RawStore`, write-once) | `raw/cfpb/...` |
| Processing | PySpark 4.0 | `processing/spark_curate.py`, `transforms.py`, `quality.py` | curated Parquet, aggregates, quarantine, quality report |
| Serving | MongoDB 8 / Atlas | `database/load_mongo.py`, `mongo_schema.py`, `queries.py` | `complaints` + `agg_*` collections |
| Analysis | pandas + MongoDB aggregations | `analytics/analysis.py`, `analytics/METRICS.md` | `analytics/outputs/` |
| Visualisation | Streamlit + Plotly | `dashboard/app.py` | 5 views, 7 filters |
| Operations | Docker Compose, pytest | `docker-compose.yml`, `Dockerfile`, `Makefile`, `tests/` | 58 tests |

---

## 1. Prerequisites

| Need | Version used | Notes |
|---|---|---|
| Docker + Docker Compose v2 | any recent | recommended route |
| *or* Python | 3.11–3.13 | local route |
| *and* Java | 17 or 21 | required by PySpark 4.0 |
| MongoDB | Atlas cluster (M0 is enough) or local 8.0 | the serving layer holds ~260 MB of data and ~20 MB of indexes, within the M0 512 MB limit |
| MinIO | `minio/minio` image or binary | raw and curated object storage |
| Disk | ~20 GB free | archive ZIP (0.37 GB) + extracted CSV (5.9 GB) in MinIO + local Spark mirror |
| RAM | 8 GB | Spark driver uses 4 GB (`SPARK_DRIVER_MEMORY`) |

## 2. Configuration

```bash
cp config/.env.example .env      # .env is git-ignored
```

Edit `.env`:

- **MongoDB Atlas (preferred):** `MONGO_URI=mongodb+srv://<user>:<password>@<cluster>.mongodb.net/?retryWrites=true&w=majority`. In Atlas, add your IP address under *Network Access* and create a database user with `readWrite` on `MONGO_DB`.
- **Local MongoDB:** keep `MONGO_URI=mongodb://mongo:27017` (Docker) or `mongodb://localhost:27017` (local Python), and start the `localdb` profile.
- Set `MINIO_ACCESS_KEY` and `MINIO_SECRET_KEY` to your own values. They become the MinIO root credentials in Compose.
- Collector settings: `API_PAGE_SIZE` (500), `API_TIMEOUT_SECONDS` (60), `API_MAX_RETRIES` (4), `API_OVERLAP_DAYS` (30), `API_MAX_WINDOW_DAYS` (45), `SCHEDULE_HOURS` (12).

The scope and analytical mappings are in `config/scope_option6.json`, and the quality thresholds are in `config/quality_thresholds.json`. Both are version-controlled, and the thresholds were fixed before the results were interpreted.

## 3. Start, stop, reset

```bash
docker compose build
docker compose up -d minio dashboard               # Atlas users
docker compose --profile localdb up -d             # local MongoDB users (starts mongo too)
docker compose ps
docker compose logs -f pipeline
docker compose stop                                # stop, keep data
docker compose down                                # remove containers, keep volumes
docker compose down -v                             # FULL RESET: also deletes MinIO + local Mongo volumes
make reset                                         # remove local working copies (lake/curated, quality, quarantine)
```

- Dashboard: http://localhost:8501
- MinIO console: http://localhost:9001

## 4. Run the platform

Run every command from the repository root. With Docker, prefix each one with `docker compose run --rm pipeline`.

### 4.1 Historical load (once, then occasionally)

```bash
python -m ingestion.historical_load                       # downloads files.consumerfinance.gov/ccdb/complaints.csv.zip
python -m ingestion.historical_load --from-file complaints.csv.zip   # register a ZIP you already downloaded
```

The load stores the ZIP and the extracted CSV under `raw/cfpb/full_load/ingest_date=YYYY-MM-DD/` and writes `manifest.json` (URL, timestamp, sizes, SHA-256, 19,529,608 records in the delivered run). It also initialises the API high-water mark to the archive's latest `date_received`. Re-running on the same day with the same file changes nothing. A different file never overwrites the old one; it goes to `.../run_id=<id>/`.

### 4.2 Curate (Spark)

```bash
python -m processing.spark_curate --mode full          # rebuild curated from latest archive + all API runs
python -m processing.spark_curate --mode incremental   # merge API runs not yet processed
python -m processing.spark_curate --mode incremental --api-run-id <run_id>   # replay one run
```

Exit codes:

| Code | Meaning |
|---|---|
| 0 | pass or warn |
| 2 | quality gate failed. Nothing was published; MongoDB and the high-water mark are untouched |
| 1 | error |

The reconciliation is printed and saved in `quality/run_id=<id>/quality_report.json`.

### 4.3 Load MongoDB

```bash
python -m database.load_mongo
```

The loader inserts new IDs, replaces changed ones (by `content_hash`), skips unchanged ones and deletes IDs no longer curated. It rebuilds the `agg_*` collections through a temporary collection and an atomic rename. It refuses to load if the latest curation failed its quality gate.

### 4.4 Analysis, queries, benchmark

```bash
python -m analytics.analysis              # analytics/outputs/*.csv, fig*.png, findings.json
python -m database.export_query_examples  # docs/query_examples.md
python -m database.benchmark_indexes      # docs/artefacts/index_benchmark.json
```

### 4.5 Dashboard

```bash
streamlit run dashboard/app.py
```

## 5. Schedule and incremental logic

The `pipeline` Compose service runs `python -m ingestion.scheduler`. Every `SCHEDULE_HOURS` (12) it runs one cycle: **collect → Spark incremental → load**. A manual trigger runs the same code: `python -m ingestion.scheduler --once` (or `make cycle`). The cron alternative is `0 */12 * * * cd /repo && python -m ingestion.scheduler --once`.

The collector works as follows.

- **Date field:** `date_received`.
- **Window:** `start = HWM − API_OVERLAP_DAYS`, `end = min(today, HWM + API_MAX_WINDOW_DAYS)`. The window is split into **one-day slices**, each paged with `frm/size`, so no request approaches the API's 10,000-result paging limit.
- **Raw first:** each response is written to `raw/cfpb/api/ingest_date=D/run_id=R/response_<day>_p<page>.json` **before** it is parsed. An empty slice is stored too, and an all-empty run is `success_empty`, which is distinct from `failed`.
- **Retries:** timeouts, connection errors and HTTP 429/5xx are retried with exponential back-off up to `API_MAX_RETRIES`. Other 4xx codes fail immediately. A malformed payload fails the run (its raw body is kept).
- **High-water mark** (`pipeline_state._id = cfpb_api_high_water_mark`): advanced to `end` **only after** every slice succeeded. A failed run leaves it untouched, so the next cycle repeats the window.
- **Overlap and duplicates:** the 30-day overlap catches late-published complaints. The CFPB publishes a complaint once the company responds or after 15 days. Spark deduplicates by Complaint ID: the latest ingested version wins, then API over archive, then the more complete record, then the later sent date. MongoDB upserts by `_id`.
- **Older revisions:** revisions to records older than the overlap are not seen by the incremental path. The documented reconciliation is to re-register a new full archive monthly (`historical_load` + `spark_curate --mode full`). The full rebuild replaces every record with its latest version, and `scope_exit_removed` handles complaints whose product changed out of scope.

The run log is stored in MongoDB `ingestion_runs` and mirrored to MinIO `logs/`. Each run records its run ID, start and end time, endpoint, non-secret parameters, window, per-page pagination state, status, retry count, raw object paths and record counts.

## 6. Testing

```bash
python -m pytest -q tests          # 58 tests, about 4.5 min (Spark start-up dominates)
```

| File | Covers |
|---|---|
| `test_collector.py` | known window and parameters, pagination, timeout retry, HTTP 5xx exhaustion, non-retryable 4xx, empty response, malformed payload, repeated request, high-water-mark rules, write-once raw store |
| `test_transforms.py` | invalid and missing dates and IDs, null-like tokens, every scope rule including historical labels, issue families, exact and conflicting duplicates, tie-breaks, intervals, validity flags, header drift |
| `test_quality.py` | thresholds (fail vs warn), freshness, and the dev sample's 8 known-bad records detected with reconciliation balanced |
| `test_mongo_and_e2e.py` | safe repeated loads, unique index, `$jsonSchema` validator, aggregates match curated counts, index use, empty and missing-category filters, and the **end-to-end** test: dev sample → Spark → MongoDB → dashboard queries → incremental API run (with injected 503) → replay, with no inflation |
| `test_dashboard.py` | layout, empty selection, no-match filter, `(missing)` state, database unavailable |

MongoDB tests create and drop throw-away databases `cfpb_test_*`. They are skipped if MongoDB is unreachable (set `TEST_MONGO_URI`). MinIO is replaced in tests by a filesystem store with the same interface.

**Development sample:** `tests/fixtures/dev_sample.csv` holds 3,008 real rows drawn with a fixed seed, plus 8 known-bad rows. Rebuild it with `python -m ingestion.make_dev_sample --csv <complaints.csv> --out tests/fixtures/dev_sample.csv`. The full dataset is never committed (see `.gitignore`).

**Offline API double:** `python -m ingestion.dev_mock_api --csv tests/fixtures/api_window_records.csv --port 8765 [--fail-first N]`, then set `CFPB_API_URL=http://127.0.0.1:8765/`. It serves real archive records in the API's JSON shape and can inject failures. It is for development, tests and demos only; it is never part of the scheduled production path.

## 7. Recovery

| Situation | What happens / what to do |
|---|---|
| API down or slow | Run marked `failed`, HWM not advanced. The next cycle retries the same window automatically. Check with `db.ingestion_runs.find({status:"failed"})`. |
| Spark quality gate fails | Exit code 2. Nothing is published, and MongoDB still serves the previous good version. Read `quality/run_id=<id>/quality_report.json` → `quality_gate.checks`, fix the cause, rerun. |
| Bad curated output published | The previous curated version is kept locally at `lake/curated/complaints/_previous_option=6`. Rename it back, then rerun `load_mongo`. Or rebuild deterministically with `spark_curate --mode full`. |
| MongoDB lost or Atlas cluster changed | Point `MONGO_URI` at the new cluster and run `load_mongo`. It rebuilds the collections and indexes from the curated layer. Run state (HWM, run logs) is re-created on the next load. To restore the exact HWM, re-run `historical_load --from-file` or set it with `ingestion.common.set_high_water_mark`. |
| MinIO volume lost | Raw objects can be re-downloaded. Run `historical_load`, then `spark_curate --mode full`. Historical API responses are not recoverable from the CFPB as they were. The full archive contains the same records, so curated counts are unaffected. |
| Disk full | Remove `lake/raw_mirror` (a cache of MinIO objects; it is re-staged on demand) and old `lake/quarantine/*`. |
| Need to start over | `docker compose down -v && make reset`, then section 4. |

## 8. Troubleshooting

| Symptom | Fix |
|---|---|
| `ServerSelectionTimeoutError` | Wrong `MONGO_URI`, IP not on the Atlas access list, or the `localdb` profile was not started |
| Dashboard shows "serving database is unavailable" | Same as above. The page shows the technical detail in an expander |
| `JAVA_HOME is not set` / Py4J errors | Install Java 17 or 21; in Docker it is included |
| Spark `OutOfMemoryError` | Raise `SPARK_DRIVER_MEMORY` (default 4g) |
| `SchemaDriftError` | The CFPB changed the CSV header. Check the release notes, then update `processing/schema.py` |
| `FileExistsError: refusing to overwrite raw object` | Working as designed. Raw objects are write-once; use a new ingest date or run ID |
| Unmapped issue warning | The CFPB added an issue. Add it to `issue_family` in `config/scope_option6.json` |
| Collector `CollectorError: non-retryable HTTP 400` | Check the API parameters in the run log (`ingestion_runs.parameters`) against the CFPB API documentation |

## 9. Repository layout

```
ingestion/   historical_load, api_collector, scheduler, common (RawStore, RunLog, HWM), dev_mock_api, make_dev_sample
processing/  spark_curate (job), transforms, quality, schema
database/    load_mongo, mongo_schema (validator, indexes), queries, benchmark_indexes, export_query_examples
analytics/   analysis.py, METRICS.md, outputs/
dashboard/   app.py, data.py
tests/       58 tests + fixtures (dev sample with known-bad rows, API window records)
config/      settings.py, .env.example, scope_option6.json, quality_thresholds.json
docs/        architecture, data dictionary, query examples, defects log, artefacts (manifests, quality reports,
             run logs, index benchmark, sample output), screenshots, report, slides
```

## 10. Data use and limitations

CFPB complaint data is public. It describes **published complaints**, not all customers or experiences. Complaint counts are not rates and do not measure service quality, fraud or harm. The *timely* flag is not satisfaction, and the receipt-to-referral interval is not resolution time. The dashboard shows only aggregates. See the technical report's limitations and ethics sections.
