# Convenience targets (run inside the repo; `docker compose run --rm pipeline make <target>` in containers)
PY ?= python3
.PHONY: full-load collect curate-full curate-inc load analysis benchmark dashboard test sample reset

full-load:            ## download the official ZIP and register it in the raw layer
	$(PY) -m ingestion.historical_load
collect:              ## one bounded incremental API run (scheduled window)
	$(PY) -m ingestion.api_collector
curate-full:          ## rebuild curated layer from raw (full archive + all API runs)
	$(PY) -m processing.spark_curate --mode full
curate-inc:           ## merge unprocessed API runs into curated layer
	$(PY) -m processing.spark_curate --mode incremental
load:                 ## upsert curated records + refresh aggregates in MongoDB
	$(PY) -m database.load_mongo
analysis:             ## reproduce analytics/outputs from MongoDB
	$(PY) -m analytics.analysis
benchmark:            ## index before/after measurements
	$(PY) -m database.benchmark_indexes
dashboard:
	streamlit run dashboard/app.py
cycle:                ## one scheduled cycle: collect -> curate -> load
	$(PY) -m ingestion.scheduler --once
test:
	$(PY) -m pytest -q tests
sample:               ## rebuild the development sample from a local complaints.csv
	$(PY) -m ingestion.make_dev_sample --csv $(CSV) --out tests/fixtures/dev_sample.csv
reset:                ## remove local lake working copies (raw objects in MinIO are kept)
	rm -rf lake/curated lake/quality lake/quarantine
