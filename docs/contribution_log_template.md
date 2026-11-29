# Contribution log (one per student)

Student: ______________________  Primary role: ______________________

Roles: Data acquisition lead · Data engineering lead · Database lead · Analytics lead · Visualisation and delivery lead.

| Date | Hours | Component / files | What I did | Evidence (commit, PR, log, screenshot) | Integration / who I worked with |
|---|---|---|---|---|---|
| | | | | | |

## Individual evidence checklist for each role (from the brief)

| Role | Evidence | Where in this repository |
|---|---|---|
| Data acquisition lead | collector code, example run log, explanation of incremental logic | `ingestion/`, `docs/artefacts/ingestion_runs.json`, `docs/artefacts/logs/incremental_demo.log`, README §5 |
| Data engineering lead | Spark job, quality report, explanation of record lineage | `processing/`, `docs/artefacts/quality_reports/`, `docs/data_dictionary.md` §2 |
| Database lead | schema rationale, query examples, index measurements | `database/`, `docs/query_examples.md`, `docs/artefacts/index_benchmark.json` |
| Analytics lead | reproducible script, explanation of findings | `analytics/analysis.py`, `analytics/outputs/`, report §6 |
| Visualisation and delivery lead | dashboard, deployment files, operating guide | `dashboard/`, `docker-compose.yml`, `Dockerfile`, `README.md` |

# Individual reflection (500–750 words, written by each student)

Suggested structure:

1. My role and what I built.
2. How my component connects to the rest of the platform: inputs, outputs, contracts.
3. One technical decision I made and its trade-off.
4. One defect I found or fixed (see `docs/defects_log.md`).
5. What I would do differently and the next improvement.
