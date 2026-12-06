# civic-data-quality-pipeline

An incremental ETL pipeline with a declarative data-quality layer, built over a real,
messy public dataset: New York City's 311 service requests. Each run pulls only the
records that are new since the last checkpoint, normalizes them, checks every row
against rules written in YAML, loads the rows that pass into an indexed SQLite table
inside a transaction, sets the rows that fail aside in a quarantine table, and writes a
quality report. A small read-only REST API serves the clean data and the quality history.

Built with AI pair-programming (Claude Code); I reviewed and ran it.

## Why

City 311 data is a good stand-in for the operational feeds data teams work with
every day: it is large (roughly ten thousand new requests a day), it keeps arriving, and it is
messy. ZIP codes come as `N/A` or ZIP+4, boroughs are `Unspecified`, coordinates are
missing or sit at (0, 0), some requests are closed before they were opened, and the
set of columns shifts with the complaint type. The point of the project is to show the
parts of a pipeline that make it trustworthy rather than just fast: incremental loads
that can be re-run safely, quality checks that are written down as config rather than
buried in code, bad rows that are kept for inspection instead of silently dropped, and
measurements of what the data actually looks like.

## Data source

NYC Open Data, *311 Service Requests from 2010 to Present* (dataset `erm2-nwe9`), read
through the public Socrata API with no key:

```
https://data.cityofnewyork.us/resource/erm2-nwe9.json?$where=created_date >= '<watermark>'&$order=created_date, unique_key&$limit=25000&$offset=<n>
```

Nothing that gets downloaded is committed; it all lands in `data/`, which git ignores.

## Architecture

```
            Socrata API (external)            ref/agencies.csv (internal reference)
                    |                                      |
   extract.py  paged pull from checkpoint                  |
                    v                                      v
   transform.py  types, ZIP5, null tokens, (0,0) -> NULL, resolution_hours
                    v
   quality.py   rules.yaml row rules ----- error ---> quarantine table + run_N.quarantine.jsonl
                    |  (warn: counted only)
                    v
   db.py        ONE transaction per page: upsert rows + quarantine + advance checkpoint
                    v
   SQLite: service_requests (PK unique_key, 3 indexes, lineage cols run_id/ingested_at)
           quarantine, checkpoints, pipeline_runs, quality_results, ref_agencies
                    v
   api.py (FastAPI, opens the DB in read-only mode)   bench.py / eda.py   run_N.quality.json
```

The design choices that matter most are these:

* **Incremental extract with a checkpoint.** The watermark is the newest `created_date`
  that was loaded. The next run asks the API for `created_date >= watermark`, so rows
  that share the boundary timestamp are fetched again and absorbed by the upsert
  instead of being lost at a page edge. The watermark only advances from rows that
  passed validation, so a quarantined record with a date in 2030 cannot make the
  pipeline skip real data.
* **Transactions.** Each page's upsert, its quarantine rows, and the checkpoint advance
  commit together or not at all. A test forces a constraint failure in the middle of a
  batch and checks that neither the rows nor the checkpoint moved.
* **Idempotency.** `unique_key` is the primary key and loads use `INSERT ... ON CONFLICT
  DO UPDATE`, so replaying a window updates rows in place and never duplicates them.
  The `--replay` flag deliberately ignores the checkpoint to prove this on real data.
* **Declarative quality rules** (`config/rules.yaml`). Row rules include `not_null`,
  `unique`, `range`, `regex`, `allowed_values`, `reference` (a lookup against a
  table loaded from `ref/agencies.csv`), `column_order` (closed after created), and
  `not_future`. Rules with `severity: error` quarantine the row and rules with
  `severity: warn` only count. Dataset rules cover `freshness` (age of the newest
  record) and `schema` (columns that appeared that no one knows about, or required
  columns that went missing).
* **Governance.** The `governance` block classifies columns. `incident_address` is
  marked `restricted`, so it is stored but the API never returns it. Every loaded row
  carries lineage (`run_id`, `ingested_at`), every run is logged in `pipeline_runs`, and
  per-rule results are kept in `quality_results` for trend queries.

## How to run

```bash
python -m venv .venv
.venv/Scripts/pip install -r requirements.txt      # Linux/macOS: .venv/bin/pip

# tiny live slice (<= 500 rows) into data/smoke.db
.venv/Scripts/python -m pipeline run --smoke

# first full load, then incremental runs that resume from the checkpoint
.venv/Scripts/python -m pipeline -v run --since 2026-11-22T00:00:00 --until 2026-12-01T00:00:00
.venv/Scripts/python -m pipeline -v run

.venv/Scripts/python -m pipeline quality           # per-rule results of the latest run
.venv/Scripts/python -m pipeline profile           # exploratory profile of the clean table
.venv/Scripts/python -m pipeline bench             # query latency without vs with indexes
.venv/Scripts/python -m pipeline serve             # API on http://127.0.0.1:8000/docs

.venv/Scripts/python -m pytest -q
bash scripts/run_pipeline.sh                       # what cron would call
```

API endpoints: `GET /health`, `GET /requests?borough=&complaint_type=&since=&until=&limit=`,
`GET /requests/{unique_key}`, `GET /stats/complaints?borough=`, `GET /quality/runs`, and
`GET /quality/runs/{run_id}`.

`scripts/run_pipeline.sh` is the scheduled entry point. It takes a lock so runs cannot
overlap, writes the JSON summary to `data/logs/`, and exits non-zero when more than 5%
of a batch is quarantined, which lets cron or CI alert on a bad feed.

**Docker.** A `Dockerfile` and a `docker-compose.yml` (a one-shot `pipeline` job and an
`api` service that share a volume, with the API mounting it read-only) are included.
Docker is not installed on the machine where this was built, so **neither file has been
built or run**. They are written to be correct, but they are untested. The same holds for
the GitHub Actions workflow in `ci/github-actions.yml` (copy it to `.github/workflows/` to enable it).

## Results

All numbers come from real runs on 2026-12-06; see [RESULTS.md](RESULTS.md) for the exact
commands and the raw output.

| measure | result |
|---|---|
| Rows extracted, first load (9-day window, 2026-11-22 to 2026-12-01) | 95,499 extracted, 95,236 loaded, 263 quarantined, in 90.68 s |
| Incremental run that resumed from the checkpoint | 36,457 extracted, 36,441 new rows, in 53.05 s |
| Throughput, first load | 1,053.1 rows/s end to end; 1,229.5 rows/s extract (network-bound); 7,354.1 rows/s transform + validate + load |
| Immediate re-run | 1 row re-read at the watermark, **0 new rows** |
| Full replay of 131,955 rows with the checkpoint ignored | **0 new rows**, 131,677 updated in place; `COUNT(*)` = `COUNT(DISTINCT unique_key)` = 131,677 |
| Quarantined (error rules) | 278 of 131,955 (0.2107%), all of them requests closed before they were created |
| Warnings (row kept) | no coordinates 1.4384%, no ZIP 0.9132%, unknown borough 0.1159%, agency missing from the reference table 0.1069% (OOS, OTI) |
| Cleaning found through EDA | all-caps label folding cut distinct complaint types from 174 to 161 |
| Query latency on 131,677 rows, no index → index (median of 20) | 73.601 → 0.084 ms (latest 50 of a type), 74.547 → 0.345 ms (one-day count), 104.408 → 17.28 ms (borough/type rollup) |
| API, 50-row filtered query over 127.0.0.1 | 8.4 to 9.0 ms per request |
| Tests | 24 passed (pytest) |

## Layout

```
pipeline/   extract.py transform.py quality.py db.py runner.py api.py bench.py eda.py cli.py
config/rules.yaml       quality rules + governance classification
ref/agencies.csv        internal reference table for the referential check
scripts/run_pipeline.sh scheduled run with lock + quarantine-share alert
tests/                  unit tests (transform, rules, extract paging/retry) + fixture integration test
```

## Limitations

* SQLite is the right size for a single-machine demo. The same SQL (upserts, composite
  indexes, transactions) moves to Postgres, but this project has not been run against
  Postgres.
* Socrata `created_date` is a floating local New York time, and the `not_future` and
  `freshness` rules compare it with the clock of the machine running the pipeline. The
  24-hour tolerance absorbs the time-zone difference.
* The 311 feed is published with a lag of about two days, so the freshness rule (72 hours)
  is a real signal about the publisher, not about this pipeline.
* The agency reference list is curated by hand. Agencies missing from it are flagged as
  warnings, not errors.

## License

MIT; see [LICENSE](LICENSE).
