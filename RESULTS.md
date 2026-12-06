# Results

Every number below was printed by a real run on **2026-12-06** (US Central time) on a Windows 11
laptop, using Python 3.12.4 with SQLite from the standard library, against the live NYC Open
Data 311 API (`https://data.cityofnewyork.us/resource/erm2-nwe9.json`). Raw JSON outputs were
saved under `data/logs/`, which is not committed. Network-bound numbers (extract time and
rows/sec) depend on the API's response time at that moment and will vary between runs.

## Pipeline runs

All runs wrote to `data/civic.db`. Run ids are the ones stored in the `pipeline_runs` table.

| run | command | since → until | extracted | new rows | updated in place | quarantined | total s | end-to-end rows/s |
|---|---|---|---|---|---|---|---|---|
| 1 | `python -m pipeline -v run --since 2026-11-22T00:00:00 --until 2026-12-01T00:00:00` | 2026-11-22 → 2026-12-01 | 95,499 | 95,236 | 0 | 263 | 90.68 | 1,053.1 |
| 2 | `python -m pipeline -v run` (incremental, resumes from checkpoint) | 2026-11-30T23:59:55 → now | 36,457 | 36,441 | 1 | 15 | 53.05 | 687.2 |
| 3 | `python -m pipeline -v run` (immediately again) | 2026-12-04T02:06:20 → now | 1 | **0** | 1 | 0 | 9.45 | n/a |
| 4 | `python -m pipeline -v run --replay --since 2026-11-22T00:00:00 --until 2026-12-01T00:00:00` | same window as run 1 | 95,499 | **0** | 95,236 | 263 | 125.95 | 758.2 |
| 5 | `python -m pipeline -v run --replay --since 2026-11-22T00:00:00` (after adding label case-folding) | 2026-11-22 → now | 131,955 | **0** | 131,677 | 278 | 216.62 | 609.2 |
| 6 | `bash scripts/run_pipeline.sh` (the cron entry point) | 2026-12-04T02:06:20 → now | 1 | 0 | 1 | 0 | 11.99 | n/a |

Stage throughput for run 1: the extract stage moved 1,229.5 rows/s (77.67 s, almost all of it
waiting on the network), and the transform, validate and load stage moved 7,354.1 rows/s (12.99 s).
For run 5 the figures were 691.2 rows/s for extract and 5,144.8 rows/s for transform and load.

**Idempotency.** After all six runs the table holds 131,677 rows and
`SELECT COUNT(*), COUNT(DISTINCT unique_key) FROM service_requests` returns `(131677, 131677)`.
The quarantine table holds 278 rows with 278 distinct keys. Replaying the full window twice
(runs 4 and 5) inserted 0 new rows and only updated rows in place, and the checkpoint never
moved backwards (it stayed at `2026-12-04T02:06:20`). The single row re-read by runs 2, 3 and 6
is the row at the watermark timestamp; the inclusive `>=` lower bound fetches it again on
purpose so that ties at a page boundary are never lost.

**Freshness of the source.** The newest record available on 2026-12-06 was created at
`2026-12-04T02:06:20`, so the feed was about 48 hours behind. Runs 2, 3, 5 and 6 passed the
72-hour freshness rule. Runs 1 and 4 failed it (122.2 hours), which is expected, because they
were bounded with `--until 2026-12-01`.

## Data quality on the real data (run 5: 131,955 rows checked)

| rule | type | severity | failed | share |
|---|---|---|---|---|
| closed_after_created | column_order | error (quarantine) | 278 | 0.2107% |
| has_coordinates | not_null | warn | 1,898 | 1.4384% |
| has_zip | not_null | warn | 1,205 | 0.9132% |
| borough_known | allowed_values | warn | 153 | 0.1159% |
| agency_in_reference_table | reference | warn | 141 | 0.1069% |
| unique_key_not_null, created_date_not_null, complaint_type_not_null, agency_not_null, unique_key_unique_in_batch, created_date_not_in_future, latitude_in_nyc, longitude_in_nyc, zip_is_5_digits | various | error | 0 | 0% |

The run-1 window on its own (95,499 rows) showed closed_after_created 263 (0.2754%),
has_coordinates 1,324 (1.3864%), has_zip 909 (0.9518%), borough_known 114 (0.1194%), and
agency_in_reference_table 89 (0.0932%).

What the failures turned out to be:

* All 278 quarantined rows failed `closed_after_created`. Of these, 188 came from HPD,
  87 from DEP and 3 from DOT. Their computed `resolution_hours` ranged from -113.15 to -0.0,
  with a median of -7.378.
* The 141 reference-check warnings were two agencies that are missing from the hand-curated
  `ref/agencies.csv`: OOS ("Office of the Sheriff", 130 rows) and OTI ("Office of Technology
  and Innovation", 11 rows). The check caught a gap in the internal reference table, which is
  its job; the rows were kept because the rule's severity is `warn`.
* After normalization, the ZIP and coordinate *format* rules found nothing. The raw feed's
  problems are missing values, `Unspecified` placeholders, and inconsistent labels rather
  than malformed ones.

**Schema drift.** No unknown columns appeared in any run. Run 3 (a 1-row batch) reported five
"missing" required columns (`city`, `closed_date`, `incident_address`, `incident_zip`,
`resolution_description`). That was a false positive: Socrata omits null fields from each JSON
record, so a tiny batch cannot show that a column exists. I then added `min_rows: 200` to the
schema rule so that the missing-column check is skipped on small batches, while new columns are
still always reported. Run 6 (1 row) recorded `"missing_columns_skipped": "1 rows < min_rows"`
and passed.

## Exploratory profile and a cleaning fix it led to

`python -m pipeline profile` on the 131,677 clean rows (date range `2026-11-22T00:00:05` to
`2026-12-04T02:06:20`) showed the following:

* Null shares: closed_date and resolution_hours 27.51% (requests still open), location_type
  7.83%, city 4.88%, descriptor 1.53%, latitude 1.44%, incident_zip 0.92%, borough 0.12%.
* By borough: Brooklyn 41,186, Queens 30,455, Bronx 27,928, Manhattan 27,514, Staten Island 4,441,
  and no borough 153.
* Median hours to close (agencies with at least 50 closed requests): NYPD 1.25 (52,594),
  DHS 5.25, DEP 17.97, DOT 19.31, DPR 20.53, DCWP 25.99, DSNY 29.22, TLC 44.6, DOHMH 52.28,
  HPD 56.24 (18,398), and DOB 0.0 (3,866).
* The first profile (before the fix) listed `Heat/Hot Water` (10,466) and `HEAT/HOT WATER`
  (9,334) as separate complaint types, and the same split appeared for
  `Unsanitary Condition` and `UNSANITARY CONDITION`. I added `canonical_label()` to the
  transform, which folds all-caps labels to title case, and replayed the window (run 5).
  The number of distinct complaint types went from **174 to 161**, and `Heat/Hot Water` became
  one category of 19,800 rows, the second largest after Illegal Parking (22,408).

## Index benchmark

Command: `python -m pipeline bench --reps 20` on 131,677 rows. The benchmark drops the three
indexes, runs `ANALYZE`, and takes the median of 20 runs per query; then it recreates the
indexes, runs `ANALYZE` again, and repeats the measurement. The timings below are from the
final run, after run 5.

| query | no index (ms) | with index (ms) | speed-up | plan with index |
|---|---|---|---|---|
| latest 50 of one complaint type | 73.601 | 0.084 | 876.2× | SEARCH USING INDEX idx_sr_type_created (complaint_type=?) |
| count of one day | 74.547 | 0.345 | 216.1× | SEARCH USING COVERING INDEX idx_sr_created |
| complaint counts in one borough on one day | 104.408 | 17.28 | 6.0× | SEARCH USING INDEX idx_sr_type_created (ANY(complaint_type) AND created_date range) |

Without indexes, every plan was `SCAN service_requests`. An earlier benchmark run (before the
label fix, at the same row count) gave 132.888 → 0.109 ms, 115.439 → 0.481 ms and
133.641 → 23.731 ms for the same three queries. For the borough query, SQLite's planner chose
the `(complaint_type, created_date)` index over the `(borough, complaint_type, created_date)`
index, which is why that speed-up is the smallest.

## API (live, `python -m pipeline serve --port 8765`)

`GET /health` returned `{"status":"ok","rows":131677,"watermark":"2026-12-04T02:06:20"}`.
Five calls to `GET /requests?complaint_type=Illegal Parking&limit=50` through `127.0.0.1` took
between 0.0084 and 0.0090 seconds each, as measured by `curl -w %{time_total}`. The same
calls through `localhost` took about 0.22 seconds, which is the cost of Windows name
resolution and not of the query. `GET /requests/1` returned 404. The responses did not include
the restricted `incident_address` column.

## Smoke run

`python -m pipeline run --smoke` (into `data/smoke.db`, since 2026-11-29) extracted 500 rows,
loaded 498, quarantined 2 (both `closed_after_created`) and took 16.79 s in total, nearly all
of it in the extract.

## Tests

`.venv/Scripts/python -m pytest -v` reported **24 passed** in 2.60 s. A final rerun after the
last code change (separate report folders for each database) also reported 24 passed. The
suite covers 6 transform unit tests, 9 rule-engine unit tests, 3 extract tests
(paging, retry on HTTP 503, and max-rows), and 6 integration tests on the fixture
`tests/fixtures/sample_311.json`. The integration tests cover the load and quarantine counts,
an idempotent re-run, a transaction rollback, replay, the API, and the read-only database
connection. The only warning was a Starlette deprecation notice about its test client.

## Not verified

* The `Dockerfile`, `docker-compose.yml` and `ci/github-actions.yml` (copy it to `.github/workflows/` to enable it) were never executed,
  because Docker is not installed on this machine and the repository has not been pushed.
* `scripts/run_pipeline.sh` was run under Git Bash on Windows. `flock` is not available there,
  so the overlap lock was skipped, and the script was not tested under Linux cron.
