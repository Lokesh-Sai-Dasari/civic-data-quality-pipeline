"""Load: SQLite schema, transactional upserts, checkpoints, quarantine, run log."""
import csv
import json
import sqlite3
from pathlib import Path

from pipeline.transform import COLUMNS

SCHEMA = f"""
CREATE TABLE IF NOT EXISTS service_requests (
    unique_key INTEGER PRIMARY KEY,
    created_date TEXT NOT NULL,
    closed_date TEXT,
    agency TEXT NOT NULL,
    agency_name TEXT,
    complaint_type TEXT NOT NULL,
    descriptor TEXT,
    location_type TEXT,
    incident_zip TEXT,
    incident_address TEXT,
    city TEXT,
    borough TEXT,
    status TEXT,
    community_board TEXT,
    open_data_channel_type TEXT,
    latitude REAL,
    longitude REAL,
    resolution_hours REAL,
    run_id INTEGER NOT NULL,          -- lineage: which run last wrote the row
    ingested_at TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE TABLE IF NOT EXISTS quarantine (
    unique_key INTEGER,
    failed_rules TEXT NOT NULL,
    record TEXT NOT NULL,
    run_id INTEGER NOT NULL,
    quarantined_at TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (unique_key, failed_rules)
);
CREATE TABLE IF NOT EXISTS checkpoints (
    source TEXT PRIMARY KEY,
    watermark TEXT NOT NULL,
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at TEXT NOT NULL DEFAULT (datetime('now')),
    finished_at TEXT,
    status TEXT NOT NULL DEFAULT 'running',
    since TEXT, until TEXT,
    extracted INTEGER DEFAULT 0, loaded INTEGER DEFAULT 0, inserted INTEGER DEFAULT 0,
    quarantined INTEGER DEFAULT 0, extract_seconds REAL, load_seconds REAL, total_seconds REAL,
    error TEXT
);
CREATE TABLE IF NOT EXISTS quality_results (
    run_id INTEGER NOT NULL REFERENCES pipeline_runs(run_id),
    rule TEXT NOT NULL,
    kind TEXT NOT NULL,              -- 'row' or 'dataset'
    severity TEXT,
    checked INTEGER, failed INTEGER, failed_share REAL,
    passed INTEGER, detail TEXT,
    PRIMARY KEY (run_id, rule)
);
CREATE TABLE IF NOT EXISTS ref_agencies (agency TEXT PRIMARY KEY, agency_name TEXT);
"""

# Indexes that serve the API's filters. Kept separate so bench.py can measure with/without.
INDEXES = {
    "idx_sr_created": "CREATE INDEX IF NOT EXISTS idx_sr_created ON service_requests(created_date)",
    "idx_sr_borough_type_created": "CREATE INDEX IF NOT EXISTS idx_sr_borough_type_created "
                                   "ON service_requests(borough, complaint_type, created_date)",
    "idx_sr_type_created": "CREATE INDEX IF NOT EXISTS idx_sr_type_created "
                           "ON service_requests(complaint_type, created_date)",
}


def connect(path: Path | str, readonly: bool = False) -> sqlite3.Connection:
    if readonly:
        conn = sqlite3.connect(f"file:{Path(path).as_posix()}?mode=ro", uri=True,
                               check_same_thread=False)
    else:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(path, isolation_level=None)  # explicit BEGIN/COMMIT below
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA foreign_keys=ON")
    conn.row_factory = sqlite3.Row
    return conn


def init_db(conn: sqlite3.Connection, ref_agencies_csv: Path | None = None, indexes: bool = True):
    conn.executescript(SCHEMA)
    if indexes:
        create_indexes(conn)
    if ref_agencies_csv and Path(ref_agencies_csv).exists():
        with open(ref_agencies_csv, newline="", encoding="utf-8") as fh:
            rows = [(r["agency"].strip().upper(), r["agency_name"].strip()) for r in csv.DictReader(fh)]
        conn.execute("BEGIN")
        conn.execute("DELETE FROM ref_agencies")
        conn.executemany("INSERT INTO ref_agencies VALUES (?, ?)", rows)
        conn.execute("COMMIT")


def create_indexes(conn):
    for ddl in INDEXES.values():
        conn.execute(ddl)


def drop_indexes(conn):
    for name in INDEXES:
        conn.execute(f"DROP INDEX IF EXISTS {name}")


def reference_sets(conn) -> dict[str, set]:
    return {"ref_agencies": {r[0] for r in conn.execute("SELECT agency FROM ref_agencies")}}


def get_watermark(conn, source: str) -> str | None:
    row = conn.execute("SELECT watermark FROM checkpoints WHERE source = ?", (source,)).fetchone()
    return row[0] if row else None


def start_run(conn, since, until) -> int:
    cur = conn.execute("INSERT INTO pipeline_runs (since, until) VALUES (?, ?)", (since, until))
    return cur.lastrowid


def load_batch(conn, run_id: int, source: str, good: list[dict], bad: list, watermark: str | None) -> int:
    """Upsert one page + its quarantine rows + the new checkpoint in ONE transaction.

    Returns the number of genuinely new rows. If anything fails, the whole page
    (including the checkpoint advance) rolls back, so a re-run resumes cleanly.
    """
    cols = COLUMNS + ["run_id"]
    placeholders = ", ".join("?" for _ in cols)
    updates = ", ".join(f"{c}=excluded.{c}" for c in cols if c != "unique_key")
    sql = (f"INSERT INTO service_requests ({', '.join(cols)}) VALUES ({placeholders}) "
           f"ON CONFLICT(unique_key) DO UPDATE SET {updates}, ingested_at=datetime('now')")
    conn.execute("BEGIN IMMEDIATE")
    try:
        before = conn.execute("SELECT COUNT(*) FROM service_requests").fetchone()[0]
        conn.executemany(sql, [[r[c] for c in COLUMNS] + [run_id] for r in good])
        after = conn.execute("SELECT COUNT(*) FROM service_requests").fetchone()[0]
        conn.executemany(
            "INSERT INTO quarantine (unique_key, failed_rules, record, run_id) VALUES (?, ?, ?, ?) "
            "ON CONFLICT(unique_key, failed_rules) DO UPDATE SET run_id=excluded.run_id, "
            "record=excluded.record, quarantined_at=datetime('now')",
            [(row.get("unique_key"), ",".join(errs), json.dumps(row), run_id) for row, errs in bad])
        if watermark:
            conn.execute(
                "INSERT INTO checkpoints (source, watermark) VALUES (?, ?) "
                "ON CONFLICT(source) DO UPDATE SET watermark=excluded.watermark, updated_at=datetime('now') "
                "WHERE excluded.watermark > checkpoints.watermark", (source, watermark))
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    return after - before


def finish_run(conn, run_id: int, **fields):
    sets = ", ".join(f"{k} = ?" for k in fields)
    conn.execute(f"UPDATE pipeline_runs SET {sets}, finished_at = datetime('now') WHERE run_id = ?",
                 (*fields.values(), run_id))


def save_quality(conn, run_id: int, row_results: list[dict], dataset_results: list[dict]):
    conn.execute("BEGIN")
    conn.executemany(
        "INSERT OR REPLACE INTO quality_results VALUES (?, ?, 'row', ?, ?, ?, ?, ?, NULL)",
        [(run_id, r["rule"], r["severity"], r["checked"], r["failed"], r["failed_share"],
          int(r["failed"] == 0)) for r in row_results])
    conn.executemany(
        "INSERT OR REPLACE INTO quality_results VALUES (?, ?, 'dataset', NULL, NULL, NULL, NULL, ?, ?)",
        [(run_id, r["rule"], int(r["passed"]), json.dumps(r["detail"])) for r in dataset_results])
    conn.execute("COMMIT")
