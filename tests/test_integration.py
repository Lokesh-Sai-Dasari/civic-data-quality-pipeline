"""End-to-end on the fixture: run twice, check idempotency, rollback and the API."""
import sqlite3

import pytest
from fastapi.testclient import TestClient

from pipeline import config, db
from pipeline.api import create_app
from pipeline.runner import run_pipeline
from tests.conftest import NOW


@pytest.fixture
def built(tmp_path, raw_records):
    path = tmp_path / "t.db"
    first = run_pipeline(path, pages=[raw_records[:6], raw_records[6:]], report_dir=tmp_path, now=NOW)
    return path, first


def test_first_run_loads_and_quarantines(built):
    path, s = built
    assert s["extracted"] == 12
    # quarantined: closed<created, empty complaint_type, bad zip, lat out of NYC, future date, duplicate key
    assert s["quarantined"] == 6
    assert s["loaded"] == s["inserted_new"] == 6
    fails = {r["rule"]: r["failed"] for r in s["row_rules"]}
    assert fails["agency_in_reference_table"] == 1      # warn only, XYZ still loaded
    assert fails["borough_known"] == 1
    assert fails["has_coordinates"] == 2               # (0,0) and missing
    drift = {r["rule"]: r for r in s["dataset_rules"]}["schema_drift"]
    assert "brand_new_column" in drift["detail"]["new_columns"]
    conn = sqlite3.connect(path)
    assert conn.execute("SELECT COUNT(*) FROM quarantine").fetchone()[0] == 6
    assert conn.execute("SELECT watermark FROM checkpoints").fetchone()[0] == "2026-11-28T16:00:00"


def test_rerun_is_idempotent(built, raw_records, tmp_path):
    path, _ = built
    second = run_pipeline(path, pages=[raw_records], report_dir=tmp_path, now=NOW)
    assert second["inserted_new"] == 0
    assert second["table_rows"] == 6
    conn = sqlite3.connect(path)
    assert conn.execute("SELECT COUNT(*) FROM quarantine").fetchone()[0] == 6  # no duplicate quarantine rows
    # second run starts from the stored checkpoint, not from the CLI --since
    assert conn.execute("SELECT since FROM pipeline_runs WHERE run_id = 2").fetchone()[0] == "2026-11-28T16:00:00"


def test_failed_batch_rolls_back_rows_and_checkpoint(built):
    path, _ = built
    conn = db.connect(path)
    before = conn.execute("SELECT COUNT(*) FROM service_requests").fetchone()[0]
    good = {c: None for c in db.COLUMNS}
    ok = dict(good, unique_key=1, created_date="2026-11-29T00:00:00", agency="NYPD", complaint_type="X")
    broken = dict(good, unique_key=2, created_date="2026-11-29T00:00:00", agency=None, complaint_type="X")
    with pytest.raises(sqlite3.IntegrityError):
        db.load_batch(conn, 1, config.SOURCE_NAME, [ok, broken], [], "2026-11-29T00:00:00")
    assert conn.execute("SELECT COUNT(*) FROM service_requests").fetchone()[0] == before
    assert db.get_watermark(conn, config.SOURCE_NAME) == "2026-11-28T16:00:00"


def test_api_reads_clean_data_and_hides_restricted_columns(built):
    path, _ = built
    client = TestClient(create_app(path))
    assert client.get("/health").json()["rows"] == 6
    rows = client.get("/requests", params={"borough": "brooklyn"}).json()
    assert [r["unique_key"] for r in rows] == [90000001]
    assert "incident_address" not in rows[0]
    assert client.get("/requests/90000002").json()["incident_zip"] == "10001"
    assert client.get("/requests/90000004").status_code == 404  # quarantined, never loaded
    assert client.get("/stats/complaints").json()[0]["n"] == 1
    assert client.get("/quality/runs").json()[0]["status"] == "success"
    q = {r["rule"]: r for r in client.get("/quality/runs/1").json()}
    assert q["closed_after_created"]["failed"] == 1


def test_api_is_read_only(built):
    path, _ = built
    conn = db.connect(path, readonly=True)
    with pytest.raises(sqlite3.OperationalError):
        conn.execute("DELETE FROM service_requests")


def test_replay_reloads_window_without_duplicates_or_rewinding(built, raw_records, tmp_path):
    path, _ = built
    s = run_pipeline(path, since="2026-11-01T00:00:00", pages=[raw_records], report_dir=tmp_path,
                     now=NOW, replay=True)
    assert s["since"] == "2026-11-01T00:00:00"
    assert s["inserted_new"] == 0 and s["updated_existing"] == 6
    assert s["watermark_after"] == "2026-11-28T16:00:00"  # checkpoint never moves backwards
