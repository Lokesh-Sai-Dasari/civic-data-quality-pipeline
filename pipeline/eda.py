"""Quick exploratory profile of the loaded (clean) table."""
from pipeline import db

PROFILE_COLS = ["closed_date", "descriptor", "location_type", "incident_zip", "city",
                "borough", "latitude", "resolution_hours"]


def profile(db_path) -> dict:
    conn = db.connect(db_path, readonly=True)
    n = conn.execute("SELECT COUNT(*) FROM service_requests").fetchone()[0]
    out = {"rows": n, "null_share": {}, "distinct": {}}
    for col in PROFILE_COLS:
        nulls = conn.execute(f"SELECT COUNT(*) FROM service_requests WHERE {col} IS NULL").fetchone()[0]
        out["null_share"][col] = round(nulls / n, 4) if n else None
    for col in ["agency", "complaint_type", "borough", "incident_zip", "status"]:
        out["distinct"][col] = conn.execute(f"SELECT COUNT(DISTINCT {col}) FROM service_requests").fetchone()[0]
    out["date_range"] = list(conn.execute(
        "SELECT MIN(created_date), MAX(created_date) FROM service_requests").fetchone())
    out["top_complaints"] = [tuple(r) for r in conn.execute(
        "SELECT complaint_type, COUNT(*) c FROM service_requests GROUP BY 1 ORDER BY c DESC LIMIT 8")]
    out["by_borough"] = [tuple(r) for r in conn.execute(
        "SELECT COALESCE(borough, '(null)'), COUNT(*) FROM service_requests GROUP BY 1 ORDER BY 2 DESC")]
    # median hours-to-close per agency among closed requests (SQLite has no MEDIAN; do it in Python)
    med = {}
    for agency, in conn.execute("SELECT DISTINCT agency FROM service_requests"):
        vals = [r[0] for r in conn.execute(
            "SELECT resolution_hours FROM service_requests WHERE agency = ? AND resolution_hours "
            "IS NOT NULL AND resolution_hours >= 0 ORDER BY resolution_hours", (agency,))]
        if len(vals) >= 50:
            med[agency] = (len(vals), round(vals[len(vals) // 2], 2))
    out["median_hours_to_close_by_agency"] = dict(sorted(med.items(), key=lambda kv: kv[1][1]))
    conn.close()
    return out
