"""Measure query latency on the loaded table without and with the indexes."""
import statistics
import time

from pipeline import db

QUERIES = {
    "complaints_by_type_in_borough_window": (
        "SELECT complaint_type, COUNT(*) FROM service_requests "
        "WHERE borough = ? AND created_date >= ? AND created_date < ? "
        "GROUP BY complaint_type ORDER BY 2 DESC", "borough_window"),
    "latest_50_of_one_type": (
        "SELECT unique_key, created_date, borough, status FROM service_requests "
        "WHERE complaint_type = ? ORDER BY created_date DESC LIMIT 50", "type"),
    "count_one_day": (
        "SELECT COUNT(*) FROM service_requests WHERE created_date >= ? AND created_date < ?", "day"),
}


def _params(conn):
    top_type = conn.execute("SELECT complaint_type FROM service_requests GROUP BY 1 "
                            "ORDER BY COUNT(*) DESC LIMIT 1").fetchone()[0]
    lo, hi = conn.execute("SELECT MIN(created_date), MAX(created_date) FROM service_requests").fetchone()
    day = lo[:10]
    return {"borough_window": ("BROOKLYN", f"{day}T00:00:00", f"{day}T23:59:59"),
            "type": (top_type,), "day": (f"{day}T00:00:00", f"{day}T23:59:59")}


def _time(conn, sql, params, reps):
    samples = []
    for _ in range(reps):
        t = time.perf_counter()
        conn.execute(sql, params).fetchall()
        samples.append((time.perf_counter() - t) * 1000)
    return round(statistics.median(samples), 3)


def _plan(conn, sql, params):
    return "; ".join(r[3] for r in conn.execute("EXPLAIN QUERY PLAN " + sql, params))


def run_bench(db_path, reps: int = 20) -> dict:
    conn = db.connect(db_path)
    n = conn.execute("SELECT COUNT(*) FROM service_requests").fetchone()[0]
    params = _params(conn)
    out = {"rows_in_table": n, "reps": reps, "queries": {}}
    db.drop_indexes(conn)
    conn.execute("ANALYZE")
    for name, (sql, key) in QUERIES.items():
        conn.execute(sql, params[key]).fetchall()  # warm the page cache
        out["queries"][name] = {"no_index_ms": _time(conn, sql, params[key], reps),
                                "plan_no_index": _plan(conn, sql, params[key])}
    db.create_indexes(conn)
    conn.execute("ANALYZE")
    for name, (sql, key) in QUERIES.items():
        conn.execute(sql, params[key]).fetchall()
        q = out["queries"][name]
        q["with_index_ms"] = _time(conn, sql, params[key], reps)
        q["plan_with_index"] = _plan(conn, sql, params[key])
        q["speedup_x"] = round(q["no_index_ms"] / q["with_index_ms"], 1) if q["with_index_ms"] else None
    conn.close()
    return out
