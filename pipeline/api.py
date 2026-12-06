"""Read-only REST API over the cleaned table and the quality results."""
import json
import os
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query

from pipeline import config, db
from pipeline.quality import load_rules
from pipeline.transform import COLUMNS


def create_app(db_path: Path | str | None = None) -> FastAPI:
    db_path = Path(db_path or os.environ.get("PIPELINE_DB", config.DB_PATH))
    governance = load_rules(config.RULES_PATH).get("governance", {})
    restricted = {c for c, level in governance.get("columns", {}).items() if level == "restricted"}
    public_cols = [c for c in COLUMNS if c not in restricted]
    select = ", ".join(public_cols)
    app = FastAPI(title="Civic data quality API", version="1.0")

    def conn():
        if not db_path.exists():
            raise HTTPException(503, "database not built yet; run `python -m pipeline run` first")
        return db.connect(db_path, readonly=True)  # mode=ro: the API can never write

    @app.get("/health")
    def health():
        c = conn()
        try:
            rows = c.execute("SELECT COUNT(*) FROM service_requests").fetchone()[0]
            wm = c.execute("SELECT watermark FROM checkpoints LIMIT 1").fetchone()
            return {"status": "ok", "rows": rows, "watermark": wm[0] if wm else None}
        finally:
            c.close()

    @app.get("/requests")
    def list_requests(borough: str | None = None, complaint_type: str | None = None,
                      since: str | None = None, until: str | None = None,
                      limit: int = Query(50, ge=1, le=1000)):
        where, params = [], []
        for col, val, op in (("borough", borough and borough.upper(), "="),
                             ("complaint_type", complaint_type, "="),
                             ("created_date", since, ">="), ("created_date", until, "<")):
            if val:
                where.append(f"{col} {op} ?")
                params.append(val)
        sql = f"SELECT {select} FROM service_requests"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY created_date DESC LIMIT ?"
        c = conn()
        try:
            return [dict(r) for r in c.execute(sql, (*params, limit))]
        finally:
            c.close()

    @app.get("/requests/{unique_key}")
    def get_request(unique_key: int):
        c = conn()
        try:
            row = c.execute(f"SELECT {select}, run_id, ingested_at FROM service_requests "
                            "WHERE unique_key = ?", (unique_key,)).fetchone()
        finally:
            c.close()
        if not row:
            raise HTTPException(404, "not found")
        return dict(row)

    @app.get("/stats/complaints")
    def complaint_stats(borough: str | None = None, limit: int = Query(20, ge=1, le=200)):
        sql = "SELECT complaint_type, COUNT(*) AS n FROM service_requests"
        params: list = []
        if borough:
            sql += " WHERE borough = ?"
            params.append(borough.upper())
        sql += " GROUP BY complaint_type ORDER BY n DESC LIMIT ?"
        c = conn()
        try:
            return [dict(r) for r in c.execute(sql, (*params, limit))]
        finally:
            c.close()

    @app.get("/quality/runs")
    def runs(limit: int = Query(20, ge=1, le=200)):
        c = conn()
        try:
            return [dict(r) for r in c.execute(
                "SELECT * FROM pipeline_runs ORDER BY run_id DESC LIMIT ?", (limit,))]
        finally:
            c.close()

    @app.get("/quality/runs/{run_id}")
    def run_quality(run_id: int):
        c = conn()
        try:
            rows = [dict(r) for r in c.execute(
                "SELECT * FROM quality_results WHERE run_id = ? ORDER BY kind, rule", (run_id,))]
        finally:
            c.close()
        if not rows:
            raise HTTPException(404, "no quality results for that run")
        for r in rows:
            r["detail"] = json.loads(r["detail"]) if r["detail"] else None
        return rows

    return app


app = create_app()
