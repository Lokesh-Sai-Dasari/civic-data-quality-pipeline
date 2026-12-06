"""Command line: python -m pipeline {run,bench,profile,quality,serve}."""
import argparse
import json
import logging
from datetime import datetime, timedelta
from pathlib import Path

from pipeline import config


def _print(obj):
    print(json.dumps(obj, indent=2, default=str))


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="pipeline", description=__doc__)
    p.add_argument("--db", type=Path, default=config.DB_PATH, help="SQLite file (default data/civic.db)")
    p.add_argument("-v", "--verbose", action="store_true")
    sub = p.add_subparsers(dest="cmd", required=True)

    r = sub.add_parser("run", help="incremental extract -> transform -> validate -> load")
    r.add_argument("--since", help="first-run lower bound, e.g. 2026-11-25T00:00:00 (ignored once a checkpoint exists)")
    r.add_argument("--until", help="exclusive upper bound on created_date")
    r.add_argument("--max-rows", type=int)
    r.add_argument("--page-size", type=int, default=config.PAGE_SIZE)
    r.add_argument("--replay", action="store_true",
                   help="ignore the stored checkpoint and re-pull from --since (backfill/replay; upserts keep it idempotent)")
    r.add_argument("--smoke", action="store_true",
                   help="tiny slice (<=500 rows from about a week ago; the feed lags by ~2 days) into data/smoke.db")

    b = sub.add_parser("bench", help="query latency without vs with indexes")
    b.add_argument("--reps", type=int, default=20)
    sub.add_parser("profile", help="exploratory profile of the clean table")
    q = sub.add_parser("quality", help="print the quality results of a run (default: latest)")
    q.add_argument("--run-id", type=int)
    s = sub.add_parser("serve", help="start the read-only REST API")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=8000)

    args = p.parse_args(argv)
    logging.basicConfig(level=logging.INFO if args.verbose else logging.WARNING,
                        format="%(asctime)s %(levelname)s %(message)s")

    if args.cmd == "run":
        from pipeline.runner import run_pipeline
        db_path, since, max_rows = args.db, args.since, args.max_rows
        if args.smoke:
            db_path = config.DATA_DIR / "smoke.db"
            since = since or (datetime.now() - timedelta(days=7)).strftime("%Y-%m-%dT00:00:00")
            max_rows = min(max_rows or 500, 500)
        summary = run_pipeline(db_path, since=since, until=args.until,
                               max_rows=max_rows, page_size=args.page_size,
                               replay=args.replay)
        _print(summary)
    elif args.cmd == "bench":
        from pipeline.bench import run_bench
        _print(run_bench(args.db, args.reps))
    elif args.cmd == "profile":
        from pipeline.eda import profile
        _print(profile(args.db))
    elif args.cmd == "quality":
        from pipeline import db
        conn = db.connect(args.db, readonly=True)
        run_id = args.run_id or conn.execute("SELECT MAX(run_id) FROM pipeline_runs").fetchone()[0]
        _print({"run": dict(conn.execute("SELECT * FROM pipeline_runs WHERE run_id = ?", (run_id,)).fetchone()),
                "results": [dict(x) for x in conn.execute(
                    "SELECT * FROM quality_results WHERE run_id = ? ORDER BY kind, failed DESC", (run_id,))]})
    elif args.cmd == "serve":
        import uvicorn
        from pipeline.api import create_app
        uvicorn.run(create_app(args.db), host=args.host, port=args.port)
    return 0
