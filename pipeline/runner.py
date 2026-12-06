"""Orchestrates extract -> transform -> validate -> load for one run."""
import json
import logging
import time
from datetime import datetime
from pathlib import Path

from pipeline import config, db
from pipeline.extract import extract_pages
from pipeline.quality import RuleEngine, load_rules
from pipeline.transform import transform_record

log = logging.getLogger(__name__)


def run_pipeline(db_path: Path, since: str | None = None, until: str | None = None,
                 max_rows: int | None = None, page_size: int = config.PAGE_SIZE,
                 pages=None, report_dir: Path | None = None, now: datetime | None = None,
                 replay: bool = False) -> dict:
    """Run one incremental load.

    `since` is only used on the first run; afterwards the stored checkpoint wins.
    `pages` lets tests inject an iterable of raw pages instead of calling the API.
    """
    t0 = time.perf_counter()
    conn = db.connect(db_path)
    db.init_db(conn, config.REF_AGENCIES)
    watermark = None if replay else db.get_watermark(conn, config.SOURCE_NAME)
    start_from = watermark or since or config.DEFAULT_SINCE
    run_id = db.start_run(conn, start_from, until)
    engine = RuleEngine(load_rules(config.RULES_PATH), db.reference_sets(conn), now=now)
    if pages is None:
        pages = extract_pages(config.SOURCE_URL, start_from, until, page_size, max_rows)

    extracted = loaded = inserted = quarantined = 0
    extract_s = load_s = 0.0
    report_dir = Path(report_dir or Path(db_path).parent / "reports" / Path(db_path).stem)
    report_dir.mkdir(parents=True, exist_ok=True)
    qfile = report_dir / f"run_{run_id}.quarantine.jsonl"
    try:
        it = iter(pages)
        with open(qfile, "w", encoding="utf-8") as qout:
            while True:
                te = time.perf_counter()
                raw = next(it, None)
                extract_s += time.perf_counter() - te
                if raw is None:
                    break
                tl = time.perf_counter()
                engine.observe_raw_columns(raw)
                rows = [transform_record(r) for r in raw]
                good, bad = engine.check_rows(rows)
                # Advance the watermark only from rows that passed: a bogus future
                # timestamp in a quarantined row must not make us skip real data.
                page_max = max((r["created_date"] for r in good), default=None)
                inserted += db.load_batch(conn, run_id, config.SOURCE_NAME, good, bad, page_max)
                for row, errs in bad:
                    qout.write(json.dumps({"failed_rules": errs, "row": row}) + "\n")
                load_s += time.perf_counter() - tl
                extracted += len(raw)
                loaded += len(good)
                quarantined += len(bad)
                log.info("page: %d raw, %d loaded, %d quarantined (total %d)",
                         len(raw), len(good), len(bad), extracted)
    except Exception as exc:
        db.finish_run(conn, run_id, status="failed", error=str(exc)[:500], extracted=extracted,
                      loaded=loaded, inserted=inserted, quarantined=quarantined)
        conn.close()
        raise

    row_results, dataset_results = engine.row_results(), engine.dataset_results()
    db.save_quality(conn, run_id, row_results, dataset_results)
    total_s = time.perf_counter() - t0
    db.finish_run(conn, run_id, status="success", extracted=extracted, loaded=loaded,
                  inserted=inserted, quarantined=quarantined, extract_seconds=round(extract_s, 3),
                  load_seconds=round(load_s, 3), total_seconds=round(total_s, 3))
    summary = {
        "run_id": run_id, "since": start_from, "until": until,
        "watermark_after": db.get_watermark(conn, config.SOURCE_NAME),
        "extracted": extracted, "loaded": loaded, "inserted_new": inserted,
        "updated_existing": loaded - inserted, "quarantined": quarantined,
        "extract_seconds": round(extract_s, 2), "transform_load_seconds": round(load_s, 2),
        "total_seconds": round(total_s, 2),
        "extract_rows_per_sec": round(extracted / extract_s, 1) if extract_s else None,
        "transform_load_rows_per_sec": round(extracted / load_s, 1) if load_s else None,
        "end_to_end_rows_per_sec": round(extracted / total_s, 1) if total_s else None,
        "table_rows": conn.execute("SELECT COUNT(*) FROM service_requests").fetchone()[0],
        "row_rules": row_results, "dataset_rules": dataset_results,
        "quarantine_file": str(qfile),
    }
    with open(report_dir / f"run_{run_id}.quality.json", "w", encoding="utf-8") as fh:
        json.dump(summary, fh, indent=2)
    conn.close()
    return summary
