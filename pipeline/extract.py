"""Extract: page through the Socrata API from a watermark (incremental pull)."""
import logging
import time
from typing import Iterator

import requests

log = logging.getLogger(__name__)


def build_where(since: str, until: str | None) -> str:
    # Inclusive lower bound: rows that share the watermark timestamp are pulled
    # again and de-duplicated by the upsert, so a tie at a page boundary is never lost.
    where = f"created_date >= '{since}'"
    if until:
        where += f" AND created_date < '{until}'"
    return where


def fetch_page(url: str, params: dict, retries: int = 5, session=None) -> list[dict]:
    session = session or requests
    for attempt in range(1, retries + 1):
        try:
            resp = session.get(url, params=params, timeout=120)
            if resp.status_code == 200:
                body = resp.json()
                if isinstance(body, list):
                    return body
                log.warning("non-list body (attempt %d): %s", attempt, str(body)[:200])
            else:
                log.warning("HTTP %s (attempt %d): %s", resp.status_code, attempt, resp.text[:200])
        except (requests.RequestException, ValueError) as exc:
            log.warning("request failed (attempt %d): %s", attempt, exc)
        time.sleep(min(2 ** attempt, 30))
    raise RuntimeError(f"giving up after {retries} attempts: {params}")


def extract_pages(url: str, since: str, until: str | None = None, page_size: int = 25000,
                  max_rows: int | None = None, session=None) -> Iterator[list[dict]]:
    """Yield pages of raw records ordered by (created_date, unique_key)."""
    offset, pulled = 0, 0
    where = build_where(since, until)
    while True:
        limit = page_size if max_rows is None else min(page_size, max_rows - pulled)
        if limit <= 0:
            return
        params = {"$where": where, "$order": "created_date, unique_key",
                  "$limit": limit, "$offset": offset}
        page = fetch_page(url, params, session=session)
        if not page:
            return
        yield page
        pulled += len(page)
        offset += len(page)
        if len(page) < limit:
            return
