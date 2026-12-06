"""Central settings. Everything can be overridden from the CLI or env vars."""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.environ.get("PIPELINE_DATA_DIR", ROOT / "data"))
DB_PATH = Path(os.environ.get("PIPELINE_DB", DATA_DIR / "civic.db"))
RULES_PATH = ROOT / "config" / "rules.yaml"
REF_AGENCIES = ROOT / "ref" / "agencies.csv"

# NYC Open Data (Socrata) 311 Service Requests from 2010 to Present. No API key needed.
SOURCE_URL = os.environ.get(
    "PIPELINE_SOURCE_URL", "https://data.cityofnewyork.us/resource/erm2-nwe9.json"
)
SOURCE_NAME = "nyc311"
PAGE_SIZE = int(os.environ.get("PIPELINE_PAGE_SIZE", "25000"))
DEFAULT_SINCE = "2026-11-25T00:00:00"
