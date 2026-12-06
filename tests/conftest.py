import json
from datetime import datetime
from pathlib import Path

import pytest

from pipeline import config
from pipeline.quality import load_rules

FIXTURE = Path(__file__).parent / "fixtures" / "sample_311.json"
NOW = datetime(2026, 11, 30, 12, 0, 0)


@pytest.fixture
def raw_records():
    return json.loads(FIXTURE.read_text(encoding="utf-8"))


@pytest.fixture
def rules():
    return load_rules(config.RULES_PATH)
