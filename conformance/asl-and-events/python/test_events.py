from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from validate_events import EVENTS_DIR, collect_fixture_cases, validate_case


def _load_cases() -> list[dict]:
    batch_env = os.environ.get("ASL_EVENTS_BATCH_FILE", "").strip()
    if batch_env:
        return json.loads(Path(batch_env).read_text(encoding="utf-8")).get("cases", [])
    return collect_fixture_cases(EVENTS_DIR)


@pytest.mark.parametrize("case", _load_cases(), ids=lambda c: str(c.get("id", "case")))
def test_powertools_event_deserialization(case: dict) -> None:
    validate_case(case)
