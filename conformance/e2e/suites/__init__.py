"""Master registry aggregating all opaque-box E2E test suites."""

from __future__ import annotations

import sys

sys.dont_write_bytecode = True

from ..framework import TestCase
from .tier3_pairwise import get_tests as tier3_tests
from .tier4_scenarios import get_tests as tier4_tests
from .wave0_foundation import get_tests as wave0_tests
from .wave1_nosql_queues import get_tests as wave1_tests
from .wave2_storage_sec import get_tests as wave2_tests
from .wave3_events_shims import get_tests as wave3_tests
from .wave4_ga_tier2 import get_tests as wave4_tests


def all_tests() -> list[TestCase]:
    """Return every registered opaque-box E2E TestCase across all loaded suites."""
    tests: list[TestCase] = []
    tests.extend(wave0_tests())
    tests.extend(wave1_tests())
    tests.extend(wave2_tests())
    tests.extend(wave3_tests())
    tests.extend(wave4_tests())
    tests.extend(tier3_tests())
    tests.extend(tier4_tests())
    return tests


__all__ = ["all_tests"]
