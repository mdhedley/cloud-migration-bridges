"""Master registry aggregating all opaque-box E2E test suites."""

from __future__ import annotations

import sys

sys.dont_write_bytecode = True

from ..framework import TestCase
from .wave0_foundation import get_tests as wave0_tests
from .wave1_nosql_queues import get_tests as wave1_tests


def all_tests() -> list[TestCase]:
    """Return every registered opaque-box E2E TestCase across all loaded suites."""
    tests: list[TestCase] = []
    tests.extend(wave0_tests())
    tests.extend(wave1_tests())
    return tests


__all__ = ["all_tests"]
