"""Opaque-box End-to-End (E2E) conformance suite for cloud-migration-bridges.

Pure Python 3.12 standard library only: zero third-party pip dependencies and
zero internal Go imports.
"""

from __future__ import annotations

import sys

sys.dont_write_bytecode = True

__all__ = ["__version__"]
__version__ = "0.1.0"
