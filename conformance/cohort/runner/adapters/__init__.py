"""Layer 3 cohort application adapters (`C-01`..`C-14`)."""

from __future__ import annotations

from .base import AdapterContext, AdapterResult, GateEvidence
from . import (
    c01,
    c02,
    c03,
    c04,
    c05,
    c06,
    c07,
    c08,
    c09,
    c10,
    c11,
    c12,
    c13,
    c14,
)

ADAPTERS = {
    "C-01": c01.run,
    "C-02": c02.run,
    "C-03": c03.run,
    "C-04": c04.run,
    "C-05": c05.run,
    "C-06": c06.run,
    "C-07": c07.run,
    "C-08": c08.run,
    "C-09": c09.run,
    "C-10": c10.run,
    "C-11": c11.run,
    "C-12": c12.run,
    "C-13": c13.run,
    "C-14": c14.run,
}

__all__ = ["ADAPTERS", "AdapterContext", "AdapterResult", "GateEvidence"]
