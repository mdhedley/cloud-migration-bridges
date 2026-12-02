"""Persistent idempotency state, circuit breaker, content hashing, and flock lock."""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import tempfile
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def compute_content_sha256(title: str, body: str) -> str:
    """Compute SHA-256 of `title + '\\n' + body` for idempotent circuit breaking."""
    payload = f"{title}\n{body}".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 `YYYY-MM-DDTHH:MM:SSZ` format."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class LockBusyError(RuntimeError):
    """Raised when another maintbot sweep already holds the exclusive flock."""


class LockFile:
    """Non-blocking exclusive `fcntl.flock` context manager."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self._fd: int | None = None

    def __enter__(self) -> LockFile:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(self.path), os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            os.close(fd)
            raise LockBusyError(f"Sweep lock already held: {self.path}") from exc
        except OSError:
            os.close(fd)
            raise
        self._fd = fd
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if self._fd is not None:
            try:
                fcntl.flock(self._fd, fcntl.LOCK_UN)
            finally:
                os.close(self._fd)
                self._fd = None


@dataclass(frozen=True)
class ProcessedRecord:
    """Single ticket/PR state entry inside `state.json`."""

    content_sha256: str
    attempts: int
    outcome: str
    pr_number: int | None = None
    timestamp_utc: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "contentSha256": self.content_sha256,
            "attempts": self.attempts,
            "outcome": self.outcome,
            "prNumber": self.pr_number,
            "timestampUtc": self.timestamp_utc,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> ProcessedRecord:
        if not isinstance(raw, dict):
            raise ValueError("ProcessedRecord entry must be a JSON object")
        sha = str(raw.get("contentSha256") or "")
        attempts = int(raw.get("attempts", 0))
        outcome = str(raw.get("outcome") or "")
        pr_raw = raw.get("prNumber")
        pr_number = int(pr_raw) if pr_raw is not None else None
        ts = str(raw.get("timestampUtc") or "")
        return cls(
            content_sha256=sha,
            attempts=attempts,
            outcome=outcome,
            pr_number=pr_number,
            timestamp_utc=ts,
        )


class StateStore:
    """Atomic JSON persistence for circuit-breaker state (`~/.local/share/agy-bot/state.json`)."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.processed: dict[str, ProcessedRecord] = {}

    @staticmethod
    def make_key(kind: str, number: int) -> str:
        return f"{kind}:{number}"

    def load(self) -> None:
        """Load state from disk; initializes empty map if file does not exist."""
        if not self.path.exists():
            self.processed = {}
            return
        raw_text = self.path.read_text(encoding="utf-8")
        if not raw_text.strip():
            self.processed = {}
            return
        parsed = json.loads(raw_text)
        if not isinstance(parsed, dict):
            raise ValueError(f"State file {self.path} must contain a JSON object")
        proc_raw = parsed.get("processed", {})
        if not isinstance(proc_raw, dict):
            raise ValueError(f"State file {self.path} 'processed' must be a JSON object")
        loaded: dict[str, ProcessedRecord] = {}
        for k, v in proc_raw.items():
            loaded[str(k)] = ProcessedRecord.from_dict(v)
        self.processed = loaded

    def save(self) -> None:
        """Atomically persist state JSON using same-directory temp file + `os.replace`."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "processed": {k: v.to_dict() for k, v in sorted(self.processed.items())},
        }
        serialized = json.dumps(payload, indent=2, sort_keys=False) + "\n"
        tmp_path: str | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=str(self.path.parent),
                prefix=".state-",
                suffix=".tmp",
                delete=False,
            ) as tmp:
                tmp_path = tmp.name
                tmp.write(serialized)
                tmp.flush()
                os.fsync(tmp.fileno())
            os.replace(tmp_path, self.path)
            tmp_path = None
        finally:
            if tmp_path is not None and os.path.exists(tmp_path):
                os.unlink(tmp_path)

    def should_skip(self, kind: str, number: int, content_sha256: str) -> bool:
        """Return True if circuit breaker tripped (`attempts >= 1` for exact content SHA)."""
        rec = self.processed.get(self.make_key(kind, number))
        if rec is None:
            return False
        return rec.content_sha256 == content_sha256 and rec.attempts >= 1

    def record_attempt(
        self,
        kind: str,
        number: int,
        content_sha256: str,
        outcome: str,
        *,
        pr_number: int | None = None,
        attempts: int = 1,
        timestamp_utc: str | None = None,
    ) -> ProcessedRecord:
        """Record an attempt and atomically save `state.json`."""
        rec = ProcessedRecord(
            content_sha256=content_sha256,
            attempts=attempts,
            outcome=outcome,
            pr_number=pr_number,
            timestamp_utc=timestamp_utc or utc_now_iso(),
        )
        self.processed[self.make_key(kind, number)] = rec
        self.save()
        return rec
