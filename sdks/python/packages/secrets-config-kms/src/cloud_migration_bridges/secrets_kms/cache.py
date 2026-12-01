"""HMAC-SHA256 principal-partitioned TTL cache with resource-level invalidation."""

from __future__ import annotations

import hashlib
import hmac
import os
import threading
import time
from typing import Any


class PrincipalCache:
    """Partitions cached secrets/params by HMAC(boot_key, principal|namespace|resource|variant)."""

    def __init__(self, *, boot_key: bytes | None = None, ttl_seconds: float = 60.0) -> None:
        self._boot_key = boot_key if boot_key is not None else os.urandom(32)
        self._ttl = ttl_seconds
        self._lock = threading.Lock()
        self._entries: dict[str, tuple[float, Any]] = {}
        self._by_resource: dict[tuple[str, str], set[str]] = {}

    def _derive_key(self, principal: str, namespace: str, resource: str, variant: str = "") -> str:
        msg = f"{principal}\x00{namespace}\x00{resource}\x00{variant}".encode("utf-8")
        return hmac.new(self._boot_key, msg, hashlib.sha256).hexdigest()

    def get(self, principal: str, namespace: str, resource: str, variant: str = "") -> tuple[bool, Any]:
        if not principal or not resource:
            raise ValueError("principal and resource must be non-empty")
        dk = self._derive_key(principal, namespace, resource, variant)
        now = time.monotonic()
        with self._lock:
            item = self._entries.get(dk)
            if item is None:
                return False, None
            exp, val = item
            if now >= exp:
                self._entries.pop(dk, None)
                return False, None
            return True, val

    def set(self, principal: str, namespace: str, resource: str, value: Any, variant: str = "") -> None:
        if not principal or not resource:
            raise ValueError("principal and resource must be non-empty")
        dk = self._derive_key(principal, namespace, resource, variant)
        exp = time.monotonic() + self._ttl
        with self._lock:
            self._entries[dk] = (exp, value)
            self._by_resource.setdefault((namespace, resource), set()).add(dk)

    def invalidate_resource(self, namespace: str, resource: str) -> None:
        with self._lock:
            keys = self._by_resource.pop((namespace, resource), set())
            for k in keys:
                self._entries.pop(k, None)
