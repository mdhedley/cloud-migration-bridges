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
        self._resource_gen: dict[tuple[str, str], int] = {}

    def _derive_key(self, principal: str, namespace: str, resource: str, variant: str = "") -> str:
        msg = f"{principal}\x00{namespace}\x00{resource}\x00{variant}".encode("utf-8")
        return hmac.new(self._boot_key, msg, hashlib.sha256).hexdigest()

    def generation(self, namespace: str, resource: str) -> int:
        with self._lock:
            return self._resource_gen.get((namespace, resource), 0)

    def tracked_key_count(self, namespace: str, resource: str) -> int:
        with self._lock:
            return len(self._by_resource.get((namespace, resource), set()))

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
                rk = (namespace, resource)
                keys = self._by_resource.get(rk)
                if keys is not None:
                    keys.discard(dk)
                    if not keys:
                        self._by_resource.pop(rk, None)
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

    def set_if_generation(
        self,
        principal: str,
        namespace: str,
        resource: str,
        value: Any,
        expected_generation: int,
        variant: str = "",
    ) -> bool:
        if not principal or not resource:
            raise ValueError("principal and resource must be non-empty")
        dk = self._derive_key(principal, namespace, resource, variant)
        exp = time.monotonic() + self._ttl
        rk = (namespace, resource)
        with self._lock:
            if self._resource_gen.get(rk, 0) != expected_generation:
                return False
            self._entries[dk] = (exp, value)
            self._by_resource.setdefault(rk, set()).add(dk)
            return True

    def invalidate_resource(self, namespace: str, resource: str) -> None:
        rk = (namespace, resource)
        with self._lock:
            self._resource_gen[rk] = self._resource_gen.get(rk, 0) + 1
            keys = self._by_resource.pop(rk, set())
            for k in keys:
                self._entries.pop(k, None)
