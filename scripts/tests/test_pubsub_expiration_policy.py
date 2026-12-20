"""Regression tests ensuring Pub/Sub subscriptions never auto-expire."""

from __future__ import annotations

import re
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
RESOURCE_RE = re.compile(r'resource\s+"google_pubsub_subscription"\s+"([^"]+)"\s*\{')
EXPIRATION_NEVER_RE = re.compile(
    r'expiration_policy\s*\{\s*(?:#[^\n]*\n\s*)*ttl\s*=\s*""\s*(?:#[^\n]*\n\s*)*\}'
)


def _iter_pubsub_subscriptions() -> list[tuple[str, str, str]]:
    found: list[tuple[str, str, str]] = []
    search_roots = [
        REPO_ROOT / "terraform" / "modules",
        REPO_ROOT / "infra" / "ci-bootstrap" / "gcp",
    ]
    for root in search_roots:
        for tf_path in sorted(root.rglob("*.tf")):
            text = tf_path.read_text(encoding="utf-8")
            for match in RESOURCE_RE.finditer(text):
                start = match.start()
                depth = 0
                end = start
                for idx in range(start, len(text)):
                    char = text[idx]
                    if char == "{":
                        depth += 1
                    elif char == "}":
                        depth -= 1
                        if depth == 0:
                            end = idx + 1
                            break
                rel = tf_path.relative_to(REPO_ROOT).as_posix()
                found.append((rel, match.group(1), text[start:end]))
    return found


class TestPubSubExpirationPolicy(unittest.TestCase):
    def test_all_pubsub_subscriptions_disable_auto_expiration(self) -> None:
        subs = _iter_pubsub_subscriptions()
        self.assertGreaterEqual(len(subs), 12)
        missing: list[str] = []
        for rel_path, name, block in subs:
            if not EXPIRATION_NEVER_RE.search(block):
                missing.append(f"{rel_path}:google_pubsub_subscription.{name}")
        self.assertEqual(
            missing,
            [],
            f"Subscriptions missing expiration_policy {{ ttl = \"\" }}: {missing}",
        )


if __name__ == "__main__":
    unittest.main()
