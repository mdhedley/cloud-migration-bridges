"""Unit tests for the GCP CI budget kill-switch Pub/Sub push handler."""

from __future__ import annotations

import base64
import importlib.util
import io
import json
import os
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import patch

KILLSWITCH_PATH = Path(__file__).resolve().parents[2] / "infra" / "ci-bootstrap" / "gcp" / "killswitch" / "main.py"


def _load_killswitch() -> Any:
    spec = importlib.util.spec_from_file_location("budget_killswitch_main", KILLSWITCH_PATH)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


ks = _load_killswitch()


def _invoke_post(raw_body: bytes) -> tuple[int, bytes]:
    handler = ks.KillSwitchHandler.__new__(ks.KillSwitchHandler)
    handler.headers = {"Content-Length": str(len(raw_body))}
    handler.rfile = io.BytesIO(raw_body)
    handler.wfile = io.BytesIO()
    status_holder: list[int] = []
    handler.send_response = lambda code, message=None: status_holder.append(code)  # type: ignore[method-assign]
    handler.send_header = lambda _k, _v: None  # type: ignore[method-assign]
    handler.end_headers = lambda: None  # type: ignore[method-assign]
    handler.do_POST()
    return status_holder[0], handler.wfile.getvalue()


def _envelope(payload: dict[str, Any]) -> bytes:
    data_b64 = base64.b64encode(json.dumps(payload).encode("utf-8")).decode("ascii")
    return json.dumps({"message": {"data": data_b64}}).encode("utf-8")


ENV = {
    "GCP_PROJECT_ID": "ci-sandbox-01",
    "WIF_POOL_ID": "gh-pool",
    "WIF_PROVIDER_ID": "gh-provider",
}


class TestBudgetKillSwitch(unittest.TestCase):
    def test_below_budget_returns_200_without_api_calls(self) -> None:
        with (
            patch.dict(os.environ, ENV, clear=False),
            patch.object(ks, "_metadata_access_token") as mock_tok,
            patch.object(ks, "_api_call") as mock_api,
        ):
            status, body = _invoke_post(_envelope({"costAmount": 10.0, "budgetAmount": 25.0}))
        self.assertEqual(status, 200)
        self.assertEqual(body, b"ok")
        mock_tok.assert_not_called()
        mock_api.assert_not_called()

    def test_breach_sync_done_lro_and_billing_unlink_returns_200(self) -> None:
        calls: list[tuple[str, str]] = []

        def fake_api(method: str, url: str, _tok: str, _body: Any = None) -> tuple[int, dict[str, Any]]:
            calls.append((method, url))
            if method == "PATCH":
                return 200, {"name": "projects/1/operations/op-1", "done": True}
            return 200, {"billingAccountName": ""}

        with (
            patch.dict(os.environ, ENV, clear=False),
            patch.object(ks, "_metadata_access_token", return_value="tok"),
            patch.object(ks, "_api_call", side_effect=fake_api),
        ):
            status, body = _invoke_post(_envelope({"costAmount": 25.0, "budgetAmount": 25.0}))
        self.assertEqual(status, 200)
        self.assertEqual(body, b"ok")
        self.assertEqual([m for m, _ in calls], ["PATCH", "PUT"])

    def test_breach_async_lro_polled_until_done_returns_200(self) -> None:
        calls: list[str] = []

        def fake_api(method: str, _url: str, _tok: str, _body: Any = None) -> tuple[int, dict[str, Any]]:
            calls.append(method)
            if method == "PATCH":
                return 200, {"name": "projects/ci-sandbox-01/locations/global/operations/op-2", "done": False}
            if method == "GET":
                return 200, {"name": "projects/ci-sandbox-01/locations/global/operations/op-2", "done": len(calls) >= 3}
            return 200, {"billingAccountName": ""}

        with (
            patch.dict(os.environ, ENV, clear=False),
            patch.object(ks, "_metadata_access_token", return_value="tok"),
            patch.object(ks, "_api_call", side_effect=fake_api),
            patch.object(ks.time, "sleep", return_value=None),
        ):
            status, _ = _invoke_post(_envelope({"costAmount": 30.0, "budgetAmount": 25.0}))
        self.assertEqual(status, 200)
        self.assertEqual(calls, ["PATCH", "GET", "GET", "PUT"])

    def test_partial_failure_wif_500_still_attempts_billing_and_returns_500(self) -> None:
        calls: list[str] = []

        def fake_api(method: str, _url: str, _tok: str, _body: Any = None) -> tuple[int, dict[str, Any]]:
            calls.append(method)
            if method == "PATCH":
                return 500, {"error": "backend failure"}
            return 200, {"billingAccountName": ""}

        with (
            patch.dict(os.environ, ENV, clear=False),
            patch.object(ks, "_metadata_access_token", return_value="tok"),
            patch.object(ks, "_api_call", side_effect=fake_api),
        ):
            status, body = _invoke_post(_envelope({"costAmount": 30.0, "budgetAmount": 25.0}))
        self.assertEqual(status, 500)
        self.assertEqual(calls, ["PATCH", "PUT"])
        self.assertIn("WIF disable failed", json.loads(body.decode("utf-8"))["errors"][0])

    def test_partial_failure_billing_403_returns_500(self) -> None:
        def fake_api(method: str, _url: str, _tok: str, _body: Any = None) -> tuple[int, dict[str, Any]]:
            if method == "PATCH":
                return 200, {"done": True}
            return 403, {"error": "PERMISSION_DENIED"}

        with (
            patch.dict(os.environ, ENV, clear=False),
            patch.object(ks, "_metadata_access_token", return_value="tok"),
            patch.object(ks, "_api_call", side_effect=fake_api),
        ):
            status, body = _invoke_post(_envelope({"costAmount": 30.0, "budgetAmount": 25.0}))
        self.assertEqual(status, 500)
        self.assertIn("Billing unlink failed", json.loads(body.decode("utf-8"))["errors"][0])

    def test_lro_error_immediate_and_on_poll_returns_500(self) -> None:
        def immediate_err(method: str, _url: str, _tok: str, _body: Any = None) -> tuple[int, dict[str, Any]]:
            if method == "PATCH":
                return 200, {"done": True, "error": {"code": 13, "message": "internal"}}
            return 200, {}

        with (
            patch.dict(os.environ, ENV, clear=False),
            patch.object(ks, "_metadata_access_token", return_value="tok"),
            patch.object(ks, "_api_call", side_effect=immediate_err),
        ):
            status, _ = _invoke_post(_envelope({"costAmount": 30.0, "budgetAmount": 25.0}))
        self.assertEqual(status, 500)

        def poll_err(method: str, _url: str, _tok: str, _body: Any = None) -> tuple[int, dict[str, Any]]:
            if method == "PATCH":
                return 200, {"name": "projects/1/operations/op-err", "done": False}
            if method == "GET":
                return 200, {"done": True, "error": {"code": 7, "message": "denied"}}
            return 200, {}

        with (
            patch.dict(os.environ, ENV, clear=False),
            patch.object(ks, "_metadata_access_token", return_value="tok"),
            patch.object(ks, "_api_call", side_effect=poll_err),
            patch.object(ks.time, "sleep", return_value=None),
        ):
            status, _ = _invoke_post(_envelope({"costAmount": 30.0, "budgetAmount": 25.0}))
        self.assertEqual(status, 500)

    def test_lro_timeout_returns_500(self) -> None:
        def always_pending(_method: str, _url: str, _tok: str, _body: Any = None) -> tuple[int, dict[str, Any]]:
            return 200, {"name": "projects/1/operations/op-slow", "done": False}

        with (
            patch.dict(os.environ, ENV, clear=False),
            patch.object(ks, "_metadata_access_token", return_value="tok"),
            patch.object(ks, "_api_call", side_effect=always_pending),
            patch.object(ks.time, "monotonic", side_effect=[0.0, 31.0]),
            patch.object(ks.time, "sleep", return_value=None),
        ):
            ok, errs = ks.execute_containment("ci-sandbox-01", "gh-pool", "gh-provider")
        self.assertFalse(ok)
        self.assertTrue(any("timed out" in e for e in errs))

    def test_metadata_token_failure_returns_500(self) -> None:
        with (
            patch.dict(os.environ, ENV, clear=False),
            patch.object(ks, "_metadata_access_token", side_effect=OSError("metadata unreachable")),
        ):
            status, _ = _invoke_post(_envelope({"costAmount": 30.0, "budgetAmount": 25.0}))
        self.assertEqual(status, 500)

    def test_malformed_payload_returns_400(self) -> None:
        with patch.dict(os.environ, ENV, clear=False):
            status, _ = _invoke_post(b"{not-json")
        self.assertEqual(status, 400)


if __name__ == "__main__":
    unittest.main()
