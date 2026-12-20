#!/usr/bin/env python3
"""Minimal zero-dependency HTTP Push handler for GCP Cloud Billing Budget alerts.
Runs inside mirror.gcr.io/library/python:3.12-slim on Cloud Run v2.
When costAmount >= budgetAmount, immediately disables the GitHub OIDC WIF provider
and unlinks billing from the isolated CI sandbox project via GCP REST APIs.
"""

from __future__ import annotations

import base64
import http.server
import json
import os
import time
import urllib.error
import urllib.request
from typing import Any


def _metadata_access_token() -> str:
    req = urllib.request.Request(
        "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token",
        headers={"Metadata-Flavor": "Google"},
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        return json.loads(resp.read().decode("utf-8"))["access_token"]


def _parse_json_or_raw(raw_bytes: bytes) -> dict[str, Any]:
    text = raw_bytes.decode("utf-8", "replace").strip()
    if not text:
        return {}
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return {"raw": text}
    return parsed if isinstance(parsed, dict) else {"value": parsed}


def _api_call(
    method: str,
    url: str,
    token: str,
    body: dict[str, Any] | None = None,
) -> tuple[int, dict[str, Any]]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Authorization": f"Bearer {token}"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, _parse_json_or_raw(resp.read())
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        print(
            f"[killswitch] API {method} {url} HTTP {exc.code}: {raw.decode('utf-8', 'replace')}",
            flush=True,
        )
        return exc.code, _parse_json_or_raw(raw)
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        print(f"[killswitch] API {method} {url} transport error: {exc}", flush=True)
        return 0, {"error": str(exc)}


def _poll_iam_lro(
    lro_name: str,
    token: str,
    *,
    timeout_s: float = 30.0,
    poll_interval_s: float = 1.0,
) -> tuple[bool, str]:
    url = lro_name if lro_name.startswith("https://") else f"https://iam.googleapis.com/v1/{lro_name.lstrip('/')}"
    deadline = time.monotonic() + timeout_s
    while True:
        status, op = _api_call("GET", url, token, None)
        if not (200 <= status < 300):
            return False, f"LRO poll HTTP {status}: {op}"
        if op.get("error"):
            return False, f"LRO error: {op['error']}"
        if op.get("done") is True:
            return True, ""
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False, f"LRO timed out after {timeout_s}s ({lro_name})"
        time.sleep(min(poll_interval_s, remaining))


def execute_containment(project_id: str, pool_id: str, provider_id: str) -> tuple[bool, list[str]]:
    errors: list[str] = []
    try:
        token = _metadata_access_token()
    except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, OSError, KeyError, ValueError) as exc:
        msg = f"metadata token failed: {exc}"
        print(f"[killswitch] {msg}", flush=True)
        return False, [msg]

    # Step A: Disable GitHub OIDC WIF provider and verify LRO completion.
    wif_url = (
        f"https://iam.googleapis.com/v1/projects/{project_id}/locations/global/"
        f"workloadIdentityPools/{pool_id}/providers/{provider_id}?updateMask=disabled"
    )
    wif_status, wif_body = _api_call("PATCH", wif_url, token, {"disabled": True})
    if not (200 <= wif_status < 300):
        errors.append(f"WIF disable failed (HTTP {wif_status}): {wif_body}")
    elif wif_body.get("error"):
        errors.append(f"WIF disable LRO error: {wif_body['error']}")
    elif wif_body.get("name") and not wif_body.get("done"):
        ok, lro_err = _poll_iam_lro(str(wif_body["name"]), token)
        if not ok:
            errors.append(f"WIF disable {lro_err}")

    # Step B: Always attempt billing unlink even if Step A failed (defense in depth).
    billing_url = f"https://cloudbilling.googleapis.com/v1/projects/{project_id}/billingInfo"
    billing_status, billing_body = _api_call("PUT", billing_url, token, {"billingAccountName": ""})
    if not (200 <= billing_status < 300):
        errors.append(f"Billing unlink failed (HTTP {billing_status}): {billing_body}")

    return len(errors) == 0, errors


class KillSwitchHandler(http.server.BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length)
        try:
            envelope = json.loads(raw.decode("utf-8"))
            data_b64 = envelope.get("message", {}).get("data", "")
            payload = json.loads(base64.b64decode(data_b64).decode("utf-8")) if data_b64 else {}
            if not isinstance(payload, dict):
                raise ValueError("Budget payload must be a JSON object")
            cost = float(payload.get("costAmount", 0.0))
            cap = float(payload.get("budgetAmount", 25.0))
        except (ValueError, KeyError, TypeError, AttributeError, json.JSONDecodeError) as exc:
            print(f"[killswitch] Bad payload: {exc}", flush=True)
            self.send_response(400)
            self.end_headers()
            return

        project_id = os.environ["GCP_PROJECT_ID"]
        pool_id = os.environ["WIF_POOL_ID"]
        provider_id = os.environ["WIF_PROVIDER_ID"]

        print(f"[killswitch] Budget check for {project_id}: cost=${cost:.2f} / cap=${cap:.2f}", flush=True)
        if cost >= cap:
            print(
                f"[killswitch] CRITICAL: Cap breached (${cost:.2f} >= ${cap:.2f})! Disabling WIF & billing.",
                flush=True,
            )
            ok, errors = execute_containment(project_id, pool_id, provider_id)
            if not ok:
                print(f"[killswitch] Containment incomplete (returning 500 for retry): {errors}", flush=True)
                body = json.dumps({"status": "error", "errors": errors}).encode("utf-8")
                self.send_response(500)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"ok")


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    print(f"[killswitch] Listening on :{port}", flush=True)
    http.server.HTTPServer(("0.0.0.0", port), KillSwitchHandler).serve_forever()
