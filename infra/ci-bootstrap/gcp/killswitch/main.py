#!/usr/bin/env python3
"""Minimal zero-dependency HTTP Push handler for GCP Cloud Billing Budget alerts.
Runs inside mirror.gcr.io/library/python:3.12-slim on Cloud Run v2.
When costAmount >= budgetAmount, immediately disables the GitHub OIDC WIF provider
and unlinks billing from the isolated CI sandbox project via GCP REST APIs.
"""

import base64
import http.server
import json
import os
import urllib.error
import urllib.request


def _metadata_access_token() -> str:
    req = urllib.request.Request(
        "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token",
        headers={"Metadata-Flavor": "Google"},
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        return json.loads(resp.read().decode("utf-8"))["access_token"]


def _api_call(method: str, url: str, token: str, body: dict) -> int:
    data = json.dumps(body).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status
    except urllib.error.HTTPError as exc:
        print(f"[killswitch] API {method} {url} HTTP {exc.code}: {exc.read().decode('utf-8', 'replace')}", flush=True)
        return exc.code


class KillSwitchHandler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length)
        try:
            envelope = json.loads(raw.decode("utf-8"))
            data_b64 = envelope.get("message", {}).get("data", "")
            payload = json.loads(base64.b64decode(data_b64).decode("utf-8")) if data_b64 else {}
        except Exception as exc:
            print(f"[killswitch] Bad payload: {exc}", flush=True)
            self.send_response(400)
            self.end_headers()
            return

        cost = float(payload.get("costAmount", 0.0))
        cap = float(payload.get("budgetAmount", 25.0))
        project_id = os.environ["GCP_PROJECT_ID"]
        pool_id = os.environ["WIF_POOL_ID"]
        provider_id = os.environ["WIF_PROVIDER_ID"]

        print(f"[killswitch] Budget check for {project_id}: cost=${cost:.2f} / cap=${cap:.2f}", flush=True)
        if cost >= cap:
            print(f"[killswitch] CRITICAL: Cap breached (${cost:.2f} >= ${cap:.2f})! Disabling WIF & billing.", flush=True)
            token = _metadata_access_token()
            wif_url = (
                f"https://iam.googleapis.com/v1/projects/{project_id}/locations/global/"
                f"workloadIdentityPools/{pool_id}/providers/{provider_id}?updateMask=disabled"
            )
            _api_call("PATCH", wif_url, token, {"disabled": True})
            billing_url = f"https://cloudbilling.googleapis.com/v1/projects/{project_id}/billingInfo"
            _api_call("PUT", billing_url, token, {"billingAccountName": ""})

        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"ok")


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    print(f"[killswitch] Listening on :{port}", flush=True)
    http.server.HTTPServer(("0.0.0.0", port), KillSwitchHandler).serve_forever()
