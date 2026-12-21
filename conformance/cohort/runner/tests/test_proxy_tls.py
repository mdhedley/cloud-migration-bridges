"""Hermetic unit tests for BridgeProxyPool TLS mode and F46d live smoke broker."""

from __future__ import annotations

import concurrent.futures
import http.client
import http.server
import json
import os
import ssl
import tempfile
import threading
import unittest
from pathlib import Path
from typing import Any

from conformance.cohort.runner.f46d_live_smoke import (
    prepare_f46d_env,
    serve_proxies,
)
from conformance.cohort.runner.oidc import generate_ephemeral_oidc_keypair
from conformance.cohort.runner.proxy import BridgeProxyPool


class ProxyTlsTests(unittest.TestCase):
    def test_tls_proxy_serves_emulator_pem_and_forwards_bearer_auth(self) -> None:
        captured: list[dict[str, Any]] = []

        class _CosmosUpstream(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

            def do_GET(self) -> None:
                captured.append(
                    {
                        "path": self.path,
                        "headers": {k.lower(): v for k, v in self.headers.items()},
                    }
                )
                body = b'{"id":"orders"}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        srv = http.server.HTTPServer(("127.0.0.1", 0), _CosmosUpstream)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        host, port = srv.server_address[:2]

        try:
            with BridgeProxyPool(
                {"azure-cosmos-nosql": f"http://{host}:{port}"},
                token_fetcher=lambda _aud: "cloud-run-id-token-123",
                tls_bridges={"azure-cosmos-nosql"},
            ) as pool:
                local = pool.url_for("azure-cosmos-nosql")
                self.assertTrue(local.startswith("https://127.0.0.1:"), local)
                proxy_port = int(local.rsplit(":", 1)[1])

                # 1. Fetch /_explorer/emulator.pem without trusting yet
                unverified = ssl._create_unverified_context()
                conn = http.client.HTTPSConnection(
                    "127.0.0.1", proxy_port, timeout=5, context=unverified
                )
                conn.request("GET", "/_explorer/emulator.pem")
                pem_resp = conn.getresponse()
                pem_bytes = pem_resp.read()
                conn.close()
                self.assertEqual(pem_resp.status, 200)
                self.assertIn(b"-----BEGIN CERTIFICATE-----", pem_bytes)
                # /_explorer/emulator.pem is served locally, not forwarded
                self.assertEqual(len(captured), 0)

                # 2. Verify TLS connection using downloaded emulator.pem
                with tempfile.NamedTemporaryFile(suffix=".pem") as pem_file:
                    pem_file.write(pem_bytes)
                    pem_file.flush()
                    verified = ssl.create_default_context(cafile=pem_file.name)
                    conn2 = http.client.HTTPSConnection(
                        "127.0.0.1", proxy_port, timeout=5, context=verified
                    )
                    conn2.request(
                        "GET",
                        "/dbs/shop/colls/orders",
                        headers={"Authorization": "Bearer cosmos-oidc-jwt-abc"},
                    )
                    api_resp = conn2.getresponse()
                    api_body = api_resp.read()
                    conn2.close()

                self.assertEqual(api_resp.status, 200)
                self.assertEqual(api_body, b'{"id":"orders"}')
                self.assertEqual(len(captured), 1)
                hdrs = captured[0]["headers"]
                self.assertEqual(
                    hdrs["x-serverless-authorization"],
                    "Bearer cloud-run-id-token-123",
                )
                self.assertEqual(hdrs["authorization"], "Bearer cosmos-oidc-jwt-abc")
                self.assertEqual(hdrs["x-bridge-forwarded-proto"], "https")
        finally:
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2)

    def test_tls_proxy_rewrites_cosmos_database_account_endpoints(self) -> None:
        captured: list[dict[str, Any]] = []

        class _CosmosAccountUpstream(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

            def do_GET(self) -> None:
                captured.append(
                    {
                        "path": self.path,
                        "headers": {k.lower(): v for k, v in self.headers.items()},
                    }
                )
                if self.path == "/":
                    payload = {
                        "_rid": "abcd==",
                        "id": "gcp-migration-bridge-cosmos",
                        "writableLocations": [
                            {
                                "name": "Local",
                                "databaseAccountEndpoint": "https://azure-cosmos-nosql-upstream.a.run.app/",
                            }
                        ],
                        "readableLocations": [
                            {
                                "name": "Local",
                                "databaseAccountEndpoint": "https://azure-cosmos-nosql-upstream.a.run.app/",
                            }
                        ],
                    }
                else:
                    payload = {
                        "id": "orders",
                        "writableLocations": [
                            {
                                "name": "Local",
                                "databaseAccountEndpoint": "https://azure-cosmos-nosql-upstream.a.run.app/",
                            }
                        ],
                    }
                body = json.dumps(payload).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        srv = http.server.HTTPServer(("127.0.0.1", 0), _CosmosAccountUpstream)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        host, port = srv.server_address[:2]

        try:
            with BridgeProxyPool(
                {"azure-cosmos-nosql": f"http://{host}:{port}"},
                token_fetcher=lambda _aud: "cloud-run-id-token-456",
                tls_bridges={"azure-cosmos-nosql"},
            ) as pool:
                local = pool.url_for("azure-cosmos-nosql")
                proxy_port = int(local.rsplit(":", 1)[1])
                expected_origin = f"https://127.0.0.1:{proxy_port}/"

                unverified = ssl._create_unverified_context()
                conn = http.client.HTTPSConnection(
                    "127.0.0.1", proxy_port, timeout=5, context=unverified
                )
                conn.request("GET", "/_explorer/emulator.pem")
                pem_bytes = conn.getresponse().read()
                conn.close()

                with tempfile.NamedTemporaryFile(suffix=".pem") as pem_file:
                    pem_file.write(pem_bytes)
                    pem_file.flush()
                    verified = ssl.create_default_context(cafile=pem_file.name)

                    # 1. GET / rewrites writableLocations & readableLocations to loopback proxy
                    conn1 = http.client.HTTPSConnection(
                        "127.0.0.1", proxy_port, timeout=5, context=verified
                    )
                    conn1.request("GET", "/", headers={"Accept-Encoding": "gzip"})
                    r1 = conn1.getresponse()
                    b1 = r1.read()
                    cl1 = r1.getheader("Content-Length")
                    conn1.close()

                    self.assertEqual(r1.status, 200)
                    self.assertEqual(cl1, str(len(b1)))
                    doc1 = json.loads(b1.decode("utf-8"))
                    self.assertEqual(doc1["_rid"], "abcd==")
                    self.assertEqual(doc1["id"], "gcp-migration-bridge-cosmos")
                    self.assertEqual(
                        doc1["writableLocations"][0]["databaseAccountEndpoint"],
                        expected_origin,
                    )
                    self.assertEqual(
                        doc1["readableLocations"][0]["databaseAccountEndpoint"],
                        expected_origin,
                    )
                    self.assertNotIn("accept-encoding", captured[0]["headers"])

                    # 2. Non-root path is NOT rewritten
                    conn2 = http.client.HTTPSConnection(
                        "127.0.0.1", proxy_port, timeout=5, context=verified
                    )
                    conn2.request("GET", "/dbs/shop/colls/orders")
                    r2 = conn2.getresponse()
                    b2 = r2.read()
                    conn2.close()

                    self.assertEqual(r2.status, 200)
                    doc2 = json.loads(b2.decode("utf-8"))
                    self.assertEqual(
                        doc2["writableLocations"][0]["databaseAccountEndpoint"],
                        "https://azure-cosmos-nosql-upstream.a.run.app/",
                    )
        finally:
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2)

    def test_f46d_prepare_and_serve_proxies_sts_and_cosmos_bearer(self) -> None:
        sts_calls: list[bytes] = []

        class _MockBridge(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length") or "0")
                body = self.rfile.read(length)
                sts_calls.append(body)
                xml_resp = (
                    b"<AssumeRoleWithWebIdentityResponse>"
                    b"<AssumeRoleWithWebIdentityResult><Credentials>"
                    b"<AccessKeyId>ASIAF46DTESTKEY</AccessKeyId>"
                    b"<SecretAccessKey>f46d-secret-key</SecretAccessKey>"
                    b"<SessionToken>f46d-session-tok</SessionToken>"
                    b"</Credentials></AssumeRoleWithWebIdentityResult>"
                    b"</AssumeRoleWithWebIdentityResponse>"
                )
                self.send_response(200)
                self.send_header("Content-Type", "text/xml")
                self.send_header("Content-Length", str(len(xml_resp)))
                self.end_headers()
                self.wfile.write(xml_resp)

        srv = http.server.HTTPServer(("127.0.0.1", 0), _MockBridge)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        host, port = srv.server_address[:2]
        priv_pem, jwks = generate_ephemeral_oidc_keypair("f46d-kid")

        try:
            state = {
                "run_id": "gh-999-1",
                "service_urls": {
                    "aws-dynamodb": f"http://{host}:{port}",
                    "azure-cosmos-nosql": f"http://{host}:{port}",
                },
                "oidc": {
                    "kid": "f46d-kid",
                    "issuer": "https://issuer.e2e.local",
                    "audience": "cloud-migration-bridges",
                    "jwks": jwks,
                    "private_key_pem": priv_pem,
                },
            }

            with BridgeProxyPool(
                state["service_urls"],
                token_fetcher=lambda _aud: "id-tok-1",
                tls_bridges={"azure-cosmos-nosql"},
            ) as pool:
                env = prepare_f46d_env(state, pool)
                self.assertEqual(env["AWS_ACCESS_KEY_ID"], "ASIAF46DTESTKEY")
                self.assertEqual(env["AWS_SECRET_ACCESS_KEY"], "f46d-secret-key")
                self.assertEqual(env["AWS_SESSION_TOKEN"], "f46d-session-tok")
                self.assertTrue(env["DDB_PROXY_URL"].startswith("http://127.0.0.1:"))
                self.assertTrue(
                    env["COSMOS_PROXY_URL"].startswith("https://127.0.0.1:")
                )
                self.assertTrue(env["COSMOS_PROXY_URL"].endswith("/"))
                self.assertEqual(env["COSMOS_BEARER_TOKEN"].count("."), 2)
                self.assertEqual(len(sts_calls), 1)
                self.assertIn(b"Action=AssumeRoleWithWebIdentity", sts_calls[0])

            with tempfile.TemporaryDirectory() as td:
                td_path = Path(td)
                state_path = td_path / "state.json"
                env_path = td_path / "f46d-env.sh"
                pid_path = td_path / "f46d.pid"
                state_path.write_text(json.dumps(state), encoding="utf-8")

                stop_ev = threading.Event()
                with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool_exec:
                    fut = pool_exec.submit(
                        serve_proxies,
                        state_file=state_path,
                        env_file=env_path,
                        pid_file=pid_path,
                        token_fetcher=lambda _aud: "id-tok-2",
                        stop_event=stop_ev,
                    )
                    deadline = threading.Event()
                    while not env_path.exists() and not fut.done():
                        deadline.wait(0.05)
                    stop_ev.set()
                    rc = fut.result(timeout=5)
                self.assertEqual(rc, 0)
                self.assertTrue(env_path.is_file())
                mode = os.stat(env_path).st_mode & 0o777
                self.assertEqual(mode, 0o600)
                env_txt = env_path.read_text(encoding="utf-8")
                self.assertIn("export AWS_ACCESS_KEY_ID=ASIAF46DTESTKEY", env_txt)
                self.assertIn("export COSMOS_BEARER_TOKEN=", env_txt)
                self.assertFalse(pid_path.exists())
        finally:
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
