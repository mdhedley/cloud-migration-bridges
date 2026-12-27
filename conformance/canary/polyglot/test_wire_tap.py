#!/usr/bin/env python3
"""Unit tests for the Polyglot SDK Wire-Tap Proxy, Sanitizer, AMQP Inspector & Drift Assertions."""

from __future__ import annotations

import http.client
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import shutil
import socket
import ssl
import struct
import subprocess
import sys
import tempfile
import threading
from typing import Any
import unittest
from unittest import mock
import urllib.error

sys.path.insert(0, str(Path(__file__).resolve().parent))

import run_canary  # noqa: E402


def _make_amqp_frame(descriptor: int, body_extra: bytes = b"", frame_type: int = 0x00, channel: int = 0) -> bytes:
    payload = bytes([0x00, 0x53, descriptor]) + body_extra
    size = 8 + len(payload)
    return struct.pack(">IBBH", size, 2, frame_type, channel) + payload


class TestSanitization(unittest.TestCase):
    def test_sanitize_text_redacts_secrets_and_signatures(self) -> None:
        raw = (
            "Authorization: AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20261129/us-east-1/s3/aws4_request, "
            "SignedHeaders=host;x-amz-date, Signature=0123456789abcdef0123456789abcdef\n"
            "https://127.0.0.1:8089/devstoreaccount1/c/b?sv=2024-11-04&sig=SuperSecretSig123%3D&sp=r\n"
            '{"SecretString":"my-db-password","Plaintext":"c2VjcmV0"}'
        )
        clean = run_canary.sanitize_text(raw)
        self.assertNotIn("0123456789abcdef", clean)
        self.assertNotIn("AKIAIOSFODNN7EXAMPLE", clean)
        self.assertNotIn("SuperSecretSig123", clean)
        self.assertNotIn("my-db-password", clean)
        self.assertNotIn("c2VjcmV0", clean)
        self.assertIn("Signature=[REDACTED]", clean)
        self.assertIn("sig=[REDACTED]", clean)
        self.assertIn('"SecretString":"[REDACTED]"', clean)
        self.assertIn('"Plaintext":"[REDACTED]"', clean)

    def test_sanitize_headers_and_nested_records(self) -> None:
        record = {
            "language": "python",
            "path": "/devstoreaccount1/cont/blob?sv=2024-11-04&sig=abcXYZ==",
            "requestHeaders": {
                "authorization": "Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig",
                "x-amz-security-token": "FwoGZXIvYXdzEBYaSecretToken",
                "x-ms-version": "2024-11-04",
            },
            "SecretString": "top-secret-value",
            "Plaintext": "raw-plaintext-bytes",
            "KeyMaterial": "private-key-material",
        }
        clean = run_canary.sanitize_value(record)
        self.assertNotIn("abcXYZ", clean["path"])
        self.assertNotIn("eyJhbGci", clean["requestHeaders"]["authorization"])
        self.assertEqual(clean["requestHeaders"]["x-amz-security-token"], "[REDACTED]")
        self.assertEqual(clean["requestHeaders"]["x-ms-version"], "2024-11-04")
        self.assertEqual(clean["SecretString"], "[REDACTED]")
        self.assertEqual(clean["Plaintext"], "[REDACTED]")
        self.assertEqual(clean["KeyMaterial"], "[REDACTED]")


class TestAMQPInspectorAndProxy(unittest.TestCase):
    def test_amqp_stream_inspector_captures_headers_performatives_and_cbs(self) -> None:
        inspector = run_canary.AMQPStreamInspector("client_to_server")
        stream = (
            b"AMQP\x03\x01\x00\x00"
            + _make_amqp_frame(0x41, frame_type=0x01)  # SASL_INIT
            + _make_amqp_frame(0x44, frame_type=0x01)  # SASL_OUTCOME
            + b"AMQP\x00\x01\x00\x00"
            + _make_amqp_frame(0x10)  # OPEN
            + _make_amqp_frame(0x11)  # BEGIN
            + _make_amqp_frame(0x12, body_extra=b"\xa1\x04$cbs")  # ATTACH to $cbs
            + _make_amqp_frame(0x14, body_extra=b"sig=should_not_appear")  # TRANSFER
            + _make_amqp_frame(0x15)  # DISPOSITION
        )
        # Feed in odd fragments to test incremental reassembly
        inspector.feed(stream[:11])
        inspector.feed(stream[11:33])
        inspector.feed(stream[33:])

        summary = inspector.summary()
        self.assertEqual(summary["protocolHeaders"], ["AMQP 3.1.0.0", "AMQP 0.1.0.0"])
        self.assertTrue(summary["cbsDetected"])
        self.assertEqual(summary["performatives"]["OPEN"], 1)
        self.assertEqual(summary["performatives"]["BEGIN"], 1)
        self.assertEqual(summary["performatives"]["ATTACH"], 1)
        self.assertEqual(summary["performatives"]["TRANSFER"], 1)
        self.assertEqual(summary["performatives"]["DISPOSITION"], 1)
        self.assertEqual(summary["performatives"]["SASL_OUTCOME"], 1)

    def test_amqp_wire_tap_proxy_relays_and_records(self) -> None:
        backend = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        backend.bind(("127.0.0.1", 0))
        backend.listen(1)
        backend_port = backend.getsockname()[1]

        server_reply = b"AMQP\x00\x01\x00\x00" + _make_amqp_frame(0x10) + _make_amqp_frame(0x15)

        def backend_worker() -> None:
            conn, _ = backend.accept()
            _ = conn.recv(4096)
            conn.sendall(server_reply)
            conn.close()
            backend.close()

        bt = threading.Thread(target=backend_worker, daemon=True)
        bt.start()

        recorder = run_canary.WireTapRecorder()
        recorder.set_current_language("python")
        proxy = run_canary.AMQPWireTapProxy(0, backend_port, recorder)
        proxy.start()
        try:
            cli = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            cli.connect(("127.0.0.1", proxy.listen_port))
            cli.sendall(
                b"AMQP\x00\x01\x00\x00"
                + _make_amqp_frame(0x10)
                + _make_amqp_frame(0x11)
                + _make_amqp_frame(0x12)
                + _make_amqp_frame(0x14)
            )
            received = b""
            while len(received) < len(server_reply):
                chunk = cli.recv(4096)
                if not chunk:
                    break
                received += chunk
            cli.close()
            self.assertEqual(received, server_reply)
        finally:
            proxy.stop()
            bt.join(timeout=2)

        snap = recorder.snapshot()
        self.assertEqual(len(snap["amqpSessions"]), 1)
        sess = snap["amqpSessions"][0]
        self.assertEqual(sess["language"], "python")
        self.assertEqual(sess["clientToServer"]["performatives"]["TRANSFER"], 1)
        self.assertEqual(sess["serverToClient"]["performatives"]["DISPOSITION"], 1)


class TestHTTPWireTapProxy(unittest.TestCase):
    def test_http_proxy_captures_wire_headers_and_handles_chunked_upload(self) -> None:
        captured_backend_body: list[bytes] = []
        captured_backend_headers: list[dict[str, str]] = []

        class MockBridgeHandler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: object) -> None:
                return

            def do_PUT(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length) if length > 0 else b""
                captured_backend_body.append(body)
                captured_backend_headers.append({k.lower(): v for k, v in self.headers.items()})
                self.send_response(200)
                self.send_header("ETag", '"abc123"')
                self.send_header("x-amz-checksum-crc32", "AAAA==")
                self.send_header("Content-Length", "0")
                self.end_headers()

        backend = HTTPServer(("127.0.0.1", 0), MockBridgeHandler)
        bt = threading.Thread(target=backend.serve_forever, daemon=True)
        bt.start()

        recorder = run_canary.WireTapRecorder()
        recorder.set_current_language("go")
        proxy = run_canary.HTTPWireTapProxy("aws-s3-advanced", 0, backend.server_address[1], recorder)
        proxy.start()
        try:
            sock = socket.create_connection(("127.0.0.1", proxy.listen_port), timeout=5)
            chunked_req = (
                f"PUT /bkt/obj.txt HTTP/1.1\r\n"
                f"Host: 127.0.0.1:{proxy.listen_port}\r\n"
                "Authorization: AWS4-HMAC-SHA256 Credential=AKIA123/20261129/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=deadbeef1234\r\n"
                "x-amz-content-sha256: STREAMING-UNSIGNED-PAYLOAD-TRAILER\r\n"
                "Content-Encoding: aws-chunked\r\n"
                "Transfer-Encoding: chunked\r\n"
                "User-Agent: aws-sdk-go-v2/1.36.3\r\n"
                "\r\n"
                "5\r\nhello\r\n0\r\nx-amz-checksum-crc32: AAAA==\r\n\r\n"
            ).encode("ascii")
            sock.sendall(chunked_req)
            resp_raw = b""
            while True:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                resp_raw += chunk
                if b"\r\n\r\n" in resp_raw:
                    break
            sock.close()
            self.assertIn(b"200 OK", resp_raw)
        finally:
            proxy.stop()
            backend.shutdown()
            backend.server_close()
            bt.join(timeout=2)

        self.assertEqual(captured_backend_body, [b"hello"])
        self.assertEqual(
            captured_backend_headers[0]["host"], f"127.0.0.1:{proxy.listen_port}"
        )

        events = recorder.snapshot()["httpEvents"]
        self.assertEqual(len(events), 1)
        ev = events[0]
        self.assertEqual(ev["language"], "go")
        self.assertEqual(ev["operation"], "S3.PUT_Object")
        self.assertEqual(ev["statusCode"], 200)
        self.assertEqual(
            ev["requestHeaders"]["x-amz-content-sha256"],
            "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
        )
        self.assertEqual(ev["requestHeaders"]["transfer-encoding"], "chunked")
        self.assertEqual(ev["requestHeaders"]["content-encoding"], "aws-chunked")
        self.assertEqual(ev["requestHeaders"]["x-amz-checksum-crc32"], "AAAA==")
        self.assertEqual(ev["responseHeaders"]["etag"], '"abc123"')
        self.assertNotIn("deadbeef1234", json.dumps(ev))
        self.assertNotIn("AKIA123", json.dumps(ev))

    def test_http_proxy_tls_forwards_x_forwarded_proto(self) -> None:
        openssl_bin = shutil.which("openssl")
        if not openssl_bin:
            self.skipTest("openssl not available")

        seen_proto: list[str] = []

        class MockCosmosHandler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: object) -> None:
                return

            def do_GET(self) -> None:
                seen_proto.append(self.headers.get("X-Forwarded-Proto", ""))
                body = b'{"id":"ok"}'
                self.send_response(200)
                self.send_header("x-ms-version", "2020-07-15")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        backend = HTTPServer(("127.0.0.1", 0), MockCosmosHandler)
        bt = threading.Thread(target=backend.serve_forever, daemon=True)
        bt.start()
        recorder = run_canary.WireTapRecorder()
        recorder.set_current_language("java")

        with tempfile.TemporaryDirectory() as td:
            cert_path = Path(td) / "cert.pem"
            key_path = Path(td) / "key.pem"
            subprocess.run(
                [
                    openssl_bin,
                    "req",
                    "-x509",
                    "-newkey",
                    "rsa:2048",
                    "-keyout",
                    str(key_path),
                    "-out",
                    str(cert_path),
                    "-days",
                    "1",
                    "-nodes",
                    "-subj",
                    "/CN=127.0.0.1",
                ],
                check=True,
                capture_output=True,
            )
            proxy = run_canary.HTTPWireTapProxy(
                "azure-cosmos-nosql",
                0,
                backend.server_address[1],
                recorder,
                tls_certfile=cert_path,
                tls_keyfile=key_path,
            )
            proxy.start()
            try:
                client_ctx = ssl.create_default_context(cafile=str(cert_path))
                client_ctx.check_hostname = False
                conn = http.client.HTTPSConnection("127.0.0.1", proxy.listen_port, context=client_ctx, timeout=5)
                conn.request("GET", "/", headers={"x-ms-version": "2020-07-15"})
                resp = conn.getresponse()
                resp.read()
                conn.close()
                self.assertEqual(resp.status, 200)
            finally:
                proxy.stop()
                backend.shutdown()
                backend.server_close()
                bt.join(timeout=2)

        self.assertEqual(seen_proto, ["https"])
        events = recorder.snapshot()["httpEvents"]
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["responseHeaders"]["x-ms-version"], "2020-07-15")


class TestWireDriftAssertions(unittest.TestCase):
    @staticmethod
    def _passing_fixture() -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
        ops = {op: True for op in run_canary.EXPECTED_OPERATIONS}
        results: dict[str, dict[str, Any]] = {"python": {"language": "python", "status": "pass", "operations": ops}}
        wire_dump: dict[str, Any] = {
            "httpEvents": [
                {
                    "language": "python",
                    "service": "aws-dynamodb",
                    "operation": "DynamoDB_20120810.PutItem",
                    "statusCode": 200,
                    "requestHeaders": {"content-type": "application/x-amz-json-1.0"},
                    "responseHeaders": {"x-amz-crc32": "123456"},
                },
                {
                    "language": "python",
                    "service": "aws-sqs-sns",
                    "operation": "AmazonSQS.SendMessage",
                    "statusCode": 200,
                    "requestHeaders": {
                        "content-type": "application/x-amz-json-1.0",
                        "x-amzn-query-mode": "true",
                    },
                    "responseHeaders": {},
                },
                {
                    "language": "python",
                    "service": "aws-s3-advanced",
                    "operation": "S3.PUT_Object",
                    "statusCode": 200,
                    "requestHeaders": {},
                    "responseHeaders": {"etag": '"111"'},
                },
                {
                    "language": "python",
                    "service": "aws-s3-advanced",
                    "operation": "S3.GET_Object",
                    "statusCode": 200,
                    "requestHeaders": {},
                    "responseHeaders": {"etag": '"111"'},
                },
                {
                    "language": "python",
                    "service": "secrets-config-kms",
                    "operation": "secretsmanager.GetSecretValue",
                    "statusCode": 200,
                    "requestHeaders": {"content-type": "application/x-amz-json-1.1"},
                    "responseHeaders": {},
                },
                {
                    "language": "python",
                    "service": "azure-cosmos-nosql",
                    "operation": "Cosmos.POST_Docs",
                    "statusCode": 201,
                    "requestHeaders": {"x-ms-version": "2018-12-31"},
                    "responseHeaders": {"x-ms-version": "2018-12-31"},
                },
                {
                    "language": "python",
                    "service": "azure-blob-storage",
                    "operation": "AzureBlob.PUT_Blob",
                    "statusCode": 201,
                    "requestHeaders": {"x-ms-version": "2024-11-04"},
                    "responseHeaders": {"x-ms-version": "2024-11-04", "etag": '"222"'},
                },
                {
                    "language": "python",
                    "service": "azure-blob-storage",
                    "operation": "AzureBlob.GET_Blob",
                    "statusCode": 200,
                    "requestHeaders": {"x-ms-version": "2024-11-04"},
                    "responseHeaders": {"x-ms-version": "2024-11-04", "etag": '"222"'},
                },
                {
                    "language": "python",
                    "service": "azure-blob-storage",
                    "operation": "AzureBlob.GET_Blob",
                    "statusCode": 404,
                    "requestHeaders": {"x-ms-version": "2024-11-04"},
                    "responseHeaders": {"x-ms-version": "2024-11-04"},
                },
            ],
            "amqpSessions": [
                {
                    "language": "python",
                    "service": "azure-servicebus-queues",
                    "clientToServer": {
                        "protocolHeaders": ["AMQP 0.1.0.0"],
                        "performatives": {"OPEN": 1, "BEGIN": 1, "ATTACH": 2, "TRANSFER": 1, "DISPOSITION": 1},
                    },
                    "serverToClient": {
                        "protocolHeaders": ["AMQP 0.1.0.0"],
                        "performatives": {"OPEN": 1, "BEGIN": 1, "ATTACH": 2, "TRANSFER": 1, "DISPOSITION": 1},
                    },
                }
            ],
        }
        return results, wire_dump

    def test_valid_fixture_passes(self) -> None:
        results, wire_dump = self._passing_fixture()
        errs = run_canary.validate_wire_invariants(results, wire_dump, ["python"])
        self.assertEqual(errs, [])

    def test_detects_cbor_regression_on_json_service(self) -> None:
        results, wire_dump = self._passing_fixture()
        wire_dump["httpEvents"][1]["requestHeaders"] = {
            "content-type": "application/cbor",
            "smithy-protocol": "rpc-v2-cbor",
        }
        errs = run_canary.validate_wire_invariants(results, wire_dump, ["python"])
        self.assertTrue(any("CBOR" in e for e in errs), errs)

    def test_detects_missing_required_response_headers(self) -> None:
        results, wire_dump = self._passing_fixture()
        wire_dump["httpEvents"][0]["responseHeaders"] = {}  # missing x-amz-crc32
        wire_dump["httpEvents"][2]["responseHeaders"] = {}  # missing ETag
        wire_dump["httpEvents"][5]["responseHeaders"] = {}  # missing x-ms-version
        errs = run_canary.validate_wire_invariants(results, wire_dump, ["python"])
        self.assertTrue(any("x-amz-crc32" in e for e in errs), errs)
        self.assertTrue(any("ETag" in e for e in errs), errs)
        self.assertTrue(any("x-ms-version" in e for e in errs), errs)

    def test_detects_missing_amqp_performative(self) -> None:
        results, wire_dump = self._passing_fixture()
        wire_dump["amqpSessions"][0]["clientToServer"]["performatives"].pop("DISPOSITION")
        wire_dump["amqpSessions"][0]["serverToClient"]["performatives"].pop("DISPOSITION")
        errs = run_canary.validate_wire_invariants(results, wire_dump, ["python"])
        self.assertTrue(any("DISPOSITION" in e for e in errs), errs)


class TestCanaryOrchestration(unittest.TestCase):
    def test_run_language_catches_called_process_error_during_setup(self) -> None:
        err = subprocess.CalledProcessError(
            1,
            ["dotnet", "add", "Canary.csproj", "package", "AWSSDK.DynamoDBv2", "--no-restore"],
            output="error NU1107: Version conflict for AWSSDK.Core https://example.invalid/blob?sv=2024-11-04&sig=secret123",
        )
        with (
            tempfile.TemporaryDirectory() as td,
            mock.patch.object(run_canary.subprocess, "run", side_effect=err),
        ):
            res = run_canary._run_language(
                lang="dotnet",
                unpinned=True,
                scratch_dir=Path(td),
                base_env={"PATH": ""},
            )
        self.assertEqual(res["language"], "dotnet")
        self.assertEqual(res["status"], "fail")
        self.assertEqual(res["operations"], {})
        self.assertIn("NU1107", res["error"])
        self.assertNotIn("secret123", res["error"])
        self.assertIn("&sig=[REDACTED]", res["error"])

    def test_run_language_catches_oserror_when_toolchain_missing(self) -> None:
        with (
            tempfile.TemporaryDirectory() as td,
            mock.patch.object(
                run_canary.subprocess, "run", side_effect=FileNotFoundError("dotnet not found")
            ),
        ):
            res = run_canary._run_language(
                lang="dotnet",
                unpinned=False,
                scratch_dir=Path(td),
                base_env={"PATH": ""},
            )
        self.assertEqual(res["language"], "dotnet")
        self.assertEqual(res["status"], "fail")
        self.assertEqual(res["operations"], {})
        self.assertIn("dotnet not found", res["error"])

    def test_dotnet_unpinned_uses_no_restore_for_all_packages(self) -> None:
        seen_cmds: list[list[str]] = []

        def fake_run(cmd: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
            seen_cmds.append(list(cmd))
            return subprocess.CompletedProcess(args=cmd, returncode=0, stdout="", stderr="")

        fake_payload = json.dumps(
            {
                "language": "dotnet",
                "status": "pass",
                "operations": {op: True for op in run_canary.EXPECTED_OPERATIONS},
                "sdkVersions": {"AWSSDK.DynamoDBv2": "4.0.0"},
            }
        )
        fake_proc = subprocess.CompletedProcess(
            args=["dotnet", "run"], returncode=0, stdout=fake_payload + "\n", stderr=""
        )

        with (
            tempfile.TemporaryDirectory() as td,
            mock.patch.object(run_canary.subprocess, "run", side_effect=fake_run),
            mock.patch.object(run_canary, "_run_with_process_group_timeout", return_value=fake_proc),
        ):
            res = run_canary._run_language(
                lang="dotnet",
                unpinned=True,
                scratch_dir=Path(td),
                base_env={"PATH": ""},
            )

        self.assertEqual(res["status"], "pass")
        add_cmds = [c for c in seen_cmds if c[:3] == ["dotnet", "add", "Canary.csproj"]]
        self.assertEqual(len(add_cmds), 8)
        for cmd in add_cmds:
            self.assertIn("--no-restore", cmd)
        build_cmds = [c for c in seen_cmds if c[:2] == ["dotnet", "build"]]
        self.assertEqual(len(build_cmds), 1)

    def test_prepare_unpinned_java_bounds_major_versions(self) -> None:
        resolved = {
            ("software/amazon/awssdk/dynamodb", 2): "2.61.7",
            ("com/azure/azure-cosmos", 4): "4.83.0",
            ("com/azure/azure-messaging-servicebus", 7): "7.19.2",
            ("com/azure/azure-storage-blob", 12): "12.37.3",
        }
        with tempfile.TemporaryDirectory() as td:
            proj = run_canary._prepare_unpinned_java(
                run_canary.CANARY_DIR / "java",
                Path(td),
                resolver=lambda repo_path, major: resolved[(repo_path, major)],
            )
            pom_txt = (proj / "pom.xml").read_text(encoding="utf-8")
        self.assertIn("<aws.sdk.version>2.61.7</aws.sdk.version>", pom_txt)
        self.assertIn("<azure.cosmos.version>4.83.0</azure.cosmos.version>", pom_txt)
        self.assertIn("<azure.servicebus.version>7.19.2</azure.servicebus.version>", pom_txt)
        self.assertIn("<azure.storage.blob.version>12.37.3</azure.storage.blob.version>", pom_txt)
        for tag in (
            "aws.sdk.version",
            "azure.cosmos.version",
            "azure.servicebus.version",
            "azure.storage.blob.version",
        ):
            self.assertNotIn(f"<{tag}>[", pom_txt)

    def test_resolve_maven_latest_stable_filters_prereleases_and_falls_back(self) -> None:
        xml_payload = (
            b"<metadata><versioning><release>12.38.0-beta.1</release><versions>"
            b"<version>12.37.2</version>"
            b"<version>12.37.3</version>"
            b"<version>12.38.0-beta.1</version>"
            b"<version>13.0.0</version>"
            b"</versions></versioning></metadata>"
        )

        class _FakeResp:
            def __enter__(self) -> _FakeResp:
                return self

            def __exit__(self, *args: object) -> None:
                return

            def read(self) -> bytes:
                return xml_payload

        calls: list[str] = []

        def _fake_urlopen(url: str, timeout: int = 15) -> _FakeResp:
            calls.append(url)
            if len(calls) == 1:
                raise urllib.error.URLError("mirror down")
            return _FakeResp()

        with mock.patch("run_canary.urllib.request.urlopen", side_effect=_fake_urlopen):
            ver = run_canary._resolve_maven_latest_stable("com/azure/azure-storage-blob", 12)
        self.assertEqual(ver, "12.37.3")
        self.assertEqual(len(calls), 2)

    def test_run_canary_writes_report_and_wire_dump_on_language_failure(self) -> None:
        class _FakeProc:
            def poll(self) -> int:
                return 0

            def terminate(self) -> None:
                return

            def wait(self, timeout: float | None = None) -> int:
                return 0

            def kill(self) -> None:
                return

        class _FakeProxy:
            def __init__(self, *args: object, **kwargs: object) -> None:
                self.args = args
                self.kwargs = kwargs

            def start(self) -> None:
                return

            def stop(self) -> None:
                return

        def fake_run_lang(
            lang: str,
            unpinned: bool,
            scratch_dir: Path,
            base_env: dict[str, str],
            timeout_s: int = 120,
        ) -> dict[str, object]:
            if lang == "dotnet":
                return {
                    "language": "dotnet",
                    "status": "fail",
                    "durationSec": 1.2,
                    "error": "NU1107 simulated failure",
                    "operations": {},
                }
            return {
                "language": lang,
                "status": "pass",
                "durationSec": 0.5,
                "operations": {op: True for op in run_canary.EXPECTED_OPERATIONS},
            }

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            report_path = td_path / "sdk-canary-report.md"
            dump_path = td_path / "sdk-wire-dump.json"
            fake_bins = {name: td_path / name for name in ["mockgcp", *run_canary.BRIDGE_NAMES]}
            with (
                mock.patch.object(run_canary, "_build_binaries", return_value=fake_bins),
                mock.patch.object(run_canary.subprocess, "Popen", return_value=_FakeProc()),
                mock.patch.object(run_canary, "wait_for_ready"),
                mock.patch.object(run_canary, "HTTPWireTapProxy", _FakeProxy),
                mock.patch.object(run_canary, "AMQPWireTapProxy", _FakeProxy),
                mock.patch.object(run_canary, "_run_language", side_effect=fake_run_lang),
            ):
                rc = run_canary.run_canary(
                    unpinned=True,
                    languages=["dotnet", "go"],
                    report_out=report_path,
                    wire_dump_out=dump_path,
                )

            self.assertEqual(rc, 1)
            self.assertTrue(report_path.is_file())
            self.assertTrue(dump_path.is_file())
            report_txt = report_path.read_text(encoding="utf-8")
            self.assertIn("`dotnet` | `FAIL` | `0/12`", report_txt)
            self.assertIn("NU1107 simulated failure", report_txt)
            dump_obj = json.loads(dump_path.read_text(encoding="utf-8"))
            self.assertEqual(dump_obj["results"]["dotnet"]["status"], "fail")
            self.assertEqual(dump_obj["results"]["go"]["status"], "pass")
            self.assertTrue(
                any("NU1107 simulated failure" in err for err in dump_obj["invariantErrors"])
            )

    def test_format_markdown_report_renders_failed_language(self) -> None:
        results: dict[str, dict[str, object]] = {
            "dotnet": {
                "language": "dotnet",
                "status": "fail",
                "durationSec": 2.5,
                "error": "?sig=secret123 failed",
                "operations": {},
            }
        }
        report = run_canary.format_markdown_report(
            "unpinned-latest",
            results,
            {"httpEvents": [], "amqpSessions": []},
            ["[dotnet] runner failed: ?sig=secret123 failed"],
        )
        self.assertIn("- **Overall Status**: `FAIL`", report)
        self.assertIn("| `dotnet` | `FAIL` | `0/12` | `2.5` |  |", report)
        self.assertIn("?sig=[REDACTED] failed", report)
        self.assertNotIn("secret123", report)

    def test_build_java_truststore_seeds_cacerts_before_local_cert(self) -> None:
        calls: list[list[str]] = []

        def fake_run(cmd: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
            calls.append(cmd)
            return subprocess.CompletedProcess(cmd, 0, "", "")

        with tempfile.TemporaryDirectory() as td:
            cacerts = Path(td) / "cacerts"
            cert = Path(td) / "cosmos.crt"
            p12 = Path(td) / "cosmos-trust.p12"
            with (
                mock.patch.object(run_canary, "_find_java_cacerts", return_value=cacerts),
                mock.patch.object(run_canary.subprocess, "run", side_effect=fake_run),
            ):
                run_canary._build_java_truststore("/usr/bin/keytool", cert, p12)

        self.assertEqual(len(calls), 2)
        self.assertIn("-importkeystore", calls[0])
        self.assertIn(str(cacerts), calls[0])
        self.assertIn("-importcert", calls[1])
        self.assertIn(str(cert), calls[1])
        self.assertIn(str(p12), calls[1])

    def test_run_language_java_scopes_truststore_opts_to_exec_only(self) -> None:
        compile_envs: list[dict[str, str]] = []
        exec_envs: list[dict[str, str]] = []

        def fake_setup(_cmd: list[str], *, cwd: Path, env: dict[str, str]) -> None:
            compile_envs.append(env.copy())

        def fake_exec(
            cmd: list[str], *, cwd: Path, env: dict[str, str], timeout_s: int
        ) -> subprocess.CompletedProcess[str]:
            exec_envs.append(env.copy())
            return subprocess.CompletedProcess(
                cmd, 0, json.dumps({"status": "pass", "operations": {}}), ""
            )

        truststore_opt = "-Djavax.net.ssl.trustStore=/tmp/cosmos.p12 -Djavax.net.ssl.trustStorePassword=changeit"
        with tempfile.TemporaryDirectory() as td:
            scratch = Path(td) / "scratch"
            scratch.mkdir()
            with (
                mock.patch.object(run_canary, "_run_setup_cmd", side_effect=fake_setup),
                mock.patch.object(
                    run_canary, "_run_with_process_group_timeout", side_effect=fake_exec
                ),
            ):
                res = run_canary._run_language(
                    lang="java",
                    unpinned=False,
                    scratch_dir=scratch,
                    base_env={"CANARY_JAVA_TRUSTSTORE_OPTS": truststore_opt},
                )

        self.assertEqual(res["status"], "pass")
        self.assertEqual(len(compile_envs), 1)
        self.assertEqual(len(exec_envs), 1)
        self.assertNotIn("-Djavax.net.ssl.trustStore=", compile_envs[0].get("MAVEN_OPTS", ""))
        self.assertIn("-Djavax.net.ssl.trustStore=/tmp/cosmos.p12", exec_envs[0].get("MAVEN_OPTS", ""))

    def test_main_rejects_empty_languages_flag(self) -> None:
        for arg in ("", " , "):
            with mock.patch.object(run_canary, "run_canary") as mock_run:
                rc = run_canary.main(["--languages", arg])
            self.assertEqual(rc, 2)
            mock_run.assert_not_called()


if __name__ == "__main__":
    unittest.main()
