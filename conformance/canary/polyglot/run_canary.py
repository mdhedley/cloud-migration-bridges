#!/usr/bin/env python3
"""Polyglot @latest SDK Wire-Tap Canary Orchestrator & In-Process Proxy (F32).

Builds and starts mockgcp + the 7 Stage 1 Go bridges on ephemeral loopback ports
with BRIDGE_STORE_DRIVER=memory and AUTH_MODE=WORKLOAD_PASSTHROUGH, places 7 HTTP
reverse-proxy wire-taps + 1 TCP AMQP 1.0 wire-tap in front of them, executes the
12-operation AWS & Azure SDK smoke matrix across 5 languages (Python, TypeScript,
Java, .NET, Go), sanitizes secrets/signatures, validates wire invariants, and
writes Markdown + JSON reports.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable
import contextlib
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any
from urllib.parse import urlsplit
import urllib.request
import xml.etree.ElementTree as ET

REPO_ROOT = Path(__file__).resolve().parents[3]
CANARY_DIR = Path(__file__).resolve().parent

BRIDGE_NAMES = [
    "aws-dynamodb",
    "aws-sqs-sns",
    "aws-s3-advanced",
    "secrets-config-kms",
    "azure-cosmos-nosql",
    "azure-servicebus-queues",
    "azure-blob-storage",
]

LANGUAGES = ["python", "typescript", "java", "dotnet", "go"]

EXPECTED_OPERATIONS = [
    "ddb_put_item",
    "ddb_get_item",
    "ddb_conditional_fail",
    "sqs_send",
    "sqs_receive_delete",
    "s3_put_get",
    "secrets_create_get",
    "kms_encrypt_decrypt",
    "cosmos_crud_query",
    "servicebus_amqp",
    "blob_upload_download",
    "azure_error_roundtrip",
]

# Well-known local emulator credentials (not real cloud secrets).
COSMOS_EMULATOR_KEY = (
    "C2y6yDjf5/R+ob0N8A7Cgv30VRDJIWEHLM+4QDU5DE2nQ9nDuVTqobD4b8mGGyPMbIZnqyMsEcaGQy67XIw/Jw=="
)
AZURITE_ACCOUNT_NAME = "devstoreaccount1"
AZURITE_ACCOUNT_KEY = (
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
)
SB_SAS_KEY_NAME = "RootManageSharedAccessKey"
SB_SAS_KEY_VALUE = "SAS_KEY_VALUE"

INSPECTED_HEADER_KEYS = {
    "content-type",
    "smithy-protocol",
    "x-amz-content-sha256",
    "transfer-encoding",
    "content-encoding",
    "x-amzn-query-mode",
    "x-ms-version",
    "user-agent",
    "x-amz-crc32",
    "etag",
    "x-amz-sdk-checksum-algorithm",
    "x-amz-trailer",
    "x-amzn-errortype",
    "x-ms-error-code",
    "x-ms-substatus",
}

SENSITIVE_HEADER_KEYS = {
    "authorization",
    "x-amz-security-token",
    "x-api-key",
    "api-key",
    "x-ms-copy-source",
}

SENSITIVE_FIELD_NAMES = {
    "secretstring",
    "secretbinary",
    "plaintext",
    "keymaterial",
    "privatekey",
    "sharedaccesskey",
    "accountkey",
    "secretaccesskey",
    "x-amz-security-token",
    "authorization",
}

AMQP_PERFORMATIVES: dict[int, str] = {
    0x10: "OPEN",
    0x11: "BEGIN",
    0x12: "ATTACH",
    0x13: "FLOW",
    0x14: "TRANSFER",
    0x15: "DISPOSITION",
    0x16: "DETACH",
    0x17: "END",
    0x18: "CLOSE",
    0x40: "SASL_MECHANISMS",
    0x41: "SASL_INIT",
    0x42: "SASL_CHALLENGE",
    0x43: "SASL_RESPONSE",
    0x44: "SASL_OUTCOME",
}

HOP_BY_HOP_HEADERS = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
}

_SIG_PARAM_RE = re.compile(r"([?&;]|^)sig=([^&\s\"';]+)", re.IGNORECASE)
_SHARED_KEY_KV_RE = re.compile(
    r"(SharedAccessKey|AccountKey|SecretAccessKey)=([^;\s\"']+)", re.IGNORECASE
)
_SIGV4_CRED_RE = re.compile(r"(Credential=)([^,\s]+)", re.IGNORECASE)
_SIGV4_SIG_RE = re.compile(r"(Signature=)([0-9a-fA-F]+)", re.IGNORECASE)
_BEARER_RE = re.compile(r"(Bearer\s+)(\S+)", re.IGNORECASE)
_SHAREDKEY_HDR_RE = re.compile(r"(SharedKey(?:Lite)?\s+[^:\s]+:)(\S+)", re.IGNORECASE)
_JSON_SECRET_RE = re.compile(
    r'("(?:SecretString|SecretBinary|Plaintext|KeyMaterial|PrivateKey)"\s*:\s*")([^"]*)(")',
    re.IGNORECASE,
)


def sanitize_text(text: str) -> str:
    """Redact credentials, SigV4 signatures, SAS sig= params, and secret/key literals."""
    if not text:
        return text
    out = _SIGV4_SIG_RE.sub(r"\1[REDACTED]", text)
    out = _SIGV4_CRED_RE.sub(r"\1[REDACTED]", out)
    out = _BEARER_RE.sub(r"\1[REDACTED]", out)
    out = _SHAREDKEY_HDR_RE.sub(r"\1[REDACTED]", out)
    out = _SIG_PARAM_RE.sub(r"\1sig=[REDACTED]", out)
    out = _SHARED_KEY_KV_RE.sub(r"\1=[REDACTED]", out)
    out = _JSON_SECRET_RE.sub(r"\1[REDACTED]\3", out)
    return out


def sanitize_headers(headers: dict[str, str]) -> dict[str, str]:
    """Return a copy of headers with sensitive credentials/tokens redacted."""
    clean: dict[str, str] = {}
    for k, v in headers.items():
        kl = k.lower()
        if kl == "x-amz-security-token":
            clean[k] = "[REDACTED]"
        elif kl == "authorization":
            sanitized = sanitize_text(v)
            if sanitized == v and v.strip():
                sanitized = "[REDACTED]"
            clean[k] = sanitized
        elif kl in SENSITIVE_HEADER_KEYS:
            clean[k] = sanitize_text(v) if "sig=" in v.lower() else "[REDACTED]"
        else:
            clean[k] = sanitize_text(v)
    return clean


def sanitize_value(val: Any) -> Any:
    """Recursively sanitize dicts, lists, and strings before writing dumps/reports."""
    if isinstance(val, dict):
        out: dict[str, Any] = {}
        for k, v in val.items():
            kl = str(k).lower()
            if kl in SENSITIVE_FIELD_NAMES:
                out[k] = "[REDACTED]"
            elif kl in {"requestheaders", "responseheaders", "headers"} and isinstance(v, dict):
                out[k] = sanitize_headers({str(hk): str(hv) for hk, hv in v.items()})
            else:
                out[k] = sanitize_value(v)
        return out
    if isinstance(val, list):
        return [sanitize_value(item) for item in val]
    if isinstance(val, str):
        return sanitize_text(val)
    return val


def is_inspected_header(name: str) -> bool:
    nl = name.lower()
    return nl in INSPECTED_HEADER_KEYS or nl.startswith("x-amz-checksum-")


def extract_inspected_headers(items: list[tuple[str, str]]) -> dict[str, str]:
    captured: dict[str, str] = {}
    for k, v in items:
        kl = k.lower()
        if is_inspected_header(kl):
            if kl in captured and captured[kl] != v:
                captured[kl] = f"{captured[kl]}, {v}"
            else:
                captured[kl] = v
        elif kl in {"authorization", "x-amz-security-token"}:
            captured[kl] = v
    return sanitize_headers(captured)


def infer_http_operation(service: str, method: str, path: str, req_headers: dict[str, str]) -> str:
    """Derive a readable operation label from wire metadata."""
    lower_hdrs = {k.lower(): v for k, v in req_headers.items()}
    amz_target = lower_hdrs.get("x-amz-target", "")
    if amz_target:
        return amz_target
    smithy_proto = lower_hdrs.get("smithy-protocol", "")
    if smithy_proto and "/operation/" in path:
        return path.rsplit("/operation/", 1)[-1]
    clean_path = path.split("?", 1)[0]
    if service == "aws-s3-advanced":
        segs = [s for s in clean_path.split("/") if s]
        if len(segs) <= 1:
            return f"S3.{method}_Bucket"
        return f"S3.{method}_Object"
    if service == "azure-cosmos-nosql":
        if clean_path == "/":
            return "Cosmos.GetDatabaseAccount"
        if clean_path.endswith("/docs"):
            if lower_hdrs.get("x-ms-documentdb-isquery", "").lower() == "true":
                return "Cosmos.QueryItems"
            return f"Cosmos.{method}_Docs"
        if "/docs/" in clean_path:
            return f"Cosmos.{method}_Doc"
        if clean_path.endswith("/colls") or "/colls/" in clean_path:
            return f"Cosmos.{method}_Container"
        if clean_path.endswith("/dbs") or "/dbs/" in clean_path:
            return f"Cosmos.{method}_Database"
    if service == "azure-blob-storage":
        segs = [s for s in clean_path.split("/") if s]
        if "restype=container" in path.lower():
            return f"AzureBlob.{method}_Container"
        if len(segs) >= 3:
            return f"AzureBlob.{method}_Blob"
    return f"{service}.{method}:{clean_path}"


class AMQPStreamInspector:
    """Incremental AMQP 1.0 protocol header & performative frame inspector."""

    def __init__(self, direction: str) -> None:
        self.direction = direction
        self._buf = bytearray()
        self._expect_proto_header = True
        self.protocol_headers: list[str] = []
        self.performatives: dict[str, int] = {}
        self.cbs_detected = False
        self.total_frames = 0

    def feed(self, data: bytes) -> None:
        if not data:
            return
        self._buf.extend(data)
        while True:
            if self._expect_proto_header:
                if len(self._buf) < 8:
                    return
                if self._buf[:4] == b"AMQP":
                    hdr = bytes(self._buf[:8])
                    del self._buf[:8]
                    self.protocol_headers.append(
                        f"AMQP {hdr[4]}.{hdr[5]}.{hdr[6]}.{hdr[7]}"
                    )
                    self._expect_proto_header = False
                    continue
                self._expect_proto_header = False

            if len(self._buf) >= 8 and self._buf[:4] == b"AMQP":
                hdr = bytes(self._buf[:8])
                del self._buf[:8]
                self.protocol_headers.append(
                    f"AMQP {hdr[4]}.{hdr[5]}.{hdr[6]}.{hdr[7]}"
                )
                continue

            if len(self._buf) < 8:
                return
            frame_size = int.from_bytes(self._buf[0:4], "big")
            doff = self._buf[4]
            frame_type = self._buf[5]
            if frame_size < 8 or doff < 2 or frame_size > 16 * 1024 * 1024:
                # Resync defensively if unexpected bytes appear
                del self._buf[:1]
                continue
            if len(self._buf) < frame_size:
                return
            frame_bytes = bytes(self._buf[:frame_size])
            del self._buf[:frame_size]
            self.total_frames += 1

            header_len = doff * 4
            if header_len > frame_size:
                continue
            body = frame_bytes[header_len:]
            if not body:
                self._inc("EMPTY_HEARTBEAT")
                continue

            if b"$cbs" in body:
                self.cbs_detected = True

            perf_name = self._parse_performative(body, frame_type)
            self._inc(perf_name)
            if perf_name == "SASL_OUTCOME":
                # AMQP 1.0 Part 5 §5.3: bare AMQP protocol header follows SASL outcome.
                self._expect_proto_header = True

    def _inc(self, name: str) -> None:
        self.performatives[name] = self.performatives.get(name, 0) + 1

    @staticmethod
    def _parse_performative(body: bytes, frame_type: int) -> str:
        # Described type starts with 0x00 followed by smallulong (0x53 <1B>),
        # ulong (0x80 <8B>), or ulong0 (0x44).
        if len(body) >= 3 and body[0] == 0x00:
            fmt = body[1]
            code: int | None = None
            if fmt == 0x53 and len(body) >= 3:
                code = body[2]
            elif fmt == 0x80 and len(body) >= 10:
                code = int.from_bytes(body[2:10], "big")
            elif fmt == 0x44:
                code = 0
            if code is not None:
                return AMQP_PERFORMATIVES.get(code, f"UNKNOWN_0x{code:02x}")
        return f"FRAME_TYPE_0x{frame_type:02x}"

    def summary(self) -> dict[str, Any]:
        return {
            "direction": self.direction,
            "protocolHeaders": list(self.protocol_headers),
            "performatives": dict(self.performatives),
            "totalFrames": self.total_frames,
            "cbsDetected": self.cbs_detected,
        }


class WireTapRecorder:
    """Thread-safe recorder for sanitized HTTP & AMQP wire events."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._current_language = "unknown"
        self.http_events: list[dict[str, Any]] = []
        self.amqp_sessions: list[dict[str, Any]] = []

    def set_current_language(self, language: str) -> None:
        with self._lock:
            self._current_language = language

    def get_current_language(self) -> str:
        with self._lock:
            return self._current_language

    def record_http(self, event: dict[str, Any]) -> None:
        sanitized = sanitize_value(event)
        with self._lock:
            self.http_events.append(sanitized)

    def record_amqp_session(self, session: dict[str, Any]) -> None:
        sanitized = sanitize_value(session)
        with self._lock:
            self.amqp_sessions.append(sanitized)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "httpEvents": list(self.http_events),
                "amqpSessions": list(self.amqp_sessions),
            }


def _read_chunked_http_body(rfile: Any) -> tuple[bytes, dict[str, str]]:
    """Decode an HTTP/1.1 Transfer-Encoding: chunked entity body and optional trailers."""
    chunks: list[bytes] = []
    trailers: dict[str, str] = {}
    while True:
        line = rfile.readline()
        if not line:
            raise ValueError("unexpected EOF reading HTTP chunk size")
        size_token = line.strip().split(b";", 1)[0]
        chunk_size = int(size_token, 16)
        if chunk_size == 0:
            while True:
                tline = rfile.readline()
                if not tline or tline in (b"\r\n", b"\n"):
                    break
                decoded = tline.decode("latin-1").strip()
                if ":" in decoded:
                    tk, tv = decoded.split(":", 1)
                    trailers[tk.strip()] = tv.strip()
            break
        data = rfile.read(chunk_size)
        if len(data) != chunk_size:
            raise ValueError("unexpected EOF reading HTTP chunk payload")
        chunks.append(data)
        crlf = rfile.read(2)
        if crlf not in (b"\r\n", b"\n"):
            # Consume remainder if LF-only
            if not crlf.endswith(b"\n"):
                raise ValueError("malformed CRLF after HTTP chunk")
    return b"".join(chunks), trailers


class _WireTapHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        handler_cls: type[BaseHTTPRequestHandler],
        service_name: str,
        backend_host: str,
        backend_port: int,
        recorder: WireTapRecorder,
        is_tls: bool = False,
    ) -> None:
        self.service_name = service_name
        self.backend_host = backend_host
        self.backend_port = backend_port
        self.recorder = recorder
        self.is_tls = is_tls
        super().__init__(server_address, handler_cls)


class _WireTapHTTPHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:
        return

    def _proxy(self) -> None:
        srv: _WireTapHTTPServer = self.server  # type: ignore[assignment]
        raw_header_items = list(self.headers.items())
        lower_hdrs = {k.lower(): v for k, v in raw_header_items}

        te = lower_hdrs.get("transfer-encoding", "").lower()
        trailer_hdrs: dict[str, str] = {}
        if "chunked" in te:
            req_body, trailer_hdrs = _read_chunked_http_body(self.rfile)
        elif "content-length" in lower_hdrs:
            length = int(lower_hdrs["content-length"])
            req_body = self.rfile.read(length) if length > 0 else b""
        else:
            req_body = b""

        # Forward to backend preserving Host (required for Cosmos Gateway discovery).
        fwd_headers: dict[str, str] = {}
        for k, v in raw_header_items:
            kl = k.lower()
            if kl in HOP_BY_HOP_HEADERS or kl == "expect" or kl == "content-length":
                continue
            fwd_headers[k] = v
        fwd_headers["Content-Length"] = str(len(req_body))
        fwd_headers["Connection"] = "close"
        if srv.is_tls:
            fwd_headers["X-Forwarded-Proto"] = "https"

        conn = http.client.HTTPConnection(srv.backend_host, srv.backend_port, timeout=30)
        try:
            conn.request(self.command, self.path, body=req_body, headers=fwd_headers)
            resp = conn.getresponse()
            resp_headers_list = resp.getheaders()
            if self.command == "HEAD" or resp.status in (204, 304):
                resp_body = b""
            else:
                resp_body = resp.read()
            status = resp.status
            reason = resp.reason
        finally:
            conn.close()

        req_hdr_map = {k: v for k, v in raw_header_items}
        req_hdr_map.update(trailer_hdrs)
        op_name = infer_http_operation(srv.service_name, self.command, self.path, req_hdr_map)
        req_captured = extract_inspected_headers(list(req_hdr_map.items()))
        if "x-amz-target" in lower_hdrs:
            req_captured["x-amz-target"] = lower_hdrs["x-amz-target"]
        resp_captured = extract_inspected_headers(resp_headers_list)

        srv.recorder.record_http(
            {
                "language": srv.recorder.get_current_language(),
                "service": srv.service_name,
                "operation": op_name,
                "method": self.command,
                "path": self.path,
                "statusCode": status,
                "requestBytes": len(req_body),
                "responseBytes": len(resp_body),
                "requestHeaders": req_captured,
                "responseHeaders": resp_captured,
            }
        )

        self.send_response(status, reason)
        for k, v in resp_headers_list:
            kl = k.lower()
            if kl in HOP_BY_HOP_HEADERS:
                continue
            if kl == "content-length" and self.command != "HEAD":
                continue
            safe_k = k.replace("\r", "").replace("\n", "")
            safe_v = v.replace("\r", "").replace("\n", "")
            self.send_header(safe_k, safe_v)
        if self.command != "HEAD" and status not in (204, 304):
            self.send_header("Content-Length", str(len(resp_body)))
        self.send_header("Connection", "close")
        self.end_headers()
        if self.command != "HEAD" and status not in (204, 304) and resp_body:
            self.wfile.write(resp_body)
        self.close_connection = True

    def do_GET(self) -> None:
        self._proxy()

    def do_HEAD(self) -> None:
        self._proxy()

    def do_POST(self) -> None:
        self._proxy()

    def do_PUT(self) -> None:
        self._proxy()

    def do_DELETE(self) -> None:
        self._proxy()

    def do_PATCH(self) -> None:
        self._proxy()

    def do_OPTIONS(self) -> None:
        self._proxy()


class HTTPWireTapProxy:
    """Manages one HTTP (or HTTPS TLS-terminating) wire-tap reverse proxy listener on loopback."""

    def __init__(
        self,
        service_name: str,
        listen_port: int,
        backend_port: int,
        recorder: WireTapRecorder,
        tls_certfile: Path | None = None,
        tls_keyfile: Path | None = None,
    ) -> None:
        self.service_name = service_name
        self.listen_port = listen_port
        self.backend_port = backend_port
        self.recorder = recorder
        is_tls = tls_certfile is not None and tls_keyfile is not None
        self._srv = _WireTapHTTPServer(
            ("127.0.0.1", listen_port),
            _WireTapHTTPHandler,
            service_name=service_name,
            backend_host="127.0.0.1",
            backend_port=backend_port,
            recorder=recorder,
            is_tls=is_tls,
        )
        if is_tls:
            ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ssl_ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            ssl_ctx.load_cert_chain(certfile=str(tls_certfile), keyfile=str(tls_keyfile))
            self._srv.socket = ssl_ctx.wrap_socket(self._srv.socket, server_side=True)
        self.listen_port = self._srv.server_address[1]
        self._thread = threading.Thread(
            target=self._srv.serve_forever, name=f"http-tap-{service_name}", daemon=True
        )

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._srv.shutdown()
        self._srv.server_close()
        self._thread.join(timeout=5)


class AMQPWireTapProxy:
    """TCP proxy forwarding AMQP 1.0 traffic while inspecting protocol headers & performatives."""

    def __init__(
        self,
        listen_port: int,
        backend_port: int,
        recorder: WireTapRecorder,
    ) -> None:
        self.listen_port = listen_port
        self.backend_port = backend_port
        self.recorder = recorder
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", listen_port))
        self.listen_port = self._sock.getsockname()[1]
        self._sock.listen(32)
        self._sock.settimeout(0.25)
        self._stop_evt = threading.Event()
        self._thread = threading.Thread(target=self._accept_loop, name="amqp-tap", daemon=True)
        self._conn_threads: list[threading.Thread] = []

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop_evt.set()
        with contextlib.suppress(OSError):
            self._sock.close()
        self._thread.join(timeout=5)
        for t in self._conn_threads:
            t.join(timeout=2)

    def _accept_loop(self) -> None:
        while not self._stop_evt.is_set():
            client_sock: socket.socket | None = None
            try:
                client_sock, _ = self._sock.accept()
            except TimeoutError:
                client_sock = None
            except OSError:
                break
            if client_sock is None:
                continue
            lang = self.recorder.get_current_language()
            t = threading.Thread(
                target=self._handle_conn, args=(client_sock, lang), daemon=True
            )
            self._conn_threads.append(t)
            t.start()

    def _handle_conn(self, client_sock: socket.socket, language: str) -> None:
        backend_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        c2s = AMQPStreamInspector("client_to_server")
        s2c = AMQPStreamInspector("server_to_client")
        try:
            backend_sock.connect(("127.0.0.1", self.backend_port))
        except OSError:
            client_sock.close()
            backend_sock.close()
            return

        def relay(src: socket.socket, dst: socket.socket, inspector: AMQPStreamInspector) -> None:
            try:
                with contextlib.suppress(OSError):
                    while not self._stop_evt.is_set():
                        chunk = src.recv(65536)
                        if not chunk:
                            break
                        dst.sendall(chunk)
                        inspector.feed(chunk)
            finally:
                with contextlib.suppress(OSError):
                    dst.shutdown(socket.SHUT_WR)

        t1 = threading.Thread(target=relay, args=(client_sock, backend_sock, c2s), daemon=True)
        t2 = threading.Thread(target=relay, args=(backend_sock, client_sock, s2c), daemon=True)
        t1.start()
        t2.start()
        t1.join(timeout=30)
        t2.join(timeout=30)
        client_sock.close()
        backend_sock.close()

        self.recorder.record_amqp_session(
            {
                "language": language,
                "service": "azure-servicebus-queues",
                "clientToServer": c2s.summary(),
                "serverToClient": s2c.summary(),
            }
        )


def allocate_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def wait_for_ready(url: str, timeout_s: float = 20.0) -> None:
    parts = urlsplit(url)
    host = parts.hostname or "127.0.0.1"
    deadline = time.monotonic() + timeout_s
    last_err: str = ""
    while time.monotonic() < deadline:
        try:
            conn = http.client.HTTPConnection(host, parts.port, timeout=1.5)
            conn.request("GET", parts.path or "/healthz/ready")
            resp = conn.getresponse()
            resp.read()
            conn.close()
            if resp.status == 200:
                return
            last_err = f"HTTP {resp.status}"
        except OSError as exc:
            last_err = str(exc)
        time.sleep(0.15)
    raise RuntimeError(f"Service at {url} did not become ready within {timeout_s}s ({last_err})")


def validate_wire_invariants(
    results: dict[str, dict[str, Any]],
    wire_dump: dict[str, Any],
    languages: list[str],
) -> list[str]:
    """Check all 5 languages x 12 operations and mandatory wire-protocol invariants."""
    errors: list[str] = []
    http_events: list[dict[str, Any]] = wire_dump.get("httpEvents", [])
    amqp_sessions: list[dict[str, Any]] = wire_dump.get("amqpSessions", [])

    for lang in languages:
        res = results.get(lang)
        if not res:
            errors.append(f"[{lang}] missing runner result")
            continue
        if res.get("status") != "pass":
            errors.append(f"[{lang}] runner failed: {res.get('error', 'unknown error')}")
            continue
        ops = res.get("operations", {})
        for op in EXPECTED_OPERATIONS:
            if not ops.get(op):
                errors.append(f"[{lang}] operation {op} did not pass")

        lang_http = [e for e in http_events if e.get("language") == lang]
        lang_amqp = [s for s in amqp_sessions if s.get("language") == lang]

        for svc in (
            "aws-dynamodb",
            "aws-sqs-sns",
            "aws-s3-advanced",
            "secrets-config-kms",
            "azure-cosmos-nosql",
            "azure-blob-storage",
        ):
            if not any(e.get("service") == svc for e in lang_http):
                errors.append(f"[{lang}] no HTTP wire events captured for {svc}")

        # 1. JSON-only AWS services must never regress to CBOR / smithy rpc-v2-cbor.
        for e in lang_http:
            svc = e.get("service")
            req_h = {k.lower(): v for k, v in e.get("requestHeaders", {}).items()}
            ct = req_h.get("content-type", "").lower()
            sp = req_h.get("smithy-protocol", "").lower()
            if svc in ("aws-sqs-sns", "secrets-config-kms") and (
                "cbor" in ct or "rpc-v2-cbor" in sp
            ):
                errors.append(
                    f"[{lang}] unexpected CBOR wire regression on {svc}: Content-Type={ct!r}, smithy-protocol={sp!r}"
                )

        # 2. DynamoDB 200 OK JSON 1.0 responses must include x-amz-crc32.
        ddb_ok = [
            e
            for e in lang_http
            if e.get("service") == "aws-dynamodb" and e.get("statusCode") == 200
        ]
        if not ddb_ok:
            errors.append(f"[{lang}] no HTTP 200 responses captured for aws-dynamodb")
        for e in ddb_ok:
            req_h = {k.lower(): v for k, v in e.get("requestHeaders", {}).items()}
            resp_h = {k.lower(): v for k, v in e.get("responseHeaders", {}).items()}
            if "cbor" in req_h.get("content-type", "").lower():
                errors.append(
                    f"[{lang}] aws-dynamodb shifted to CBOR: {req_h.get('content-type')!r}"
                )
            if "x-amz-crc32" not in resp_h:
                errors.append(
                    f"[{lang}] aws-dynamodb 200 response missing x-amz-crc32 ({e.get('operation')})"
                )

        # 3. S3 PutObject & GetObject 200 OK must include ETag.
        s3_obj_ok = [
            e
            for e in lang_http
            if e.get("service") == "aws-s3-advanced"
            and e.get("operation") in ("S3.PUT_Object", "S3.GET_Object")
            and e.get("statusCode") == 200
        ]
        if len(s3_obj_ok) < 2:
            errors.append(f"[{lang}] expected S3 PUT & GET Object 200 events, got {len(s3_obj_ok)}")
        for e in s3_obj_ok:
            resp_h = {k.lower(): v for k, v in e.get("responseHeaders", {}).items()}
            if "etag" not in resp_h:
                errors.append(f"[{lang}] S3 {e.get('operation')} response missing ETag")

        # 4. Azure Blob Upload & Download must include ETag and x-ms-version.
        blob_ok = [
            e
            for e in lang_http
            if e.get("service") == "azure-blob-storage"
            and e.get("operation") == "AzureBlob.PUT_Blob"
            and e.get("statusCode") in (200, 201)
        ] + [
            e
            for e in lang_http
            if e.get("service") == "azure-blob-storage"
            and e.get("operation") == "AzureBlob.GET_Blob"
            and e.get("statusCode") in (200, 206)
        ]
        if len(blob_ok) < 2:
            errors.append(f"[{lang}] expected Azure Blob PUT & GET 200/201 events, got {len(blob_ok)}")
        for e in blob_ok:
            resp_h = {k.lower(): v for k, v in e.get("responseHeaders", {}).items()}
            if "etag" not in resp_h:
                errors.append(f"[{lang}] Azure Blob {e.get('operation')} missing ETag")
            if "x-ms-version" not in resp_h:
                errors.append(f"[{lang}] Azure Blob {e.get('operation')} missing x-ms-version")

        # 5. Azure Cosmos responses must include x-ms-version.
        cosmos_ok = [
            e
            for e in lang_http
            if e.get("service") == "azure-cosmos-nosql" and e.get("statusCode") in (200, 201)
        ]
        if not cosmos_ok:
            errors.append(f"[{lang}] no 200/201 responses captured for azure-cosmos-nosql")
        for e in cosmos_ok:
            resp_h = {k.lower(): v for k, v in e.get("responseHeaders", {}).items()}
            if "x-ms-version" not in resp_h:
                errors.append(f"[{lang}] Cosmos {e.get('operation')} missing x-ms-version")

        # 6. Azure error round-trip must capture 404/409/412.
        az_errs = [
            e
            for e in lang_http
            if e.get("service") in ("azure-blob-storage", "azure-cosmos-nosql")
            and e.get("statusCode") in (404, 409, 412)
        ]
        if not az_errs:
            errors.append(f"[{lang}] no Azure 404/409/412 error round-trip captured on wire")

        # 7. Service Bus AMQP wire-tap must capture protocol header + performatives.
        if not lang_amqp:
            errors.append(f"[{lang}] no Service Bus AMQP TCP sessions captured")
        else:
            all_hdrs: list[str] = []
            perf_totals: dict[str, int] = {}
            for s in lang_amqp:
                for side in ("clientToServer", "serverToClient"):
                    info = s.get(side, {})
                    all_hdrs.extend(info.get("protocolHeaders", []))
                    for pk, pv in info.get("performatives", {}).items():
                        perf_totals[pk] = perf_totals.get(pk, 0) + int(pv)
            if not any(h.startswith("AMQP ") for h in all_hdrs):
                errors.append(f"[{lang}] AMQP protocol header missing in Service Bus capture")
            for req_perf in ("OPEN", "BEGIN", "ATTACH", "TRANSFER", "DISPOSITION"):
                if perf_totals.get(req_perf, 0) < 1:
                    errors.append(
                        f"[{lang}] AMQP performative {req_perf} missing in Service Bus capture"
                    )

    return errors


def _build_binaries(bin_dir: Path) -> dict[str, Path]:
    env = os.environ.copy()
    env["GOTOOLCHAIN"] = "local"
    env.setdefault("GOWORK", "off")

    built: dict[str, Path] = {}
    mock_bin = bin_dir / "mockgcp"
    subprocess.run(
        ["go", "build", "-o", str(mock_bin), "./cmd/mockgcp"],
        cwd=REPO_ROOT / "conformance" / "mockgcp",
        env=env,
        check=True,
    )
    built["mockgcp"] = mock_bin

    for bridge in BRIDGE_NAMES:
        out_bin = bin_dir / bridge
        subprocess.run(
            ["go", "build", "-o", str(out_bin), f"./cmd/{bridge}"],
            cwd=REPO_ROOT / "bridges",
            env=env,
            check=True,
        )
        built[bridge] = out_bin
    return built


def _prepare_unpinned_python(src_dir: Path, work_dir: Path) -> Path:
    dst = work_dir / "python"
    shutil.copytree(src_dir, dst, ignore=shutil.ignore_patterns(".venv", "__pycache__", "uv.lock"))
    pyproject = dst / "pyproject.toml"
    txt = pyproject.read_text(encoding="utf-8")
    # Strip any == / >= / < pins on dependencies
    txt = re.sub(r'("?[A-Za-z0-9_.-]+)\s*(?:==|>=|<=|~=|!=|<|>)[^"\n]+(")', r"\1\2", txt)
    pyproject.write_text(txt, encoding="utf-8")
    return dst


def _prepare_unpinned_typescript(src_dir: Path, work_dir: Path) -> Path:
    dst = work_dir / "typescript"
    shutil.copytree(
        src_dir, dst, ignore=shutil.ignore_patterns("node_modules", "dist", "pnpm-lock.yaml")
    )
    pkg_path = dst / "package.json"
    pkg = json.loads(pkg_path.read_text(encoding="utf-8"))
    for name in list(pkg.get("dependencies", {})):
        if name.startswith(("@aws-sdk/", "@azure/")):
            pkg["dependencies"][name] = "latest"
    pkg_path.write_text(json.dumps(pkg, indent=2) + "\n", encoding="utf-8")
    return dst


MAVEN_METADATA_BASES: tuple[str, ...] = (
    "https://maven-central.storage-download.googleapis.com/maven2",
    "https://repo1.maven.org/maven2",
)
_STABLE_SEMVER_RE = re.compile(r"^(\d+)\.(\d+)\.(\d+)$")


def _resolve_maven_latest_stable(
    repo_path: str,
    major: int,
    *,
    repo_bases: tuple[str, ...] = MAVEN_METADATA_BASES,
    timeout_s: int = 15,
) -> str:
    last_err: Exception | None = None
    for base in repo_bases:
        url = f"{base.rstrip('/')}/{repo_path.strip('/')}/maven-metadata.xml"
        try:
            with urllib.request.urlopen(url, timeout=timeout_s) as resp:
                xml_bytes = resp.read()
            root = ET.fromstring(xml_bytes)
        except Exception as exc:  # noqa: BLE001 — try fallback Maven mirror
            last_err = exc
            continue
        candidates: list[tuple[tuple[int, int, int], str]] = []
        for elem in root.findall("./versioning/versions/version"):
            ver = (elem.text or "").strip()
            m = _STABLE_SEMVER_RE.match(ver)
            if m and int(m.group(1)) == major:
                candidates.append(((int(m.group(1)), int(m.group(2)), int(m.group(3))), ver))
        if candidates:
            return max(candidates)[1]
        last_err = RuntimeError(f"No stable {major}.x version found in {url}")
    raise RuntimeError(f"Failed to resolve latest stable {major}.x version for {repo_path}: {last_err}")


def _prepare_unpinned_java(
    src_dir: Path,
    work_dir: Path,
    *,
    resolver: Callable[[str, int], str] = _resolve_maven_latest_stable,
) -> Path:
    dst = work_dir / "java"
    shutil.copytree(src_dir, dst, ignore=shutil.ignore_patterns("target"))
    pom_path = dst / "pom.xml"
    pom = pom_path.read_text(encoding="utf-8")
    targets = (
        ("aws.sdk.version", "software/amazon/awssdk/dynamodb", 2),
        ("azure.cosmos.version", "com/azure/azure-cosmos", 4),
        ("azure.servicebus.version", "com/azure/azure-messaging-servicebus", 7),
        ("azure.storage.blob.version", "com/azure/azure-storage-blob", 12),
    )
    for prop, repo_path, major in targets:
        latest = resolver(repo_path, major)
        escaped_prop = re.escape(prop)
        pom = re.sub(
            rf"(<{escaped_prop}>)([^<]+)(</{escaped_prop}>)",
            rf"\g<1>{latest}\3",
            pom,
        )
    pom_path.write_text(pom, encoding="utf-8")
    return dst


def _prepare_unpinned_dotnet(src_dir: Path, work_dir: Path) -> Path:
    dst = work_dir / "dotnet"
    shutil.copytree(src_dir, dst, ignore=shutil.ignore_patterns("bin", "obj"))
    return dst


def _prepare_unpinned_go(src_dir: Path, work_dir: Path) -> Path:
    dst = work_dir / "go"
    shutil.copytree(src_dir, dst)
    return dst


def _run_with_process_group_timeout(
    cmd: list[str],
    cwd: Path,
    env: dict[str, str],
    timeout_s: int,
) -> subprocess.CompletedProcess[str]:
    """Run cmd in its own process group so timeouts kill any spawned child processes."""
    proc = subprocess.Popen(
        cmd,
        cwd=cwd,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    try:
        stdout, stderr = proc.communicate(timeout=timeout_s)
    except subprocess.TimeoutExpired as exc:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        stdout, stderr = proc.communicate()
        raise subprocess.TimeoutExpired(
            cmd=cmd, timeout=timeout_s, output=stdout, stderr=stderr
        ) from exc
    return subprocess.CompletedProcess(args=cmd, returncode=proc.returncode, stdout=stdout, stderr=stderr)


def _run_setup_cmd(
    cmd: list[str],
    cwd: Path,
    env: dict[str, str],
    timeout_s: int = 300,
) -> subprocess.CompletedProcess[str]:
    """Run setup/build command capturing combined stdout+stderr for diagnostics."""
    return subprocess.run(
        cmd,
        cwd=cwd,
        env=env,
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        timeout=timeout_s,
    )


def _run_language(
    lang: str,
    unpinned: bool,
    scratch_dir: Path,
    base_env: dict[str, str],
    timeout_s: int = 120,
) -> dict[str, Any]:
    src_dir = CANARY_DIR / lang
    env = base_env.copy()
    env["CANARY_LANG"] = lang
    env["CANARY_SB_QUEUE"] = f"canary-{lang}"
    env["CANARY_RUN_ID"] = f"c-{lang}-{int(time.time()) % 100000}"

    t0 = time.monotonic()
    try:
        if lang == "python":
            venv_dir = scratch_dir / "py-venv"
            if unpinned:
                proj = _prepare_unpinned_python(src_dir, scratch_dir)
                env["UV_PROJECT_ENVIRONMENT"] = str(venv_dir)
                _run_setup_cmd(["uv", "sync", "--upgrade"], cwd=proj, env=env)
                proc = _run_with_process_group_timeout(
                    ["uv", "run", "python", "canary.py"],
                    cwd=proj,
                    env=env,
                    timeout_s=timeout_s,
                )
            else:
                env["UV_PROJECT_ENVIRONMENT"] = str(venv_dir)
                _run_setup_cmd(["uv", "sync", "--frozen"], cwd=src_dir, env=env)
                proc = _run_with_process_group_timeout(
                    ["uv", "run", "--frozen", "python", "canary.py"],
                    cwd=src_dir,
                    env=env,
                    timeout_s=timeout_s,
                )
        elif lang == "typescript":
            if unpinned:
                proj = _prepare_unpinned_typescript(src_dir, scratch_dir)
                _run_setup_cmd(
                    ["pnpm", "install", "--no-frozen-lockfile"], cwd=proj, env=env
                )
            else:
                proj = scratch_dir / "ts-pinned"
                shutil.copytree(src_dir, proj, ignore=shutil.ignore_patterns("node_modules", "dist"))
                _run_setup_cmd(["pnpm", "install", "--frozen-lockfile"], cwd=proj, env=env)
            proc = _run_with_process_group_timeout(
                ["pnpm", "exec", "tsx", "canary.ts"],
                cwd=proj,
                env=env,
                timeout_s=timeout_s,
            )
        elif lang == "java":
            target_dir = scratch_dir / "java-target"
            if unpinned:
                proj = _prepare_unpinned_java(src_dir, scratch_dir)
            else:
                proj = scratch_dir / "java-pinned"
                shutil.copytree(src_dir, proj, ignore=shutil.ignore_patterns("target"))
            _run_setup_cmd(
                ["mvn", "-B", "-q", f"-Dcanary.build.dir={target_dir}", "compile"],
                cwd=proj,
                env=env,
            )
            exec_env = env.copy()
            truststore_opts = env.get("CANARY_JAVA_TRUSTSTORE_OPTS", "").strip()
            if truststore_opts:
                existing_opts = exec_env.get("MAVEN_OPTS", "").strip()
                exec_env["MAVEN_OPTS"] = f"{existing_opts} {truststore_opts}".strip()
            proc = _run_with_process_group_timeout(
                [
                    "mvn",
                    "-B",
                    "-q",
                    f"-Dcanary.build.dir={target_dir}",
                    "exec:java",
                ],
                cwd=proj,
                env=exec_env,
                timeout_s=timeout_s,
            )
        elif lang == "dotnet":
            if unpinned:
                proj = _prepare_unpinned_dotnet(src_dir, scratch_dir)
                for pkg in (
                    "AWSSDK.DynamoDBv2",
                    "AWSSDK.SQS",
                    "AWSSDK.S3",
                    "AWSSDK.SecretsManager",
                    "AWSSDK.KeyManagementService",
                    "Microsoft.Azure.Cosmos",
                    "Azure.Messaging.ServiceBus",
                    "Azure.Storage.Blobs",
                ):
                    _run_setup_cmd(
                        ["dotnet", "add", "Canary.csproj", "package", pkg, "--no-restore"],
                        cwd=proj,
                        env=env,
                    )
            else:
                proj = scratch_dir / "dotnet-pinned"
                shutil.copytree(src_dir, proj, ignore=shutil.ignore_patterns("bin", "obj"))
            _run_setup_cmd(
                ["dotnet", "build", str(proj / "Canary.csproj"), "--nologo", "-v", "q"],
                cwd=proj,
                env=env,
            )
            proc = _run_with_process_group_timeout(
                ["dotnet", "run", "--no-build", "--project", str(proj / "Canary.csproj")],
                cwd=proj,
                env=env,
                timeout_s=timeout_s,
            )
        elif lang == "go":
            env["GOTOOLCHAIN"] = "local"
            env["GOWORK"] = "off"
            if unpinned:
                proj = _prepare_unpinned_go(src_dir, scratch_dir)
                _run_setup_cmd(
                    [
                        "go",
                        "get",
                        "-u",
                        "github.com/aws/aws-sdk-go-v2/config@latest",
                        "github.com/aws/aws-sdk-go-v2/credentials@latest",
                        "github.com/aws/aws-sdk-go-v2/service/dynamodb@latest",
                        "github.com/aws/aws-sdk-go-v2/service/sqs@latest",
                        "github.com/aws/aws-sdk-go-v2/service/s3@latest",
                        "github.com/aws/aws-sdk-go-v2/service/secretsmanager@latest",
                        "github.com/aws/aws-sdk-go-v2/service/kms@latest",
                        "github.com/Azure/azure-sdk-for-go/sdk/data/azcosmos@latest",
                        "github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus@latest",
                        "github.com/Azure/azure-sdk-for-go/sdk/storage/azblob@latest",
                    ],
                    cwd=proj,
                    env=env,
                )
                _run_setup_cmd(["go", "mod", "tidy"], cwd=proj, env=env)
            else:
                proj = src_dir
            go_bin = scratch_dir / "go-canary-bin"
            _run_setup_cmd(
                ["go", "build", "-o", str(go_bin), "."],
                cwd=proj,
                env=env,
            )
            proc = _run_with_process_group_timeout(
                [str(go_bin)],
                cwd=proj,
                env=env,
                timeout_s=timeout_s,
            )
        else:
            raise ValueError(f"Unsupported language: {lang}")
    except subprocess.TimeoutExpired as exc:
        elapsed = round(time.monotonic() - t0, 3)
        stderr_txt = exc.stderr.decode("utf-8", errors="replace") if isinstance(exc.stderr, bytes) else (exc.stderr or "")
        return {
            "language": lang,
            "status": "fail",
            "durationSec": elapsed,
            "error": f"timeout after {timeout_s}s; stderr={sanitize_text(stderr_txt).strip()[-1000:]}",
            "operations": {},
        }
    except subprocess.CalledProcessError as exc:
        elapsed = round(time.monotonic() - t0, 3)
        out_parts: list[str] = []
        for raw_stream in (exc.stdout, exc.stderr):
            if isinstance(raw_stream, bytes):
                txt = raw_stream.decode("utf-8", errors="replace").strip()
            elif isinstance(raw_stream, str):
                txt = raw_stream.strip()
            else:
                txt = ""
            if txt:
                out_parts.append(txt)
        combined = sanitize_text("\n".join(out_parts))
        tail = combined[-2500:] if combined else "(no output)"
        return {
            "language": lang,
            "status": "fail",
            "durationSec": elapsed,
            "error": f"command {exc.cmd!r} exited {exc.returncode}: {tail}",
            "operations": {},
        }
    except OSError as exc:
        elapsed = round(time.monotonic() - t0, 3)
        return {
            "language": lang,
            "status": "fail",
            "durationSec": elapsed,
            "error": sanitize_text(str(exc)),
            "operations": {},
        }

    elapsed = round(time.monotonic() - t0, 3)
    if proc.returncode != 0:
        combined = sanitize_text((proc.stderr or "") + "\n" + (proc.stdout or ""))
        return {
            "language": lang,
            "status": "fail",
            "durationSec": elapsed,
            "error": f"exit={proc.returncode}: {combined.strip()[-2500:]}",
            "operations": {},
        }

    # Parse last JSON line printed by runner
    lines = [ln.strip() for ln in proc.stdout.splitlines() if ln.strip()]
    parsed: dict[str, Any] | None = None
    for ln in reversed(lines):
        if ln.startswith("{") and ln.endswith("}"):
            try:
                parsed = json.loads(ln)
            except json.JSONDecodeError:
                parsed = None
            if parsed is not None:
                break
    if parsed is None:
        return {
            "language": lang,
            "status": "fail",
            "durationSec": elapsed,
            "error": f"runner did not emit JSON result; stdout={sanitize_text(proc.stdout[-500:])!r}",
            "operations": {},
        }
    parsed["durationSec"] = elapsed
    return parsed


def format_markdown_report(
    mode: str,
    results: dict[str, dict[str, Any]],
    wire_dump: dict[str, Any],
    invariant_errors: list[str],
) -> str:
    """Render a sanitized Markdown summary report."""
    lines = [
        "# Polyglot SDK Wire-Tap Canary Report",
        "",
        f"- **Mode**: `{mode}`",
        f"- **Overall Status**: `{'PASS' if not invariant_errors else 'FAIL'}`",
        f"- **HTTP Wire Events**: `{len(wire_dump.get('httpEvents', []))}`",
        f"- **AMQP TCP Sessions**: `{len(wire_dump.get('amqpSessions', []))}`",
        "",
        "## Per-Language 12-Operation Matrix",
        "",
        "| Language | Status | Ops Passed | Duration (s) | SDK Versions |",
        "|---|---|---|---|---|",
    ]
    for lang, res in results.items():
        ops = res.get("operations", {})
        passed = sum(1 for op in EXPECTED_OPERATIONS if ops.get(op))
        sdks = ", ".join(f"{k}={v}" for k, v in sorted((res.get("sdkVersions") or {}).items()))
        lines.append(
            f"| `{lang}` | `{res.get('status', 'fail').upper()}` | `{passed}/{len(EXPECTED_OPERATIONS)}` | `{res.get('durationSec', 0)}` | {sanitize_text(sdks)} |"
        )

    lines.extend(
        [
            "",
            "## Observed Wire Framing Summary",
            "",
            "| Language | Service | Content-Type / Smithy-Protocol | Checksum / SHA256 / Query-Mode / x-ms-version | Response Headers |",
            "|---|---|---|---|---|",
        ]
    )
    seen_keys: set[tuple[str, str, str, tuple[str, ...], tuple[str, ...]]] = set()
    for ev in wire_dump.get("httpEvents", []):
        req_h = ev.get("requestHeaders", {})
        resp_h = ev.get("responseHeaders", {})
        ct = req_h.get("content-type", "")
        sp = req_h.get("smithy-protocol", "")
        proto_col = f"{ct}" + (f" ({sp})" if sp else "")
        req_trait_keys = tuple(
            k
            for k in sorted(req_h.keys())
            if k.startswith("x-amz-checksum-")
            or k
            in (
                "x-amz-content-sha256",
                "transfer-encoding",
                "content-encoding",
                "x-amzn-query-mode",
                "x-ms-version",
            )
        )
        resp_trait_keys = tuple(
            k
            for k in sorted(resp_h.keys())
            if k in ("x-amz-crc32", "etag", "x-ms-version") or k.startswith("x-amz-checksum-")
        )
        dedup_key = (
            str(ev.get("language", "")),
            str(ev.get("service", "")),
            proto_col,
            req_trait_keys,
            resp_trait_keys,
        )
        if dedup_key not in seen_keys:
            seen_keys.add(dedup_key)
            req_traits = ", ".join(f"{k}={req_h[k]}" for k in req_trait_keys)
            resp_traits = ", ".join(f"{k}={resp_h[k]}" for k in resp_trait_keys)
            lines.append(
                f"| `{dedup_key[0]}` | `{dedup_key[1]}` | `{sanitize_text(proto_col)}` | `{sanitize_text(req_traits)}` | `{sanitize_text(resp_traits)}` |"
            )

    if invariant_errors:
        lines.extend(["", "## Wire Drift / Failure Diagnostics", ""])
        for err in invariant_errors:
            lines.append(f"- {sanitize_text(err)}")

    return "\n".join(lines) + "\n"


def _find_java_cacerts(keytool_bin: str) -> Path | None:
    """Locate the JDK default cacerts truststore so public CAs remain trusted."""
    candidates: list[Path] = [
        Path(keytool_bin).resolve().parent.parent / "lib" / "security" / "cacerts",
    ]
    java_home = os.environ.get("JAVA_HOME", "").strip()
    if java_home:
        candidates.append(Path(java_home) / "lib" / "security" / "cacerts")
        candidates.append(Path(java_home) / "jre" / "lib" / "security" / "cacerts")
    candidates.append(Path("/etc/ssl/certs/java/cacerts"))
    for cand in candidates:
        if cand.is_file():
            return cand
    return None


def _build_java_truststore(keytool_bin: str, cert_path: Path, p12_path: Path) -> None:
    """Create a PKCS12 truststore containing JDK cacerts (if found) plus the local canary cert."""
    cacerts = _find_java_cacerts(keytool_bin)
    if cacerts is not None:
        subprocess.run(
            [
                keytool_bin,
                "-importkeystore",
                "-noprompt",
                "-srckeystore",
                str(cacerts),
                "-srcstorepass",
                "changeit",
                "-destkeystore",
                str(p12_path),
                "-deststoretype",
                "PKCS12",
                "-deststorepass",
                "changeit",
            ],
            check=True,
            capture_output=True,
        )
    subprocess.run(
        [
            keytool_bin,
            "-importcert",
            "-noprompt",
            "-alias",
            "canary-cosmos",
            "-file",
            str(cert_path),
            "-keystore",
            str(p12_path),
            "-storetype",
            "PKCS12",
            "-storepass",
            "changeit",
        ],
        check=True,
        capture_output=True,
    )


def run_canary(
    unpinned: bool = False,
    languages: list[str] | None = None,
    report_out: Path | None = None,
    wire_dump_out: Path | None = None,
    timeout_sec: int = 120,
) -> int:
    selected_langs = languages or list(LANGUAGES)
    recorder = WireTapRecorder()
    procs: list[subprocess.Popen[str]] = []
    http_proxies: list[HTTPWireTapProxy] = []
    amqp_proxy: AMQPWireTapProxy | None = None
    log_files: list[Any] = []

    with tempfile.TemporaryDirectory(prefix="sdk-canary-") as tmp_root_str:
        tmp_root = Path(tmp_root_str)
        bin_dir = tmp_root / "bin"
        logs_dir = tmp_root / "logs"
        scratch_dir = tmp_root / "runners"
        bin_dir.mkdir(parents=True, exist_ok=True)
        logs_dir.mkdir(parents=True, exist_ok=True)
        scratch_dir.mkdir(parents=True, exist_ok=True)

        print(f"Building mockgcp and {len(BRIDGE_NAMES)} Stage 1 Go bridges...", flush=True)
        bins = _build_binaries(bin_dir)

        mockgcp_port = allocate_free_port()
        backend_ports = {b: allocate_free_port() for b in BRIDGE_NAMES}
        tap_ports = {b: allocate_free_port() for b in BRIDGE_NAMES}
        sb_amqp_backend_port = allocate_free_port()
        sb_amqp_tap_port = allocate_free_port()

        try:
            mock_log = open(logs_dir / "mockgcp.log", "w", encoding="utf-8")
            log_files.append(mock_log)
            mock_proc = subprocess.Popen(
                [str(bins["mockgcp"]), "--listen", f"127.0.0.1:{mockgcp_port}"],
                stdout=mock_log,
                stderr=subprocess.STDOUT,
                text=True,
            )
            procs.append(mock_proc)
            wait_for_ready(f"http://127.0.0.1:{mockgcp_port}/healthz/ready")

            sb_queues = json.dumps(
                [{"name": f"canary-{lang}", "lockDurationSeconds": 60, "maxDeliveryCount": 10} for lang in selected_langs]
            )

            for bridge in BRIDGE_NAMES:
                env = os.environ.copy()
                env.update(
                    {
                        "BRIDGE_LISTEN_ADDR": f"127.0.0.1:{backend_ports[bridge]}",
                        "BRIDGE_STORE_DRIVER": "memory",
                        "AUTH_MODE": "WORKLOAD_PASSTHROUGH",
                        "AUTO_PROVISION_DEV": "true",
                        "GCP_PROJECT_ID": "demo-project",
                        "MOCKGCP_ENDPOINT": f"http://127.0.0.1:{mockgcp_port}",
                        "AZURE_STORAGE_ACCOUNT": AZURITE_ACCOUNT_NAME,
                        "BRIDGE_PUBLIC_ENDPOINT": f"http://127.0.0.1:{tap_ports[bridge]}",
                    }
                )
                if bridge == "azure-servicebus-queues":
                    env["AMQP_TCP_ADDR"] = f"127.0.0.1:{sb_amqp_backend_port}"
                    env["SB_QUEUES_JSON"] = sb_queues

                blog = open(logs_dir / f"{bridge}.log", "w", encoding="utf-8")
                log_files.append(blog)
                bp = subprocess.Popen(
                    [str(bins[bridge])],
                    env=env,
                    stdout=blog,
                    stderr=subprocess.STDOUT,
                    text=True,
                )
                procs.append(bp)

            for bridge in BRIDGE_NAMES:
                wait_for_ready(f"http://127.0.0.1:{backend_ports[bridge]}/healthz/ready")

            for bridge in BRIDGE_NAMES:
                proxy = HTTPWireTapProxy(
                    service_name=bridge,
                    listen_port=tap_ports[bridge],
                    backend_port=backend_ports[bridge],
                    recorder=recorder,
                )
                proxy.start()
                http_proxies.append(proxy)

            cosmos_https_endpoint = ""
            java_truststore_opts = ""
            openssl_bin = shutil.which("openssl")
            keytool_bin = shutil.which("keytool")
            if not keytool_bin:
                java_bin = shutil.which("java")
                if java_bin:
                    cand = Path(java_bin).resolve().parent / "keytool"
                    if cand.is_file():
                        keytool_bin = str(cand)
            if not keytool_bin:
                java_home = os.environ.get("JAVA_HOME", "").strip()
                if java_home:
                    cand = Path(java_home) / "bin" / "keytool"
                    if cand.is_file():
                        keytool_bin = str(cand)
            if "java" in selected_langs and openssl_bin and keytool_bin:
                cert_path = tmp_root / "cosmos-tap.crt"
                key_path = tmp_root / "cosmos-tap.key"
                p12_path = tmp_root / "cosmos-trust.p12"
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
                        "-addext",
                        "subjectAltName=IP:127.0.0.1,DNS:localhost",
                    ],
                    check=True,
                    capture_output=True,
                )
                _build_java_truststore(keytool_bin, cert_path, p12_path)
                cosmos_tls_port = allocate_free_port()
                tls_proxy = HTTPWireTapProxy(
                    service_name="azure-cosmos-nosql",
                    listen_port=cosmos_tls_port,
                    backend_port=backend_ports["azure-cosmos-nosql"],
                    recorder=recorder,
                    tls_certfile=cert_path,
                    tls_keyfile=key_path,
                )
                tls_proxy.start()
                http_proxies.append(tls_proxy)
                cosmos_https_endpoint = f"https://127.0.0.1:{cosmos_tls_port}"
                java_truststore_opts = (
                    f"-Djavax.net.ssl.trustStore={p12_path} "
                    "-Djavax.net.ssl.trustStorePassword=changeit"
                )

            amqp_proxy = AMQPWireTapProxy(
                listen_port=sb_amqp_tap_port,
                backend_port=sb_amqp_backend_port,
                recorder=recorder,
            )
            amqp_proxy.start()

            sb_conn = (
                f"Endpoint=sb://127.0.0.1:{sb_amqp_tap_port}/;"
                f"SharedAccessKeyName={SB_SAS_KEY_NAME};"
                f"SharedAccessKey={SB_SAS_KEY_VALUE};"
                f"UseDevelopmentEmulator=true;"
            )
            blob_conn = (
                f"DefaultEndpointsProtocol=http;"
                f"AccountName={AZURITE_ACCOUNT_NAME};"
                f"AccountKey={AZURITE_ACCOUNT_KEY};"
                f"BlobEndpoint=http://127.0.0.1:{tap_ports['azure-blob-storage']}/{AZURITE_ACCOUNT_NAME};"
            )

            base_env = os.environ.copy()
            base_env.update(
                {
                    "AWS_ACCESS_KEY_ID": "test",
                    "AWS_SECRET_ACCESS_KEY": "test",
                    "AWS_REGION": "us-east-1",
                    "AWS_DEFAULT_REGION": "us-east-1",
                    "AWS_EC2_METADATA_DISABLED": "true",
                    "CANARY_DDB_ENDPOINT": f"http://127.0.0.1:{tap_ports['aws-dynamodb']}",
                    "CANARY_SQS_ENDPOINT": f"http://127.0.0.1:{tap_ports['aws-sqs-sns']}",
                    "CANARY_S3_ENDPOINT": f"http://127.0.0.1:{tap_ports['aws-s3-advanced']}",
                    "CANARY_SECRETS_ENDPOINT": f"http://127.0.0.1:{tap_ports['secrets-config-kms']}",
                    "CANARY_COSMOS_ENDPOINT": f"http://127.0.0.1:{tap_ports['azure-cosmos-nosql']}",
                    "CANARY_COSMOS_HTTPS_ENDPOINT": cosmos_https_endpoint,
                    "CANARY_COSMOS_KEY": COSMOS_EMULATOR_KEY,
                    "CANARY_SB_CONNECTION_STRING": sb_conn,
                    "CANARY_SB_HTTP_ENDPOINT": f"http://127.0.0.1:{tap_ports['azure-servicebus-queues']}",
                    "CANARY_BLOB_ENDPOINT": f"http://127.0.0.1:{tap_ports['azure-blob-storage']}/{AZURITE_ACCOUNT_NAME}",
                    "CANARY_BLOB_CONNECTION_STRING": blob_conn,
                }
            )

            if java_truststore_opts:
                base_env["CANARY_JAVA_TRUSTSTORE_OPTS"] = java_truststore_opts

            results: dict[str, dict[str, Any]] = {}
            for lang in selected_langs:
                print(f"Running canary for {lang} ({'unpinned @latest' if unpinned else 'pinned'})...", flush=True)
                recorder.set_current_language(lang)
                results[lang] = _run_language(
                    lang=lang,
                    unpinned=unpinned,
                    scratch_dir=scratch_dir,
                    base_env=base_env,
                    timeout_s=timeout_sec,
                )
                print(
                    f"  -> {lang}: {results[lang].get('status')} ({results[lang].get('durationSec')}s)",
                    flush=True,
                )
        finally:
            if amqp_proxy is not None:
                amqp_proxy.stop()
            for proxy in http_proxies:
                proxy.stop()
            for p in reversed(procs):
                if p.poll() is None:
                    p.terminate()
            for p in reversed(procs):
                try:
                    p.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait(timeout=5)
            for lf in log_files:
                lf.close()

    wire_dump = sanitize_value(recorder.snapshot())
    invariant_errors = validate_wire_invariants(results, wire_dump, selected_langs)
    mode = "unpinned-latest" if unpinned else "pinned-workspace"
    report_md = format_markdown_report(mode, results, wire_dump, invariant_errors)

    if wire_dump_out is not None:
        wire_dump_out.parent.mkdir(parents=True, exist_ok=True)
        wire_dump_out.write_text(
            json.dumps(
                {
                    "mode": mode,
                    "results": sanitize_value(results),
                    "wireDump": wire_dump,
                    "invariantErrors": [sanitize_text(e) for e in invariant_errors],
                },
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )

    if report_out is not None:
        report_out.parent.mkdir(parents=True, exist_ok=True)
        report_out.write_text(report_md, encoding="utf-8")

    print(report_md, flush=True)
    return 0 if not invariant_errors else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Polyglot SDK Wire-Tap Canary")
    parser.add_argument(
        "--unpinned",
        action="store_true",
        help="Copy runners to temp sandbox, strip pins/locks, and install @latest upstream SDKs",
    )
    parser.add_argument(
        "--languages",
        default=",".join(LANGUAGES),
        help="Comma-separated list of languages to execute (default: all 5)",
    )
    parser.add_argument("--report-out", type=Path, default=None, help="Markdown report output path")
    parser.add_argument("--wire-dump-out", type=Path, default=None, help="Sanitized JSON dump path")
    parser.add_argument("--timeout-sec", type=int, default=120, help="Per-language execution timeout")
    args = parser.parse_args(argv)

    langs = [x.strip() for x in args.languages.split(",") if x.strip()]
    if not langs:
        print(f"No languages specified; valid: {LANGUAGES}", file=sys.stderr)
        return 2
    for lang in langs:
        if lang not in LANGUAGES:
            print(f"Unsupported language {lang!r}; valid: {LANGUAGES}", file=sys.stderr)
            return 2

    return run_canary(
        unpinned=args.unpinned,
        languages=langs,
        report_out=args.report_out,
        wire_dump_out=args.wire_dump_out,
        timeout_sec=args.timeout_sec,
    )


if __name__ == "__main__":
    raise SystemExit(main())
