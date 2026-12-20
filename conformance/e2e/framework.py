"""Core opaque-box E2E test framework, target configuration, assertions, and runner.

Pure Python 3.12 stdlib only. Zero mocks or synthetic passes in normal ``--tier``
execution: unreachable services, wrong wire headers/checksums, or missing
artifacts always produce explicit ``FAIL`` diagnostics.
"""

from __future__ import annotations

import datetime
import http.client
import json
import os
import re
import socket
import ssl
import subprocess
import sys
import time
import traceback
import urllib.parse
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterable, Sequence

from . import wire

sys.dont_write_bytecode = True

# ---------------------------------------------------------------------------
# Data Models
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class TestCase:
    """Single opaque-box E2E test specification."""

    id: str
    tier: int
    feature: str
    bridge: str
    name: str
    description: str
    run: Callable[["TestContext"], None]


@dataclass(frozen=True)
class HttpResponse:
    """Raw HTTP response preserving exact body bytes and header values."""

    status: int
    headers: dict[str, str]
    raw_headers: list[tuple[str, str]]
    body: bytes
    elapsed_ms: float

    def text(self, encoding: str = "utf-8") -> str:
        return self.body.decode(encoding, errors="replace")

    def json(self) -> Any:
        try:
            return json.loads(self.body.decode("utf-8"))
        except Exception as exc:
            snippet = self.text()[:300]
            raise AssertionError(
                f"Expected JSON body (HTTP {self.status}), got decode error {exc}: {snippet!r}"
            ) from exc

    def json_dict(self) -> dict[str, Any]:
        val = self.json()
        if not isinstance(val, dict):
            snippet = self.text()[:300]
            raise AssertionError(
                f"Expected JSON object (HTTP {self.status}), got {type(val).__name__}: {snippet!r}"
            )
        return val

    def header(self, name: str, default: str | None = None) -> str | None:
        return self.headers.get(name.lower(), default)


@dataclass(frozen=True)
class CmdResult:
    """Result of an external CLI/subprocess invocation."""

    returncode: int
    stdout: str
    stderr: str
    elapsed_ms: float
    cmd: list[str]


@dataclass
class TestResult:
    """Execution outcome of a single ``TestCase``."""

    id: str
    tier: int
    feature: str
    bridge: str
    name: str
    status: str  # "PASS" | "FAIL" | "ERROR"
    duration_ms: float
    message: str = ""
    detail: str = ""


# ---------------------------------------------------------------------------
# Target Endpoint Configuration (Canonical Ports & Env Overrides)
# ---------------------------------------------------------------------------

# Maps canonical bridge slug -> (default_port, tuple_of_env_override_names)
CANONICAL_HTTP_TARGETS: dict[str, tuple[int, tuple[str, ...]]] = {
    "serverless-runtime-shims": (8080, ("SERVERLESS_SHIM_ENDPOINT",)),
    "serverless-lambda-runtime": (9001, ("LAMBDA_RUNTIME_ENDPOINT",)),
    "aws-dynamodb": (8081, ("AWS_ENDPOINT_URL_DYNAMODB", "AWS_ENDPOINT_URL_DYNAMODB_STREAMS")),
    "azure-cosmos-nosql": (8082, ("COSMOS_ENDPOINT", "AZURE_TABLE_ENDPOINT")),
    "aws-sqs-sns": (8083, ("AWS_ENDPOINT_URL_SQS", "AWS_ENDPOINT_URL_SNS")),
    "azure-servicebus-queues": (
        8084,
        ("AZURE_SERVICEBUS_ENDPOINT", "AZURE_STORAGE_QUEUE_ENDPOINT"),
    ),
    "aws-eventbridge": (8085, ("AWS_ENDPOINT_URL_EVENTBRIDGE",)),
    "azure-eventgrid": (8086, ("AZURE_EVENTGRID_ENDPOINT",)),
    "aws-kinesis": (8087, ("AWS_ENDPOINT_URL_KINESIS", "AWS_ENDPOINT_URL_CLOUDWATCH")),
    "azure-eventhubs": (8088, ("AZURE_EVENTHUBS_ENDPOINT",)),
    "azure-blob-storage": (8089, ("AZURE_STORAGE_BLOB_ENDPOINT",)),
    "aws-s3-advanced": (8090, ("AWS_ENDPOINT_URL_S3",)),
    "secrets-config-kms": (
        8091,
        (
            "AWS_ENDPOINT_URL_SECRETS_MANAGER",
            "AWS_ENDPOINT_URL_SSM",
            "AWS_ENDPOINT_URL_KMS",
            "AZURE_KEYVAULT_URL",
            "AZURE_APPCONFIG_ENDPOINT",
        ),
    ),
    "genai-bedrock-aoai": (8092, ("AWS_ENDPOINT_URL_BEDROCK_RUNTIME", "AZURE_OPENAI_ENDPOINT")),
    "workflows-stepfunctions": (8093, ("AWS_ENDPOINT_URL_SFN",)),
    "identity-cognito-entra": (8094, ("AWS_ENDPOINT_URL_COGNITO_IDENTITY_PROVIDER",)),
    "bridgecore": (8081, ("BRIDGECORE_ENDPOINT", "AWS_ENDPOINT_URL_DYNAMODB")),
    "mockgcp": (8099, ("MOCKGCP_ENDPOINT",)),
    "firestore-emulator": (8080, ("FIRESTORE_EMULATOR_HOST",)),
    "spanner-emulator": (9020, ("SPANNER_EMULATOR_HTTP_HOST", "SPANNER_EMULATOR_HOST")),
    "pubsub-emulator": (8085, ("PUBSUB_EMULATOR_HOST",)),
    "gcs-emulator": (4443, ("STORAGE_EMULATOR_HOST",)),
}

CANONICAL_AMQP_TARGETS: dict[str, tuple[int, tuple[str, ...]]] = {
    "azure-servicebus-queues": (5672, ("AZURE_SERVICEBUS_AMQP_ADDR",)),
    "azure-eventhubs": (5673, ("AZURE_EVENTHUBS_AMQP_ADDR",)),
}


@dataclass
class TargetConfig:
    """Resolves canonical HTTP & AMQP TCP endpoints with environment overrides."""

    env: dict[str, str] = field(default_factory=lambda: dict(os.environ))
    overrides: dict[str, str] = field(default_factory=dict)
    tcp_overrides: dict[str, str] = field(default_factory=dict)

    @property
    def host(self) -> str:
        return _raw_host(self.env.get("E2E_TARGET_HOST", "127.0.0.1"))

    def endpoint(self, slug: str, subservice_env: str | None = None) -> str:
        if slug in self.overrides:
            override = self.overrides[slug].strip()
            if override and not override.lower().startswith(("amqp://", "amqps://", "tcp://")):
                return _ensure_http_scheme(override)
        if subservice_env:
            val = self.env.get(subservice_env, "").strip()
            if val:
                return _ensure_http_scheme(val)
        if slug not in CANONICAL_HTTP_TARGETS:
            raise KeyError(f"Unknown HTTP target slug: {slug!r}")
        default_port, env_names = CANONICAL_HTTP_TARGETS[slug]
        for env_name in env_names:
            val = self.env.get(env_name, "").strip()
            if val:
                return _ensure_http_scheme(val)
        return f"http://{_url_host(self.host)}:{default_port}"

    def tcp_addr(self, slug: str) -> tuple[str, int]:
        if slug in self.tcp_overrides:
            tcp_override = self.tcp_overrides[slug].strip()
            if tcp_override:
                return _parse_host_port(tcp_override)
        if slug in self.overrides:
            override = self.overrides[slug].strip()
            if override and not override.lower().startswith(("http://", "https://")):
                return _parse_host_port(override)
        if slug not in CANONICAL_AMQP_TARGETS:
            raise KeyError(f"Unknown AMQP TCP target slug: {slug!r}")
        default_port, env_names = CANONICAL_AMQP_TARGETS[slug]
        for env_name in env_names:
            val = self.env.get(env_name, "").strip()
            if val:
                return _parse_host_port(val)
        return self.host, default_port


_ALLOWED_TCP_SCHEMES: frozenset[str] = frozenset({"amqp", "amqps", "tcp", "http", "https"})


def _raw_host(host: str) -> str:
    cleaned = host.strip()
    if cleaned.startswith("[") and cleaned.endswith("]"):
        cleaned = cleaned[1:-1].strip()
    return cleaned or "127.0.0.1"


def _url_host(host: str) -> str:
    raw = _raw_host(host)
    if ":" in raw:
        return f"[{raw}]"
    return raw


def _format_host_header(host: str, port: int) -> str:
    raw = _raw_host(host)
    if ":" in raw:
        return f"[{raw}]:{port}"
    return f"{raw}:{port}"


def _ensure_http_scheme(addr: str) -> str:
    cleaned = addr.strip()
    low = cleaned.lower()
    if low.startswith("http://"):
        return "http://" + cleaned[7:].rstrip("/")
    if low.startswith("https://"):
        return "https://" + cleaned[8:].rstrip("/")
    return f"http://{cleaned.rstrip('/')}"


def _parse_port(port_s: str, raw_addr: str) -> int:
    if not port_s or not port_s.isascii() or not port_s.isdigit():
        raise ValueError(f"Invalid port in {raw_addr!r}: {port_s!r}")
    port = int(port_s)
    if not (1 <= port <= 65535):
        raise ValueError(f"Port out of range [1, 65535] in {raw_addr!r}: {port}")
    return port


def _parse_host_port(addr: str) -> tuple[str, int]:
    cleaned = addr.strip()
    if not cleaned or any(ch.isspace() for ch in cleaned):
        raise ValueError(f"Expected host:port, got {addr!r}")
    if "://" in cleaned:
        parsed = urllib.parse.urlparse(cleaned)
        if parsed.scheme.lower() not in _ALLOWED_TCP_SCHEMES:
            raise ValueError(f"Unsupported scheme in {addr!r}: {parsed.scheme!r}")
        if not parsed.netloc:
            raise ValueError(f"Cannot extract host:port from {addr!r}")
        hostport = parsed.netloc.rsplit("@", 1)[-1]
        return _parse_host_port(hostport)
    if "/" in cleaned:
        raise ValueError(f"Invalid host:port (contains path): {addr!r}")
    if cleaned.startswith("["):
        if "]:" not in cleaned:
            raise ValueError(f"Expected [ipv6]:port, got {addr!r}")
        bracket_host, port_s = cleaned.rsplit("]:", 1)
        host = bracket_host[1:]
        if not host or "[" in host or "]" in host:
            raise ValueError(f"Invalid bracketed host in {addr!r}")
        return host, _parse_port(port_s, addr)
    if cleaned.count(":") != 1:
        raise ValueError(f"Expected host:port (bracket IPv6 as [host]:port), got {addr!r}")
    host, port_s = cleaned.split(":", 1)
    if not host or "[" in host or "]" in host:
        raise ValueError(f"Invalid host in {addr!r}")
    return host, _parse_port(port_s, addr)


# ---------------------------------------------------------------------------
# Test Context & Opaque-Box Helpers
# ---------------------------------------------------------------------------

class TestContext:
    """Execution context injected into every opaque-box E2E test function."""

    def __init__(
        self,
        repo_root: Path,
        targets: TargetConfig | None = None,
        timeout: float = 10.0,
        env: dict[str, str] | None = None,
    ) -> None:
        self.repo_root = Path(repo_root).resolve()
        self.env = dict(os.environ if env is None else env)
        self.env.setdefault("ENABLE_PAGEBLOB_PROFILE", "true")
        self.targets = targets if targets is not None else TargetConfig(env=self.env)
        self.timeout = float(timeout)
        self._golden_cache: dict[str, dict[str, Any]] | None = None

    # ---- Endpoint / File helpers -----------------------------------------

    def url(self, slug: str, path: str = "/", subservice_env: str | None = None) -> str:
        base = self.targets.endpoint(slug, subservice_env=subservice_env)
        if not path:
            return base
        if not path.startswith("/"):
            path = "/" + path
        return base + path

    def repo_path(self, *parts: str) -> Path:
        return self.repo_root.joinpath(*parts)

    def require_file(self, *parts: str) -> Path:
        p = self.repo_path(*parts)
        if not p.is_file():
            self.fail(f"Required file does not exist: {p.relative_to(self.repo_root)}")
        return p

    def require_dir(self, *parts: str) -> Path:
        p = self.repo_path(*parts)
        if not p.is_dir():
            self.fail(f"Required directory does not exist: {p.relative_to(self.repo_root)}")
        return p

    def read_json(self, *parts: str) -> Any:
        p = self.require_file(*parts)
        try:
            return json.loads(p.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            self.fail(f"Invalid JSON in {p}: {exc}")
            raise AssertionError("unreachable") from exc

    def load_golden_vectors(self) -> dict[str, dict[str, Any]]:
        """Load all 39 live golden wire vectors (31 AWS + 8 Azure) from disk."""
        if self._golden_cache is None:
            aws_doc = self.read_json("conformance", "vectors", "golden", "aws-live-wire.golden.json")
            az_doc = self.read_json("conformance", "vectors", "golden", "azure-live-wire.golden.json")
            self._golden_cache = {
                "aws": dict(aws_doc.get("probes", {})),
                "azure": dict(az_doc.get("probes", {})),
            }
        return self._golden_cache

    def golden_probe(self, cloud: str, probe_name: str) -> dict[str, Any]:
        vectors = self.load_golden_vectors()
        if cloud not in vectors or probe_name not in vectors[cloud]:
            self.fail(f"Missing golden wire probe {cloud}:{probe_name}")
        return vectors[cloud][probe_name]

    # ---- Raw HTTP / TCP / WebSocket / Subprocess clients -----------------

    def http_request(
        self,
        method: str,
        url: str,
        headers: dict[str, str] | None = None,
        body: bytes | str = b"",
        timeout: float | None = None,
    ) -> HttpResponse:
        """Execute a raw HTTP/1.1 request without auto-retry or header mangling."""
        parsed = urllib.parse.urlparse(url)
        if parsed.scheme not in ("http", "https"):
            self.fail(f"Unsupported URL scheme in {url!r}")
        host = parsed.hostname or "127.0.0.1"
        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        path = parsed.path or "/"
        if parsed.query:
            path = f"{path}?{parsed.query}"

        req_body = body.encode("utf-8") if isinstance(body, str) else bytes(body)
        req_headers = dict(headers or {})
        lower_keys = {k.lower() for k in req_headers}
        if "host" not in lower_keys:
            req_headers["Host"] = _format_host_header(host, port)
        if "content-length" not in lower_keys and "transfer-encoding" not in lower_keys:
            if req_body or method.upper() in ("POST", "PUT", "PATCH"):
                req_headers["Content-Length"] = str(len(req_body))

        eff_timeout = self.timeout if timeout is None else float(timeout)
        t0 = time.perf_counter()
        conn: http.client.HTTPConnection | None = None
        try:
            if parsed.scheme == "https":
                ctx = ssl.create_default_context()
                conn = http.client.HTTPSConnection(host, port, timeout=eff_timeout, context=ctx)
            else:
                conn = http.client.HTTPConnection(host, port, timeout=eff_timeout)
            conn.request(method.upper(), path, body=req_body, headers=req_headers)
            resp = conn.getresponse()
            raw_body = resp.read()
            raw_headers = list(resp.getheaders())
            hdr_map: dict[str, str] = {}
            for k, v in raw_headers:
                lk = k.lower()
                if lk in hdr_map:
                    hdr_map[lk] = f"{hdr_map[lk]}, {v}"
                else:
                    hdr_map[lk] = v
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            return HttpResponse(
                status=resp.status,
                headers=hdr_map,
                raw_headers=raw_headers,
                body=raw_body,
                elapsed_ms=elapsed_ms,
            )
        except (OSError, http.client.HTTPException) as exc:
            self.fail(f"Target unreachable for {method.upper()} {url}: {exc}")
            raise AssertionError("unreachable") from exc
        finally:
            if conn is not None:
                try:
                    conn.close()
                except OSError:
                    pass

    def http_json(
        self,
        method: str,
        url: str,
        payload: Any = None,
        headers: dict[str, str] | None = None,
        timeout: float | None = None,
    ) -> tuple[HttpResponse, Any]:
        req_headers = dict(headers or {})
        if not any(k.lower() == "content-type" for k in req_headers):
            req_headers["Content-Type"] = "application/json"
        body = b"" if payload is None else json.dumps(payload, separators=(",", ":")).encode("utf-8")
        resp = self.http_request(method, url, headers=req_headers, body=body, timeout=timeout)
        data = resp.json() if resp.body.strip() else None
        return resp, data

    def tcp_connect(self, host: str, port: int, timeout: float | None = None) -> socket.socket:
        eff_timeout = self.timeout if timeout is None else float(timeout)
        try:
            sock = socket.create_connection((_raw_host(host), port), timeout=eff_timeout)
            sock.settimeout(eff_timeout)
            return sock
        except OSError as exc:
            self.fail(f"TCP target unreachable at {_format_host_header(host, port)}: {exc}")
            raise AssertionError("unreachable") from exc

    def ws_handshake(
        self,
        url: str,
        subprotocol: str = wire.AMQP_WS_SUBPROTOCOL,
        extra_headers: dict[str, str] | None = None,
        timeout: float | None = None,
    ) -> tuple[socket.socket, int, dict[str, str]]:
        parsed = urllib.parse.urlparse(url)
        host = parsed.hostname or "127.0.0.1"
        port = parsed.port or (443 if parsed.scheme in ("https", "wss") else 80)
        path = parsed.path or "/"
        if parsed.query:
            path = f"{path}?{parsed.query}"
        eff_timeout = self.timeout if timeout is None else float(timeout)
        try:
            return wire.amqp_ws_handshake(
                host=host,
                port=port,
                path=path,
                subprotocol=subprotocol,
                extra_headers=extra_headers,
                timeout=eff_timeout,
            )
        except Exception as exc:  # noqa: BLE001
            self.fail(f"WebSocket handshake failed for {url}: {exc}")
            raise AssertionError("unreachable") from exc

    def run_cmd(
        self,
        cmd: Sequence[str],
        cwd: Path | None = None,
        env: dict[str, str] | None = None,
        timeout: float | None = None,
        input_data: str | None = None,
    ) -> CmdResult:
        eff_env = dict(self.env)
        if env:
            eff_env.update(env)
        eff_env["PYTHONDONTWRITEBYTECODE"] = "1"
        eff_timeout = self.timeout if timeout is None else float(timeout)
        t0 = time.perf_counter()
        try:
            proc = subprocess.run(
                list(cmd),
                cwd=str(cwd if cwd is not None else self.repo_root),
                env=eff_env,
                input=input_data,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=eff_timeout,
                check=False,
            )
        except FileNotFoundError as exc:
            self.fail(f"Command binary not found for {list(cmd)!r}: {exc}")
            raise AssertionError("unreachable") from exc
        except subprocess.TimeoutExpired as exc:
            self.fail(f"Command timed out after {eff_timeout}s: {list(cmd)!r}: {exc}")
            raise AssertionError("unreachable") from exc
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        return CmdResult(
            returncode=proc.returncode,
            stdout=proc.stdout,
            stderr=proc.stderr,
            elapsed_ms=elapsed_ms,
            cmd=list(cmd),
        )

    # ---- Strict Opaque-Box Assertion Helpers -----------------------------

    def fail(self, msg: str) -> None:
        raise AssertionError(msg)

    def assert_true(self, cond: Any, msg: str) -> None:
        if not cond:
            raise AssertionError(msg)

    def assert_false(self, cond: Any, msg: str) -> None:
        if cond:
            raise AssertionError(msg)

    def assert_eq(self, actual: Any, expected: Any, label: str = "") -> None:
        if actual != expected:
            prefix = f"{label}: " if label else ""
            raise AssertionError(f"{prefix}expected {expected!r}, got {actual!r}")

    def assert_ne(self, actual: Any, unexpected: Any, label: str = "") -> None:
        if actual == unexpected:
            prefix = f"{label}: " if label else ""
            raise AssertionError(f"{prefix}expected value != {unexpected!r}")

    def assert_in(self, member: Any, container: Any, label: str = "") -> None:
        if member not in container:
            prefix = f"{label}: " if label else ""
            c_repr = repr(container)
            if len(c_repr) > 220:
                c_repr = c_repr[:220] + "...<truncated>"
            raise AssertionError(f"{prefix}expected {member!r} in {c_repr}")

    def assert_not_in(self, member: Any, container: Any, label: str = "") -> None:
        if member in container:
            prefix = f"{label}: " if label else ""
            c_repr = repr(container)
            if len(c_repr) > 220:
                c_repr = c_repr[:220] + "...<truncated>"
            raise AssertionError(f"{prefix}unexpected {member!r} found in {c_repr}")

    def assert_status(
        self,
        resp: HttpResponse,
        expected: int | tuple[int, ...],
        label: str = "",
    ) -> None:
        allowed = (expected,) if isinstance(expected, int) else tuple(expected)
        if resp.status not in allowed:
            prefix = f"{label}: " if label else ""
            snippet = resp.text()[:300]
            raise AssertionError(
                f"{prefix}expected HTTP status in {allowed}, got {resp.status}; body={snippet!r}"
            )

    def assert_header(
        self,
        resp: HttpResponse,
        name: str,
        expected: str | None = None,
        contains: str | None = None,
    ) -> str:
        val = resp.header(name)
        if val is None or val == "":
            raise AssertionError(
                f"Missing required header {name!r} (HTTP {resp.status}); headers={resp.headers!r}"
            )
        if expected is not None and val != expected:
            raise AssertionError(
                f"Header {name!r}: expected {expected!r}, got {val!r}"
            )
        if contains is not None and contains not in val:
            raise AssertionError(
                f"Header {name!r}: expected substring {contains!r} in {val!r}"
            )
        return val

    def assert_header_regex(self, resp: HttpResponse, name: str, pattern: str) -> str:
        val = self.assert_header(resp, name)
        if not re.search(pattern, val):
            raise AssertionError(
                f"Header {name!r}={val!r} does not match regex {pattern!r}"
            )
        return val

    def assert_json_keys(
        self,
        obj: Any,
        required_keys: Iterable[str],
        label: str = "",
    ) -> None:
        if not isinstance(obj, dict):
            prefix = f"{label}: " if label else ""
            raise AssertionError(f"{prefix}expected JSON object, got {type(obj).__name__}")
        missing = [k for k in required_keys if k not in obj]
        if missing:
            prefix = f"{label}: " if label else ""
            raise AssertionError(
                f"{prefix}missing JSON keys {missing!r}; present keys={sorted(obj.keys())!r}"
            )

    def assert_exit_code(self, res: CmdResult, expected: int = 0, label: str = "") -> None:
        if res.returncode != expected:
            prefix = f"{label}: " if label else ""
            raise AssertionError(
                f"{prefix}cmd {res.cmd!r} exited with {res.returncode} (expected {expected}); "
                f"stdout={res.stdout[:300]!r}; stderr={res.stderr[:300]!r}"
            )

    def assert_ddb_crc32(self, resp: HttpResponse, label: str = "DynamoDB") -> None:
        """Verify mandatory ``x-amzn-requestid`` & exact IEEE ``x-amz-crc32``."""
        self.assert_header(resp, "x-amzn-requestid")
        actual = self.assert_header(resp, "x-amz-crc32")
        expected = wire.crc32_ieee_decimal(resp.body)
        if actual != expected:
            raise AssertionError(
                f"{label} x-amz-crc32 mismatch: header={actual!r}, "
                f"computed={expected!r} (body_len={len(resp.body)})"
            )

    def verify_golden_headers(
        self,
        resp: HttpResponse,
        cloud: str,
        probe_name: str,
        skip_headers: Iterable[str] = ("connection", "date", "server", "content-length"),
    ) -> None:
        """Verify an HTTP response against a live golden wire probe's invariants."""
        probe = self.golden_probe(cloud, probe_name)
        expected_status = probe.get("httpStatusCode", probe.get("statusCode"))
        if expected_status is not None:
            self.assert_status(resp, int(expected_status), label=f"golden:{probe_name}")
        skip = {h.lower() for h in skip_headers}
        for hk, hv in (probe.get("headers") or {}).items():
            lhk = hk.lower()
            if lhk in skip:
                continue
            if hv == "<CRC32_PRESENT>":
                actual = self.assert_header(resp, lhk)
                self.assert_eq(actual, wire.crc32_ieee_decimal(resp.body), label=f"{probe_name}:{lhk}")
            elif hv in ("<VOLATILE>", "<ETAG_PRESENT>"):
                self.assert_header(resp, lhk)
            elif lhk == "content-type":
                actual_ct = self.assert_header(resp, lhk)
                if not actual_ct.lower().startswith(str(hv).lower()):
                    raise AssertionError(
                        f"{probe_name} content-type mismatch: got {actual_ct!r}, expected prefix {hv!r}"
                    )
            else:
                self.assert_header(resp, lhk, expected=str(hv))


# ---------------------------------------------------------------------------
# Runner & Deterministic Reporters
# ---------------------------------------------------------------------------

class Runner:
    """Filters, executes, summarizes, and formats opaque-box E2E tests."""

    VALID_TIERS = ("1", "2", "3", "4", "all")

    def __init__(self, tests: Sequence[TestCase], ctx: TestContext) -> None:
        self.tests = list(tests)
        self.ctx = ctx

    def filter_tests(
        self,
        tier: str = "all",
        bridges: Sequence[str] = (),
        features: Sequence[str] = (),
        ids: Sequence[str] = (),
    ) -> list[TestCase]:
        tier_norm = str(tier).lower().strip()
        if tier_norm not in self.VALID_TIERS:
            raise ValueError(f"Invalid tier {tier!r}; expected one of {self.VALID_TIERS}")
        bridge_set = {b.lower().strip() for b in bridges if b.strip()}
        feature_set = {f.upper().strip() for f in features if f.strip()}
        id_set = {i.upper().strip() for i in ids if i.strip()}

        selected: list[TestCase] = []
        for tc in self.tests:
            if tier_norm != "all" and str(tc.tier) != tier_norm:
                continue
            if bridge_set and tc.bridge.lower() not in bridge_set:
                continue
            if feature_set and tc.feature.upper() not in feature_set:
                continue
            if id_set and tc.id.upper() not in id_set:
                continue
            selected.append(tc)

        selected.sort(key=lambda t: (t.tier, t.feature, t.id))
        return selected

    def run(self, selected: Sequence[TestCase]) -> list[TestResult]:
        results: list[TestResult] = []
        for tc in selected:
            t0 = time.perf_counter()
            try:
                tc.run(self.ctx)
                dur = (time.perf_counter() - t0) * 1000.0
                results.append(
                    TestResult(
                        id=tc.id,
                        tier=tc.tier,
                        feature=tc.feature,
                        bridge=tc.bridge,
                        name=tc.name,
                        status="PASS",
                        duration_ms=round(dur, 2),
                    )
                )
            except AssertionError as exc:
                dur = (time.perf_counter() - t0) * 1000.0
                results.append(
                    TestResult(
                        id=tc.id,
                        tier=tc.tier,
                        feature=tc.feature,
                        bridge=tc.bridge,
                        name=tc.name,
                        status="FAIL",
                        duration_ms=round(dur, 2),
                        message=str(exc),
                    )
                )
            except Exception as exc:  # noqa: BLE001
                dur = (time.perf_counter() - t0) * 1000.0
                results.append(
                    TestResult(
                        id=tc.id,
                        tier=tc.tier,
                        feature=tc.feature,
                        bridge=tc.bridge,
                        name=tc.name,
                        status="ERROR",
                        duration_ms=round(dur, 2),
                        message=f"{type(exc).__name__}: {exc}",
                        detail=traceback.format_exc(),
                    )
                )
        return results

    @staticmethod
    def summarize(results: Sequence[TestResult]) -> dict[str, Any]:
        passed = sum(1 for r in results if r.status == "PASS")
        failed = sum(1 for r in results if r.status == "FAIL")
        errored = sum(1 for r in results if r.status == "ERROR")
        total_ms = round(sum(r.duration_ms for r in results), 2)
        by_tier: dict[str, dict[str, int]] = {}
        by_feature: dict[str, dict[str, int]] = {}
        for r in results:
            tk = f"T{r.tier}"
            bucket = "passed" if r.status == "PASS" else ("failed" if r.status == "FAIL" else "errored")
            tier_entry = by_tier.setdefault(tk, {"total": 0, "passed": 0, "failed": 0, "errored": 0})
            tier_entry["total"] += 1
            tier_entry[bucket] += 1

            feat_entry = by_feature.setdefault(
                r.feature, {"total": 0, "passed": 0, "failed": 0, "errored": 0}
            )
            feat_entry["total"] += 1
            feat_entry[bucket] += 1

        return {
            "total": len(results),
            "passed": passed,
            "failed": failed,
            "errored": errored,
            "duration_ms": total_ms,
            "by_tier": dict(sorted(by_tier.items())),
            "by_feature": dict(sorted(by_feature.items())),
        }

    @classmethod
    def format_text(cls, results: Sequence[TestResult]) -> str:
        lines: list[str] = []
        for r in results:
            lines.append(
                f"[{r.status:<5}] {r.id:<14} T{r.tier} {r.feature:<4} {r.bridge:<24} "
                f"({r.duration_ms:7.1f}ms) {r.name}"
            )
            if r.message:
                lines.append(f"        -> {r.message}")
        s = cls.summarize(results)
        lines.append("-" * 78)
        lines.append(
            f"Summary: total={s['total']} passed={s['passed']} failed={s['failed']} "
            f"errored={s['errored']} duration_ms={s['duration_ms']}"
        )
        return "\n".join(lines)

    def write_json_report(
        self,
        path: Path,
        results: Sequence[TestResult],
        mode: str = "e2e",
    ) -> dict[str, Any]:
        payload = {
            "schemaVersion": "e2e.report.v1",
            "mode": mode,
            "timestampUtc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "repoRoot": str(self.ctx.repo_root),
            "summary": self.summarize(results),
            "results": [
                {
                    "id": r.id,
                    "tier": r.tier,
                    "feature": r.feature,
                    "bridge": r.bridge,
                    "name": r.name,
                    "status": r.status,
                    "duration_ms": r.duration_ms,
                    "message": r.message,
                    "detail": r.detail,
                }
                for r in results
            ],
        }
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(payload, indent=2, sort_keys=False) + "\n", encoding="utf-8")
        return payload
