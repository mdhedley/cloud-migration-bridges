"""Local HTTP loopback proxy for IAM-protected Cloud Run bridges.

Attaches `X-Serverless-Authorization: Bearer <google-id-token-for-service-url>`
while preserving caller `Authorization` (AWS SigV4 / Azure SharedKey / Bearer)
and custom headers (`X-Goog-Request-Reason`, `x-goog-custom-audit-actor`, etc.)
completely intact!

Uses pure Python 3.12 stdlib HTTP server + lazy google-auth / gcloud fallback.
"""

from __future__ import annotations

import datetime
import gzip
import http.client
import http.server
import ipaddress
import json
import os
import shutil
import socketserver
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from .cli import redact_secrets

sys.dont_write_bytecode = True

HOP_BY_HOP_HEADERS: frozenset[str] = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailers",
        "transfer-encoding",
        "upgrade",
    }
)

BRIDGE_TO_SDK_ENV_VARS: dict[str, tuple[str, ...]] = {
    "serverless-runtime-shims": ("SERVERLESS_SHIM_ENDPOINT",),
    "aws-dynamodb": (
        "AWS_ENDPOINT_URL_DYNAMODB",
        "AWS_ENDPOINT_URL_DYNAMODB_STREAMS",
    ),
    "azure-cosmos-nosql": ("COSMOS_ENDPOINT", "AZURE_TABLE_ENDPOINT"),
    "aws-sqs-sns": ("AWS_ENDPOINT_URL_SQS", "AWS_ENDPOINT_URL_SNS"),
    "azure-servicebus-queues": (
        "AZURE_SERVICEBUS_ENDPOINT",
        "AZURE_STORAGE_QUEUE_ENDPOINT",
    ),
    "aws-eventbridge": ("AWS_ENDPOINT_URL_EVENTBRIDGE",),
    "azure-eventgrid": ("AZURE_EVENTGRID_ENDPOINT",),
    "aws-kinesis": ("AWS_ENDPOINT_URL_KINESIS", "AWS_ENDPOINT_URL_CLOUDWATCH"),
    "azure-eventhubs": ("AZURE_EVENTHUBS_ENDPOINT",),
    "azure-blob-storage": ("AZURE_STORAGE_BLOB_ENDPOINT",),
    "aws-s3-advanced": ("AWS_ENDPOINT_URL_S3",),
    "secrets-config-kms": (
        "AWS_ENDPOINT_URL_SECRETS_MANAGER",
        "AWS_ENDPOINT_URL_SSM",
        "AWS_ENDPOINT_URL_KMS",
        "AZURE_KEYVAULT_URL",
        "AZURE_APPCONFIG_ENDPOINT",
    ),
    "genai-bedrock-aoai": (
        "AWS_ENDPOINT_URL_BEDROCK_RUNTIME",
        "AZURE_OPENAI_ENDPOINT",
    ),
    "workflows-stepfunctions": ("AWS_ENDPOINT_URL_SFN",),
    "identity-cognito-entra": ("AWS_ENDPOINT_URL_COGNITO_IDENTITY_PROVIDER",),
}


class IdentityTokenCache:
    """Thread-safe cache for Google OpenID Connect ID tokens per audience URL."""

    def __init__(
        self,
        fetcher: Callable[[str], str] | None = None,
        *,
        ttl_seconds: int = 2700,
    ) -> None:
        self._fetcher = fetcher or fetch_google_id_token
        self._ttl_seconds = ttl_seconds
        self._lock = threading.Lock()
        self._tokens: dict[str, tuple[str, float]] = {}

    def get(self, audience: str, *, force_refresh: bool = False) -> str:
        now = time.monotonic()
        with self._lock:
            if not force_refresh and audience in self._tokens:
                tok, expires_at = self._tokens[audience]
                if now < expires_at and tok:
                    return tok
        tok = self._fetcher(audience).strip()
        if not tok:
            raise RuntimeError(
                f"Empty Google ID token returned for audience {audience}"
            )
        with self._lock:
            self._tokens[audience] = (tok, time.monotonic() + self._ttl_seconds)
        return tok


def _extract_external_account_impersonation(
    cred_path: str,
) -> tuple[str, dict[str, Any]] | None:
    """Return (target_sa, stripped_info) if cred_path is WIF external_account."""
    path = cred_path.strip()
    if not path:
        return None
    try:
        with open(path, "r", encoding="utf-8") as fh:
            info = json.load(fh)
    except (OSError, ValueError):
        return None
    if not isinstance(info, dict) or info.get("type") != "external_account":
        return None

    imp_url = str(info.get("service_account_impersonation_url") or "").strip()
    target_sa = ""
    if imp_url:
        tail = imp_url.rsplit("/", 1)[-1]
        if ":" in tail:
            target_sa = tail.split(":", 1)[0].strip()
    if not target_sa:
        target_sa = os.environ.get("GCP_CI_TRAIN_SA", "").strip()
    if not target_sa:
        return None

    stripped = {
        k: v
        for k, v in info.items()
        if k
        not in (
            "service_account_impersonation_url",
            "service_account_impersonation",
        )
    }
    return target_sa, stripped


def fetch_google_id_token(audience: str) -> str:
    """Obtain a Cloud Run audience ID token via google-auth or gcloud."""
    py_errs: list[str] = []
    auth_err_cls: type[BaseException] = RuntimeError
    try:
        from google.auth.exceptions import GoogleAuthError  # type: ignore[import-untyped]

        auth_err_cls = GoogleAuthError
    except ImportError:
        pass

    try:
        from google.auth.transport.requests import Request  # type: ignore[import-untyped]
        from google.oauth2 import id_token  # type: ignore[import-untyped]

        req = Request()
        try:
            tok = id_token.fetch_id_token(req, audience)
            if tok:
                return str(tok).strip()
        except (auth_err_cls, OSError, ValueError, RuntimeError) as exc:
            py_errs.append(f"{type(exc).__name__}: {exc}")

        try:
            import google.auth  # type: ignore[import-untyped]
            from google.auth import (  # type: ignore[import-untyped]
                external_account,
                impersonated_credentials,
            )

            scopes = ["https://www.googleapis.com/auth/cloud-platform"]
            # Call google.auth.default() without scopes so
            # external_account.Credentials.get_project_id() does not trigger an
            # un-stripped :generateAccessToken call before stripping impersonation.
            creds, _ = google.auth.default()
            if isinstance(creds, external_account.Credentials):
                target_sa = str(
                    getattr(creds, "service_account_email", None)
                    or os.environ.get("GCP_CI_TRAIN_SA", "")
                ).strip()
                if target_sa:
                    raw_info = getattr(creds, "info", None)
                    if isinstance(raw_info, dict):
                        stripped_info = {
                            k: v
                            for k, v in raw_info.items()
                            if k
                            not in (
                                "service_account_impersonation_url",
                                "service_account_impersonation",
                            )
                        }
                        source_creds = type(creds).from_info(
                            stripped_info, scopes=scopes
                        )
                    else:
                        source_creds = creds
                    target_creds = impersonated_credentials.Credentials(
                        source_credentials=source_creds,
                        target_principal=target_sa,
                        target_scopes=scopes,
                    )
                    id_creds = impersonated_credentials.IDTokenCredentials(
                        target_credentials=target_creds,
                        target_audience=audience,
                        include_email=True,
                    )
                    id_creds.refresh(req)
                    if getattr(id_creds, "token", None):
                        return str(id_creds.token).strip()
            elif isinstance(creds, impersonated_credentials.Credentials):
                id_creds = impersonated_credentials.IDTokenCredentials(
                    target_credentials=creds,
                    target_audience=audience,
                    include_email=True,
                )
                id_creds.refresh(req)
                if getattr(id_creds, "token", None):
                    return str(id_creds.token).strip()
        except (
            auth_err_cls,
            AttributeError,
            OSError,
            ValueError,
            RuntimeError,
            TypeError,
        ) as exc:
            py_errs.append(f"{type(exc).__name__}: {exc}")
    except ImportError as exc:
        py_errs.append(f"{type(exc).__name__}: {exc}")

    cred_path = (
        os.environ.get("CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE")
        or os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
        or ""
    ).strip()
    wif_ext = _extract_external_account_impersonation(cred_path)
    tmp_cred_path: str | None = None
    try:
        if wif_ext is not None:
            target_sa, stripped_info = wif_ext
            with tempfile.NamedTemporaryFile(
                mode="w", suffix=".json", encoding="utf-8", delete=False
            ) as tmp:
                tmp_cred_path = tmp.name
                os.chmod(tmp_cred_path, 0o600)
                json.dump(stripped_info, tmp)
            gcloud_env = dict(os.environ)
            gcloud_env["CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE"] = tmp_cred_path
            cmd = [
                "gcloud",
                "auth",
                "print-identity-token",
                f"--impersonate-service-account={target_sa}",
                f"--audiences={audience}",
            ]
        else:
            gcloud_env = None
            cmd = [
                "gcloud",
                "auth",
                "print-identity-token",
                f"--audiences={audience}",
            ]

        proc = subprocess.run(
            cmd,
            env=gcloud_env,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
    finally:
        if tmp_cred_path:
            try:
                os.unlink(tmp_cred_path)
            except OSError:
                pass

    if proc.returncode != 0 or not proc.stdout.strip():
        py_detail = "; ".join(py_errs) if py_errs else "none"
        gcloud_detail = (
            proc.stderr.strip()
            or proc.stdout.strip()
            or f"exit code {proc.returncode}"
        )
        raise RuntimeError(
            redact_secrets(
                f"Failed to acquire Cloud Run ID token for {audience}: "
                f"py_err=[{py_detail}]; gcloud=[{gcloud_detail}]"
            )
        )
    return proc.stdout.strip()


def _audience_for_url(target_url: str) -> str:
    parsed = urllib.parse.urlparse(target_url)
    return f"{parsed.scheme}://{parsed.netloc}"


class _ThreadedHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def _read_request_body(handler: http.server.BaseHTTPRequestHandler) -> bytes:
    te = (handler.headers.get("Transfer-Encoding") or "").lower()
    if "chunked" in te:
        chunks: list[bytes] = []
        while True:
            size_line = handler.rfile.readline()
            if not size_line:
                break
            size_hex = size_line.split(b";", 1)[0].strip()
            if not size_hex:
                continue
            chunk_len = int(size_hex, 16)
            if chunk_len == 0:
                while True:
                    trailer = handler.rfile.readline()
                    if trailer in (b"", b"\r\n", b"\n"):
                        break
                break
            chunks.append(handler.rfile.read(chunk_len))
            handler.rfile.read(2)  # trailing CRLF
        return b"".join(chunks)

    cl_raw = handler.headers.get("Content-Length")
    if cl_raw and cl_raw.strip().isdigit():
        length = int(cl_raw.strip())
        return handler.rfile.read(length) if length > 0 else b""
    return b""


def _generate_loopback_tls_cert_cryptography() -> tuple[bytes, bytes]:
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

    priv = ec.generate_private_key(ec.SECP256R1())
    pub = priv.public_key()
    subject = issuer = x509.Name(
        [x509.NameAttribute(NameOID.COMMON_NAME, "localhost")]
    )
    now = datetime.datetime.now(datetime.timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer)
        .public_key(pub)
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=1))
        .not_valid_after(now + datetime.timedelta(hours=24))
        .add_extension(
            x509.BasicConstraints(ca=True, path_length=None), critical=True
        )
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                content_commitment=False,
                key_encipherment=True,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=True,
                crl_sign=False,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .add_extension(
            x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]),
            critical=False,
        )
        .add_extension(
            x509.SubjectAlternativeName(
                [
                    x509.DNSName("localhost"),
                    x509.IPAddress(ipaddress.IPv4Address("127.0.0.1")),
                    x509.IPAddress(ipaddress.IPv6Address("::1")),
                ]
            ),
            critical=False,
        )
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(pub), critical=False)
        .add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_public_key(pub),
            critical=False,
        )
        .sign(priv, hashes.SHA256())
    )
    cert_pem = cert.public_bytes(serialization.Encoding.PEM)
    key_pem = priv.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    return cert_pem, key_pem


def _generate_loopback_tls_cert_openssl() -> tuple[bytes, bytes]:
    if not shutil.which("openssl"):
        raise RuntimeError(
            "Neither 'cryptography' nor 'openssl' CLI is available for loopback TLS"
        )
    with tempfile.TemporaryDirectory(prefix="proxy-tls-gen-") as td:
        td_path = Path(td)
        cfg_path = td_path / "openssl.cnf"
        cert_path = td_path / "cert.pem"
        key_path = td_path / "key.pem"
        cfg_path.write_text(
            "[req]\n"
            "distinguished_name=dn\n"
            "x509_extensions=v3_req\n"
            "prompt=no\n"
            "[dn]\n"
            "CN=localhost\n"
            "[v3_req]\n"
            "basicConstraints=critical,CA:TRUE\n"
            "keyUsage=critical,digitalSignature,keyEncipherment,keyCertSign\n"
            "extendedKeyUsage=serverAuth\n"
            "subjectAltName=DNS:localhost,IP:127.0.0.1,IP:::1\n",
            encoding="utf-8",
        )
        proc = subprocess.run(
            [
                "openssl",
                "req",
                "-x509",
                "-newkey",
                "ec",
                "-pkeyopt",
                "ec_paramgen_curve:prime256v1",
                "-nodes",
                "-days",
                "1",
                "-keyout",
                str(key_path),
                "-out",
                str(cert_path),
                "-config",
                str(cfg_path),
            ],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"openssl req failed: {proc.stderr or proc.stdout}")
        return cert_path.read_bytes(), key_path.read_bytes()


def generate_loopback_tls_cert() -> tuple[bytes, bytes]:
    """Generate an ephemeral self-signed loopback CA+server TLS cert and key."""
    try:
        return _generate_loopback_tls_cert_cryptography()
    except ImportError:
        return _generate_loopback_tls_cert_openssl()


def _rewrite_cosmos_database_account_endpoints(
    body: bytes, *, proxy_origin: str
) -> tuple[bytes, bool]:
    """Rewrite Cosmos GET / account endpoint URLs to stay pinned to the local proxy."""
    raw = body
    if raw.startswith(b"\x1f\x8b"):
        try:
            raw = gzip.decompress(raw)
        except (OSError, ValueError):
            return body, False
    try:
        doc = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
        return body, False
    if not isinstance(doc, dict):
        return body, False
    changed = False
    for key in ("writableLocations", "readableLocations"):
        locs = doc.get(key)
        if not isinstance(locs, list):
            continue
        for entry in locs:
            if isinstance(entry, dict) and isinstance(
                entry.get("databaseAccountEndpoint"), str
            ):
                entry["databaseAccountEndpoint"] = proxy_origin
                changed = True
    if not changed:
        return body, False
    return json.dumps(doc).encode("utf-8"), True


@dataclass
class BridgeProxyServer:
    """Single loopback HTTP/HTTPS server forwarding to one Cloud Run bridge."""

    bridge_name: str
    target_url: str
    token_cache: IdentityTokenCache
    timeout: float = 60.0
    default_auth_header: str | None = None
    use_tls: bool = False
    _server: _ThreadedHTTPServer | None = None
    _thread: threading.Thread | None = None
    _cert_pem: bytes | None = None
    _tls_tmpdir: tempfile.TemporaryDirectory[str] | None = None

    @property
    def local_url(self) -> str:
        if self._server is None:
            raise RuntimeError("Proxy server is not started")
        host, port = self._server.server_address[:2]
        scheme = "https" if self.use_tls else "http"
        return f"{scheme}://{host}:{port}"

    @property
    def cert_pem(self) -> bytes | None:
        return self._cert_pem

    def start(self) -> str:
        if self._server is not None:
            return self.local_url

        parsed = urllib.parse.urlparse(self.target_url.rstrip("/"))
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise ValueError(f"Invalid target_url for proxy: {self.target_url!r}")
        target_scheme = parsed.scheme
        target_host = parsed.hostname
        target_port = parsed.port or (443 if target_scheme == "https" else 80)
        target_netloc = parsed.netloc
        base_path = parsed.path.rstrip("/")
        audience = _audience_for_url(self.target_url)
        token_cache = self.token_cache
        timeout = self.timeout
        default_auth_header = self.default_auth_header
        bridge_name = self.bridge_name
        use_tls = self.use_tls
        bound_netloc: list[str] = [""]
        cert_pem: bytes | None = None
        server_ssl_ctx: ssl.SSLContext | None = None
        if use_tls:
            cert_pem, key_pem = generate_loopback_tls_cert()
            self._cert_pem = cert_pem
            tmpdir = tempfile.TemporaryDirectory(prefix="bridge-proxy-tls-")
            self._tls_tmpdir = tmpdir
            cert_file = Path(tmpdir.name) / "cert.pem"
            key_file = Path(tmpdir.name) / "key.pem"
            cert_file.write_bytes(cert_pem)
            key_file.write_bytes(key_pem)
            os.chmod(key_file, 0o600)
            server_ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            server_ssl_ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            server_ssl_ctx.load_cert_chain(
                certfile=str(cert_file), keyfile=str(key_file)
            )
        tls_ctx = ssl.create_default_context() if target_scheme == "https" else None

        class _Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

            def handle_expect_100(self) -> bool:
                self._sent_100_continue = True
                return super().handle_expect_100()

            def _proxy(self) -> None:
                if (
                    not getattr(self, "_sent_100_continue", False)
                    and "100-continue" in (self.headers.get("Expect") or "").lower()
                    and self.request_version == "HTTP/1.1"
                ):
                    self.send_response_only(100, "Continue")
                    self.end_headers()
                self._sent_100_continue = False

                req_path_only = self.path.split("?", 1)[0]
                if (
                    use_tls
                    and cert_pem is not None
                    and self.command.upper() in ("GET", "HEAD")
                    and req_path_only == "/_explorer/emulator.pem"
                ):
                    self.send_response(200, "OK")
                    self.send_header("Content-Type", "application/x-pem-file")
                    self.send_header("Content-Length", str(len(cert_pem)))
                    self.end_headers()
                    if self.command.upper() != "HEAD":
                        self.wfile.write(cert_pem)
                    return

                req_body = _read_request_body(self)
                orig_host = (self.headers.get("Host") or "").strip()
                is_cosmos_account_get = (
                    bridge_name == "azure-cosmos-nosql"
                    and self.command.upper() == "GET"
                    and req_path_only == "/"
                )

                # Preserve caller headers verbatim (Authorization, audit headers, etc.)
                fwd_headers: list[tuple[str, str]] = []
                has_serverless_auth = False
                has_caller_auth = False
                for k, v in self.headers.items():
                    lk = k.lower()
                    if lk in HOP_BY_HOP_HEADERS or lk in (
                        "host",
                        "content-length",
                        "expect",
                    ):
                        continue
                    if is_cosmos_account_get and lk == "accept-encoding":
                        continue
                    if lk in (
                        "x-bridge-forwarded-host",
                        "x-bridge-forwarded-proto",
                    ):
                        continue
                    if lk == "x-serverless-authorization":
                        has_serverless_auth = True
                    if lk in (
                        "authorization",
                        "x-bridge-actor-token",
                        "x-amz-security-token",
                    ):
                        has_caller_auth = True
                    fwd_headers.append((k, v))

                if (
                    default_auth_header
                    and not has_caller_auth
                    and "sig=" not in (self.path or "").lower()
                ):
                    fwd_headers.append(("Authorization", default_auth_header))

                fwd_headers.append(("Host", target_netloc))
                if orig_host:
                    fwd_headers.append(("X-Bridge-Forwarded-Host", orig_host))
                    fwd_headers.append(
                        (
                            "X-Bridge-Forwarded-Proto",
                            "https" if use_tls else "http",
                        )
                    )
                if req_body or self.command.upper() in ("POST", "PUT", "PATCH"):
                    fwd_headers.append(("Content-Length", str(len(req_body))))

                # Attach Cloud Run IAM ID token.
                if not has_serverless_auth:
                    id_tok = token_cache.get(audience)
                    fwd_headers.append(
                        ("X-Serverless-Authorization", f"Bearer {id_tok}")
                    )

                rel_path = self.path if self.path.startswith("/") else "/" + self.path
                full_path = f"{base_path}{rel_path}" if base_path else rel_path

                def _send_once(
                    headers_list: list[tuple[str, str]],
                ) -> tuple[int, str, list[tuple[str, str]], bytes]:
                    conn: http.client.HTTPConnection
                    if target_scheme == "https":
                        conn = http.client.HTTPSConnection(
                            target_host, target_port, timeout=timeout, context=tls_ctx
                        )
                    else:
                        conn = http.client.HTTPConnection(
                            target_host, target_port, timeout=timeout
                        )
                    try:
                        conn.putrequest(
                            self.command.upper(),
                            full_path,
                            skip_host=True,
                            skip_accept_encoding=True,
                        )
                        for hk, hv in headers_list:
                            conn.putheader(hk, hv)
                        conn.endheaders(req_body if req_body else None)
                        resp = conn.getresponse()
                        body = resp.read()
                        return resp.status, resp.reason, list(resp.getheaders()), body
                    finally:
                        conn.close()

                try:
                    status, reason, resp_headers, resp_body = _send_once(fwd_headers)
                    # Refresh Cloud Run IAM token once on edge 401/403
                    if status in (401, 403) and not any(
                        k.lower() == "x-bridge-error-origin" for k, _ in resp_headers
                    ):
                        fresh_tok = token_cache.get(audience, force_refresh=True)
                        refreshed = [
                            (
                                k,
                                f"Bearer {fresh_tok}"
                                if k.lower() == "x-serverless-authorization"
                                else v,
                            )
                            for k, v in fwd_headers
                        ]
                        status, reason, resp_headers, resp_body = _send_once(refreshed)
                except (
                    http.client.HTTPException,
                    OSError,
                    ssl.SSLError,
                    TimeoutError,
                    RuntimeError,
                    ValueError,
                ) as exc:
                    msg = redact_secrets(
                        f"Proxy upstream error for {target_netloc}: {exc}"
                    ).encode("utf-8")
                    self.send_response(502, "Bad Gateway")
                    self.send_header("Content-Type", "text/plain; charset=utf-8")
                    self.send_header("Content-Length", str(len(msg)))
                    self.end_headers()
                    if self.command.upper() != "HEAD":
                        self.wfile.write(msg)
                    return

                if is_cosmos_account_get and status == 200 and resp_body:
                    proxy_host = orig_host or bound_netloc[0]
                    proxy_scheme = "https" if use_tls else "http"
                    rewritten_body, was_rewritten = (
                        _rewrite_cosmos_database_account_endpoints(
                            resp_body, proxy_origin=f"{proxy_scheme}://{proxy_host}/"
                        )
                    )
                    if was_rewritten:
                        resp_body = rewritten_body
                        resp_headers = [
                            (hk, hv)
                            for hk, hv in resp_headers
                            if hk.lower() != "content-encoding"
                        ]

                is_head = self.command.upper() == "HEAD"
                self.send_response(status, reason)
                saw_content_length = False
                for hk, hv in resp_headers:
                    lk = hk.lower()
                    if lk in HOP_BY_HOP_HEADERS:
                        continue
                    if lk == "content-length":
                        if not is_head or status in (204, 304):
                            continue
                        saw_content_length = True
                    self.send_header(hk, hv)
                if not is_head and status not in (204, 304):
                    self.send_header("Content-Length", str(len(resp_body)))
                elif is_head and not saw_content_length and status not in (204, 304):
                    self.send_header("Content-Length", "0")
                self.end_headers()
                if not is_head and resp_body:
                    self.wfile.write(resp_body)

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

        srv = _ThreadedHTTPServer(("127.0.0.1", 0), _Handler)
        bound_host, bound_port = srv.server_address[:2]
        bound_netloc[0] = f"{bound_host}:{bound_port}"
        if server_ssl_ctx is not None:
            srv.socket = server_ssl_ctx.wrap_socket(srv.socket, server_side=True)
        t = threading.Thread(
            target=srv.serve_forever,
            name=f"iam-proxy-{self.bridge_name}",
            daemon=True,
        )
        t.start()
        self._server = srv
        self._thread = t
        return self.local_url

    def stop(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None
        if self._tls_tmpdir is not None:
            self._tls_tmpdir.cleanup()
            self._tls_tmpdir = None
        self._cert_pem = None


class BridgeProxyPool:
    """Manages local IAM auth proxies for all deployed Cloud Run bridge services."""

    def __init__(
        self,
        service_urls: dict[str, str],
        *,
        token_fetcher: Callable[[str], str] | None = None,
        timeout: float = 60.0,
        default_auth_header: str | None = None,
        tls_bridges: set[str] | frozenset[str] | tuple[str, ...] | None = None,
    ) -> None:
        self._service_urls = dict(service_urls)
        self._token_cache = IdentityTokenCache(fetcher=token_fetcher)
        self._timeout = timeout
        self._default_auth_header = default_auth_header
        self._tls_bridges = frozenset(tls_bridges or ())
        self._proxies: dict[str, BridgeProxyServer] = {}
        self._local_urls: dict[str, str] = {}

    def start(self) -> dict[str, str]:
        for bridge, url in sorted(self._service_urls.items()):
            if not url:
                continue
            srv = BridgeProxyServer(
                bridge_name=bridge,
                target_url=url,
                token_cache=self._token_cache,
                timeout=self._timeout,
                default_auth_header=self._default_auth_header,
                use_tls=(bridge in self._tls_bridges),
            )
            self._local_urls[bridge] = srv.start()
            self._proxies[bridge] = srv
        return dict(self._local_urls)

    def stop(self) -> None:
        for srv in self._proxies.values():
            srv.stop()
        self._proxies.clear()
        self._local_urls.clear()

    def __enter__(self) -> "BridgeProxyPool":
        self.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.stop()

    @property
    def local_urls(self) -> dict[str, str]:
        return dict(self._local_urls)

    def url_for(self, bridge: str) -> str:
        if bridge not in self._local_urls:
            raise KeyError(f"No proxy active for bridge {bridge!r}")
        return self._local_urls[bridge]

    def sdk_env(self) -> dict[str, str]:
        """Build AWS/Azure SDK endpoint env vars pointing at local IAM proxies."""
        env: dict[str, str] = {}
        for bridge, local_ep in self._local_urls.items():
            for var_name in BRIDGE_TO_SDK_ENV_VARS.get(bridge, ()):
                env[var_name] = local_ep
        return env
