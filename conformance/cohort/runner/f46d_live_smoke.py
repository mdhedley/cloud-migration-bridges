"""Live Cloud Run F46d 5-language quickstart proxy & credential broker."""

from __future__ import annotations

import argparse
import http.client
import json
import os
import shlex
import signal
import sys
import tempfile
import threading
import urllib.parse
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any, Callable

from .oidc import OIDC_AUDIENCE_DEFAULT, OIDC_ISSUER_DEFAULT, mint_rs256_jwt
from .proxy import BridgeProxyPool

sys.dont_write_bytecode = True


def mint_oidc_jwt_from_state(state: dict[str, Any], subject: str) -> str:
    """Mint a signed RS256 OIDC JWT from cohort state JSON."""
    oidc = state.get("oidc") or {}
    priv_pem = str(oidc.get("private_key_pem") or "").strip()
    if not priv_pem:
        raise RuntimeError(
            "Cohort state JSON is missing oidc.private_key_pem for F46d"
        )
    run_id = str(state.get("run_id") or "f46d")
    kid = str(oidc.get("kid") or f"cohort-{run_id}-rs256")
    issuer = str(oidc.get("issuer") or OIDC_ISSUER_DEFAULT)
    audience = str(oidc.get("audience") or OIDC_AUDIENCE_DEFAULT)
    return mint_rs256_jwt(
        priv_pem,
        kid=kid,
        subject=subject,
        issuer=issuer,
        audience=audience,
    )


def exchange_sts_credentials(
    ddb_endpoint: str,
    web_identity_token: str,
    *,
    run_id: str,
    timeout: float = 20.0,
) -> tuple[str, str, str]:
    """Exchange OIDC JWT for STS ASIA... creds via AssumeRoleWithWebIdentity."""
    parsed = urllib.parse.urlparse(ddb_endpoint)
    if parsed.scheme != "http" or not parsed.hostname:
        raise ValueError(f"Expected http:// loopback proxy URL, got {ddb_endpoint!r}")
    port = parsed.port or 80
    form = (
        "Action=AssumeRoleWithWebIdentity&Version=2011-06-15"
        f"&RoleArn=arn:aws:iam::000000000000:role/cohort-{run_id}"
        f"&RoleSessionName=f46d-{run_id}"
        f"&WebIdentityToken={urllib.parse.quote(web_identity_token, safe='')}"
    )
    conn = http.client.HTTPConnection(parsed.hostname, port, timeout=timeout)
    try:
        conn.request(
            "POST",
            "/",
            body=form.encode("utf-8"),
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
        resp = conn.getresponse()
        body = resp.read()
    finally:
        conn.close()

    if resp.status != 200:
        detail = body.decode("utf-8", errors="replace")[:400]
        raise RuntimeError(
            f"AssumeRoleWithWebIdentity failed with HTTP {resp.status}: {detail}"
        )

    root = ET.fromstring(body)
    vals: dict[str, str] = {}
    for el in root.iter():
        tag = el.tag.split("}", 1)[-1]
        if tag in ("AccessKeyId", "SecretAccessKey", "SessionToken") and el.text:
            vals[tag] = el.text.strip()
    ak = vals.get("AccessKeyId", "")
    sk = vals.get("SecretAccessKey", "")
    st = vals.get("SessionToken", "")
    if not (ak and sk and st):
        raise RuntimeError(
            "AssumeRoleWithWebIdentity response missing STS credential fields"
        )
    return ak, sk, st


def prepare_f46d_env(
    state: dict[str, Any],
    pool: BridgeProxyPool,
) -> dict[str, str]:
    """Build F46d proxy endpoints and federated credentials for active bridges."""
    run_id = str(state.get("run_id") or "f46d")
    urls = pool.local_urls
    env: dict[str, str] = {}

    if "aws-dynamodb" in urls:
        ddb_url = urls["aws-dynamodb"]
        ddb_jwt = mint_oidc_jwt_from_state(state, f"f46d-ddb-{run_id}@corp.com")
        ak, sk, st = exchange_sts_credentials(ddb_url, ddb_jwt, run_id=run_id)
        env["DDB_PROXY_URL"] = ddb_url
        env["AWS_ACCESS_KEY_ID"] = ak
        env["AWS_SECRET_ACCESS_KEY"] = sk
        env["AWS_SESSION_TOKEN"] = st
        env["AWS_DEFAULT_REGION"] = "us-east-1"

    if "azure-cosmos-nosql" in urls:
        cosmos_url = urls["azure-cosmos-nosql"].rstrip("/") + "/"
        cosmos_jwt = mint_oidc_jwt_from_state(
            state, f"f46d-cosmos-{run_id}@corp.com"
        )
        env["COSMOS_PROXY_URL"] = cosmos_url
        env["COSMOS_BEARER_TOKEN"] = cosmos_jwt

    return env


def write_env_file_atomic(path: Path, env: dict[str, str]) -> None:
    """Atomically write a 0600 shell-sourceable env file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [f"export {k}={shlex.quote(v)}" for k, v in sorted(env.items())]
    payload = ("\n".join(lines) + "\n").encode("utf-8")
    fd, tmp_name = tempfile.mkstemp(
        prefix=".f46d-env-", dir=str(path.parent)
    )
    tmp_path = Path(tmp_name)
    try:
        os.fchmod(fd, 0o600)
        os.write(fd, payload)
        os.close(fd)
        os.replace(tmp_path, path)
    except OSError:
        try:
            os.close(fd)
        except OSError:
            pass
        tmp_path.unlink(missing_ok=True)
        raise


def serve_proxies(
    *,
    state_file: Path,
    env_file: Path,
    pid_file: Path | None = None,
    token_fetcher: Callable[[str], str] | None = None,
    stop_event: threading.Event | None = None,
) -> int:
    """Start loopback IAM proxies for DDB & Cosmos and serve until signaled."""
    state = json.loads(state_file.read_text(encoding="utf-8"))
    service_urls = state.get("service_urls") or {}
    targets = {
        name: str(service_urls[name])
        for name in ("aws-dynamodb", "azure-cosmos-nosql")
        if service_urls.get(name)
    }

    if pid_file is not None:
        pid_file.parent.mkdir(parents=True, exist_ok=True)
        pid_file.write_text(f"{os.getpid()}\n", encoding="utf-8")

    ev = stop_event or threading.Event()
    prev_term = signal.getsignal(signal.SIGTERM)
    prev_int = signal.getsignal(signal.SIGINT)

    def _on_signal(_signum: int, _frame: object) -> None:
        ev.set()

    if threading.current_thread() is threading.main_thread():
        signal.signal(signal.SIGTERM, _on_signal)
        signal.signal(signal.SIGINT, _on_signal)

    try:
        if not targets:
            write_env_file_atomic(env_file, {})
            return 0

        with BridgeProxyPool(
            targets,
            token_fetcher=token_fetcher,
            tls_bridges={"azure-cosmos-nosql"},
        ) as pool:
            f46d_env = prepare_f46d_env(state, pool)
            write_env_file_atomic(env_file, f46d_env)
            ev.wait()
        return 0
    finally:
        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGTERM, prev_term)
            signal.signal(signal.SIGINT, prev_int)
        if pid_file is not None:
            pid_file.unlink(missing_ok=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Serve F46d loopback IAM/TLS proxies and broker credentials."
    )
    parser.add_argument("--state-file", type=Path, required=True)
    parser.add_argument("--env-file", type=Path, required=True)
    parser.add_argument("--pid-file", type=Path, default=None)
    args = parser.parse_args(argv)
    return serve_proxies(
        state_file=args.state_file,
        env_file=args.env_file,
        pid_file=args.pid_file,
    )


if __name__ == "__main__":
    raise SystemExit(main())
