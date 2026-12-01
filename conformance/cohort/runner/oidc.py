"""Ephemeral RSA-2048 OIDC keypair, JWKS, RS256 JWT, and Azure UDK SAS helpers.

Uses `cryptography` when installed and falls back cleanly to pure Python 3.12
stdlib + `openssl` CLI so hermetic PR CI environments require zero pip installs.
"""

from __future__ import annotations

import base64
import datetime
import hashlib
import hmac
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.parse
import uuid
from pathlib import Path
from typing import Any

sys.dont_write_bytecode = True

OIDC_ISSUER_DEFAULT = "https://issuer.e2e.local"
OIDC_AUDIENCE_DEFAULT = "cloud-migration-bridges"


def b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _int_to_b64url(val: int) -> str:
    byte_len = max(1, (val.bit_length() + 7) // 8)
    return b64url_encode(val.to_bytes(byte_len, "big"))


def _generate_with_cryptography(kid: str) -> tuple[str, dict[str, Any]]:
    from cryptography.hazmat.primitives import serialization  # type: ignore[import-untyped]
    from cryptography.hazmat.primitives.asymmetric import rsa  # type: ignore[import-untyped]

    priv = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = priv.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode("ascii")
    pub_nums = priv.public_key().public_numbers()
    jwk = {
        "kty": "RSA",
        "use": "sig",
        "kid": kid,
        "alg": "RS256",
        "n": _int_to_b64url(pub_nums.n),
        "e": _int_to_b64url(pub_nums.e),
    }
    return pem, {"keys": [jwk]}


def _generate_with_openssl(kid: str) -> tuple[str, dict[str, Any]]:
    if not shutil.which("openssl"):
        raise RuntimeError("Neither 'cryptography' nor 'openssl' CLI is available for RSA-2048 keygen")
    with tempfile.TemporaryDirectory(prefix="cohort-oidc-") as td:
        key_path = Path(td) / "oidc.pem"
        gen = subprocess.run(
            ["openssl", "genrsa", "-out", str(key_path), "2048"],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        if gen.returncode != 0:
            raise RuntimeError(f"openssl genrsa failed: {gen.stderr or gen.stdout}")
        pem = key_path.read_text(encoding="utf-8")
        mod_proc = subprocess.run(
            ["openssl", "rsa", "-in", str(key_path), "-pubout", "-modulus", "-noout"],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        if mod_proc.returncode != 0:
            raise RuntimeError(f"openssl rsa -modulus failed: {mod_proc.stderr or mod_proc.stdout}")
        mod_line = mod_proc.stdout.strip()
        if not mod_line.startswith("Modulus="):
            raise RuntimeError(f"Unexpected openssl modulus output: {mod_line!r}")
        n_int = int(mod_line.split("=", 1)[1].strip(), 16)
        jwk = {
            "kty": "RSA",
            "use": "sig",
            "kid": kid,
            "alg": "RS256",
            "n": _int_to_b64url(n_int),
            "e": _int_to_b64url(65537),
        }
        return pem, {"keys": [jwk]}


def generate_ephemeral_oidc_keypair(kid: str | None = None) -> tuple[str, dict[str, Any]]:
    """Generate an ephemeral RSA-2048 private PEM and matching JWKS dict."""
    key_id = (kid or f"cohort-{uuid.uuid4().hex[:12]}").strip()
    try:
        return _generate_with_cryptography(key_id)
    except ImportError:
        return _generate_with_openssl(key_id)


def _sign_rs256_with_cryptography(private_key_pem: str, signing_input: bytes) -> bytes:
    from cryptography.hazmat.primitives import hashes, serialization  # type: ignore[import-untyped]
    from cryptography.hazmat.primitives.asymmetric import padding  # type: ignore[import-untyped]

    priv = serialization.load_pem_private_key(private_key_pem.encode("utf-8"), password=None)
    return priv.sign(signing_input, padding.PKCS1v15(), hashes.SHA256())


def _sign_rs256_with_openssl(private_key_pem: str, signing_input: bytes) -> bytes:
    if not shutil.which("openssl"):
        raise RuntimeError("Neither 'cryptography' nor 'openssl' CLI is available for RS256 signing")
    with tempfile.TemporaryDirectory(prefix="cohort-sign-") as td:
        key_path = Path(td) / "key.pem"
        key_path.write_text(private_key_pem, encoding="utf-8")
        os.chmod(key_path, 0o600)
        proc = subprocess.run(
            ["openssl", "dgst", "-sha256", "-sign", str(key_path)],
            input=signing_input,
            capture_output=True,
            timeout=30,
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"openssl dgst -sha256 -sign failed: {proc.stderr.decode('utf-8', errors='replace')}")
        return proc.stdout


def sign_rs256(private_key_pem: str, signing_input: bytes) -> bytes:
    try:
        return _sign_rs256_with_cryptography(private_key_pem, signing_input)
    except ImportError:
        return _sign_rs256_with_openssl(private_key_pem, signing_input)


def mint_rs256_jwt(
    private_key_pem: str,
    *,
    kid: str,
    subject: str,
    oid: str | None = None,
    tid: str = "cohort-tenant",
    issuer: str = OIDC_ISSUER_DEFAULT,
    audience: str = OIDC_AUDIENCE_DEFAULT,
    email: str | None = None,
    ttl_seconds: int = 3600,
    extra_claims: dict[str, Any] | None = None,
    now: int | None = None,
) -> str:
    """Mint a real signed RS256 OIDC JWT accepted by bridgecore auth.JWKSVerifier."""
    cur = int(now if now is not None else time.time())
    resolved_email = email or subject
    resolved_oid = oid or str(uuid.uuid5(uuid.NAMESPACE_DNS, subject))
    header = {"alg": "RS256", "typ": "JWT", "kid": kid}
    claims: dict[str, Any] = {
        "iss": issuer,
        "sub": subject,
        "email": resolved_email,
        "upn": resolved_email,
        "preferred_username": resolved_email,
        "oid": resolved_oid,
        "tid": tid,
        "aud": audience,
        "iat": cur - 10,
        "nbf": cur - 10,
        "exp": cur + ttl_seconds,
        "jti": str(uuid.uuid4()),
    }
    if extra_claims:
        claims.update(extra_claims)
    h_b64 = b64url_encode(json.dumps(header, separators=(",", ":")).encode("utf-8"))
    p_b64 = b64url_encode(json.dumps(claims, separators=(",", ":")).encode("utf-8"))
    signing_input = f"{h_b64}.{p_b64}".encode("ascii")
    sig = sign_rs256(private_key_pem, signing_input)
    return f"{h_b64}.{p_b64}.{b64url_encode(sig)}"


def sign_user_delegation_sas(
    *,
    account_name: str,
    container_name: str,
    permissions: str,
    start: str,
    expiry: str,
    skoid: str,
    sktid: str,
    skt: str,
    ske: str,
    sks: str,
    skv: str,
    delegation_key_b64: str,
    sv: str = "2024-11-04",
    sr: str = "c",
) -> str:
    """Sign an Azure Blob User-Delegation SAS query string (matches bridgecore auth/azure_sas.go)."""
    canon_res = f"/blob/{account_name.lower()}/{container_name}"
    lines = [
        permissions,
        start,
        expiry,
        canon_res,
        skoid,
        sktid,
        skt,
        ske,
        sks,
        skv,
    ]
    if sv >= "2020-02-10":
        lines.extend(
            [
                "",  # saoid
                "",  # suoid
                "",  # scid
            ]
        )
    if sv >= "2025-07-05":
        lines.extend(
            [
                "",  # skdutid
                "",  # sduoid
            ]
        )
    lines.extend(
        [
            "",  # sip
            "",  # spr
            sv,
            sr,
            "",  # snapshot/version time
        ]
    )
    if sv >= "2020-12-06":
        lines.append("")  # ses (encryption scope)
    if sv >= "2026-04-06":
        lines.extend(
            [
                "",  # srh
                "",  # srq
            ]
        )
    lines.extend(
        [
            "",  # rscc
            "",  # rscd
            "",  # rsce
            "",  # rscl
            "",  # rsct
        ]
    )
    sts = "\n".join(lines).encode("utf-8")
    key = base64.b64decode(delegation_key_b64)
    sig = base64.b64encode(hmac.new(key, sts, hashlib.sha256).digest()).decode("ascii")
    params = [
        ("sv", sv),
        ("sr", sr),
        ("sp", permissions),
        ("st", start),
        ("se", expiry),
        ("skoid", skoid),
        ("sktid", sktid),
        ("skt", skt),
        ("ske", ske),
        ("sks", sks),
        ("skv", skv),
        ("sig", sig),
    ]
    return urllib.parse.urlencode(params)


def iso_utc_delta(delta_seconds: int = 0) -> str:
    dt = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=delta_seconds)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")
