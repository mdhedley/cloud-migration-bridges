"""Secrets, SSM, KMS, App Config & Key Vault quickstart using Python 3.12 stdlib only."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import time
import urllib.request
import uuid
from typing import Any


def aws_json_11(endpoint: str, target: str, payload: dict[str, Any]) -> dict[str, Any]:
    req = urllib.request.Request(
        endpoint.rstrip("/") + "/",
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Content-Type": "application/x-amz-json-1.1",
            "X-Amz-Target": target,
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        if resp.status != 200:
            raise AssertionError(f"{target} returned HTTP {resp.status}")
        raw = resp.read().decode("utf-8")
        return json.loads(raw) if raw else {}


def rest_json(
    method: str,
    url: str,
    *,
    payload: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, Any]]:
    req_headers = dict(headers or {})
    data: bytes | None = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        req_headers.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
    with urllib.request.urlopen(req, timeout=15) as resp:
        raw = resp.read().decode("utf-8")
        return resp.status, (json.loads(raw) if raw else {})


def b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def make_local_test_jwt() -> str:
    now = int(time.time())
    header = {"alg": "HS256", "typ": "JWT", "kid": "e2e-test-key"}
    claims = {
        "iss": "https://issuer.e2e.local",
        "sub": "quickstart@example.com",
        "email": "quickstart@example.com",
        "aud": "cloud-migration-bridges",
        "iat": now - 10,
        "exp": now + 3600,
    }
    h_b64 = b64url(json.dumps(header, separators=(",", ":")).encode("utf-8"))
    c_b64 = b64url(json.dumps(claims, separators=(",", ":")).encode("utf-8"))
    signing_input = f"{h_b64}.{c_b64}".encode("ascii")
    sig = hmac.new(b"e2e-test-hmac-secret", signing_input, hashlib.sha256).digest()
    return f"{h_b64}.{c_b64}.{b64url(sig)}"


def main() -> None:
    endpoint = os.environ.get("SECRETS_KMS_ENDPOINT", "http://127.0.0.1:8091").rstrip("/")
    raw_id = os.environ.get("QUICKSTART_RUN_ID", f"py-{uuid.uuid4().hex[:8]}")
    safe_id = raw_id.replace("_", "-")

    # 1. AWS Secrets Manager
    secret_name = f"quickstart/{safe_id}/db-secret"
    aws_json_11(
        endpoint,
        "secretsmanager.CreateSecret",
        {"Name": secret_name, "SecretString": '{"user":"app","pass":"v1"}'},
    )
    aws_json_11(
        endpoint,
        "secretsmanager.PutSecretValue",
        {"SecretId": secret_name, "SecretString": '{"user":"app","pass":"v2"}'},
    )
    got_sec = aws_json_11(endpoint, "secretsmanager.GetSecretValue", {"SecretId": secret_name})
    if got_sec.get("SecretString") != '{"user":"app","pass":"v2"}':
        raise AssertionError(f"Unexpected secret value: {got_sec}")
    aws_json_11(
        endpoint,
        "secretsmanager.DeleteSecret",
        {"SecretId": secret_name, "ForceDeleteWithoutRecovery": True},
    )

    # 2. AWS SSM Parameter Store
    param_name = f"/quickstart/{safe_id}/api-key"
    aws_json_11(
        endpoint,
        "AmazonSSM.PutParameter",
        {"Name": param_name, "Value": "ssm-secret-v1", "Type": "SecureString", "Overwrite": True},
    )
    got_param = aws_json_11(
        endpoint,
        "AmazonSSM.GetParameter",
        {"Name": param_name, "WithDecryption": True},
    )
    if got_param.get("Parameter", {}).get("Value") != "ssm-secret-v1":
        raise AssertionError(f"Unexpected SSM parameter: {got_param}")
    aws_json_11(endpoint, "AmazonSSM.DeleteParameter", {"Name": param_name})

    # 3. AWS KMS Encrypt / Decrypt
    plaintext = b"hello-kms-quickstart"
    enc = aws_json_11(
        endpoint,
        "TrentService.Encrypt",
        {
            "KeyId": "alias/e2e-sym-key",
            "Plaintext": base64.b64encode(plaintext).decode("ascii"),
            "EncryptionContext": {"env": "quickstart"},
        },
    )
    dec = aws_json_11(
        endpoint,
        "TrentService.Decrypt",
        {
            "CiphertextBlob": enc["CiphertextBlob"],
            "EncryptionContext": {"env": "quickstart"},
        },
    )
    if base64.b64decode(dec["Plaintext"]) != plaintext:
        raise AssertionError(f"KMS round-trip mismatch: {dec}")

    # 4. Azure App Configuration
    appcfg_key = f"quickstart:{safe_id}:feature"
    st, put_kv = rest_json(
        "PUT",
        f"{endpoint}/kv/{appcfg_key}?api-version=1.0",
        payload={"value": "enabled", "content_type": "text/plain"},
    )
    if st != 200 or put_kv.get("value") != "enabled":
        raise AssertionError(f"AppConfig PUT failed: status={st}, body={put_kv}")
    st, get_kv = rest_json("GET", f"{endpoint}/kv/{appcfg_key}?api-version=1.0")
    if st != 200 or get_kv.get("value") != "enabled":
        raise AssertionError(f"AppConfig GET failed: status={st}, body={get_kv}")
    rest_json("DELETE", f"{endpoint}/kv/{appcfg_key}?api-version=1.0")

    # 5. Azure Key Vault Secrets
    jwt_tok = make_local_test_jwt()
    kv_secret_name = f"qs-{safe_id}"
    kv_headers = {"Authorization": f"Bearer {jwt_tok}"}
    st, put_az_sec = rest_json(
        "PUT",
        f"{endpoint}/secrets/{kv_secret_name}?api-version=7.5",
        payload={"value": "kv-secret-123", "contentType": "text/plain", "attributes": {"enabled": True}},
        headers=kv_headers,
    )
    if st != 200 or put_az_sec.get("value") != "kv-secret-123":
        raise AssertionError(f"Key Vault PUT secret failed: status={st}, body={put_az_sec}")
    st, get_az_sec = rest_json(
        "GET",
        f"{endpoint}/secrets/{kv_secret_name}?api-version=7.5",
        headers=kv_headers,
    )
    if st != 200 or get_az_sec.get("value") != "kv-secret-123":
        raise AssertionError(f"Key Vault GET secret failed: status={st}, body={get_az_sec}")

    print(f"Python Secrets/Config/KMS quickstart OK (run_id={safe_id})")


if __name__ == "__main__":
    main()
