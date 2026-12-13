from __future__ import annotations

import base64
import json
from pathlib import Path
import pytest

from cloud_migration_bridges.secrets_kms import (
    canonical_aad,
    normalize_secret_name,
    resolve_secret_version_ref,
    unwrap_gkms,
    validate_delete_secret_window,
    wrap_gkms,
)


def _load_vectors() -> dict:
    cur = Path(__file__).resolve().parent
    for _ in range(10):
        candidate = cur / "conformance" / "vectors" / "tier-a" / "secrets-config-kms.golden.json"
        if candidate.is_file():
            return json.loads(candidate.read_text(encoding="utf-8"))
        cur = cur.parent
    raise FileNotFoundError("secrets-config-kms.golden.json not found")


def test_tier_a_golden_vectors() -> None:
    vec = _load_vectors()
    assert vec["schemaVersion"] == "tier-a.vectors.v1"
    assert vec["bridgeId"] == "secrets-config-kms"

    for c in vec["normalizeSecretName"]:
        aws_name, gcp_id = normalize_secret_name(c["raw"])
        assert aws_name == c["expectedAwsName"], c["name"]
        assert gcp_id == c["expectedGcpId"], c["name"]

    for c in vec["canonicalAad"]:
        aad = canonical_aad(c["context"])
        assert aad.decode("utf-8") == c["expected"], c["name"]

    for c in vec["gkmsEnvelope"]["valid"]:
        ct = base64.b64decode(c["ciphertextBase64"])
        wrapped = wrap_gkms(c["keyName"], ct)
        assert base64.b64encode(wrapped).decode("ascii") == c["expectedBlobBase64"], c["name"]
        key_name, got_ct = unwrap_gkms(wrapped)
        assert key_name == c["keyName"], c["name"]
        assert got_ct == ct, c["name"]

    for c in vec["gkmsEnvelope"]["invalid"]:
        blob = base64.b64decode(c["blobBase64"])
        with pytest.raises(ValueError):
            unwrap_gkms(blob)

    for c in vec["deleteSecretRecoveryWindow"]:
        if c["expectError"]:
            with pytest.raises(ValueError):
                validate_delete_secret_window(c["forceDelete"], c["recoveryWindowInDays"])
        else:
            assert (
                validate_delete_secret_window(c["forceDelete"], c["recoveryWindowInDays"])
                == c["expectedDays"]
            ), c["name"]

    for c in vec["secretVersionResolution"]:
        if c["expectError"]:
            with pytest.raises(LookupError):
                resolve_secret_version_ref(c["versionId"], c["versionStage"], c["enabledVersions"])
        else:
            assert (
                resolve_secret_version_ref(c["versionId"], c["versionStage"], c["enabledVersions"])
                == c["expectedVersion"]
            ), c["name"]
