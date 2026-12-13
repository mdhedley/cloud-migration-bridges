from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from cloud_migration_bridges.aws.kms import KMSClient
from cloud_migration_bridges.aws.secretsmanager import SecretsManagerClient
from cloud_migration_bridges.aws.ssm import SSMClient
from cloud_migration_bridges.azure.appconfiguration import ConfigurationClient, ConfigurationSetting
from cloud_migration_bridges.azure.keyvault import CertificateClient, KeyClient, SecretClient
from cloud_migration_bridges.secrets_kms import (
    AccessDeniedException,
    InvalidCiphertextException,
    KeyVaultError,
    PrincipalCache,
    SecretsKmsError,
    canonical_aad,
    normalize_secret_name,
)
from google.api_core import exceptions as gexc


def test_canonical_aad_and_normalization() -> None:
    aad1 = canonical_aad({"z": "2", "a": "1"})
    aad2 = canonical_aad({"a": "1", "z": "2"})
    assert aad1 == aad2 == b'{"a":"1","z":"2"}'
    assert normalize_secret_name("arn:aws:secretsmanager:us-east-1:000000000000:secret:prod/db/pass-AbCdEf") == (
        "prod/db/pass",
        "prod_--_db_--_pass",
    )


def test_principal_cache_isolation_and_invalidation() -> None:
    mock_sm = MagicMock()
    mock_sm.access_secret_version.return_value = SimpleNamespace(
        payload=SimpleNamespace(data=b"tenant-a-secret-val")
    )
    cache = PrincipalCache(boot_key=b"k" * 32)
    base = SecretsManagerClient(mock_sm, project_id="test-project", cache=cache)
    ca = base.for_audit_actor("tenant-a@corp.com", oidc_token="jwt-a")
    cb = base.for_audit_actor("tenant-b-denied@corp.com", oidc_token="jwt-b")
    assert "jwt-a" not in repr(ca)

    v1 = ca.get_secret_value(SecretId="e2e/tenant-a-secret")
    v2 = ca.get_secret_value(SecretId="e2e/tenant-a-secret")
    assert v1["SecretString"] == v2["SecretString"] == "tenant-a-secret-val"
    assert mock_sm.access_secret_version.call_count == 1  # second call served from cache

    with pytest.raises(AccessDeniedException):
        cb.get_secret_value(SecretId="e2e/tenant-a-secret")

    # Mutation invalidates cache so next read fetches fresh data
    ca.put_secret_value(SecretId="e2e/tenant-a-secret", SecretString="v2")
    ca.get_secret_value(SecretId="e2e/tenant-a-secret")
    assert mock_sm.access_secret_version.call_count == 2


def test_kms_ssm_kv_appconfig_wrappers() -> None:
    mock_kms = MagicMock()
    mock_kms.encrypt.return_value = SimpleNamespace(ciphertext=b"cipher-bytes")
    mock_kms.decrypt.return_value = SimpleNamespace(plaintext=b"plain-bytes")
    kc = KMSClient(mock_kms)
    enc = kc.encrypt(KeyId="projects/p/locations/global/keyRings/r/cryptoKeys/k", Plaintext=b"plain-bytes", EncryptionContext={"a": "1"})
    assert enc["CiphertextBlob"].startswith(b"GKMS\x01")
    dec = kc.decrypt(CiphertextBlob=enc["CiphertextBlob"], EncryptionContext={"a": "1"})
    assert dec["Plaintext"] == b"plain-bytes"

    with pytest.raises(InvalidCiphertextException):
        kc.decrypt(CiphertextBlob=b"not-gkms")

    mock_kms.decrypt.side_effect = RuntimeError("unexpected")
    with pytest.raises(RuntimeError):
        kc.decrypt(CiphertextBlob=enc["CiphertextBlob"])

    mock_sm = MagicMock()
    mock_sm.access_secret_version.return_value = SimpleNamespace(payload=SimpleNamespace(data=b"s"))
    ssm = SSMClient(mock_sm, project_id="test-project")
    ssm.put_parameter(Name="/app/pass", Value="s", Type="SecureString", Overwrite=True)
    assert ssm.get_parameter(Name="/app/pass", WithDecryption=False)["Parameter"]["Value"] != "s"

    kv = SecretClient(mock_sm, project_id="test-project")
    assert kv.set_secret("db", "s")["value"] == "s"

    mock_sm.create_secret.side_effect = gexc.PermissionDenied("denied")
    with pytest.raises(AccessDeniedException):
        SecretsManagerClient(mock_sm, project_id="test-project").create_secret(Name="x", SecretString="y")


class _FakeSecretManager:
    def __init__(self) -> None:
        self.secrets: dict[str, list[bytes]] = {}

    def create_secret(self, *, request: dict, metadata=None) -> SimpleNamespace:
        _ = metadata
        name = f"{request['parent']}/secrets/{request['secret_id']}"
        if name in self.secrets:
            raise gexc.AlreadyExists(f"{name} already exists")
        self.secrets[name] = []
        return SimpleNamespace(name=name)

    def add_secret_version(self, *, request: dict, metadata=None) -> SimpleNamespace:
        _ = metadata
        parent = request["parent"]
        if parent not in self.secrets:
            raise gexc.NotFound(f"{parent} not found")
        self.secrets[parent].append(bytes(request["payload"]["data"]))
        return SimpleNamespace(name=f"{parent}/versions/{len(self.secrets[parent])}")

    def access_secret_version(self, *, request: dict, metadata=None) -> SimpleNamespace:
        _ = metadata
        name = request["name"]
        secret_name = name.rsplit("/versions/", 1)[0]
        vers = self.secrets.get(secret_name)
        if not vers:
            raise gexc.NotFound(f"{name} not found")
        return SimpleNamespace(payload=SimpleNamespace(data=vers[-1]))

    def delete_secret(self, *, request: dict, metadata=None) -> None:
        _ = metadata
        name = request["name"]
        if name not in self.secrets:
            raise gexc.NotFound(f"{name} not found")
        del self.secrets[name]


def test_appconfig_delegates_to_secret_manager_and_clones() -> None:
    fake = _FakeSecretManager()
    spy_sm = MagicMock(wraps=fake)

    ac = ConfigurationClient(spy_sm, project_id="prod-proj")
    s = ac.set_configuration_setting(ConfigurationSetting(key="app:flag", label="prod", value="on"))
    assert spy_sm.create_secret.call_count == 1
    assert spy_sm.add_secret_version.call_count == 1
    assert spy_sm.create_secret.call_args.kwargs["request"]["parent"] == "projects/prod-proj"

    # Second independent client / actor clone reads from Secret Manager, not process-local dict
    actor_ac = ac.for_audit_actor("alice@corp.com", oidc_token="secret-tok")
    assert "secret-tok" not in repr(actor_ac)
    assert actor_ac.get_configuration_setting("app:flag", label="prod", etag=s.etag) is None
    fetched = actor_ac.get_configuration_setting("app:flag", label="prod")
    assert fetched is not None and fetched.value == "on"

    # ETag mismatch -> 412, read-only lock -> 409
    with pytest.raises(SecretsKmsError) as etag_exc:
        actor_ac.set_configuration_setting(ConfigurationSetting(key="app:flag", label="prod", value="v2"), etag="wrong")
    assert etag_exc.value.status_code == 412

    actor_ac.set_read_only(s, True)
    with pytest.raises(SecretsKmsError) as lock_exc:
        ac.set_configuration_setting(ConfigurationSetting(key="app:flag", label="prod", value="off"))
    assert lock_exc.value.status_code == 409
    assert "locked" in str(lock_exc.value)

    with pytest.raises(SecretsKmsError) as del_lock_exc:
        ac.delete_configuration_setting("app:flag", label="prod")
    assert del_lock_exc.value.status_code == 409

    # Unlock and delete via Secret Manager
    actor_ac.set_read_only(s, False)
    deleted = ac.delete_configuration_setting("app:flag", label="prod")
    assert deleted == {"key": "app:flag", "label": "prod"}
    assert spy_sm.delete_secret.call_count == 1
    with pytest.raises(SecretsKmsError) as not_found_exc:
        ac.get_configuration_setting("app:flag", label="prod")
    assert not_found_exc.value.status_code == 404


def test_certificate_and_key_clients_project_id_and_actor_clone() -> None:
    mock_sm = MagicMock()
    mock_sm.access_secret_version.return_value = SimpleNamespace(payload=SimpleNamespace(data=b"cert-der-bytes"))
    cc = CertificateClient(mock_sm, project_id="prod-proj")
    actor_cc = cc.for_audit_actor("tls-ops@corp.com", oidc_token="cert-secret-tok")
    assert isinstance(actor_cc, CertificateClient)
    assert "cert-secret-tok" not in repr(actor_cc)

    cert = actor_cc.get_certificate("api-tls")
    assert cert["cer"] == b"cert-der-bytes"
    req_name = mock_sm.access_secret_version.call_args.kwargs["request"]["name"]
    assert req_name == "projects/prod-proj/secrets/cert_--_api-tls/versions/latest"

    mock_sm.access_secret_version.side_effect = gexc.NotFound("missing")
    with pytest.raises(KeyVaultError) as kv_exc:
        actor_cc.get_certificate("missing")
    assert kv_exc.value.status_code == 404

    mock_kms = MagicMock()
    mock_kms.get_public_key.return_value = SimpleNamespace(pem="PEM-DATA")
    kc = KeyClient(mock_kms)
    actor_kc = kc.for_audit_actor("kms-ops@corp.com", oidc_token="kms-secret-tok")
    assert isinstance(actor_kc, KeyClient)
    assert "kms-secret-tok" not in repr(actor_kc)
    assert actor_kc.get_key("projects/prod-proj/locations/global/keyRings/r/cryptoKeys/k")["pem"] == "PEM-DATA"


def test_constructors_require_project_id_without_test_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("GOOGLE_CLOUD_PROJECT", raising=False)
    monkeypatch.delenv("GCP_PROJECT", raising=False)
    mock_sm = MagicMock()
    for cls in (SecretsManagerClient, SSMClient, ConfigurationClient, SecretClient, CertificateClient):
        with pytest.raises(ValueError, match="project_id is required"):
            cls(mock_sm)
