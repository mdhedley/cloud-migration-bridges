#!/usr/bin/env python3
"""Unit tests for Azure DPG management payloads in record_golden_vectors.py."""

from __future__ import annotations

import pathlib
import sys
import types
import unittest
from typing import Any
from unittest import mock

SCRIPT_DIR = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(SCRIPT_DIR))

import record_golden_vectors as rgv  # noqa: E402


class _FakePoller:
    def __init__(self, result_obj: Any) -> None:
        self._result_obj = result_obj

    def result(self) -> Any:
        return self._result_obj


class TestAzureDpgPayloads(unittest.TestCase):
    def _test_cosmos_with_account_obj(self, acct_obj: Any) -> dict[str, Any]:
        captured: dict[str, Any] = {}

        class _FakeDatabaseAccounts:
            def begin_create_or_update(self, rg: str, acct_name: str, payload: dict[str, Any]) -> _FakePoller:
                captured["rg"] = rg
                captured["acct_name"] = acct_name
                captured["payload"] = payload
                return _FakePoller(acct_obj)

            def list_keys(self, rg: str, acct_name: str) -> Any:
                return types.SimpleNamespace(primary_master_key="fake-key")

            def begin_delete(self, rg: str, acct_name: str) -> _FakePoller:
                captured["deleted"] = (rg, acct_name)
                return _FakePoller(None)

        class _FakeCosmosMgmtClient:
            def __init__(self, cred: Any, sub_id: str) -> None:
                self.database_accounts = _FakeDatabaseAccounts()

        class _FakeContainer:
            def upsert_item(self, body: dict[str, Any], raw_response_hook: Any = None) -> dict[str, Any]:
                return {"_etag": '"etag-1"'}

            def read_item(self, **kwargs: Any) -> dict[str, Any]:
                return {}

            def create_item(self, body: dict[str, Any], raw_response_hook: Any = None) -> dict[str, Any]:
                return {}

            def replace_item(self, **kwargs: Any) -> dict[str, Any]:
                return {}

            def query_items(self, **kwargs: Any) -> list[dict[str, Any]]:
                return []

        class _FakeDB:
            def create_container_if_not_exists(self, **kwargs: Any) -> _FakeContainer:
                return _FakeContainer()

        class _FakeCosmosClient:
            def __init__(self, url: str, credential: str) -> None:
                captured["endpoint"] = url

            def create_database_if_not_exists(self, name: str) -> _FakeDB:
                return _FakeDB()

        class _FakeCosmosExc:
            CosmosHttpResponseError = RuntimeError
            CosmosResourceExistsError = RuntimeError
            CosmosAccessConditionFailedError = RuntimeError

        fake_azure_core = types.ModuleType("azure.core")
        fake_azure_core.MatchConditions = types.SimpleNamespace(IfNotModified="IfNotModified")  # type: ignore[attr-defined]
        fake_azure_cosmos = types.ModuleType("azure.cosmos")
        fake_azure_cosmos.CosmosClient = _FakeCosmosClient  # type: ignore[attr-defined]
        fake_azure_cosmos.PartitionKey = lambda path: {"paths": [path]}  # type: ignore[attr-defined]
        fake_azure_cosmos.exceptions = _FakeCosmosExc  # type: ignore[attr-defined]
        fake_azure_mgmt_cosmosdb = types.ModuleType("azure.mgmt.cosmosdb")
        fake_azure_mgmt_cosmosdb.CosmosDBManagementClient = _FakeCosmosMgmtClient  # type: ignore[attr-defined]

        modules = {
            "azure.core": fake_azure_core,
            "azure.cosmos": fake_azure_cosmos,
            "azure.mgmt.cosmosdb": fake_azure_mgmt_cosmosdb,
        }
        with mock.patch.dict(sys.modules, modules):
            rgv.probe_azure_cosmos(object(), "sub-1", "rg-test", "eastus", "abcdef1234", {"probes": {}})

        return captured

    def test_probe_azure_cosmos_dpg_payload_and_nested_endpoint(self) -> None:
        nested_acct = types.SimpleNamespace(
            properties=types.SimpleNamespace(document_endpoint="https://dpg.documents.azure.com:443/")
        )
        captured = self._test_cosmos_with_account_obj(nested_acct)
        payload = captured["payload"]
        self.assertEqual(payload["location"], "eastus")
        self.assertEqual(payload["kind"], "GlobalDocumentDB")
        self.assertNotIn("database_account_offer_type", payload)
        self.assertNotIn("capabilities", payload)
        self.assertNotIn("locations", payload)
        self.assertEqual(payload["properties"]["databaseAccountOfferType"], "Standard")
        self.assertEqual(payload["properties"]["capabilities"], [{"name": "EnableServerless"}])
        self.assertEqual(payload["properties"]["locations"], [{"locationName": "eastus", "failoverPriority": 0}])
        self.assertEqual(captured["endpoint"], "https://dpg.documents.azure.com:443/")
        self.assertIn("deleted", captured)

    def test_probe_azure_cosmos_legacy_flattened_endpoint(self) -> None:
        legacy_acct = types.SimpleNamespace(document_endpoint="https://legacy.documents.azure.com:443/")
        captured = self._test_cosmos_with_account_obj(legacy_acct)
        self.assertEqual(captured["endpoint"], "https://legacy.documents.azure.com:443/")

    def test_probe_azure_keyvault_dpg_camelcase_payload(self) -> None:
        captured: dict[str, Any] = {}

        class _FakeVaults:
            def begin_create_or_update(self, rg: str, vault_name: str, payload: dict[str, Any]) -> _FakePoller:
                captured["payload"] = payload
                vault = types.SimpleNamespace(
                    properties=types.SimpleNamespace(vault_uri="https://gcpvec-kv.vault.azure.net/")
                )
                return _FakePoller(vault)

            def delete(self, rg: str, vault_name: str) -> None:
                captured["deleted"] = (rg, vault_name)

            def begin_purge_deleted(self, vault_name: str, location: str) -> _FakePoller:
                captured["purged"] = (vault_name, location)
                return _FakePoller(None)

        class _FakeKeyVaultMgmtClient:
            def __init__(self, cred: Any, sub_id: str) -> None:
                self.vaults = _FakeVaults()

        class _FakeSecretClient:
            def __init__(self, vault_url: str, credential: Any) -> None:
                pass

            def set_secret(self, *args: Any, **kwargs: Any) -> None:
                pass

            def get_secret(self, *args: Any, **kwargs: Any) -> None:
                pass

        class _FakeKeyClient:
            def __init__(self, vault_url: str, credential: Any) -> None:
                pass

            def create_rsa_key(self, *args: Any, **kwargs: Any) -> object:
                return object()

        class _FakeCryptoClient:
            def __init__(self, key: Any, credential: Any) -> None:
                pass

            def encrypt(self, *args: Any, **kwargs: Any) -> Any:
                return types.SimpleNamespace(ciphertext=b"ct")

            def decrypt(self, *args: Any, **kwargs: Any) -> None:
                pass

        fake_kv_keys = types.ModuleType("azure.keyvault.keys")
        fake_kv_keys.KeyClient = _FakeKeyClient  # type: ignore[attr-defined]
        fake_kv_crypto = types.ModuleType("azure.keyvault.keys.crypto")
        fake_kv_crypto.CryptographyClient = _FakeCryptoClient  # type: ignore[attr-defined]
        fake_kv_crypto.EncryptionAlgorithm = types.SimpleNamespace(rsa_oaep_256="RSA-OAEP-256")  # type: ignore[attr-defined]
        fake_kv_secrets = types.ModuleType("azure.keyvault.secrets")
        fake_kv_secrets.SecretClient = _FakeSecretClient  # type: ignore[attr-defined]
        fake_mgmt_kv = types.ModuleType("azure.mgmt.keyvault")
        fake_mgmt_kv.KeyVaultManagementClient = _FakeKeyVaultMgmtClient  # type: ignore[attr-defined]

        modules = {
            "azure.keyvault.keys": fake_kv_keys,
            "azure.keyvault.keys.crypto": fake_kv_crypto,
            "azure.keyvault.secrets": fake_kv_secrets,
            "azure.mgmt.keyvault": fake_mgmt_kv,
        }
        with mock.patch.dict(sys.modules, modules):
            with mock.patch.dict("os.environ", {"AZURE_TENANT_ID": "tenant-123"}):
                rgv.probe_azure_keyvault(object(), "sub-1", "rg-test", "eastus", "abcdef1234", {"probes": {}})

        props = captured["payload"]["properties"]
        self.assertEqual(props["tenantId"], "tenant-123")
        self.assertEqual(props["sku"], {"family": "A", "name": "standard"})
        self.assertTrue(props["enableRbacAuthorization"])
        self.assertTrue(props["enableSoftDelete"])
        self.assertEqual(props["softDeleteRetentionInDays"], 7)
        for bad_key in ("tenant_id", "enable_rbac_authorization", "enable_soft_delete", "soft_delete_retention_in_days"):
            self.assertNotIn(bad_key, props)
        self.assertIn("deleted", captured)
        self.assertIn("purged", captured)


if __name__ == "__main__":
    unittest.main()
