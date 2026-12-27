#!/usr/bin/env python3
"""Unit tests for M7A F31 (upstream API drift lock, 100% manifest classification,
live golden vector probes, and manifest schema extensions).
"""

from __future__ import annotations

import io
import json
import os
import pathlib
import shutil
import sys
import tempfile
import types
import unittest
from unittest import mock

REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
SCRIPTS_DIR = REPO_ROOT / "conformance" / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import check_upstream_api_drift as drift  # noqa: E402
import record_golden_vectors as recorder  # noqa: E402


class _FakeOpModel:
    def __init__(self, name: str, http_checksum: dict | None = None) -> None:
        self.name = name
        self.http_checksum = http_checksum or {}


class _FakeServiceModel:
    def __init__(
        self,
        api_version: str,
        protocol: str,
        ops: list[str],
        target_prefix: str = "",
        checksum_format: str = "",
        http_checksums: dict[str, dict] | None = None,
    ) -> None:
        self.api_version = api_version
        self.operation_names = ops
        self.metadata = {
            "protocol": protocol,
            "protocols": [protocol],
            "targetPrefix": target_prefix,
            "checksumFormat": checksum_format,
        }
        self._hc = http_checksums or {}

    def operation_model(self, op_name: str) -> _FakeOpModel:
        return _FakeOpModel(op_name, self._hc.get(op_name))


class _FakeBotocoreSession:
    def __init__(self, models: dict[str, _FakeServiceModel]) -> None:
        self._models = models

    def get_service_model(self, svc: str) -> _FakeServiceModel:
        if svc not in self._models:
            raise KeyError(f"Unknown service: {svc}")
        return self._models[svc]


def _build_fake_azure_specs_tree(root: pathlib.Path, extra_blob_op: str | None = None) -> None:
    specs = {
        "specification/storage/data-plane/BlobStorage/stable/2027-03-07/blob.json": {
            "info": {"version": "2027-03-07"},
            "parameters": {"ApiVersion": {"in": "header", "name": "x-ms-version"}},
            "x-ms-paths": {
                "/{container}/{blob}": {
                    "get": {"operationId": "Blob_Download"},
                    "put": {"operationId": "BlockBlob_Upload"},
                },
                **(
                    {"/extra": {"get": {"operationId": extra_blob_op}}}
                    if extra_blob_op
                    else {}
                ),
            },
            "definitions": {"StorageError": {}},
        },
        "specification/storage/data-plane/QueueStorage/stable/2026-04-06/queue.json": {
            "info": {"version": "2026-04-06"},
            "parameters": {"ApiVersion": {"in": "header", "name": "x-ms-version"}},
            "x-ms-paths": {"/{queue}/messages": {"post": {"operationId": "Messages_Enqueue"}}},
            "definitions": {"StorageError": {}},
        },
        "specification/cosmos-db/data-plane/Tables/stable/2019-02-02/table.json": {
            "info": {"version": "2019-02-02"},
            "parameters": {"ApiVersion": {"in": "header", "name": "x-ms-version"}},
            "paths": {"/Tables": {"post": {"operationId": "Table_Create"}}},
            "definitions": {"TablesError": {}},
        },
        "specification/servicebus/data-plane/ServiceBus/stable/2021-05/servicebus.json": {
            "info": {"version": "2021-05"},
            "paths": {"/{entityName}": {"get": {"operationId": "Entity_Get"}}},
            "definitions": {"ServiceBusManagementError": {}},
        },
        "specification/eventgrid/data-plane/EventGrid/stable/2018-01-01/EventGrid.json": {
            "info": {"version": "2018-01-01"},
            "x-ms-paths": {"/api/events": {"post": {"operationId": "PublishEventGridEvents"}}},
            "definitions": {},
        },
        "specification/eventgrid/data-plane/EventGridNamespace/stable/2024-06-01/EventGrid.json": {
            "info": {"version": "2024-06-01"},
            "paths": {"/topics/{topicName}:publish": {"post": {"operationId": "PublishCloudEvent"}}},
            "definitions": {"Azure.Core.Foundations.Error": {}},
        },
        "specification/keyvault/data-plane/Secrets/stable/7.6/secrets.json": {
            "info": {"version": "7.6"},
            "paths": {"/secrets/{secret-name}": {"get": {"operationId": "GetSecret"}}},
            "definitions": {"KeyVaultError": {}},
        },
        "specification/keyvault/data-plane/Secrets/stable/2026-04-01/secrets.json": {
            "info": {"version": "2026-04-01"},
            "paths": {"/secrets/{secret-name}": {"get": {"operationId": "GetSecret"}, "put": {"operationId": "SetSecret"}}},
            "definitions": {"KeyVaultError": {}},
        },
        "specification/keyvault/data-plane/Keys/stable/2026-04-01/keys.json": {
            "info": {"version": "2026-04-01"},
            "paths": {"/keys/{key-name}": {"get": {"operationId": "GetKey"}}},
            "definitions": {"KeyVaultError": {}},
        },
        "specification/keyvault/data-plane/Certificates/stable/2026-04-01/certificates.json": {
            "info": {"version": "2026-04-01"},
            "paths": {"/certificates/{certificate-name}": {"get": {"operationId": "GetCertificate"}}},
            "definitions": {"KeyVaultError": {}},
        },
        "specification/appconfiguration/data-plane/AppConfiguration/stable/2026-04-01/appconfiguration.json": {
            "info": {"version": "2026-04-01"},
            "paths": {"/kv/{key}": {"get": {"operationId": "GetKeyValue"}}},
            "definitions": {"Error": {}},
        },
    }
    for rel, payload in specs.items():
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps(payload), encoding="utf-8")


class TestCheckUpstreamApiDrift(unittest.TestCase):
    def test_hermetic_passes_against_repo_lock_and_manifests(self) -> None:
        rc = drift.main(
            [
                "--cloud",
                "both",
                "--baseline-file",
                str(REPO_ROOT / "conformance/vectors/upstream-spec-lock.json"),
                "--manifests-dir",
                str(REPO_ROOT / "manifests"),
                "--go-mod",
                str(REPO_ROOT / "bridges/go.mod"),
                "--emulator-compose",
                str(REPO_ROOT / "conformance/emulators/docker-compose.emulators.yml"),
            ]
        )
        self.assertEqual(rc, 0)

    def test_unclassified_upstream_op_exits_2_with_report(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            lock_copy = tmp_path / "lock.json"
            lock_data = json.loads(
                (REPO_ROOT / "conformance/vectors/upstream-spec-lock.json").read_text(encoding="utf-8")
            )
            lock_data["aws:dynamodb:2012-08-10"]["operations"].append("NewUpstreamOperation")
            lock_data["aws:dynamodb:2012-08-10"]["operationCount"] += 1
            lock_copy.write_text(json.dumps(lock_data), encoding="utf-8")
            report_path = tmp_path / "drift.md"

            rc = drift.main(
                [
                    "--cloud",
                    "aws",
                    "--baseline-file",
                    str(lock_copy),
                    "--manifests-dir",
                    str(REPO_ROOT / "manifests"),
                    "--go-mod",
                    str(REPO_ROOT / "bridges/go.mod"),
                    "--emulator-compose",
                    str(REPO_ROOT / "conformance/emulators/docker-compose.emulators.yml"),
                    "--report-out",
                    str(report_path),
                ]
            )
            self.assertEqual(rc, 2)
            report = report_path.read_text(encoding="utf-8")
            self.assertIn("NewUpstreamOperation", report)
            self.assertIn("aws:dynamodb", report)

    def test_unmapped_manifest_op_exits_2(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            man_dir = tmp_path / "manifests"
            shutil.copytree(REPO_ROOT / "manifests", man_dir)
            ddb_path = man_dir / "aws-dynamodb.manifest.json"
            ddb = json.loads(ddb_path.read_text(encoding="utf-8"))
            ddb["operations"].append(
                {
                    "operation": "BogusUnmappedOp",
                    "subService": "DynamoDB",
                    "plane": "data",
                    "status": "supported",
                    "gcpMapping": "none",
                }
            )
            ddb_path.write_text(json.dumps(ddb), encoding="utf-8")
            report_path = tmp_path / "report.md"

            rc = drift.main(
                [
                    "--cloud",
                    "aws",
                    "--baseline-file",
                    str(REPO_ROOT / "conformance/vectors/upstream-spec-lock.json"),
                    "--manifests-dir",
                    str(man_dir),
                    "--go-mod",
                    str(REPO_ROOT / "bridges/go.mod"),
                    "--emulator-compose",
                    str(REPO_ROOT / "conformance/emulators/docker-compose.emulators.yml"),
                    "--report-out",
                    str(report_path),
                ]
            )
            self.assertEqual(rc, 2)
            self.assertIn("BogusUnmappedOp", report_path.read_text(encoding="utf-8"))

    def test_unsupported_without_remediation_exits_2(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            man_dir = tmp_path / "manifests"
            shutil.copytree(REPO_ROOT / "manifests", man_dir)
            ddb_path = man_dir / "aws-dynamodb.manifest.json"
            ddb = json.loads(ddb_path.read_text(encoding="utf-8"))
            ddb["upstreamClassifications"]["aws:dynamodb"]["CreateBackup"].pop("remediation", None)
            ddb_path.write_text(json.dumps(ddb), encoding="utf-8")

            rc = drift.main(
                [
                    "--cloud",
                    "aws",
                    "--baseline-file",
                    str(REPO_ROOT / "conformance/vectors/upstream-spec-lock.json"),
                    "--manifests-dir",
                    str(man_dir),
                    "--go-mod",
                    str(REPO_ROOT / "bridges/go.mod"),
                    "--emulator-compose",
                    str(REPO_ROOT / "conformance/emulators/docker-compose.emulators.yml"),
                ]
            )
            self.assertEqual(rc, 2)

    def test_gcp_go_mod_drift_exits_2(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            go_mod = tmp_path / "go.mod"
            go_mod.write_text(
                "module example.com/test\nrequire (\n\tcloud.google.com/go/firestore v9.99.0\n)\n",
                encoding="utf-8",
            )
            rc = drift.main(
                [
                    "--cloud",
                    "both",
                    "--baseline-file",
                    str(REPO_ROOT / "conformance/vectors/upstream-spec-lock.json"),
                    "--manifests-dir",
                    str(REPO_ROOT / "manifests"),
                    "--go-mod",
                    str(go_mod),
                    "--emulator-compose",
                    str(REPO_ROOT / "conformance/emulators/docker-compose.emulators.yml"),
                ]
            )
            self.assertEqual(rc, 2)

    def test_live_upstream_mocked_botocore_and_azure_openapi(self) -> None:
        models = {}
        for svc in drift.TRACKED_AWS_SERVICES:
            if svc == "s3":
                models[svc] = _FakeServiceModel(
                    "2006-03-01",
                    "rest-xml",
                    ["GetObject", "PutObject"],
                    checksum_format="md5",
                    http_checksums={
                        "PutObject": {
                            "requestAlgorithmMember": "ChecksumAlgorithm",
                            "requestChecksumRequired": False,
                        }
                    },
                )
            elif svc == "stepfunctions":
                models[svc] = _FakeServiceModel("2016-11-23", "json", ["StartExecution"], target_prefix="AWSStepFunctions")
            else:
                models[svc] = _FakeServiceModel("2024-01-01", "json", ["OpOne"], target_prefix=f"Target_{svc}")

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            az_dir = tmp_path / "azure-specs"
            _build_fake_azure_specs_tree(az_dir)
            lock_path = tmp_path / "lock.json"
            man_dir = tmp_path / "manifests"
            man_dir.mkdir()

            # Build minimal manifest classifying every op in our synthetic lock
            fake_botocore_mod = types.ModuleType("botocore.session")
            fake_botocore_mod.get_session = lambda: _FakeBotocoreSession(models)  # type: ignore[attr-defined]
            fake_botocore_pkg = types.ModuleType("botocore")
            fake_botocore_pkg.session = fake_botocore_mod  # type: ignore[attr-defined]

            with mock.patch.dict(sys.modules, {"botocore": fake_botocore_pkg, "botocore.session": fake_botocore_mod}):
                rc_upd = drift.main(
                    [
                        "--cloud",
                        "both",
                        "--update-lock",
                        "--baseline-file",
                        str(lock_path),
                        "--azure-specs-dir",
                        str(az_dir),
                        "--go-mod",
                        str(REPO_ROOT / "bridges/go.mod"),
                        "--emulator-compose",
                        str(REPO_ROOT / "conformance/emulators/docker-compose.emulators.yml"),
                    ]
                )
                self.assertEqual(rc_upd, 0)
                written = json.loads(lock_path.read_text(encoding="utf-8"))
                self.assertEqual(written["schemaVersion"], "2.1")
                # Verify date version 2026-04-01 beat semver 7.6 for keyvault-secrets and extracted SetSecret
                self.assertIn("azure:keyvault-secrets:2026-04-01", written)
                self.assertIn("SetSecret", written["azure:keyvault-secrets:2026-04-01"]["operations"])
                # Verify x-ms-paths extracted storage-blob ops
                self.assertIn("Blob_Download", written["azure:storage-blob:2027-03-07"]["operations"])
                # Verify httpChecksumTraits & stepfunctions alias
                self.assertIn("PutObject", written["aws:s3:2006-03-01"]["httpChecksumTraits"])
                self.assertEqual(written["aws:stepfunctions:2016-11-23"]["aliases"], ["states"])

                # Build one synthetic manifest classifying all ops in `written`
                up_cls = {}
                for k, v in written.items():
                    if k.startswith(("aws:", "azure:")):
                        svc_key = drift._normalize_service_key(k)
                        up_cls[svc_key] = {op: {"status": "supported"} for op in v["operations"]}
                (man_dir / "all.manifest.json").write_text(
                    json.dumps({"bridgeId": "all", "operations": [], "upstreamClassifications": up_cls}),
                    encoding="utf-8",
                )

                # Live upstream matches lock -> 0
                rc_ok = drift.main(
                    [
                        "--cloud",
                        "both",
                        "--live-upstream",
                        "--baseline-file",
                        str(lock_path),
                        "--manifests-dir",
                        str(man_dir),
                        "--azure-specs-dir",
                        str(az_dir),
                        "--go-mod",
                        str(REPO_ROOT / "bridges/go.mod"),
                        "--emulator-compose",
                        str(REPO_ROOT / "conformance/emulators/docker-compose.emulators.yml"),
                    ]
                )
                self.assertEqual(rc_ok, 0)

                # Introduce upstream AWS + Azure drift -> exits 2 with report
                models["s3"].operation_names.append("PutObjectRetention")
                _build_fake_azure_specs_tree(az_dir, extra_blob_op="Blob_NewDriftOp")
                report_out = tmp_path / "live-drift.md"
                rc_drift = drift.main(
                    [
                        "--cloud",
                        "both",
                        "--live-upstream",
                        "--baseline-file",
                        str(lock_path),
                        "--manifests-dir",
                        str(man_dir),
                        "--azure-specs-dir",
                        str(az_dir),
                        "--go-mod",
                        str(REPO_ROOT / "bridges/go.mod"),
                        "--emulator-compose",
                        str(REPO_ROOT / "conformance/emulators/docker-compose.emulators.yml"),
                        "--report-out",
                        str(report_out),
                    ]
                )
                self.assertEqual(rc_drift, 2)
                rep = report_out.read_text(encoding="utf-8")
                self.assertIn("PutObjectRetention", rep)
                self.assertIn("Blob_NewDriftOp", rep)


class TestRecordGoldenVectors(unittest.TestCase):
    def test_normalize_headers_scrubs_volatile_and_broker_properties(self) -> None:
        hdrs = recorder.normalize_headers(
            {
                "X-Amz-Crc32": "12345",
                "X-Amz-Bucket-Arn": "arn:aws:s3:::gcp-bridge-vec-06108a5683",
                "Location": "http://gcp-bridge-vec-06108a5683.s3.amazonaws.com/",
                "X-Custom-Resource": "resource/gcp-bridge-vec-06108a5683",
                "ETag": '"abc"',
                "x-ms-continuation": "tok-123",
                "x-ms-request-charge": "12.5",
                "BrokerProperties": '{"SequenceNumber":1,"LockToken":"xyz"}',
                "Content-Type": "application/json",
            }
        )
        self.assertEqual(hdrs["x-amz-crc32"], "<CRC32_PRESENT>")
        self.assertEqual(hdrs["x-amz-bucket-arn"], "<VOLATILE>")
        self.assertEqual(hdrs["location"], "<VOLATILE>")
        self.assertEqual(hdrs["x-custom-resource"], "resource/gcp-bridge-vec-<RUN_ID>")
        self.assertEqual(hdrs["etag"], "<ETAG_PRESENT>")
        self.assertEqual(hdrs["x-ms-continuation"], "<CONTINUATION_PRESENT>")
        self.assertEqual(hdrs["x-ms-request-charge"], "<VOLATILE>")
        self.assertEqual(hdrs["brokerproperties"], "<BROKER_PROPS:LockToken,SequenceNumber>")
        self.assertEqual(hdrs["content-type"], "application/json")

    def test_ast_extract_handles_utf8_bom_python_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            bom_py = pathlib.Path(tmp) / "http_constants.py"
            bom_py.write_bytes(
                b"\xef\xbb\xbf# The MIT License (MIT)\n"
                b"TOP_CONST = 'ok'\n"
                b"class HttpHeaders:\n"
                b"    ETag = 'etag'\n"
            )
            cls_consts = drift._ast_extract_class_constants(bom_py, target_classes={"HttpHeaders"})
            self.assertEqual(cls_consts, {"HttpHeaders": {"ETag": "etag"}})
            mod_consts = drift._ast_extract_module_constants(bom_py)
            self.assertEqual(mod_consts["TOP_CONST"], "ok")

    def test_default_aws_region_is_us_east_2(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            seen_regions: list[str] = []

            def _fake_capture_aws(run_id: str, region: str, kms_key_arn: str) -> dict:
                seen_regions.append(region)
                return {"sdkVersion": "1.0.0", "probes": {"sts.GetCallerIdentity.200": {"httpStatusCode": 200}}}

            env_backup = os.environ.pop("AWS_VECTOR_REGION", None)
            try:
                with mock.patch.object(recorder, "capture_aws_vectors", side_effect=_fake_capture_aws):
                    rc = recorder.main(["--mode", "seed", "--cloud", "aws", "--vectors-dir", tmp])
                self.assertEqual(rc, 0)
                self.assertEqual(seen_regions, ["us-east-2"])
            finally:
                if env_backup is not None:
                    os.environ["AWS_VECTOR_REGION"] = env_backup

    def test_probe_aws_kinesis_cleans_up_and_skips_scp_deny(self) -> None:
        calls: list[str] = []

        class _FakeWaiter:
            def wait(self, **kwargs) -> None:
                calls.append("wait")

        class _FakeKinesis:
            def __init__(self, fail_put: bool = False, scp_deny: bool = False) -> None:
                self.meta = types.SimpleNamespace(events=types.SimpleNamespace(register=lambda *a, **kw: None))
                self._fail_put = fail_put
                self._scp_deny = scp_deny

            def create_stream(self, **kwargs) -> None:
                calls.append(f"create:{kwargs['StreamName']}")
                if self._scp_deny:
                    raise RuntimeError("explicit deny in a service control policy")

            def get_waiter(self, name: str) -> _FakeWaiter:
                return _FakeWaiter()

            def describe_stream_summary(self, **kwargs) -> dict:
                calls.append("summary")
                return {}

            def put_record(self, **kwargs) -> dict:
                if self._fail_put:
                    raise RuntimeError("boom")
                calls.append("put")
                return {"ShardId": "shardId-000000000000"}

            def get_shard_iterator(self, **kwargs) -> dict:
                calls.append("iter")
                return {"ShardIterator": "it-1"}

            def get_records(self, **kwargs) -> dict:
                calls.append("get")
                return {"Records": []}

            def delete_stream(self, **kwargs) -> None:
                calls.append(f"delete:{kwargs['StreamName']}")

        class _FakeSession:
            def __init__(self, client_obj) -> None:
                self._c = client_obj

            def client(self, name: str):
                return self._c

        # Happy path cleans up stream
        recorder.probe_aws_kinesis(_FakeSession(_FakeKinesis()), "abc123", {"probes": {}})
        self.assertIn("create:gcp-bridge-vec-abc123", calls)
        self.assertIn("delete:gcp-bridge-vec-abc123", calls)

        # SCP deny skips gracefully and still attempts finally delete
        calls.clear()
        recorder.probe_aws_kinesis(_FakeSession(_FakeKinesis(scp_deny=True)), "scp1", {"probes": {}})
        self.assertIn("delete:gcp-bridge-vec-scp1", calls)

        # Non-SCP failure raises but still cleans up in finally:
        calls.clear()
        with self.assertRaises(RuntimeError):
            recorder.probe_aws_kinesis(_FakeSession(_FakeKinesis(fail_put=True)), "err1", {"probes": {}})
        self.assertIn("delete:gcp-bridge-vec-err1", calls)

    def test_azure_probes_cleanup_and_record_headers(self) -> None:
        cleaned: list[str] = []

        # Build lightweight stubs for Azure SDK packages
        azure_pkg = types.ModuleType("azure")
        azure_core = types.ModuleType("azure.core")
        azure_core.MatchConditions = types.SimpleNamespace(IfNotModified="IfNotModified")  # type: ignore[attr-defined]
        azure_core_exc = types.ModuleType("azure.core.exceptions")

        class _NotMod(Exception):
            pass

        azure_core_exc.ResourceNotModifiedError = _NotMod  # type: ignore[attr-defined]

        # KeyVault stubs (verify purge in finally even on encrypt failure)
        kv_mgmt_mod = types.ModuleType("azure.mgmt.keyvault")
        kv_sec_mod = types.ModuleType("azure.keyvault.secrets")
        kv_key_mod = types.ModuleType("azure.keyvault.keys")
        kv_crypto_mod = types.ModuleType("azure.keyvault.keys.crypto")

        class _FakeKVMgmt:
            def __init__(self, cred, sub_id) -> None:
                self.vaults = types.SimpleNamespace(
                    begin_create_or_update=lambda rg, name, params: types.SimpleNamespace(
                        result=lambda: types.SimpleNamespace(
                            properties=types.SimpleNamespace(vault_uri=f"https://{name}.vault.azure.net")
                        )
                    ),
                    delete=lambda rg, name: cleaned.append(f"kv_delete:{name}"),
                    begin_purge_deleted=lambda name, loc: types.SimpleNamespace(
                        result=lambda: cleaned.append(f"kv_purge:{name}")
                    ),
                )

        kv_mgmt_mod.KeyVaultManagementClient = _FakeKVMgmt  # type: ignore[attr-defined]
        kv_sec_mod.SecretClient = lambda vault_url, credential: types.SimpleNamespace(  # type: ignore[attr-defined]
            set_secret=lambda k, v, raw_response_hook=None: None,
            get_secret=lambda k, raw_response_hook=None: None,
        )
        kv_key_mod.KeyClient = lambda vault_url, credential: types.SimpleNamespace(  # type: ignore[attr-defined]
            create_rsa_key=lambda name, size, raw_response_hook=None: types.SimpleNamespace(id="k1")
        )
        kv_crypto_mod.EncryptionAlgorithm = types.SimpleNamespace(rsa_oaep_256="RSA-OAEP-256")  # type: ignore[attr-defined]
        kv_crypto_mod.CryptographyClient = lambda key, credential: types.SimpleNamespace(  # type: ignore[attr-defined]
            encrypt=lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("kv_encrypt_err")),
            decrypt=lambda *a, **kw: None,
        )

        # AppConfiguration stubs
        appcfg_mgmt_mod = types.ModuleType("azure.mgmt.appconfiguration")
        appcfg_mod = types.ModuleType("azure.appconfiguration")

        class _FakeAppCfgMgmt:
            def __init__(self, cred, sub_id) -> None:
                self.configuration_stores = types.SimpleNamespace(
                    begin_create=lambda rg, name, params: types.SimpleNamespace(
                        result=lambda: types.SimpleNamespace(endpoint=f"https://{name}.azconfig.io")
                    ),
                    begin_delete=lambda rg, name: types.SimpleNamespace(
                        result=lambda: cleaned.append(f"appcfg_delete:{name}")
                    ),
                )

        appcfg_mgmt_mod.AppConfigurationManagementClient = _FakeAppCfgMgmt  # type: ignore[attr-defined]
        appcfg_mod.ConfigurationSetting = lambda **kw: types.SimpleNamespace(**kw)  # type: ignore[attr-defined]

        def _fake_appcfg_get(key, label, etag=None, match_condition=None, raw_response_hook=None):
            if etag:
                raise _NotMod("304")
            return types.SimpleNamespace(etag="e1")

        appcfg_mod.AzureAppConfigurationClient = lambda base_url, credential: types.SimpleNamespace(  # type: ignore[attr-defined]
            set_configuration_setting=lambda s, raw_response_hook=None: types.SimpleNamespace(etag="e1"),
            get_configuration_setting=_fake_appcfg_get,
        )

        # ServiceBus stubs (AMQP, WS, REST PeekLock)
        sb_mgmt_mod = types.ModuleType("azure.mgmt.servicebus")
        sb_mod = types.ModuleType("azure.servicebus")

        class _FakeSBMgmt:
            def __init__(self, cred, sub_id) -> None:
                self.namespaces = types.SimpleNamespace(
                    begin_create_or_update=lambda rg, ns, p: types.SimpleNamespace(result=lambda: None),
                    list_keys=lambda rg, ns, rule: types.SimpleNamespace(
                        primary_connection_string="Endpoint=sb://x.servicebus.windows.net/;SharedAccessKeyName=Root;SharedAccessKey=YWJj",
                        key_name="Root",
                        primary_key="YWJj",
                    ),
                    begin_delete=lambda rg, ns: types.SimpleNamespace(
                        result=lambda: cleaned.append(f"sb_delete:{ns}")
                    ),
                )
                self.queues = types.SimpleNamespace(create_or_update=lambda *a: None)

        class _FakeSBSender:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def send_messages(self, m) -> None:
                return None

        class _FakeSBReceiver:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def receive_messages(self, **kw):
                return ["msg1"]

            def complete_message(self, m) -> None:
                return None

        class _FakeSBClient:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def get_queue_sender(self, q):
                return _FakeSBSender()

            def get_queue_receiver(self, q, max_wait_time=5):
                return _FakeSBReceiver()

        sb_mgmt_mod.ServiceBusManagementClient = _FakeSBMgmt  # type: ignore[attr-defined]
        sb_mod.ServiceBusClient = types.SimpleNamespace(  # type: ignore[attr-defined]
            from_connection_string=lambda conn, transport_type=None: _FakeSBClient()
        )
        sb_mod.ServiceBusMessage = lambda body: body  # type: ignore[attr-defined]
        sb_mod.TransportType = types.SimpleNamespace(Amqp="Amqp", AmqpOverWebsocket="AmqpOverWebsocket")  # type: ignore[attr-defined]

        class _FakeHttpResp:
            def __init__(self, status: int, headers: dict[str, str]) -> None:
                self.status = status
                self.headers = headers

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        def _fake_urlopen(req, timeout=15):
            if req.full_url.endswith("/messages"):
                return _FakeHttpResp(201, {"Content-Type": "application/json"})
            if "/messages/head" in req.full_url:
                return _FakeHttpResp(
                    201,
                    {
                        "Content-Type": "application/json",
                        "BrokerProperties": '{"LockToken":"t1","SequenceNumber":1}',
                        "Location": "https://ns.servicebus.windows.net/vec-q/messages/1/t1",
                    },
                )
            return _FakeHttpResp(200, {})

        modules = {
            "azure": azure_pkg,
            "azure.core": azure_core,
            "azure.core.exceptions": azure_core_exc,
            "azure.mgmt": types.ModuleType("azure.mgmt"),
            "azure.mgmt.keyvault": kv_mgmt_mod,
            "azure.keyvault": types.ModuleType("azure.keyvault"),
            "azure.keyvault.secrets": kv_sec_mod,
            "azure.keyvault.keys": kv_key_mod,
            "azure.keyvault.keys.crypto": kv_crypto_mod,
            "azure.mgmt.appconfiguration": appcfg_mgmt_mod,
            "azure.appconfiguration": appcfg_mod,
            "azure.mgmt.servicebus": sb_mgmt_mod,
            "azure.servicebus": sb_mod,
        }
        rec: dict = {"probes": {}}
        with mock.patch.dict(sys.modules, modules):
            with self.assertRaises(RuntimeError):
                recorder.probe_azure_keyvault(object(), "sub1", "rg1", "eastus", "run12345", rec)
            self.assertIn("kv_delete:gcpvec-kv-run12345", cleaned)
            self.assertIn("kv_purge:gcpvec-kv-run12345", cleaned)

            recorder.probe_azure_appconfig(object(), "sub1", "rg1", "eastus", "run12345", rec)
            self.assertIn("appcfg_delete:gcpvec-cfg-run12345", cleaned)

            with mock.patch("urllib.request.urlopen", side_effect=_fake_urlopen):
                recorder.probe_azure_servicebus(object(), "sub1", "rg1", "eastus", "run12345", rec)
            self.assertIn("sb_delete:gcp-bridge-vec-sb-run12345", cleaned)
            self.assertIn("azure-servicebus.AMQP.5671", rec["probes"])
            self.assertIn("azure-servicebus.AMQP_WS.443", rec["probes"])
            self.assertEqual(
                rec["probes"]["azure-servicebus-rest.PEEK_LOCK.201"]["headers"]["brokerproperties"],
                "<BROKER_PROPS:LockToken,SequenceNumber>",
            )

    def test_probe_azure_cosmos_serverless_cleanup(self) -> None:
        cleaned: list[str] = []
        created_caps: list[list[dict]] = []

        azure_core = types.ModuleType("azure.core")
        azure_core.MatchConditions = types.SimpleNamespace(IfNotModified="IfNotModified")  # type: ignore[attr-defined]
        cosmos_mgmt_mod = types.ModuleType("azure.mgmt.cosmosdb")
        cosmos_mod = types.ModuleType("azure.cosmos")
        cosmos_exc_mod = types.ModuleType("azure.cosmos.exceptions")

        class _CosmosHttpErr(Exception):
            pass

        class _CosmosExistsErr(_CosmosHttpErr):
            pass

        class _CosmosCondErr(_CosmosHttpErr):
            pass

        cosmos_exc_mod.CosmosHttpResponseError = _CosmosHttpErr  # type: ignore[attr-defined]
        cosmos_exc_mod.CosmosResourceExistsError = _CosmosExistsErr  # type: ignore[attr-defined]
        cosmos_exc_mod.CosmosAccessConditionFailedError = _CosmosCondErr  # type: ignore[attr-defined]
        cosmos_mod.exceptions = cosmos_exc_mod  # type: ignore[attr-defined]
        cosmos_mod.PartitionKey = lambda path: path  # type: ignore[attr-defined]

        class _FakeCosmosMgmt:
            def __init__(self, cred, sub_id) -> None:
                def _begin_create(rg, name, params):
                    created_caps.append(params.get("properties", {}).get("capabilities", []))
                    return types.SimpleNamespace(
                        result=lambda: types.SimpleNamespace(document_endpoint=f"https://{name}.documents.azure.com:443/")
                    )

                self.database_accounts = types.SimpleNamespace(
                    begin_create_or_update=_begin_create,
                    list_keys=lambda rg, name: types.SimpleNamespace(primary_master_key="bWFzdGVy"),
                    begin_delete=lambda rg, name: types.SimpleNamespace(
                        result=lambda: cleaned.append(f"cosmos_delete:{name}")
                    ),
                )

        def _fake_read_item(item, partition_key, if_none_match=None, raw_response_hook=None):
            if if_none_match:
                raise _CosmosHttpErr("304")
            return {"id": item, "_etag": '"e1"'}

        def _fake_create_item(body, raw_response_hook=None):
            raise _CosmosExistsErr("409")

        def _fake_replace_item(item, body, etag=None, match_condition=None, raw_response_hook=None):
            raise _CosmosCondErr("412")

        class _FakeCosmosClient:
            def __init__(self, ep, credential=None) -> None:
                pass

            def create_database_if_not_exists(self, db_id):
                container = types.SimpleNamespace(
                    upsert_item=lambda body, raw_response_hook=None: {"id": body["id"], "_etag": '"e1"'},
                    read_item=_fake_read_item,
                    create_item=_fake_create_item,
                    replace_item=_fake_replace_item,
                    query_items=lambda **kw: [{"id": "item1"}],
                )
                return types.SimpleNamespace(create_container_if_not_exists=lambda **kw: container)

        cosmos_mgmt_mod.CosmosDBManagementClient = _FakeCosmosMgmt  # type: ignore[attr-defined]
        cosmos_mod.CosmosClient = _FakeCosmosClient  # type: ignore[attr-defined]

        modules = {
            "azure": types.ModuleType("azure"),
            "azure.core": azure_core,
            "azure.mgmt": types.ModuleType("azure.mgmt"),
            "azure.mgmt.cosmosdb": cosmos_mgmt_mod,
            "azure.cosmos": cosmos_mod,
            "azure.cosmos.exceptions": cosmos_exc_mod,
        }
        rec: dict = {"probes": {}}
        with mock.patch.dict(sys.modules, modules):
            recorder.probe_azure_cosmos(object(), "sub1", "rg1", "eastus", "run12345", rec)
        self.assertEqual(created_caps, [[{"name": "EnableServerless"}]])
        self.assertIn("cosmos_delete:gcp-bridge-vec-run12345", cleaned)

    def test_capture_azure_vectors_end_to_end_and_cleanup(self) -> None:
        cleaned: list[str] = []

        def _fire_hook(hook, method: str, status: int, extra_headers: dict[str, str] | None = None) -> None:
            if hook is None:
                return
            hdrs = {"x-ms-version": "2024-11-04", "x-ms-request-id": "req-123"}
            if extra_headers:
                hdrs.update(extra_headers)
            resp = types.SimpleNamespace(
                http_request=types.SimpleNamespace(method=method),
                http_response=types.SimpleNamespace(status_code=status, headers=hdrs),
            )
            hook(resp)

        azure_pkg = types.ModuleType("azure")
        azure_core = types.ModuleType("azure.core")
        azure_core.MatchConditions = types.SimpleNamespace(IfNotModified="IfNotModified")  # type: ignore[attr-defined]
        azure_core_creds = types.ModuleType("azure.core.credentials")
        azure_core_creds.AzureNamedKeyCredential = lambda acct, key: ("cred", acct, key)  # type: ignore[attr-defined]
        azure_core_exc = types.ModuleType("azure.core.exceptions")

        class _NotMod(Exception):
            pass

        azure_core_exc.ResourceNotModifiedError = _NotMod  # type: ignore[attr-defined]

        azure_identity = types.ModuleType("azure.identity")
        azure_identity.DefaultAzureCredential = lambda: object()  # type: ignore[attr-defined]

        # Storage management + Blob / Queue / Table stubs
        storage_mgmt_mod = types.ModuleType("azure.mgmt.storage")
        fail_blob_upload = {"enabled": False}

        class _FakeStorageMgmt:
            def __init__(self, cred, sub_id) -> None:
                self.storage_accounts = types.SimpleNamespace(
                    begin_create=lambda rg, name, params: types.SimpleNamespace(
                        result=lambda: types.SimpleNamespace(name=name)
                    ),
                    list_keys=lambda rg, name: types.SimpleNamespace(
                        as_dict=lambda: {"keys": [{"value": "ZmFrZWtleQ=="}]}
                    ),
                    delete=lambda rg, name: cleaned.append(f"storage_delete:{name}"),
                )

        storage_mgmt_mod.StorageManagementClient = _FakeStorageMgmt  # type: ignore[attr-defined]

        blob_mod = types.ModuleType("azure.storage.blob")

        class _FakeBlobClient:
            def upload_blob(self, data, overwrite=True, raw_response_hook=None):
                if fail_blob_upload["enabled"]:
                    raise RuntimeError("blob_upload_err")
                _fire_hook(raw_response_hook, "PUT", 201, {"ETag": '"b1"'})

            def download_blob(self, raw_response_hook=None):
                _fire_hook(raw_response_hook, "GET", 200, {"Content-Type": "application/octet-stream"})
                return types.SimpleNamespace(readall=lambda: b"hello-gcp-bridge")

        class _FakeContainerClient:
            def get_blob_client(self, name):
                return _FakeBlobClient()

        class _FakeBlobServiceClient:
            def __init__(self, account_url, credential, raw_response_hook=None) -> None:
                pass

            def create_container(self, name, raw_response_hook=None):
                _fire_hook(raw_response_hook, "PUT", 201)
                return _FakeContainerClient()

        blob_mod.BlobServiceClient = _FakeBlobServiceClient  # type: ignore[attr-defined]

        queue_mod = types.ModuleType("azure.storage.queue")

        class _FakeQueueClient:
            def send_message(self, body, raw_response_hook=None):
                _fire_hook(raw_response_hook, "POST", 201)
                return types.SimpleNamespace(id="m1", pop_receipt="pr1")

            def delete_message(self, msg_id, pop_receipt, raw_response_hook=None):
                _fire_hook(raw_response_hook, "DELETE", 204)

        class _FakeQueueServiceClient:
            def __init__(self, account_url, credential) -> None:
                pass

            def create_queue(self, name, raw_response_hook=None):
                _fire_hook(raw_response_hook, "PUT", 201)
                return _FakeQueueClient()

        queue_mod.QueueServiceClient = _FakeQueueServiceClient  # type: ignore[attr-defined]

        table_mod = types.ModuleType("azure.data.tables")

        class _FakeTableClient:
            def upsert_entity(self, entity, raw_response_hook=None):
                _fire_hook(raw_response_hook, "PUT", 204)

            def get_entity(self, pk, rk, raw_response_hook=None):
                _fire_hook(raw_response_hook, "GET", 200, {"ETag": '"t1"'})
                return {"PartitionKey": pk, "RowKey": rk}

        class _FakeTableServiceClient:
            def __init__(self, endpoint, credential) -> None:
                pass

            def create_table(self, name, raw_response_hook=None):
                _fire_hook(raw_response_hook, "POST", 201)
                return _FakeTableClient()

        table_mod.TableServiceClient = _FakeTableServiceClient  # type: ignore[attr-defined]

        # Cosmos stubs
        cosmos_mgmt_mod = types.ModuleType("azure.mgmt.cosmosdb")
        cosmos_mod = types.ModuleType("azure.cosmos")
        cosmos_exc_mod = types.ModuleType("azure.cosmos.exceptions")

        class _CosmosHttpErr(Exception):
            pass

        class _CosmosExistsErr(_CosmosHttpErr):
            pass

        class _CosmosCondErr(_CosmosHttpErr):
            pass

        cosmos_exc_mod.CosmosHttpResponseError = _CosmosHttpErr  # type: ignore[attr-defined]
        cosmos_exc_mod.CosmosResourceExistsError = _CosmosExistsErr  # type: ignore[attr-defined]
        cosmos_exc_mod.CosmosAccessConditionFailedError = _CosmosCondErr  # type: ignore[attr-defined]
        cosmos_mod.exceptions = cosmos_exc_mod  # type: ignore[attr-defined]
        cosmos_mod.PartitionKey = lambda path: path  # type: ignore[attr-defined]

        class _FakeCosmosMgmt:
            def __init__(self, cred, sub_id) -> None:
                self.database_accounts = types.SimpleNamespace(
                    begin_create_or_update=lambda rg, name, params: types.SimpleNamespace(
                        result=lambda: types.SimpleNamespace(document_endpoint=f"https://{name}.documents.azure.com:443/")
                    ),
                    list_keys=lambda rg, name: types.SimpleNamespace(primary_master_key="bWFzdGVy"),
                    begin_delete=lambda rg, name: types.SimpleNamespace(
                        result=lambda: cleaned.append(f"cosmos_delete:{name}")
                    ),
                )

        def _fake_cosmos_read(item, partition_key, if_none_match=None, raw_response_hook=None):
            if if_none_match:
                _fire_hook(raw_response_hook, "GET", 304)
                raise _CosmosHttpErr("304")
            _fire_hook(raw_response_hook, "GET", 200)
            return {"id": item, "_etag": '"e1"'}

        def _fake_cosmos_create(body, raw_response_hook=None):
            _fire_hook(raw_response_hook, "POST", 409)
            raise _CosmosExistsErr("409")

        def _fake_cosmos_replace(item, body, etag=None, match_condition=None, raw_response_hook=None):
            _fire_hook(raw_response_hook, "PUT", 412)
            raise _CosmosCondErr("412")

        class _FakeCosmosClient:
            def __init__(self, ep, credential=None) -> None:
                pass

            def create_database_if_not_exists(self, db_id):
                container = types.SimpleNamespace(
                    upsert_item=lambda body, raw_response_hook=None: (
                        _fire_hook(raw_response_hook, "POST", 201),
                        {"id": body["id"], "_etag": '"e1"'},
                    )[1],
                    read_item=_fake_cosmos_read,
                    create_item=_fake_cosmos_create,
                    replace_item=_fake_cosmos_replace,
                    query_items=lambda raw_response_hook=None, **kw: (
                        _fire_hook(raw_response_hook, "POST", 200),
                        [{"id": "item1"}],
                    )[1],
                )
                return types.SimpleNamespace(create_container_if_not_exists=lambda **kw: container)

        cosmos_mgmt_mod.CosmosDBManagementClient = _FakeCosmosMgmt  # type: ignore[attr-defined]
        cosmos_mod.CosmosClient = _FakeCosmosClient  # type: ignore[attr-defined]

        # Service Bus stubs
        sb_mgmt_mod = types.ModuleType("azure.mgmt.servicebus")
        sb_mod = types.ModuleType("azure.servicebus")

        class _FakeSBMgmt:
            def __init__(self, cred, sub_id) -> None:
                self.namespaces = types.SimpleNamespace(
                    begin_create_or_update=lambda rg, ns, p: types.SimpleNamespace(result=lambda: None),
                    list_keys=lambda rg, ns, rule: types.SimpleNamespace(
                        primary_connection_string="Endpoint=sb://x.servicebus.windows.net/;SharedAccessKeyName=Root;SharedAccessKey=YWJj",
                        key_name="Root",
                        primary_key="YWJj",
                    ),
                    begin_delete=lambda rg, ns: types.SimpleNamespace(
                        result=lambda: cleaned.append(f"sb_delete:{ns}")
                    ),
                )
                self.queues = types.SimpleNamespace(create_or_update=lambda *a: None)

        class _FakeSBContext:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def send_messages(self, m) -> None:
                return None

            def receive_messages(self, **kw):
                return ["msg1"]

            def complete_message(self, m) -> None:
                return None

            def get_queue_sender(self, q):
                return self

            def get_queue_receiver(self, q, max_wait_time=5):
                return self

        sb_mgmt_mod.ServiceBusManagementClient = _FakeSBMgmt  # type: ignore[attr-defined]
        sb_mod.ServiceBusClient = types.SimpleNamespace(  # type: ignore[attr-defined]
            from_connection_string=lambda conn, transport_type=None: _FakeSBContext()
        )
        sb_mod.ServiceBusMessage = lambda body: body  # type: ignore[attr-defined]
        sb_mod.TransportType = types.SimpleNamespace(Amqp="Amqp", AmqpOverWebsocket="AmqpOverWebsocket")  # type: ignore[attr-defined]

        # Key Vault stubs
        kv_mgmt_mod = types.ModuleType("azure.mgmt.keyvault")
        kv_sec_mod = types.ModuleType("azure.keyvault.secrets")
        kv_key_mod = types.ModuleType("azure.keyvault.keys")
        kv_crypto_mod = types.ModuleType("azure.keyvault.keys.crypto")

        class _FakeKVMgmt:
            def __init__(self, cred, sub_id) -> None:
                self.vaults = types.SimpleNamespace(
                    begin_create_or_update=lambda rg, name, params: types.SimpleNamespace(
                        result=lambda: types.SimpleNamespace(
                            properties=types.SimpleNamespace(vault_uri=f"https://{name}.vault.azure.net")
                        )
                    ),
                    delete=lambda rg, name: cleaned.append(f"kv_delete:{name}"),
                    begin_purge_deleted=lambda name, loc: types.SimpleNamespace(
                        result=lambda: cleaned.append(f"kv_purge:{name}")
                    ),
                )

        kv_mgmt_mod.KeyVaultManagementClient = _FakeKVMgmt  # type: ignore[attr-defined]
        kv_sec_mod.SecretClient = lambda vault_url, credential: types.SimpleNamespace(  # type: ignore[attr-defined]
            set_secret=lambda k, v, raw_response_hook=None: _fire_hook(raw_response_hook, "PUT", 200),
            get_secret=lambda k, raw_response_hook=None: _fire_hook(raw_response_hook, "GET", 200),
        )
        kv_key_mod.KeyClient = lambda vault_url, credential: types.SimpleNamespace(  # type: ignore[attr-defined]
            create_rsa_key=lambda name, size, raw_response_hook=None: (
                _fire_hook(raw_response_hook, "POST", 200),
                types.SimpleNamespace(id="k1"),
            )[1]
        )
        kv_crypto_mod.EncryptionAlgorithm = types.SimpleNamespace(rsa_oaep_256="RSA-OAEP-256")  # type: ignore[attr-defined]
        kv_crypto_mod.CryptographyClient = lambda key, credential: types.SimpleNamespace(  # type: ignore[attr-defined]
            encrypt=lambda alg, pt, raw_response_hook=None: (
                _fire_hook(raw_response_hook, "POST", 200),
                types.SimpleNamespace(ciphertext=b"ct"),
            )[1],
            decrypt=lambda alg, ct, raw_response_hook=None: _fire_hook(raw_response_hook, "POST", 200),
        )

        # App Configuration stubs
        appcfg_mgmt_mod = types.ModuleType("azure.mgmt.appconfiguration")
        appcfg_mod = types.ModuleType("azure.appconfiguration")

        class _FakeAppCfgMgmt:
            def __init__(self, cred, sub_id) -> None:
                self.configuration_stores = types.SimpleNamespace(
                    begin_create=lambda rg, name, params: types.SimpleNamespace(
                        result=lambda: types.SimpleNamespace(endpoint=f"https://{name}.azconfig.io")
                    ),
                    begin_delete=lambda rg, name: types.SimpleNamespace(
                        result=lambda: cleaned.append(f"appcfg_delete:{name}")
                    ),
                )

        def _fake_appcfg_get(key, label, etag=None, match_condition=None, raw_response_hook=None):
            if etag:
                _fire_hook(raw_response_hook, "GET", 304)
                raise _NotMod("304")
            _fire_hook(raw_response_hook, "GET", 200)
            return types.SimpleNamespace(etag="e1")

        appcfg_mgmt_mod.AppConfigurationManagementClient = _FakeAppCfgMgmt  # type: ignore[attr-defined]
        appcfg_mod.ConfigurationSetting = lambda **kw: types.SimpleNamespace(**kw)  # type: ignore[attr-defined]
        appcfg_mod.AzureAppConfigurationClient = lambda base_url, credential: types.SimpleNamespace(  # type: ignore[attr-defined]
            set_configuration_setting=lambda s, raw_response_hook=None: (
                _fire_hook(raw_response_hook, "PUT", 200),
                types.SimpleNamespace(etag="e1"),
            )[1],
            get_configuration_setting=_fake_appcfg_get,
        )

        class _FakeHttpResp:
            def __init__(self, status: int, headers: dict[str, str]) -> None:
                self.status = status
                self.headers = headers

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

        def _fake_urlopen(req, timeout=15):
            if req.full_url.endswith("/messages"):
                return _FakeHttpResp(201, {"Content-Type": "application/json"})
            if "/messages/head" in req.full_url:
                return _FakeHttpResp(
                    201,
                    {
                        "Content-Type": "application/json",
                        "BrokerProperties": '{"LockToken":"t1","SequenceNumber":1}',
                        "Location": "https://ns.servicebus.windows.net/vec-q/messages/1/t1",
                    },
                )
            return _FakeHttpResp(200, {})

        modules = {
            "azure": azure_pkg,
            "azure.core": azure_core,
            "azure.core.credentials": azure_core_creds,
            "azure.core.exceptions": azure_core_exc,
            "azure.identity": azure_identity,
            "azure.mgmt": types.ModuleType("azure.mgmt"),
            "azure.mgmt.storage": storage_mgmt_mod,
            "azure.storage": types.ModuleType("azure.storage"),
            "azure.storage.blob": blob_mod,
            "azure.storage.queue": queue_mod,
            "azure.data": types.ModuleType("azure.data"),
            "azure.data.tables": table_mod,
            "azure.mgmt.cosmosdb": cosmos_mgmt_mod,
            "azure.cosmos": cosmos_mod,
            "azure.cosmos.exceptions": cosmos_exc_mod,
            "azure.mgmt.servicebus": sb_mgmt_mod,
            "azure.servicebus": sb_mod,
            "azure.mgmt.keyvault": kv_mgmt_mod,
            "azure.keyvault": types.ModuleType("azure.keyvault"),
            "azure.keyvault.secrets": kv_sec_mod,
            "azure.keyvault.keys": kv_key_mod,
            "azure.keyvault.keys.crypto": kv_crypto_mod,
            "azure.mgmt.appconfiguration": appcfg_mgmt_mod,
            "azure.appconfiguration": appcfg_mod,
        }

        with mock.patch.dict(sys.modules, modules):
            with mock.patch("urllib.request.urlopen", side_effect=_fake_urlopen):
                rec = recorder.capture_azure_vectors("AbCd12345678", "rg-vec", "eastus", "sub-123")

        probes = rec["probes"]
        for expected_prefix in (
            "azure-blob.PUT.201.2024-11-04",
            "azure-blob.GET.200.2024-11-04",
            "azure-queue.PUT.201.2024-11-04",
            "azure-queue.POST.201.2024-11-04",
            "azure-queue.DELETE.204.2024-11-04",
            "azure-table.POST.201.2024-11-04",
            "azure-table.PUT.204.2024-11-04",
            "azure-table.GET.200.2024-11-04",
            "azure-cosmos.POST.201.2024-11-04",
            "azure-cosmos.GET.304.2024-11-04",
            "azure-cosmos.POST.409.2024-11-04",
            "azure-cosmos.PUT.412.2024-11-04",
            "azure-servicebus.AMQP.5671",
            "azure-servicebus.AMQP_WS.443",
            "azure-servicebus-rest.POST.201",
            "azure-servicebus-rest.PEEK_LOCK.201",
            "azure-keyvault.PUT.200.2024-11-04",
            "azure-keyvault.POST.200.2024-11-04",
            "azure-appconfig.PUT.200.2024-11-04",
            "azure-appconfig.GET.304.2024-11-04",
        ):
            self.assertIn(expected_prefix, probes)

        self.assertEqual(
            cleaned,
            [
                "storage_delete:gcpvecabcd123456",
                "cosmos_delete:gcp-bridge-vec-abcd123456",
                "sb_delete:gcp-bridge-vec-sb-abcd1234",
                "kv_delete:gcpvec-kv-abcd1234",
                "kv_purge:gcpvec-kv-abcd1234",
                "appcfg_delete:gcpvec-cfg-abcd1234",
            ],
        )

        # Verify storage account cleanup still executes in finally: when blob upload fails
        cleaned.clear()
        fail_blob_upload["enabled"] = True
        with mock.patch.dict(sys.modules, modules):
            with self.assertRaises(RuntimeError):
                recorder.capture_azure_vectors("FailRun99999", "rg-vec", "eastus", "sub-123")
        self.assertEqual(cleaned, ["storage_delete:gcpvecfailrun999"])

    def test_capture_aws_vectors_end_to_end_and_scp_safety(self) -> None:
        calls: list[str] = []

        class _ConditionalCheckFailed(Exception):
            pass

        class _FakeEvents:
            def __init__(self) -> None:
                self._cb = None

            def register(self, event_name: str, cb) -> None:
                self._cb = cb

            def emit(self, op_name: str, status: int = 200, err: dict | None = None, payload: dict | None = None) -> None:
                if self._cb is None:
                    return
                parsed: dict = {
                    "ResponseMetadata": {
                        "HTTPStatusCode": status,
                        "HTTPHeaders": {"x-amzn-requestid": "req-1", "content-type": "application/json"},
                    }
                }
                if err:
                    parsed["Error"] = err
                if payload:
                    parsed.update(payload)
                self._cb(
                    parsed,
                    {"operation_model": types.SimpleNamespace(name=op_name)},
                )

        class _BaseFakeAWSClient:
            def __init__(self) -> None:
                self.meta = types.SimpleNamespace(events=_FakeEvents())

        class _FakeSTS(_BaseFakeAWSClient):
            def get_caller_identity(self):
                self.meta.events.emit("GetCallerIdentity", payload={"Account": "123456789012"})
                return {"Account": "123456789012"}

        class _FakeDDB(_BaseFakeAWSClient):
            def __init__(self, scp_deny: bool = False) -> None:
                super().__init__()
                self.exceptions = types.SimpleNamespace(ConditionalCheckFailedException=_ConditionalCheckFailed)
                self._scp_deny = scp_deny

            def create_table(self, **kw):
                calls.append(f"ddb_create:{kw['TableName']}")
                if self._scp_deny:
                    raise RuntimeError("User is not authorized because of an explicit deny in a service control policy")
                self.meta.events.emit("CreateTable")

            def get_waiter(self, name: str):
                return types.SimpleNamespace(wait=lambda **kw: None)

            def put_item(self, **kw):
                if "ConditionExpression" in kw:
                    self.meta.events.emit("PutItem", status=400, err={"Code": "ConditionalCheckFailedException", "Type": "Sender"})
                    raise _ConditionalCheckFailed("cond")
                self.meta.events.emit("PutItem")

            def get_item(self, **kw):
                self.meta.events.emit("GetItem", payload={"Item": {"pk": {"S": "v1"}}})
                return {"Item": {"pk": {"S": "v1"}}}

            def delete_table(self, **kw):
                calls.append(f"ddb_delete:{kw['TableName']}")

        class _FakeSQS(_BaseFakeAWSClient):
            def create_queue(self, **kw):
                self.meta.events.emit("CreateQueue", payload={"QueueUrl": "https://sqs/q"})
                return {"QueueUrl": "https://sqs/q"}

            def send_message(self, **kw):
                self.meta.events.emit("SendMessage", payload={"MessageId": "m1"})

            def receive_message(self, **kw):
                self.meta.events.emit("ReceiveMessage", payload={"Messages": [{"ReceiptHandle": "rh1"}]})
                return {"Messages": [{"ReceiptHandle": "rh1"}]}

            def delete_message(self, **kw):
                self.meta.events.emit("DeleteMessage")

            def delete_queue(self, **kw):
                calls.append(f"sqs_delete:{kw['QueueUrl']}")

        class _FakeSNS(_BaseFakeAWSClient):
            def create_topic(self, **kw):
                self.meta.events.emit("CreateTopic", payload={"TopicArn": "arn:aws:sns:us-east-2:1:t"})
                return {"TopicArn": "arn:aws:sns:us-east-2:1:t"}

            def publish(self, **kw):
                self.meta.events.emit("Publish", payload={"MessageId": "p1"})

            def delete_topic(self, **kw):
                calls.append(f"sns_delete:{kw['TopicArn']}")

        class _FakeS3(_BaseFakeAWSClient):
            def __init__(self, fail_get: bool = False) -> None:
                super().__init__()
                self._fail_get = fail_get

            def create_bucket(self, **kw):
                calls.append(f"s3_create:{kw['Bucket']}:loc={kw.get('CreateBucketConfiguration')}")
                self.meta.events.emit("CreateBucket")

            def put_object(self, **kw):
                self.meta.events.emit("PutObject")

            def get_object(self, **kw):
                if self._fail_get:
                    raise RuntimeError("s3_get_err")
                self.meta.events.emit("GetObject")
                return {"Body": io.BytesIO(b"hello-s3-bridge")}

            def delete_object(self, **kw):
                calls.append(f"s3_delete_obj:{kw['Bucket']}/{kw['Key']}")
                self.meta.events.emit("DeleteObject")

            def delete_bucket(self, **kw):
                calls.append(f"s3_delete_bucket:{kw['Bucket']}")

        class _FakeEventBridge(_BaseFakeAWSClient):
            def create_event_bus(self, **kw):
                self.meta.events.emit("CreateEventBus")

            def put_events(self, **kw):
                self.meta.events.emit("PutEvents")

            def delete_event_bus(self, **kw):
                calls.append(f"events_delete:{kw['Name']}")

        class _FakeKinesis(_BaseFakeAWSClient):
            def create_stream(self, **kw):
                self.meta.events.emit("CreateStream")

            def get_waiter(self, name: str):
                return types.SimpleNamespace(wait=lambda **kw: None)

            def describe_stream_summary(self, **kw):
                self.meta.events.emit("DescribeStreamSummary")
                return {}

            def put_record(self, **kw):
                self.meta.events.emit("PutRecord", payload={"ShardId": "shardId-0"})
                return {"ShardId": "shardId-0"}

            def get_shard_iterator(self, **kw):
                self.meta.events.emit("GetShardIterator", payload={"ShardIterator": "it-1"})
                return {"ShardIterator": "it-1"}

            def get_records(self, **kw):
                self.meta.events.emit("GetRecords", payload={"Records": []})
                return {"Records": []}

            def delete_stream(self, **kw):
                calls.append(f"kinesis_delete:{kw['StreamName']}")

        class _FakeSSM(_BaseFakeAWSClient):
            def put_parameter(self, **kw):
                self.meta.events.emit("PutParameter")

            def get_parameter(self, **kw):
                self.meta.events.emit("GetParameter")

            def delete_parameter(self, **kw):
                calls.append(f"ssm_delete:{kw['Name']}")

        class _FakeSM(_BaseFakeAWSClient):
            def create_secret(self, **kw):
                self.meta.events.emit("CreateSecret")

            def get_secret_value(self, **kw):
                self.meta.events.emit("GetSecretValue")

            def delete_secret(self, **kw):
                calls.append(f"sm_delete:{kw['SecretId']}")

        class _FakeKMS(_BaseFakeAWSClient):
            def __init__(self, scp_deny: bool = False) -> None:
                super().__init__()
                self._scp_deny = scp_deny

            def encrypt(self, **kw):
                if self._scp_deny:
                    raise RuntimeError("explicit deny in a service control policy")
                self.meta.events.emit("Encrypt", payload={"CiphertextBlob": b"ct"})
                return {"CiphertextBlob": b"ct"}

            def decrypt(self, **kw):
                self.meta.events.emit("Decrypt", payload={"Plaintext": b"vector-probe"})

        def _make_boto3_mod(ddb_scp: bool = False, s3_fail_get: bool = False, kms_scp: bool = False):
            clients = {
                "sts": _FakeSTS(),
                "dynamodb": _FakeDDB(scp_deny=ddb_scp),
                "sqs": _FakeSQS(),
                "sns": _FakeSNS(),
                "s3": _FakeS3(fail_get=s3_fail_get),
                "events": _FakeEventBridge(),
                "kinesis": _FakeKinesis(),
                "ssm": _FakeSSM(),
                "secretsmanager": _FakeSM(),
                "kms": _FakeKMS(scp_deny=kms_scp),
            }

            class _FakeSession:
                def __init__(self, region_name: str = "us-east-2") -> None:
                    self.region_name = region_name

                def client(self, svc: str):
                    return clients[svc]

            mod = types.ModuleType("boto3")
            mod.__version__ = "1.37.0"  # type: ignore[attr-defined]
            mod.Session = _FakeSession  # type: ignore[attr-defined]
            return mod

        # 1. Happy path across all 10 AWS services
        with mock.patch.dict(sys.modules, {"boto3": _make_boto3_mod()}):
            rec = recorder.capture_aws_vectors("run99", "us-east-2", "arn:aws:kms:us-east-2:1:key/k1")

        self.assertEqual(rec["sdkVersion"], "1.37.0")
        for expected_probe in (
            "sts.GetCallerIdentity.200",
            "dynamodb.PutItem.400",
            "sqs.SendMessage.200",
            "sns.Publish.200",
            "s3.GetObject.200",
            "events.PutEvents.200",
            "kinesis.GetRecords.200",
            "ssm.GetParameter.200",
            "secretsmanager.GetSecretValue.200",
            "kms.Decrypt.200",
        ):
            self.assertIn(expected_probe, rec["probes"])

        self.assertIn("s3_create:gcp-bridge-vec-run99:loc={'LocationConstraint': 'us-east-2'}", calls)
        self.assertIn("ddb_delete:gcp-bridge-vec-run99", calls)
        self.assertIn("sqs_delete:https://sqs/q", calls)
        self.assertIn("sns_delete:arn:aws:sns:us-east-2:1:t", calls)
        self.assertIn("s3_delete_obj:gcp-bridge-vec-run99/probe.txt", calls)
        self.assertIn("s3_delete_bucket:gcp-bridge-vec-run99", calls)
        self.assertIn("events_delete:gcp-bridge-vec-run99", calls)
        self.assertIn("kinesis_delete:gcp-bridge-vec-run99", calls)
        self.assertIn("ssm_delete:/gcp-bridge-vec/run99/cfg", calls)
        self.assertIn("sm_delete:gcp-bridge-vec-run99", calls)

        # 2. SCP deny on DynamoDB & KMS skips gracefully while cleaning up
        calls.clear()
        with mock.patch.dict(sys.modules, {"boto3": _make_boto3_mod(ddb_scp=True, kms_scp=True)}):
            rec_scp = recorder.capture_aws_vectors("scp99", "us-east-1", "arn:aws:kms:us-east-1:1:key/k1")
        self.assertIn("ddb_delete:gcp-bridge-vec-scp99", calls)
        self.assertIn("s3_create:gcp-bridge-vec-scp99:loc=None", calls)
        self.assertNotIn("kms.Decrypt.200", rec_scp["probes"])

        # 3. Non-SCP S3 failure still deletes probe.txt object before deleting bucket in finally:
        calls.clear()
        with mock.patch.dict(sys.modules, {"boto3": _make_boto3_mod(s3_fail_get=True)}):
            with self.assertRaises(RuntimeError):
                recorder.capture_aws_vectors("s3err", "us-east-2", "")
        self.assertIn("s3_delete_obj:gcp-bridge-vec-s3err/probe.txt", calls)
        self.assertIn("s3_delete_bucket:gcp-bridge-vec-s3err", calls)
        self.assertLess(
            calls.index("s3_delete_obj:gcp-bridge-vec-s3err/probe.txt"),
            calls.index("s3_delete_bucket:gcp-bridge-vec-s3err"),
        )


class TestManifestSchemaV2(unittest.TestCase):
    def test_schema_supports_ddl_guarded_lifecycle_and_category0_target(self) -> None:
        from jsonschema import Draft202012Validator  # type: ignore

        schema = json.loads((REPO_ROOT / "manifests/schema.json").read_text(encoding="utf-8"))
        Draft202012Validator.check_schema(schema)
        validator = Draft202012Validator(schema)

        sample = json.loads((REPO_ROOT / "manifests/aws-dynamodb.manifest.json").read_text(encoding="utf-8"))
        sample["lifecycleStatus"] = "maintenance_category0_available"
        sample["category0Target"] = {
            "targetService": "Cloud Firestore Enterprise (MongoDB Wire Compatibility)",
            "minSdkVersion": "v2.0.0",
            "guidePath": "docs/playbooks/stage1-to-stage3-evolution.md",
        }
        for op in sample["operations"]:
            if op["status"] == "dev_only":
                op["status"] = "ddl_guarded"
        validator.validate(sample)

        # String variant of category0Target must also validate
        sample["category0Target"] = "Cloud Firestore Native SDK (docs/playbooks/stage1-to-stage3-evolution.md)"
        validator.validate(sample)


if __name__ == "__main__":
    unittest.main()
