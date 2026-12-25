#!/usr/bin/env python3
"""Hermetic Python 3.12 stdlib-only tests for F45c 3-tier drift engine."""

from __future__ import annotations

import hashlib
import json
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

REPO_ROOT = pathlib.Path(__file__).resolve().parents[3]
SCRIPTS_DIR = REPO_ROOT / "conformance" / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import check_upstream_api_drift as drift  # noqa: E402


def _make_minimal_lock() -> dict:
    lock: dict = {
        "schemaVersion": drift.LOCK_SCHEMA_VERSION,
        "gcp": {
            "goModPath": "bridges/go.mod",
            "emulatorComposePath": "conformance/emulators/docker-compose.emulators.yml",
            "goModules": {"cloud.google.com/go": "v0.123.0"},
            "emulatorImages": {"firestore": "gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators"},
        },
        "typeSpecs": {
            "BlobStorage": {
                "spdx": "MIT",
                "files": ["specification/storage/data-plane/BlobStorage/main.tsp"],
                "routes": ["/{container}/{blob}"],
                "operations": ["Download"],
                "versions": ["2027-03-07"],
            }
        },
        "grammars": {
            "cosmos-sql": {
                "repo": "https://github.com/Azure/azure-cosmos-dotnet-v3.git",
                "spdx": "MIT",
                "sha": "a" * 40,
                "parserRules": ["select_clause"],
                "kTokens": ["K_SELECT"],
                "builtinFunctions": ["CONTAINS"],
                "operators": ["SqlBinaryScalarOperatorKind.Equal"],
                "queryFeatures": {"OrderBy": "1 << 1"},
            },
            "ddb-partiql": {
                "repo": "https://github.com/partiql/partiql-lang-kotlin.git",
                "spdx": "Apache-2.0",
                "sha": "b" * 40,
                "ddbSubsetTokens": ["DELETE", "INSERT", "SELECT", "UPDATE"],
                "ddbSubsetRules": ["dml", "selectClause"],
            },
            "sns-eventbridge-pattern": {
                "repo": "https://github.com/aws/event-ruler.git",
                "spdx": "Apache-2.0",
                "sha": "c" * 40,
                "matchTypes": ["EXACT", "PREFIX"],
                "testVectorCount": 2,
            },
            "ddb-expr": {
                "repo": "https://github.com/aws/aws-sdk-go-v2.git",
                "spdx": "Apache-2.0",
                "sha": "d" * 40,
                "exportedFunctions": ["Equal", "Set"],
                "operators": ["Equal=eq"],
            },
            "table-odata": {
                "repo": "https://github.com/Azure/azure-sdk-for-net.git",
                "spdx": "MIT",
                "sha": "e" * 40,
                "operators": ["Equal=eq"],
                "literalFormats": ["datetime", "guid", "int64_L"],
            },
            "sb-sql92": {
                "repo": "https://github.com/Azure/azure-sdk-for-net.git",
                "spdx": "MIT",
                "sha": "e" * 40,
                "surfaceMembers": ["SqlRuleAction.SqlExpression", "SqlRuleFilter.SqlExpression"],
            },
        },
    }
    for svc in drift.TRACKED_AWS_SERVICES:
        ops = ["GetItem", "PutItem"] if svc == "dynamodb" else ["OpOne"]
        lock[f"aws:{svc}:2024-01-01"] = {
            "service": svc,
            "protocol": "json",
            "protocols": ["json"],
            "targetPrefix": f"Target_{svc}",
            "checksumFormat": "",
            "httpChecksumTraits": {},
            "smithyCommitSha": "f" * 40,
            "smithyModelPath": f"models/{svc}/service/2024-01-01/{svc}-2024-01-01.json",
            "smithyProtocols": ["aws.protocols#awsJson1_0"],
            "httpErrorCodes": {"ValidationException": {"httpError": 400, "retryable": None}},
            "boundHeaders": {},
            "operationCount": len(ops),
            "operations": ops,
        }
    for svc, cfg in drift.AZURE_OPENAPI_SPECS.items():
        lock[f"azure:{svc}:2026-04-01"] = {
            "service": svc,
            "serviceArea": cfg["serviceArea"],
            "source": "azure-rest-api-specs",
            "latestStableVersion": "2026-04-01",
            "xMsVersion": "2026-04-01",
            "requiredHeaders": ["x-ms-version"],
            "errorSchemas": ["Error"],
            "operationCount": 1,
            "operations": [f"{svc}_Op"],
        }
    for k, v in drift.DEFAULT_AZURE_SUPPLEMENTAL_CONTRACTS.items():
        entry = json.loads(json.dumps(v))
        if k.startswith("azure:cosmos-nosql:"):
            entry["wireContract"] = {
                "repo": "https://github.com/Azure/azure-sdk-for-python.git",
                "spdx": "MIT",
                "sha": "1" * 40,
                "versions": {"CurrentVersion": "2020-07-15"},
                "httpHeaders": {"Version": "x-ms-version"},
                "statusCodes": {"Ok": 200, "Conflict": 409},
                "subStatusCodes": {"PartitionKeyMismatch": 1001},
                "resourceTypes": {"Document": "docs"},
                "patchOperationTypes": {"Add": "add"},
            }
        elif k.startswith("azure:servicebus-runtime:"):
            entry["wireContract"] = {
                "repo": "https://github.com/Azure/azure-sdk-for-python.git",
                "spdx": "MIT",
                "sha": "1" * 40,
                "managementOps": ["$cbs", "$management"],
                "amqpErrorSymbols": ["com.microsoft:message-lock-lost"],
                "frameProperties": {"SessionId": "x-opt-session-id"},
            }
        elif k.startswith("azure:eventhubs:"):
            entry["wireContract"] = {
                "repo": "https://github.com/Azure/azure-sdk-for-python.git",
                "spdx": "MIT",
                "sha": "1" * 40,
                "managementOps": ["$cbs", "$management"],
                "amqpErrorSymbols": ["amqp:link:message-size-exceeded"],
                "frameProperties": {"Offset": "x-opt-offset"},
            }
        elif k.startswith("azure:openai:"):
            entry["wireContract"] = {
                "repo": "https://github.com/openai/openai-openapi.git",
                "spdx": "MIT",
                "sha": "2" * 40,
                "version": "2.3.0",
                "endpoints": {"/chat/completions": {"post": "createChatCompletion"}},
                "schemas": {"CreateChatCompletionRequest": ["messages", "model"]},
            }
        lock[k] = entry
    return lock


def _build_smithy_tree(root: pathlib.Path, *, extra_op: str | None = None, protocol_trait: str = "aws.protocols#awsJson1_0", error_code: int = 400, retryable: dict | None = None, add_bound_header: str | None = None) -> None:
    for svc in drift.TRACKED_AWS_SERVICES:
        sdir = {"stepfunctions": "sfn", "cognito-idp": "cognito-identity-provider"}.get(svc, svc)
        model_path = root / "models" / sdir / "service" / "2024-01-01" / f"{sdir}-2024-01-01.json"
        model_path.parent.mkdir(parents=True, exist_ok=True)
        ops = ["GetItem", "PutItem"] if svc == "dynamodb" else ["OpOne"]
        if svc == "dynamodb" and extra_op:
            ops.append(extra_op)
        traits = {protocol_trait: {}} if svc == "dynamodb" else {"aws.protocols#awsJson1_0": {}}
        shapes: dict = {
            f"com.amazonaws.{sdir}#Service": {
                "type": "service",
                "version": "2024-01-01",
                "operations": [{"target": f"com.amazonaws.{sdir}#{op}"} for op in ops],
                "traits": traits,
            },
            f"com.amazonaws.{sdir}#ValidationException": {
                "type": "structure",
                "traits": {
                    "smithy.api#httpError": error_code if svc == "dynamodb" else 400,
                    **({"smithy.api#retryable": retryable} if (svc == "dynamodb" and retryable is not None) else {}),
                },
            },
        }
        for op in ops:
            in_members = {}
            if svc == "dynamodb" and op == "PutItem" and add_bound_header:
                in_members["CheckHeader"] = {
                    "target": "smithy.api#String",
                    "traits": {"smithy.api#httpHeader": add_bound_header},
                }
            shapes[f"com.amazonaws.{sdir}#{op}Input"] = {"type": "structure", "members": in_members}
            shapes[f"com.amazonaws.{sdir}#{op}"] = {
                "type": "operation",
                "input": {"target": f"com.amazonaws.{sdir}#{op}Input"},
                "errors": [{"target": f"com.amazonaws.{sdir}#ValidationException"}],
            }
        model_path.write_text(json.dumps({"smithy": "2.0", "shapes": shapes}), encoding="utf-8")


class TestF45cDriftClassifier(unittest.TestCase):
    def test_payload_v1_precedence_and_sha256_roundtrip(self) -> None:
        findings = [
            drift._make_finding(
                tier="A_ADDITIVE",
                source="aws-smithy-ast",
                bridge_slug="aws-dynamodb",
                sdk_language="multi",
                sdk_version="abc",
                operations_added=["CreateResourcePolicy"],
                summary="Added CreateResourcePolicy",
                message="- added",
            ),
            drift._make_finding(
                tier="B_SDK_WIRE",
                source="aws-smithy-ast",
                bridge_slug="aws-s3-advanced",
                sdk_language="multi",
                sdk_version="abc",
                summary="Added rpcv2Cbor",
                message="- wire",
            ),
            drift._make_finding(
                tier="C_CLOUD_SEMANTIC",
                source="cosmos-sql-grammar",
                bridge_slug="azure-cosmos-nosql",
                sdk_language="dotnet",
                sdk_version="def",
                summary="QueryFeatures shifted",
                message="- semantic",
            ),
        ]
        report_core = "## Drift\n- semantic\n"
        payload = drift.build_drift_payload_v1(findings, report_core)
        self.assertEqual(payload["schemaVersion"], "drift.payload.v1")
        self.assertEqual(payload["driftClass"], "C_CLOUD_SEMANTIC")
        self.assertEqual(payload["source"], "cosmos-sql-grammar")
        self.assertEqual(payload["bridgeSlug"], "aws-dynamodb,aws-s3-advanced,azure-cosmos-nosql")
        self.assertEqual(payload["operationsAdded"], ["CreateResourcePolicy"])
        self.assertEqual(
            payload["reportSha256"],
            hashlib.sha256(report_core.encode("utf-8")).hexdigest(),
        )

    def test_scaffold_unsupported_ops_across_combined_manifests_and_embedded(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            man_dir = tmp_path / "manifests"
            emb_dir = tmp_path / "embedded"
            shutil.copytree(REPO_ROOT / "manifests", man_dir)
            shutil.copytree(REPO_ROOT / "manifests", emb_dir)
            shutil.rmtree(emb_dir / "schema.json", ignore_errors=True)
            if (emb_dir / "schema.json").exists():
                (emb_dir / "schema.json").unlink()

            lock_path = tmp_path / "lock.json"
            lock_data = json.loads(
                (REPO_ROOT / "conformance/vectors/upstream-spec-lock.json").read_text(encoding="utf-8")
            )
            # Add control-plane and data-plane ops across single AND all 4 combined manifests
            lock_data["aws:kinesis:2013-12-02"]["operations"].extend(["CreateStreamPolicy", "GetNewShardData"])
            lock_data["aws:events:2015-10-07"]["operations"].append("PutPartnerRulePolicy")
            lock_data["aws:s3:2006-03-01"]["operations"].append("SelectObjectContentV2")
            lock_data["azure:storage-blob:2027-03-07"]["operations"].append("Blob_NewRead")
            lock_data["azure:eventgrid:2018-01-01"]["operations"].append("UpdateTopicRouting")
            lock_data["aws:kms:2014-11-01"]["operations"].append("TagKeyV2")
            lock_path.write_text(json.dumps(lock_data), encoding="utf-8")

            rc = drift.main(
                [
                    "--cloud",
                    "both",
                    "--baseline-file",
                    str(lock_path),
                    "--manifests-dir",
                    str(man_dir),
                    "--embedded-manifests-dir",
                    str(emb_dir),
                    "--go-mod",
                    str(REPO_ROOT / "bridges/go.mod"),
                    "--emulator-compose",
                    str(REPO_ROOT / "conformance/emulators/docker-compose.emulators.yml"),
                    "--scaffold-unsupported-ops",
                ]
            )
            self.assertEqual(rc, 0)

            eb_kin = json.loads((man_dir / "aws-eventbridge-kinesis.manifest.json").read_text(encoding="utf-8"))
            self.assertEqual(eb_kin["upstreamClassifications"]["aws:kinesis"]["CreateStreamPolicy"], {"status": "ddl_guarded"})
            self.assertEqual(
                eb_kin["upstreamClassifications"]["aws:kinesis"]["GetNewShardData"],
                {"status": "unsupported", "remediation": drift.DEFAULT_UNSUPPORTED_REMEDIATION},
            )
            self.assertEqual(eb_kin["upstreamClassifications"]["aws:events"]["PutPartnerRulePolicy"], {"status": "ddl_guarded"})

            s3_blob = json.loads((man_dir / "storage-s3-azureblob.manifest.json").read_text(encoding="utf-8"))
            self.assertEqual(s3_blob["upstreamClassifications"]["aws:s3"]["SelectObjectContentV2"]["status"], "unsupported")
            self.assertEqual(s3_blob["upstreamClassifications"]["azure:storage-blob"]["Blob_NewRead"]["status"], "unsupported")

            eg_eh = json.loads((man_dir / "azure-eventgrid-eventhubs.manifest.json").read_text(encoding="utf-8"))
            self.assertEqual(eg_eh["upstreamClassifications"]["azure:eventgrid"]["UpdateTopicRouting"], {"status": "ddl_guarded"})

            sec_kms = json.loads((man_dir / "secrets-kms-serverless.manifest.json").read_text(encoding="utf-8"))
            self.assertEqual(sec_kms["upstreamClassifications"]["aws:kms"]["TagKeyV2"], {"status": "ddl_guarded"})

            # Verify operations[] untouched & embedded byte-identical
            orig_eb = json.loads((REPO_ROOT / "manifests/aws-eventbridge-kinesis.manifest.json").read_text(encoding="utf-8"))
            self.assertEqual(eb_kin["operations"], orig_eb["operations"])
            self.assertEqual(
                (man_dir / "aws-eventbridge-kinesis.manifest.json").read_bytes(),
                (emb_dir / "aws-eventbridge-kinesis.manifest.json").read_bytes(),
            )

    def test_smithy_ast_3_tiers_and_service_aliases(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            smithy_dir = tmp_path / "smithy"
            _build_smithy_tree(smithy_dir)
            snap = drift.load_aws_smithy_snapshot(smithy_dir)
            self.assertIn("aws:stepfunctions:2024-01-01", snap)
            self.assertIn("aws:cognito-idp:2024-01-01", snap)

            lock = _make_minimal_lock()
            # A_ADDITIVE: new operation
            smithy_a = tmp_path / "smithy_a"
            _build_smithy_tree(smithy_a, extra_op="CreateResourcePolicy")
            findings_a = drift.classify_live_drifts(
                lock, drift.load_aws_smithy_snapshot(smithy_a), None, None, aws_source="aws-smithy-ast"
            )
            self.assertEqual(drift.build_drift_payload_v1(findings_a, "r")["driftClass"], "A_ADDITIVE")
            self.assertIn("CreateResourcePolicy", drift.build_drift_payload_v1(findings_a, "r")["operationsAdded"])

            # B_SDK_WIRE: rpcv2Cbor + boundHeader
            smithy_b = tmp_path / "smithy_b"
            _build_smithy_tree(smithy_b, protocol_trait="smithy.protocols#rpcv2Cbor", add_bound_header="x-amz-checksum-crc32")
            findings_b = drift.classify_live_drifts(
                lock, drift.load_aws_smithy_snapshot(smithy_b), None, None, aws_source="aws-smithy-ast"
            )
            p_b = drift.build_drift_payload_v1(findings_b, "r")
            self.assertEqual(p_b["driftClass"], "B_SDK_WIRE")
            self.assertEqual(p_b["source"], "aws-smithy-ast")

            # C_CLOUD_SEMANTIC: httpError status code / retryable shift
            smithy_c = tmp_path / "smithy_c"
            _build_smithy_tree(smithy_c, error_code=409, retryable={"throttling": True})
            findings_c = drift.classify_live_drifts(
                lock, drift.load_aws_smithy_snapshot(smithy_c), None, None, aws_source="aws-smithy-ast"
            )
            p_c = drift.build_drift_payload_v1(findings_c, "r")
            self.assertEqual(p_c["driftClass"], "C_CLOUD_SEMANTIC")
            self.assertEqual(p_c["source"], "aws-smithy-ast")

    def test_cosmos_amqp_typespec_and_openai_yaml_extractors(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            lock = _make_minimal_lock()

            # 1. Cosmos SDK AST (optional header -> A_ADDITIVE; CurrentVersion -> B_SDK_WIRE; StatusCode -> C_CLOUD_SEMANTIC)
            cosmos_dir = tmp_path / "cosmos-sdk" / "sdk" / "cosmos" / "azure-cosmos" / "azure" / "cosmos"
            cosmos_dir.mkdir(parents=True)
            (cosmos_dir / "http_constants.py").write_text(
                'class Versions:\n    CurrentVersion = "2024-05-15"\n'
                'class HttpHeaders:\n    Version = "x-ms-version"\n    OptionalTrace = "x-ms-trace"\n'
                'class StatusCodes:\n    Ok = 200\n    Conflict = 412\n'
                'class SubStatusCodes:\n    PartitionKeyMismatch = 1001\n'
                'class ResourceType:\n    Document = "docs"\n',
                encoding="utf-8",
            )
            (cosmos_dir / "_constants.py").write_text(
                'class PatchOperationType:\n    Add = "add"\n',
                encoding="utf-8",
            )
            cosmos_ast = drift.extract_cosmos_sdk_contract(tmp_path / "cosmos-sdk")
            findings_cosmos = drift.classify_live_drifts(lock, None, None, None, live_cosmos_ast=cosmos_ast)
            tiers = {f["tier"] for f in findings_cosmos}
            self.assertEqual(tiers, {"A_ADDITIVE", "B_SDK_WIRE", "C_CLOUD_SEMANTIC"})
            self.assertTrue(all(f["source"] == "azure-cosmos-sdk-ast" for f in findings_cosmos))

            # 2. AMQP 1.0 AST
            amqp_root = tmp_path / "amqp-sdk"
            sb_dir = amqp_root / "sdk" / "servicebus" / "azure-servicebus" / "azure" / "servicebus" / "_common"
            eh_dir = amqp_root / "sdk" / "eventhub" / "azure-eventhub" / "azure" / "eventhub"
            sb_dir.mkdir(parents=True)
            eh_dir.mkdir(parents=True)
            (sb_dir / "constants.py").write_text(
                'CBS_AUDIENCE = "$cbs"\nMGMT_NODE = "$management"\nERR = "com.microsoft:new-amqp-err"\nSESSION_ID = "x-opt-session-id"\n',
                encoding="utf-8",
            )
            (eh_dir / "_constants.py").write_text(
                'CBS = "$cbs"\nMGMT = "$management"\nERR = "amqp:link:message-size-exceeded"\nOFFSET = "x-opt-offset"\n',
                encoding="utf-8",
            )
            amqp_ast = drift.extract_amqp_sdk_contracts(amqp_root)
            findings_amqp = drift.classify_live_drifts(lock, None, None, None, live_amqp_ast=amqp_ast)
            self.assertTrue(any(f["source"] == "azure-amqp-sdk-ast" and f["tier"] == "B_SDK_WIRE" for f in findings_amqp))

            # 3. Azure TypeSpec (.tsp)
            az_dir = tmp_path / "az-specs"
            tsp_file = az_dir / "specification" / "storage" / "data-plane" / "BlobStorage" / "main.tsp"
            tsp_file.parent.mkdir(parents=True)
            tsp_file.write_text(
                'enum Versions { v1: "2027-03-07" }\n@route("/{container}/{blob}")\nop Download(): void;\nop PutTag(): void;\n',
                encoding="utf-8",
            )
            ts = drift.extract_azure_typespec_contracts(az_dir)
            self.assertIn("BlobStorage", ts)
            findings_ts = drift.classify_live_drifts(lock, None, None, None, live_typespecs=ts)
            self.assertTrue(any(f["tier"] == "A_ADDITIVE" and "PutTag" in f["operationsAdded"] for f in findings_ts))

            # 4. OpenAI YAML without PyYAML
            oa_file = tmp_path / "documented_spec.yml"
            oa_file.write_text(
                "openapi: 3.0.0\n"
                "info:\n"
                "  title: OpenAI\n"
                "  version: 2.4.0\n"
                "paths:\n"
                "  /chat/completions:\n"
                "    post:\n"
                "      operationId: createChatCompletion\n"
                "  /responses:\n"
                "    post:\n"
                "      operationId: createResponse\n"
                "components:\n"
                "  schemas:\n"
                "    CreateChatCompletionRequest:\n"
                "      type: object\n"
                "      properties:\n"
                "        messages:\n"
                "          type: array\n"
                "        model:\n"
                "          type: string\n"
                "        reasoning_effort:\n"
                "          type: string\n",
                encoding="utf-8",
            )
            oa = drift.extract_openai_openapi_contract(oa_file)
            self.assertEqual(oa["version"], "2.4.0")
            self.assertIn("/responses", oa["endpoints"])
            findings_oa = drift.classify_live_drifts(lock, None, None, None, live_openai_spec=oa)
            self.assertTrue(any(f["source"] == "openai-openapi" and f["tier"] == "A_ADDITIVE" for f in findings_oa))
            self.assertTrue(any(f["source"] == "openai-openapi" and f["tier"] == "B_SDK_WIRE" for f in findings_oa))

    def test_all_6_sql_dsl_grammars_and_partiql_noise_filtering(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            lock = _make_minimal_lock()

            # 1. cosmos-sql
            c_dir = tmp_path / "cosmos-dotnet"
            (c_dir / "Microsoft.Azure.Cosmos" / "src" / "Query" / "Core" / "Parser").mkdir(parents=True)
            (c_dir / "Microsoft.Azure.Cosmos" / "src" / "SqlObjects").mkdir(parents=True)
            (c_dir / "Microsoft.Azure.Cosmos" / "src" / "Linq" / "BuiltinFunctions").mkdir(parents=True)
            (c_dir / "Microsoft.Azure.Cosmos" / "src" / "Query" / "Core" / "QueryPlan").mkdir(parents=True)
            (c_dir / "Microsoft.Azure.Cosmos" / "src" / "Query" / "Core" / "Parser" / "sql.g4").write_text(
                "select_clause : K_SELECT ;\nK_SELECT : 'SELECT' ;\n", encoding="utf-8"
            )
            (c_dir / "Microsoft.Azure.Cosmos" / "src" / "SqlObjects" / "SqlFunctionCallScalarExpression.cs").write_text(
                'public static class Names { public const string Contains = "CONTAINS"; public const string VectorDistance = "VectorDistance"; }\n',
                encoding="utf-8",
            )
            (c_dir / "Microsoft.Azure.Cosmos" / "src" / "SqlObjects" / "SqlBinaryScalarOperatorKind.cs").write_text(
                "enum SqlBinaryScalarOperatorKind { Equal }\n", encoding="utf-8"
            )
            (c_dir / "Microsoft.Azure.Cosmos" / "src" / "Query" / "Core" / "QueryPlan" / "QueryFeature.cs").write_text(
                "enum QueryFeatures { OrderBy = 1 << 1 }\n", encoding="utf-8"
            )
            g_cosmos = drift.extract_cosmos_sql_grammar(c_dir)
            self.assertIn("VectorDistance", g_cosmos["builtinFunctions"])
            findings_csql = drift.classify_live_drifts(lock, None, None, None, live_grammars={"cosmos-sql": g_cosmos})
            self.assertEqual(len(findings_csql), 1)
            self.assertEqual(findings_csql[0]["tier"], "A_ADDITIVE")
            self.assertEqual(findings_csql[0]["source"], "cosmos-sql-grammar")

            # Shift QueryFeatures -> C_CLOUD_SEMANTIC
            (c_dir / "Microsoft.Azure.Cosmos" / "src" / "Query" / "Core" / "QueryPlan" / "QueryFeature.cs").write_text(
                "enum QueryFeatures { OrderBy = 1 << 5 }\n", encoding="utf-8"
            )
            g_cosmos2 = drift.extract_cosmos_sql_grammar(c_dir)
            findings_csql2 = drift.classify_live_drifts(lock, None, None, None, live_grammars={"cosmos-sql": g_cosmos2})
            self.assertTrue(any(f["tier"] == "C_CLOUD_SEMANTIC" for f in findings_csql2))

            # 2. ddb-partiql (Redshift/Iceberg/DDL clauses MUST be filtered out!)
            p_dir = tmp_path / "partiql" / "partiql-parser" / "src" / "main" / "antlr"
            p_dir.mkdir(parents=True)
            (p_dir / "PartiQLTokens.g4").write_text(
                "SELECT : 'SELECT' ;\nINSERT : 'INSERT' ;\nUPDATE : 'UPDATE' ;\nDELETE : 'DELETE' ;\n"
                "RETURNING : 'RETURNING' ;\n"
                "REDSHIFT_COPY : 'COPY' ;\nICEBERG_MERGE : 'MERGE' ;\nPIVOT : 'PIVOT' ;\nCREATE : 'CREATE' ;\n"
                "UNLOAD : 'UNLOAD' ;\nTABLE : 'TABLE' ;\nTRUNCATE : 'TRUNCATE' ;\nEXTERNAL : 'EXTERNAL' ;\nDATABASE : 'DATABASE' ;\n",
                encoding="utf-8",
            )
            (p_dir / "PartiQLParser.g4").write_text(
                "dml : selectClause ;\nselectClause : SELECT ;\npivotClause : PIVOT ;\nredshiftVacuum : REDSHIFT_COPY ;\n",
                encoding="utf-8",
            )
            g_partiql = drift.extract_partiql_grammar(tmp_path / "partiql")
            self.assertEqual(g_partiql["ddbSubsetTokens"], ["DELETE", "INSERT", "RETURNING", "SELECT", "UPDATE"])
            self.assertEqual(g_partiql["ddbSubsetRules"], ["dml", "selectClause"])
            g_partiql_no_ret = dict(g_partiql, ddbSubsetTokens=[t for t in g_partiql["ddbSubsetTokens"] if t != "RETURNING"])
            self.assertEqual(
                drift.classify_live_drifts(lock, None, None, None, live_grammars={"ddb-partiql": g_partiql_no_ret}),
                [],
            )

            # 3. sns-eventbridge-pattern (vector count -> A_ADDITIVE; MatchType added -> B_SDK_WIRE)
            er_dir = tmp_path / "event-ruler"
            mt_path = er_dir / "src" / "main" / "software" / "amazon" / "event" / "ruler" / "MatchType.java"
            mt_path.parent.mkdir(parents=True)
            mt_path.write_text("public enum MatchType { EXACT, PREFIX }\n", encoding="utf-8")
            vec_dir = er_dir / "src" / "test" / "resources"
            vec_dir.mkdir(parents=True)
            (vec_dir / "cases.json").write_text(json.dumps([{}, {}, {}]), encoding="utf-8")
            g_er = drift.extract_event_ruler_ast(er_dir)
            findings_er = drift.classify_live_drifts(lock, None, None, None, live_grammars={"sns-eventbridge-pattern": g_er})
            self.assertEqual(findings_er[0]["tier"], "A_ADDITIVE")
            self.assertEqual(findings_er[0]["source"], "event-ruler-ast")

            mt_path.write_text("public enum MatchType { EXACT, PREFIX, SUFFIX }\n", encoding="utf-8")
            g_er2 = drift.extract_event_ruler_ast(er_dir)
            findings_er2 = drift.classify_live_drifts(lock, None, None, None, live_grammars={"sns-eventbridge-pattern": g_er2})
            self.assertEqual(findings_er2[0]["tier"], "B_SDK_WIRE")

            # 4. ddb-expr, table-odata, sb-sql92
            go_dir = tmp_path / "aws-go" / "feature" / "dynamodb" / "expression"
            go_dir.mkdir(parents=True)
            (go_dir / "condition.go").write_text('package expression\nconst (\n\tEqual ConditionOperator = "eq"\n)\nfunc Equal() {}\nfunc RegexMatch() {}\n', encoding="utf-8")
            (go_dir / "update.go").write_text("package expression\nfunc Set() {}\n", encoding="utf-8")
            g_ddb = drift.extract_ddb_expr_sdk_ast(tmp_path / "aws-go")
            self.assertIn("RegexMatch", g_ddb["exportedFunctions"])
            findings_ddb = drift.classify_live_drifts(lock, None, None, None, live_grammars={"ddb-expr": g_ddb})
            self.assertEqual(findings_ddb[0]["tier"], "B_SDK_WIRE")
            self.assertEqual(findings_ddb[0]["source"], "ddb-expr-sdk-ast")

            az_net = tmp_path / "azure-net"
            tbl_dir = az_net / "sdk" / "tables" / "Azure.Data.Tables" / "src" / "Queryable"
            tbl_dir.mkdir(parents=True)
            (tbl_dir / "UriHelper.cs").write_text('const string Equal = "eq";\nconst string Mod = "mod";\n', encoding="utf-8")
            (tbl_dir.parent / "TableOdataFilter.cs").write_text('var s = guid\'...\' + datetime\'...\' + "L";\n', encoding="utf-8")
            sb_dir = az_net / "sdk" / "servicebus" / "Azure.Messaging.ServiceBus" / "src" / "Administration" / "Rules"
            sb_dir.mkdir(parents=True)
            (sb_dir / "SqlRuleFilter.cs").write_text("public string SqlExpression { get; }\npublic int NewProp { get; }\n", encoding="utf-8")
            (sb_dir / "SqlRuleAction.cs").write_text("public string SqlExpression { get; }\n", encoding="utf-8")

            g_tbl = drift.extract_table_odata_ast(az_net)
            g_sb = drift.extract_sb_sqlfilter_ast(az_net)
            findings_net = drift.classify_live_drifts(
                lock, None, None, None, live_grammars={"table-odata": g_tbl, "sb-sql92": g_sb}
            )
            self.assertEqual({f["source"] for f in findings_net}, {"azure-table-odata-ast", "azure-sb-sqlfilter-ast"})

    def test_spdx_allowlist_firewall_rejects_prohibited_repos_and_licenses(self) -> None:
        with self.assertRaisesRegex(ValueError, "oasis-tcs/odata-abnf"):
            drift.validate_spdx_source("https://github.com/oasis-tcs/odata-abnf.git", "Apache-2.0")
        with self.assertRaisesRegex(ValueError, "cosmos-sql-language-service"):
            drift.validate_spdx_source("https://github.com/Azure/cosmos-sql-language-service.git", "MIT")
        with self.assertRaisesRegex(ValueError, "AGPL"):
            drift.validate_spdx_source("https://github.com/example/foo.git", "AGPL-3.0")
        with self.assertRaisesRegex(ValueError, "SSPL"):
            drift.validate_spdx_source("https://github.com/example/foo.git", "SSPL-1.0")
        with self.assertRaisesRegex(ValueError, "BSL"):
            drift.validate_spdx_source("https://github.com/example/foo.git", "BSL-1.1")

        # Also check hermetic lockfile validation catches prohibited grammar repo/license
        bad_lock = _make_minimal_lock()
        bad_lock["grammars"]["table-odata"]["repo"] = "https://github.com/oasis-tcs/odata-abnf.git"
        issues = drift.validate_lock_completeness(bad_lock, "both")
        self.assertTrue(any("oasis-tcs/odata-abnf" in i for i in issues))

        # And LICENSE file scanning inside a repo directory
        with tempfile.TemporaryDirectory() as tmp:
            bad_dir = pathlib.Path(tmp) / "bad-repo"
            bad_dir.mkdir()
            (bad_dir / "LICENSE").write_text("GNU AFFERO GENERAL PUBLIC LICENSE Version 3", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "AFFERO GENERAL PUBLIC"):
                drift.validate_spdx_source("https://github.com/example/good-name.git", "MIT", repo_dir=bad_dir)

    def test_cli_end_to_end_smithy_and_grammars_without_botocore(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            lock = _make_minimal_lock()
            lock_path = tmp_path / "lock.json"
            lock_path.write_text(json.dumps(lock), encoding="utf-8")

            man_dir = tmp_path / "manifests"
            man_dir.mkdir()
            up_cls = {}
            for k, v in lock.items():
                if k.startswith(("aws:", "azure:")):
                    up_cls[drift._normalize_service_key(k)] = {
                        op: {"status": "supported"} for op in v["operations"]
                    }
            (man_dir / "all.manifest.json").write_text(
                json.dumps({"bridgeId": "all", "operations": [], "upstreamClassifications": up_cls}),
                encoding="utf-8",
            )

            smithy_dir = tmp_path / "smithy"
            _build_smithy_tree(smithy_dir, extra_op="CreateNewPolicy")

            oa_file = tmp_path / "documented_spec.yml"
            oa_file.write_text(
                "openapi: 3.0.0\ninfo:\n  version: 2.3.0\npaths:\n  /chat/completions:\n    post:\n      operationId: createChatCompletion\ncomponents:\n  schemas:\n    CreateChatCompletionRequest:\n      properties:\n        messages:\n          type: array\n        model:\n          type: string\n",
                encoding="utf-8",
            )

            report_out = tmp_path / "report.md"
            payload_out = tmp_path / "payload.json"
            rc = drift.main(
                [
                    "--cloud",
                    "aws",
                    "--baseline-file",
                    str(lock_path),
                    "--manifests-dir",
                    str(man_dir),
                    "--aws-smithy-dir",
                    str(smithy_dir),
                    "--openai-spec-file",
                    str(oa_file),
                    "--go-mod",
                    str(tmp_path / "missing-go.mod"),
                    "--emulator-compose",
                    str(tmp_path / "missing-compose.yml"),
                    "--report-out",
                    str(report_out),
                    "--payload-out",
                    str(payload_out),
                ]
            )
            self.assertEqual(rc, 2)
            payload = json.loads(payload_out.read_text(encoding="utf-8"))
            self.assertEqual(payload["schemaVersion"], "drift.payload.v1")
            self.assertEqual(payload["driftClass"], "A_ADDITIVE")
            self.assertEqual(payload["source"], "aws-smithy-ast")
            self.assertIn("CreateNewPolicy", payload["operationsAdded"])
            report_txt = report_out.read_text(encoding="utf-8")
            m = re.search(r"<!--\s*drift-payload-json:\s*([\s\S]*?)\s*-->", report_txt)
            self.assertIsNotNone(m)
            assert m is not None
            embedded_payload = json.loads(m.group(1))
            self.assertEqual(embedded_payload, payload)

    def test_sparse_clone_repo_offline_file_repos_cone_and_no_cone(self) -> None:
        def _init_src_repo(repo_dir: pathlib.Path, files: dict[str, str]) -> str:
            repo_dir.mkdir(parents=True)
            subprocess.run(["git", "-C", str(repo_dir), "init", "-b", "main"], check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            subprocess.run(["git", "-C", str(repo_dir), "config", "user.name", "Test"], check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            subprocess.run(["git", "-C", str(repo_dir), "config", "user.email", "test@example.com"], check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            for rel, content in files.items():
                p = repo_dir / rel
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_text(content, encoding="utf-8")
            subprocess.run(["git", "-C", str(repo_dir), "add", "."], check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", "init"], check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            return repo_dir.resolve().as_uri()

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            oa_uri = _init_src_repo(
                tmp_path / "src-openai",
                {
                    "documented_spec.yml": "openapi: 3.0.0\ninfo:\n  version: 2.3.0\n",
                    "LICENSE": "MIT License\n",
                    "README.md": "ignored\n",
                },
            )
            er_uri = _init_src_repo(
                tmp_path / "src-event-ruler",
                {
                    "LICENSE": "Apache License 2.0\n",
                    "src/main/software/amazon/event/ruler/MatchType.java": "public enum MatchType { EXACT }\n",
                    "src/test/resources/cases.json": "[{}]\n",
                    "docs/extra.txt": "ignored\n",
                },
            )
            patched = {
                "openai-openapi": {**drift.UPSTREAM_REPO_SPECS["openai-openapi"], "repo": oa_uri},
                "event-ruler": {**drift.UPSTREAM_REPO_SPECS["event-ruler"], "repo": er_uri},
            }
            dest = tmp_path / "clones"
            dest.mkdir()
            with mock.patch.dict(drift.UPSTREAM_REPO_SPECS, patched):
                oa_clone = drift._sparse_clone_repo(dest, "openai-openapi")
                self.assertTrue((oa_clone / "documented_spec.yml").is_file())
                self.assertTrue((oa_clone / "LICENSE").is_file())
                self.assertFalse((oa_clone / "README.md").exists())

                oa_json_uri = _init_src_repo(
                    tmp_path / "src-openai-json",
                    {
                        "openapi.json": '{"openapi":"3.1.0","info":{"version":"2.3.0"},"paths":{},"components":{"schemas":{}}}\n',
                        "LICENSE": "MIT License\n",
                        "README.md": "ignored\n",
                    },
                )
                with mock.patch.dict(
                    drift.UPSTREAM_REPO_SPECS,
                    {"openai-openapi": {**drift.UPSTREAM_REPO_SPECS["openai-openapi"], "repo": oa_json_uri}},
                ):
                    oa_json_clone = drift._sparse_clone_repo(tmp_path / "clones-json", "openai-openapi")
                    self.assertTrue((oa_json_clone / "openapi.json").is_file())
                    self.assertTrue((oa_json_clone / "LICENSE").is_file())
                    self.assertFalse((oa_json_clone / "README.md").exists())

                er_clone = drift._sparse_clone_repo(dest, "event-ruler")
                self.assertTrue((er_clone / "src/main/software/amazon/event/ruler/MatchType.java").is_file())
                self.assertTrue((er_clone / "src/test/resources/cases.json").is_file())
                self.assertFalse((er_clone / "docs/extra.txt").exists())

    def test_actual_lock_kms_empty_maps_detect_drift_and_s3_smithy_no_false_checksum_drift(self) -> None:
        actual_lock = json.loads(
            (REPO_ROOT / "conformance/vectors/upstream-spec-lock.json").read_text(encoding="utf-8")
        )
        kms_locked = actual_lock["aws:kms:2014-11-01"]
        s3_locked = actual_lock["aws:s3:2006-03-01"]

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            # 1. aws:s3 Smithy-only snapshot matching actual lock -> ZERO false checksumFormat drift
            s3_dir = tmp_path / "smithy_s3"
            s3_model = s3_dir / "models" / "s3" / "service" / "2006-03-01" / "s3-2006-03-01.json"
            s3_model.parent.mkdir(parents=True)
            s3_shapes: dict = {
                "com.amazonaws.s3#AmazonS3": {
                    "type": "service",
                    "version": "2006-03-01",
                    "operations": [{"target": f"com.amazonaws.s3#{op}"} for op in s3_locked["operations"]],
                    "traits": {"aws.protocols#restXml": {}},
                }
            }
            for op in s3_locked["operations"]:
                op_traits = {}
                if op in s3_locked["httpChecksumTraits"]:
                    op_traits["aws.protocols#httpChecksum"] = s3_locked["httpChecksumTraits"][op]
                s3_shapes[f"com.amazonaws.s3#{op}Input"] = {"type": "structure", "members": {}}
                s3_shapes[f"com.amazonaws.s3#{op}"] = {
                    "type": "operation",
                    "input": {"target": f"com.amazonaws.s3#{op}Input"},
                    "traits": op_traits,
                }
            s3_model.write_text(json.dumps({"smithy": "2.0", "shapes": s3_shapes}), encoding="utf-8")
            s3_snap = drift.load_aws_smithy_snapshot(s3_dir)
            self.assertNotIn("checksumFormat", s3_snap["aws:s3:2006-03-01"])
            s3_findings = drift.classify_live_drifts(
                actual_lock, s3_snap, None, None, aws_source="aws-smithy-ast"
            )
            self.assertEqual(s3_findings, [])

            # 2. aws:kms in actual lock has boundHeaders={} and httpErrorCodes={}; injecting either must trigger drift!
            kms_dir = tmp_path / "smithy_kms"
            kms_model = kms_dir / "models" / "kms" / "service" / "2014-11-01" / "kms-2014-11-01.json"
            kms_model.parent.mkdir(parents=True)
            kms_shapes: dict = {
                "com.amazonaws.kms#TrentService": {
                    "type": "service",
                    "version": "2014-11-01",
                    "operations": [{"target": f"com.amazonaws.kms#{op}"} for op in kms_locked["operations"]],
                    "traits": {"aws.protocols#awsJson1_0": {}},
                },
                "com.amazonaws.kms#KMSInternalException": {
                    "type": "structure",
                    "traits": {"smithy.api#httpError": 500, "smithy.api#retryable": {}},
                },
            }
            for op in kms_locked["operations"]:
                members = {}
                errs = []
                if op == "CreateKey":
                    members["Idempotency"] = {
                        "target": "smithy.api#String",
                        "traits": {"smithy.api#idempotencyToken": {}, "smithy.api#httpHeader": "X-Amz-Custom"},
                    }
                    errs = [{"target": "com.amazonaws.kms#KMSInternalException"}]
                kms_shapes[f"com.amazonaws.kms#{op}Input"] = {"type": "structure", "members": members}
                kms_shapes[f"com.amazonaws.kms#{op}"] = {
                    "type": "operation",
                    "input": {"target": f"com.amazonaws.kms#{op}Input"},
                    "errors": errs,
                }
            kms_model.write_text(json.dumps({"smithy": "2.0", "shapes": kms_shapes}), encoding="utf-8")
            kms_snap = drift.load_aws_smithy_snapshot(kms_dir)
            kms_findings = drift.classify_live_drifts(
                actual_lock, kms_snap, None, None, aws_source="aws-smithy-ast"
            )
            kms_tiers = {f["tier"] for f in kms_findings}
            self.assertEqual(kms_tiers, {"B_SDK_WIRE", "C_CLOUD_SEMANTIC"})

            # 3. Botocore-only snapshot (without boundHeaders/httpErrorCodes) must NOT trigger false diffs
            botocore_like = {
                "aws:kms:2014-11-01": {
                    "service": "kms",
                    "protocol": "json",
                    "protocols": ["json"],
                    "targetPrefix": "TrentService",
                    "checksumFormat": "",
                    "httpChecksumTraits": {},
                    "operationCount": len(kms_locked["operations"]),
                    "operations": list(kms_locked["operations"]),
                }
            }
            self.assertEqual(
                drift.classify_live_drifts(actual_lock, botocore_like, None, None, aws_source="botocore"),
                [],
            )

    def test_aws_events_resolves_eventbridge_smithy_dir(self) -> None:
        actual_lock = json.loads(
            (REPO_ROOT / "conformance/vectors/upstream-spec-lock.json").read_text(encoding="utf-8")
        )
        self.assertEqual(
            actual_lock["aws:events:2015-10-07"]["smithyModelPath"],
            "models/eventbridge/service/2015-10-07/eventbridge-2015-10-07.json",
        )
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            model_file = root / "models" / "eventbridge" / "service" / "2015-10-07" / "eventbridge-2015-10-07.json"
            model_file.parent.mkdir(parents=True)
            model_file.write_text(
                json.dumps(
                    {
                        "smithy": "2.0",
                        "shapes": {
                            "com.amazonaws.eventbridge#AWSEvents": {
                                "type": "service",
                                "version": "2015-10-07",
                                "operations": [{"target": "com.amazonaws.eventbridge#PutEvents"}],
                                "traits": {"aws.protocols#awsJson1_0": {}},
                            },
                            "com.amazonaws.eventbridge#PutEvents": {"type": "operation"},
                        },
                    }
                ),
                encoding="utf-8",
            )
            snap = drift.load_aws_smithy_snapshot(root)
            self.assertIn("aws:events:2015-10-07", snap)
            self.assertEqual(
                snap["aws:events:2015-10-07"]["smithyModelPath"],
                "models/eventbridge/service/2015-10-07/eventbridge-2015-10-07.json",
            )

    def test_openai_yaml_nested_properties_and_quoted_colon_paths(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            oa_file = pathlib.Path(tmp) / "documented_spec.yml"
            oa_file.write_text(
                "openapi: 3.0.0\n"
                "info:\n"
                "  version: 2.3.0\n"
                "paths:\n"
                "  /chat/completions:\n"
                "    post:\n"
                "      operationId: createChatCompletion\n"
                "  '/v1/threads/{thread_id}/runs/{run_id}:submit_tool_outputs':\n"
                "    post:\n"
                "      operationId: submitToolOutputsToRun\n"
                "components:\n"
                "  schemas:\n"
                "    CreateChatCompletionRequest:\n"
                "      type: object\n"
                "      properties:\n"
                "        messages:\n"
                "          type: array\n"
                "          items:\n"
                "            type: object\n"
                "            properties:\n"
                "              role:\n"
                "                type: string\n"
                "              content:\n"
                "                type: string\n"
                "        model:\n"
                "          type: string\n"
                "        stream:\n"
                "          type: boolean\n"
                "        tools:\n"
                "          type: array\n"
                "        temperature:\n"
                "          type: number\n",
                encoding="utf-8",
            )
            oa = drift.extract_openai_openapi_contract(oa_file)
            self.assertEqual(
                oa["endpoints"]["/chat/completions"],
                {"post": "createChatCompletion"},
            )
            self.assertEqual(
                oa["endpoints"]["/v1/threads/{thread_id}/runs/{run_id}:submit_tool_outputs"],
                {"post": "submitToolOutputsToRun"},
            )
            self.assertEqual(
                oa["schemas"]["CreateChatCompletionRequest"],
                ["messages", "model", "stream", "temperature", "tools"],
            )

    def test_non_smithy_and_csharp_edge_cases(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)

            # 1. EventRuler @Annotation + nested parens
            er_dir = tmp_path / "event-ruler"
            mt = er_dir / "src" / "main" / "software" / "amazon" / "event" / "ruler" / "MatchType.java"
            mt.parent.mkdir(parents=True)
            mt.write_text(
                'public enum MatchType {\n'
                '    EXACT("exact"),\n'
                '    @Deprecated\n'
                '    LEGACY_PREFIX("legacy"),\n'
                '    PREFIX("prefix", Set.of("a", "b")),\n'
                '    SUFFIX;\n'
                '}\n',
                encoding="utf-8",
            )
            er = drift.extract_event_ruler_ast(er_dir)
            self.assertEqual(er["matchTypes"], ["EXACT", "LEGACY_PREFIX", "PREFIX", "SUFFIX"])

            # 2. Azure TypeSpec `op ... is ...;`
            az_dir = tmp_path / "az-specs"
            tsp = az_dir / "specification" / "storage" / "data-plane" / "BlobStorage" / "main.tsp"
            tsp.parent.mkdir(parents=True)
            tsp.write_text(
                'op GetProperties is Azure.Core.StandardResourceOperations.ResourceRead<Blob>;\n'
                'op Download(): void;\n',
                encoding="utf-8",
            )
            ts = drift.extract_azure_typespec_contracts(az_dir)
            self.assertEqual(ts["BlobStorage"]["operations"], ["Download", "GetProperties"])

            # 3. AMQP bytes constants
            amqp_dir = tmp_path / "amqp"
            sb = amqp_dir / "sdk" / "servicebus" / "azure-servicebus" / "azure" / "servicebus" / "_common" / "constants.py"
            eh = amqp_dir / "sdk" / "eventhub" / "azure-eventhub" / "azure" / "eventhub" / "_constants.py"
            sb.parent.mkdir(parents=True)
            eh.parent.mkdir(parents=True)
            sb.write_text(
                'CBS_AUDIENCE = b"$cbs"\nMGMT_NODE = b"$management"\nERR = b"com.microsoft:message-lock-lost"\nOFFSET = b"x-opt-offset"\n',
                encoding="utf-8",
            )
            eh.write_text('CBS = b"$cbs"\n', encoding="utf-8")
            amqp = drift.extract_amqp_sdk_contracts(amqp_dir)
            self.assertIn("CBS_AUDIENCE=$cbs", amqp["servicebus"]["managementOps"])
            self.assertIn("ERR=com.microsoft:message-lock-lost", amqp["servicebus"]["amqpErrorSymbols"])
            self.assertEqual(amqp["servicebus"]["frameProperties"]["OFFSET"], "x-opt-offset")

            # 4 & 5. Table OData case-insensitive Append("L") + ServiceBus sealed class skip
            az_net = tmp_path / "azure-net"
            tbl = az_net / "sdk" / "tables" / "Azure.Data.Tables" / "src"
            tbl.mkdir(parents=True)
            (tbl / "TableOdataFilter.cs").write_text('sb.Append("L");\n', encoding="utf-8")
            sb_dir = az_net / "sdk" / "servicebus" / "Azure.Messaging.ServiceBus" / "src" / "Administration" / "Rules"
            sb_dir.mkdir(parents=True)
            (sb_dir / "SqlRuleAction.cs").write_text(
                "public sealed class SqlRuleAction {\n    public string SqlExpression { get; }\n}\n",
                encoding="utf-8",
            )
            self.assertEqual(drift.extract_table_odata_ast(az_net)["literalFormats"], ["int64_L"])
            self.assertEqual(drift.extract_sb_sqlfilter_ast(az_net)["surfaceMembers"], ["SqlRuleAction.SqlExpression"])

            # 6. Cosmos dotnetCurrentVersion drift
            lock = _make_minimal_lock()
            lock["azure:cosmos-nosql:2020-07-15"]["wireContract"]["dotnetCurrentVersion"] = "2020-07-15"
            cosmos_dir = tmp_path / "cosmos-py" / "sdk" / "cosmos" / "azure-cosmos" / "azure" / "cosmos"
            cosmos_dir.mkdir(parents=True)
            (cosmos_dir / "http_constants.py").write_text(
                'class Versions:\n    CurrentVersion = "2020-07-15"\n'
                'class HttpHeaders:\n    Version = "x-ms-version"\n'
                'class StatusCodes:\n    Ok = 200\n    Conflict = 409\n'
                'class SubStatusCodes:\n    PartitionKeyMismatch = 1001\n'
                'class ResourceType:\n    Document = "docs"\n',
                encoding="utf-8",
            )
            (cosmos_dir / "_constants.py").write_text('class PatchOperationType:\n    Add = "add"\n', encoding="utf-8")
            cs_dir = tmp_path / "cosmos-cs" / "Microsoft.Azure.Cosmos" / "Direct" / "src" / "ServiceModel" / "Constants"
            cs_dir.mkdir(parents=True)
            (cs_dir / "HttpConstants.cs").write_text('public const string CurrentVersion = "2024-05-15";\n', encoding="utf-8")
            cosmos_ast = drift.extract_cosmos_sdk_contract(tmp_path / "cosmos-py", cosmos_dotnet_dir=tmp_path / "cosmos-cs")
            findings = drift.classify_live_drifts(lock, None, None, None, live_cosmos_ast=cosmos_ast)
            self.assertTrue(
                any(
                    f["tier"] == "B_SDK_WIRE"
                    and f["sdkLanguage"] == "dotnet"
                    and "HttpConstants.CurrentVersion" in f["summary"]
                    for f in findings
                )
            )

    def test_spdx_hardening_gpl_oasis_licence_and_typespecs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)

            gpl_dir = tmp_path / "gpl"
            gpl_dir.mkdir()
            (gpl_dir / "LICENSE").write_text("GNU General Public License v3", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "GENERAL PUBLIC LICENSE"):
                drift.validate_spdx_source("https://github.com/example/good.git", "MIT", repo_dir=gpl_dir)

            oasis_dir = tmp_path / "oasis"
            oasis_dir.mkdir()
            (oasis_dir / "LICENSE.APACHE").write_text("Published by OASIS Open.", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "OASIS"):
                drift.validate_spdx_source("https://github.com/example/good.git", "MIT", repo_dir=oasis_dir)

            licence_dir = tmp_path / "licence"
            licence_dir.mkdir()
            (licence_dir / "LICENCE").write_text("Server Side Public License v1", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "SERVER SIDE PUBLIC LICENSE"):
                drift.validate_spdx_source("https://github.com/example/good.git", "MIT", repo_dir=licence_dir)

        bad_lock = _make_minimal_lock()
        bad_lock["typeSpecs"]["BlobStorage"]["spdx"] = "AGPL-3.0"
        issues = drift.validate_lock_completeness(bad_lock, "both")
        self.assertTrue(any("typeSpecs" in i and "AGPL-3.0" in i for i in issues))

    def test_openai_json_allof_refs_cycle_guard_and_spec_resolution_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            spec = {
                "openapi": "3.1.0",
                "info": {"version": "2.3.0"},
                "paths": {
                    "/chat/completions": {"post": {"operationId": "createChatCompletion"}},
                    "/responses": {"post": {"operationId": "createResponse"}},
                },
                "components": {
                    "schemas": {
                        "BaseProps": {
                            "type": "object",
                            "properties": {"model": {"type": "string"}},
                        },
                        "CreateChatCompletionRequest": {
                            "allOf": [
                                {"$ref": "#/components/schemas/BaseProps"},
                                {
                                    "type": "object",
                                    "properties": {
                                        "messages": {"type": "array"},
                                        "stream": {"type": "boolean"},
                                        "tools": {"type": "array"},
                                    },
                                },
                            ]
                        },
                        "CycleA": {
                            "allOf": [
                                {"$ref": "#/components/schemas/CycleB"},
                                {"type": "object", "properties": {"a": {"type": "string"}}},
                            ]
                        },
                        "CycleB": {
                            "allOf": [
                                {"$ref": "#/components/schemas/CycleA"},
                                {"type": "object", "properties": {"b": {"type": "string"}}},
                            ]
                        },
                    }
                },
            }
            spec_file = tmp_path / "openapi.json"
            spec_file.write_text(json.dumps(spec), encoding="utf-8")

            # Passing directory or missing documented_spec.yml resolves to openapi.json
            self.assertEqual(drift._resolve_openai_spec_file(tmp_path), spec_file)
            self.assertEqual(drift._resolve_openai_spec_file(tmp_path / "documented_spec.yml"), spec_file)

            oa = drift.extract_openai_openapi_contract(tmp_path / "documented_spec.yml")
            self.assertEqual(oa["specFile"], "openapi.json")
            self.assertEqual(oa["version"], "2.3.0")
            self.assertEqual(oa["schemas"]["CreateChatCompletionRequest"], ["messages", "model", "stream", "tools"])
            self.assertEqual(oa["schemas"]["CycleA"], ["a", "b"])
            self.assertEqual(oa["schemas"]["CycleB"], ["a", "b"])

            # Fallback to openapi.yaml when openapi.json is absent
            yaml_dir = tmp_path / "yaml_only"
            yaml_dir.mkdir()
            yaml_file = yaml_dir / "openapi.yaml"
            yaml_file.write_text("openapi: 3.1.0\ninfo:\n  version: 2.4.0\npaths:\n  /embeddings:\n    post:\n      operationId: createEmbedding\n", encoding="utf-8")
            self.assertEqual(drift._resolve_openai_spec_file(yaml_dir), yaml_file)
            self.assertEqual(drift._resolve_openai_spec_file(yaml_dir / "documented_spec.yml"), yaml_file)
            oa_yaml = drift.extract_openai_openapi_contract(yaml_dir)
            self.assertEqual(oa_yaml["specFile"], "openapi.yaml")
            self.assertEqual(oa_yaml["version"], "2.4.0")


if __name__ == "__main__":
    unittest.main()
