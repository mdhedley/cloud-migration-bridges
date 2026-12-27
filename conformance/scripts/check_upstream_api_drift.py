#!/usr/bin/env python3
"""Multi-cloud upstream API specification, wire-contract & grammar drift engine (F31 + F45c).

Pure Python 3.12 standard library only (zero third-party pip dependencies required
at runtime or in tests; optional `botocore.session` import is strictly lazy inside
`load_botocore_snapshot()`).

Supports:
1. Default hermetic mode (PR CI & local):
   - Validates `conformance/vectors/upstream-spec-lock.json` v2.1 completeness,
     SPDX clean-room allowlist compliance (`Apache-2.0`, `MIT`, `MIT-0`, `BSD-3-Clause`;
     explicitly rejecting `oasis-tcs/odata-abnf`, `Azure/cosmos-sql-language-service`,
     `AGPL`, `GPL`, `SSPL`, `BSL`, `OASIS`), GCP alignment, and 100% manifest coverage.
2. Live / offline-fixture upstream drift mode (`--live-upstream` or `--update-lock`):
   - 3-tier classifier (`A_ADDITIVE`, `B_SDK_WIRE`, `C_CLOUD_SEMANTIC`, precedence C > B > A)
     emitting `drift.payload.v1` JSON inside `<!-- drift-payload-json: ... -->` and
     optional `--payload-out <path>`.
   - AWS Smithy 2.0 JSON AST (`--aws-smithy-dir`) + lazy `botocore` cross-check.
   - Non-Smithy wire-contract AST pinning: Cosmos DB NoSQL (`--cosmos-sdk-dir`),
     AMQP 1.0 Service Bus/Event Hubs (`--amqp-sdk-dir`), Azure Data-Plane TypeSpec
     (`.tsp` inside `--azure-specs-dir`), and OpenAI OpenAPI (`--openai-spec-file`).
   - 6 SQL/Query/Filter DSL grammar & built-in registry extractors:
     `cosmos-sql` (`--cosmos-dotnet-dir`), `ddb-partiql` (`--partiql-dir`),
     `sns-eventbridge-pattern` (`--event-ruler-dir`), `ddb-expr` (`--aws-go-sdk-dir`),
     `table-odata` & `sb-sql92` (`--azure-dotnet-sdk-dir`).
3. Deterministic Class-A scaffolding (`--scaffold-unsupported-ops`):
   - Resolves owning manifest across all 11 manifests (including combined multi-bridge
     manifests), populates `manifest["upstreamClassifications"][serviceKey][opName]`
     (`ddl_guarded` for control-plane prefixes, `unsupported` + remediation for
     data-plane ops) without altering `operations[]`, and syncs `embedded/`.
"""

from __future__ import annotations

import argparse
import ast
import hashlib
import json
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
from typing import Any

LOCK_SCHEMA_VERSION = "2.1"
DRIFT_PAYLOAD_SCHEMA_VERSION = "drift.payload.v1"

DRIFT_TIER_ORDER: dict[str, int] = {
    "A_ADDITIVE": 1,
    "B_SDK_WIRE": 2,
    "C_CLOUD_SEMANTIC": 3,
}

ALLOWED_SPDX_LICENSES: frozenset[str] = frozenset(
    {"Apache-2.0", "MIT", "MIT-0", "BSD-3-Clause"}
)
PROHIBITED_LICENSE_TOKENS: tuple[str, ...] = ("AGPL", "GPL", "SSPL", "BSL", "OASIS")
PROHIBITED_UPSTREAM_REPOS: tuple[str, ...] = (
    "oasis-tcs/odata-abnf",
    "azure/cosmos-sql-language-service",
    "scylladb/scylla",
    "alternator",
)
PROHIBITED_LICENSE_TEXT_MARKERS: tuple[str, ...] = (
    "AFFERO GENERAL PUBLIC",
    "GENERAL PUBLIC LICENSE",
    "AGPL",
    "SERVER SIDE PUBLIC LICENSE",
    "SSPL",
    "BUSINESS SOURCE LICENSE",
    "OASIS IPR",
)

CONTROL_PLANE_OP_PREFIXES: tuple[str, ...] = (
    "Create",
    "Delete",
    "Update",
    "Tag",
    "Untag",
    "Register",
    "Deregister",
)
CONTROL_PLANE_PUT_POLICY_RE = re.compile(r"^Put.*Policy$")
DEFAULT_UNSUPPORTED_REMEDIATION = (
    "Use Terraform/native GCP IAM or open an operation-request issue."
)

TRACKED_AWS_SERVICES: tuple[str, ...] = (
    "dynamodb",
    "dynamodbstreams",
    "sqs",
    "sns",
    "events",
    "kinesis",
    "s3",
    "secretsmanager",
    "ssm",
    "kms",
    "sts",
    "bedrock-runtime",
    "bedrock",
    "stepfunctions",
    "cognito-idp",
    "cognito-identity",
)

AWS_SERVICE_ALIASES: dict[str, str] = {
    "states": "stepfunctions",
    "sfn": "stepfunctions",
    "cognito-identity-provider": "cognito-idp",
}

SMITHY_SERVICE_DIR_CANDIDATES: dict[str, tuple[str, ...]] = {
    "events": ("eventbridge", "events"),
    "stepfunctions": ("sfn", "states", "stepfunctions"),
    "cognito-idp": ("cognito-identity-provider", "cognito-idp"),
    "cognito-identity": ("cognito-identity",),
    "dynamodbstreams": ("dynamodb-streams", "dynamodbstreams"),
    "secretsmanager": ("secrets-manager", "secretsmanager"),
    "bedrock-runtime": ("bedrock-runtime",),
    "bedrock": ("bedrock",),
}

AZURE_OPENAPI_SPECS: dict[str, dict[str, str]] = {
    "storage-blob": {
        "serviceArea": "storage",
        "dir": "specification/storage/data-plane/BlobStorage/stable",
        "file": "blob.json",
    },
    "storage-queue": {
        "serviceArea": "storage",
        "dir": "specification/storage/data-plane/QueueStorage/stable",
        "file": "queue.json",
    },
    "cosmos-table": {
        "serviceArea": "cosmos-db",
        "dir": "specification/cosmos-db/data-plane/Tables/stable",
        "file": "table.json",
    },
    "servicebus-admin": {
        "serviceArea": "servicebus",
        "dir": "specification/servicebus/data-plane/ServiceBus/stable",
        "file": "servicebus.json",
    },
    "eventgrid": {
        "serviceArea": "eventgrid",
        "dir": "specification/eventgrid/data-plane/EventGrid/stable",
        "file": "EventGrid.json",
    },
    "eventgrid-namespaces": {
        "serviceArea": "eventgrid",
        "dir": "specification/eventgrid/data-plane/EventGridNamespace/stable",
        "file": "EventGrid.json",
    },
    "keyvault-secrets": {
        "serviceArea": "keyvault",
        "dir": "specification/keyvault/data-plane/Secrets/stable",
        "file": "secrets.json",
    },
    "keyvault-keys": {
        "serviceArea": "keyvault",
        "dir": "specification/keyvault/data-plane/Keys/stable",
        "file": "keys.json",
    },
    "keyvault-certificates": {
        "serviceArea": "keyvault",
        "dir": "specification/keyvault/data-plane/Certificates/stable",
        "file": "certificates.json",
    },
    "appconfiguration": {
        "serviceArea": "azconfig",
        "dir": "specification/appconfiguration/data-plane/AppConfiguration/stable",
        "file": "appconfiguration.json",
    },
}

AZURE_TYPESPEC_AREAS: tuple[tuple[str, str], ...] = (
    ("BlobStorage", "specification/storage/data-plane"),
    ("KeyVault", "specification/keyvault/data-plane"),
    ("AppConfiguration", "specification/appconfiguration/data-plane"),
    ("EventGrid", "specification/eventgrid/data-plane"),
    ("OpenAIInference", "specification/cognitiveservices/data-plane"),
    ("Tables", "specification/cosmos-db/data-plane"),
)

REQUIRED_AZURE_SERVICE_AREAS: tuple[str, ...] = (
    "cosmos-db",
    "servicebus",
    "eventgrid",
    "eventhubs",
    "storage",
    "keyvault",
    "azconfig",
)

DEFAULT_AZURE_SUPPLEMENTAL_CONTRACTS: dict[str, dict[str, Any]] = {
    "azure:cosmos-nosql:2020-07-15": {
        "service": "cosmos-nosql",
        "serviceArea": "cosmos-db",
        "source": "supplemental-data-plane-contract",
        "latestStableVersion": "2020-07-15",
        "xMsVersion": "2020-07-15",
        "requiredHeaders": [
            "x-ms-continuation",
            "x-ms-date",
            "x-ms-documentdb-isquery",
            "x-ms-documentdb-partitionkey",
            "x-ms-documentdb-query-enablecrosspartition",
            "x-ms-version",
        ],
        "errorSchemas": ["CosmosErrorResponse"],
        "operationCount": 15,
        "operations": [
            "CreateContainer",
            "CreateDatabase",
            "CreateItem",
            "DeleteItem",
            "ExecuteStoredProcedure",
            "GetDatabaseAccount",
            "PatchItem",
            "QueryItems",
            "ReadChangeFeed",
            "ReadContainer",
            "ReadItem",
            "ReadPartitionKeyRanges",
            "ReplaceItem",
            "TransactionalBatch",
            "UpsertItem",
        ],
    },
    "azure:servicebus-runtime:2021-05": {
        "service": "servicebus-runtime",
        "serviceArea": "servicebus",
        "source": "supplemental-data-plane-contract",
        "latestStableVersion": "2021-05",
        "xMsVersion": "",
        "requiredHeaders": [
            "BrokerProperties",
            "ServiceBusSupplementaryAuthorization",
        ],
        "errorSchemas": ["AmqpError", "ServiceBusMessagingError"],
        "operationCount": 11,
        "operations": [
            "AbandonMessage",
            "AcceptNextSession",
            "CompleteMessage",
            "CrossEntityTransaction",
            "DeadLetterMessage",
            "PeekMessages",
            "ReceiveMessages",
            "RenewMessageLock",
            "ScheduleMessages",
            "SendMessage",
            "SendMessageBatch",
        ],
    },
    "azure:eventhubs:2021-11": {
        "service": "eventhubs",
        "serviceArea": "eventhubs",
        "source": "supplemental-data-plane-contract",
        "latestStableVersion": "2021-11",
        "xMsVersion": "",
        "requiredHeaders": [
            "amqp-target",
            "x-opt-offset",
            "x-opt-sequence-number",
        ],
        "errorSchemas": ["AmqpError"],
        "operationCount": 6,
        "operations": [
            "EventHubsCaptureAvroParquet",
            "GetEventHubProperties",
            "GetPartitionProperties",
            "ReadEvents",
            "SendEventBatch",
            "UpdateCheckpoint",
        ],
    },
    "azure:openai:2024-10-21": {
        "service": "openai",
        "serviceArea": "openai",
        "source": "supplemental-data-plane-contract",
        "latestStableVersion": "2024-10-21",
        "xMsVersion": "",
        "requiredHeaders": ["api-key"],
        "errorSchemas": ["AzureOpenAIError"],
        "operationCount": 3,
        "operations": [
            "ChatCompletionsCreate",
            "EmbeddingsCreate",
            "ResponsesCreate",
        ],
    },
}

VALID_STATUSES: frozenset[str] = frozenset(
    {"supported", "discovery_only", "ddl_guarded", "dev_only", "unsupported"}
)

SUBSERVICE_TO_LOCK_SERVICES: dict[str, tuple[str, ...]] = {
    "DynamoDB": ("aws:dynamodb",),
    "DynamoDBStreams": ("aws:dynamodbstreams",),
    "EventBridge": ("aws:events",),
    "Kinesis": ("aws:kinesis",),
    "SQS": ("aws:sqs",),
    "SNS": ("aws:sns",),
    "S3": ("aws:s3",),
    "SecretsManager": ("aws:secretsmanager",),
    "SSMParameterStore": ("aws:ssm",),
    "KMS": ("aws:kms",),
    "SecretsAndKMS": ("aws:secretsmanager", "aws:kms"),
    "BedrockRuntime": ("aws:bedrock-runtime",),
    "BedrockControlPlane": ("aws:bedrock",),
    "StepFunctions": ("aws:stepfunctions",),
    "CognitoUserPools": ("aws:cognito-idp",),
    "CognitoIdentity": ("aws:cognito-identity",),
    "STS": ("aws:sts",),
    "CosmosNoSQL": ("azure:cosmos-nosql",),
    "AzureTableAPI": ("azure:cosmos-table",),
    "EventGrid": ("azure:eventgrid",),
    "EventGridNamespaces": ("azure:eventgrid-namespaces",),
    "EventHubs": ("azure:eventhubs",),
    "ServiceBus": ("azure:servicebus-runtime", "azure:servicebus-admin"),
    "QueueStorage": ("azure:storage-queue",),
    "AzureBlob": ("azure:storage-blob",),
    "AzureKeyVault": (
        "azure:keyvault-secrets",
        "azure:keyvault-keys",
        "azure:keyvault-certificates",
    ),
    "AzureAppConfig": ("azure:appconfiguration",),
    "AzureOpenAI": ("azure:openai",),
}

LOCK_SERVICE_TO_BRIDGE_SLUG: dict[str, str] = {
    "aws:dynamodb": "aws-dynamodb",
    "aws:dynamodbstreams": "aws-dynamodb",
    "aws:events": "aws-eventbridge",
    "aws:kinesis": "aws-kinesis",
    "aws:sns": "aws-sqs-sns",
    "aws:sqs": "aws-sqs-sns",
    "aws:s3": "aws-s3-advanced",
    "aws:secretsmanager": "secrets-config-kms",
    "aws:ssm": "secrets-config-kms",
    "aws:kms": "secrets-config-kms",
    "aws:bedrock": "genai-bedrock-aoai",
    "aws:bedrock-runtime": "genai-bedrock-aoai",
    "aws:stepfunctions": "workflows-stepfunctions",
    "aws:cognito-idp": "identity-cognito-entra",
    "aws:cognito-identity": "identity-cognito-entra",
    "aws:sts": "identity-cognito-entra",
    "azure:cosmos-nosql": "azure-cosmos-nosql",
    "azure:cosmos-table": "azure-cosmos-nosql",
    "azure:eventgrid": "azure-eventgrid",
    "azure:eventgrid-namespaces": "azure-eventgrid",
    "azure:eventhubs": "azure-eventhubs",
    "azure:servicebus-admin": "azure-servicebus-queues",
    "azure:servicebus-runtime": "azure-servicebus-queues",
    "azure:storage-queue": "azure-servicebus-queues",
    "azure:storage-blob": "azure-blob-storage",
    "azure:keyvault-secrets": "secrets-config-kms",
    "azure:keyvault-keys": "secrets-config-kms",
    "azure:keyvault-certificates": "secrets-config-kms",
    "azure:appconfiguration": "secrets-config-kms",
    "azure:openai": "genai-bedrock-aoai",
}

AZURE_SPARSE_DIRS: tuple[str, ...] = (
    "specification/storage/data-plane",
    "specification/cosmos-db/data-plane",
    "specification/servicebus/data-plane",
    "specification/eventgrid/data-plane",
    "specification/keyvault/data-plane",
    "specification/appconfiguration/data-plane",
    "specification/cognitiveservices/data-plane",
)

UPSTREAM_REPO_SPECS: dict[str, dict[str, Any]] = {
    "aws-smithy": {
        "repo": "https://github.com/aws/api-models-aws.git",
        "spdx": "Apache-2.0",
        "sparse_paths": ["models"],
    },
    "azure-sdk-for-python": {
        "repo": "https://github.com/Azure/azure-sdk-for-python.git",
        "spdx": "MIT",
        "sparse_paths": [
            "sdk/cosmos/azure-cosmos/azure/cosmos",
            "sdk/servicebus/azure-servicebus/azure/servicebus/_common",
            "sdk/eventhub/azure-eventhub/azure/eventhub",
        ],
    },
    "openai-openapi": {
        "repo": "https://github.com/openai/openai-openapi.git",
        "spdx": "MIT",
        "sparse_paths": ["/openapi.json", "/openapi.yaml", "/documented_spec.yml", "/LICENSE*", "/LICENCE*"],
        "no_cone": True,
    },
    "azure-cosmos-dotnet-v3": {
        "repo": "https://github.com/Azure/azure-cosmos-dotnet-v3.git",
        "spdx": "MIT",
        "sparse_paths": [
            "Microsoft.Azure.Cosmos/Direct/src/ServiceModel/Constants",
            "Microsoft.Azure.Cosmos/src/Query/Core",
            "Microsoft.Azure.Cosmos/src/SqlObjects",
            "Microsoft.Azure.Cosmos/src/Linq/BuiltinFunctions",
        ],
    },
    "partiql-lang-kotlin": {
        "repo": "https://github.com/partiql/partiql-lang-kotlin.git",
        "spdx": "Apache-2.0",
        "sparse_paths": ["partiql-parser/src/main/antlr"],
    },
    "event-ruler": {
        "repo": "https://github.com/aws/event-ruler.git",
        "spdx": "Apache-2.0",
        "sparse_paths": [
            "src/main/software/amazon/event/ruler",
            "src/test/resources",
        ],
    },
    "aws-sdk-go-v2": {
        "repo": "https://github.com/aws/aws-sdk-go-v2.git",
        "spdx": "Apache-2.0",
        "sparse_paths": ["feature/dynamodb/expression"],
    },
    "azure-sdk-for-net": {
        "repo": "https://github.com/Azure/azure-sdk-for-net.git",
        "spdx": "MIT",
        "sparse_paths": [
            "sdk/tables/Azure.Data.Tables/src",
            "sdk/servicebus/Azure.Messaging.ServiceBus/src/Administration/Rules",
        ],
    },
}

# DynamoDB PartiQL subset filter (prevents Redshift/Iceberg/DDL drift noise)
PARTIQL_EXCLUDED_TOKENS: frozenset[str] = frozenset(
    {
        "REDSHIFT",
        "ICEBERG",
        "CREATE",
        "DROP",
        "ALTER",
        "TRUNCATE",
        "GRANT",
        "REVOKE",
        "VACUUM",
        "COPY",
        "UNLOAD",
        "TABLE",
        "EXTERNAL",
        "DATABASE",
        "MERGE",
        "PIVOT",
        "UNPIVOT",
        "LET",
        "EXEC",
        "EXPLAIN",
        "GRAPH",
        "CATALOG",
        "SCHEMA",
        "INDEX",
        "VIEW",
    }
)
PARTIQL_DDB_RULE_PREFIXES: tuple[str, ...] = (
    "dml",
    "select",
    "insert",
    "update",
    "delete",
    "returning",
    "where",
    "order",
    "expr",
    "set",
    "remove",
    "value",
    "path",
    "function",
    "literal",
    "parameter",
    "projection",
)


def validate_spdx_source(
    repo: str,
    spdx: str,
    sha: str = "",
    repo_dir: pathlib.Path | None = None,
    require_sha: bool = False,
) -> None:
    """Enforce GOVERNANCE.md clean-room SPDX allowlist & blocklist firewall."""
    repo_low = str(repo or "").strip().lower()
    for bad in PROHIBITED_UPSTREAM_REPOS:
        if bad in repo_low:
            raise ValueError(
                f"GOVERNANCE SPDX firewall rejected prohibited upstream repository: {repo}"
            )
    spdx_str = str(spdx or "").strip()
    spdx_up = spdx_str.upper()
    for bad_tok in PROHIBITED_LICENSE_TOKENS:
        if bad_tok in spdx_up:
            raise ValueError(
                f"GOVERNANCE SPDX firewall rejected prohibited license {spdx_str!r} for {repo}"
            )
    if spdx_str not in ALLOWED_SPDX_LICENSES:
        raise ValueError(
            f"GOVERNANCE SPDX firewall rejected license {spdx_str!r} for {repo}; "
            f"allowed: {sorted(ALLOWED_SPDX_LICENSES)}"
        )
    if sha or require_sha:
        if not re.fullmatch(r"[0-9a-f]{40}", str(sha or "")):
            raise ValueError(
                f"Upstream commit SHA must be 40 lowercase hex chars, got {sha!r} for {repo}"
            )
    if repo_dir is not None and repo_dir.is_dir():
        for lic_path in sorted(repo_dir.iterdir()):
            if not lic_path.is_file():
                continue
            if not lic_path.name.upper().startswith(("LICENSE", "LICENCE", "COPYING")):
                continue
            txt_up = lic_path.read_text(encoding="utf-8", errors="replace").upper()
            for marker in PROHIBITED_LICENSE_TEXT_MARKERS:
                if marker in txt_up:
                    raise ValueError(
                        f"GOVERNANCE SPDX firewall detected prohibited license marker {marker!r} in {lic_path}"
                    )
            if re.search(r"\bOASIS\b", txt_up):
                raise ValueError(
                    f"GOVERNANCE SPDX firewall detected prohibited license marker 'OASIS' in {lic_path}"
                )


def _git_head_sha(repo_dir: pathlib.Path) -> str:
    if not (repo_dir / ".git").exists():
        return ""
    res = subprocess.run(
        ["git", "-C", str(repo_dir), "rev-parse", "HEAD"],
        check=False,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    if res.returncode == 0:
        sha = res.stdout.strip()
        if re.fullmatch(r"[0-9a-f]{40}", sha):
            return sha
    return ""


def _sparse_clone_repo(dest_dir: pathlib.Path, key: str) -> pathlib.Path:
    spec = UPSTREAM_REPO_SPECS[key]
    validate_spdx_source(spec["repo"], spec["spdx"])
    repo_dir = dest_dir / key
    subprocess.run(
        [
            "git",
            "clone",
            "--depth=1",
            "--filter=blob:none",
            "--sparse",
            spec["repo"],
            str(repo_dir),
        ],
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    sparse_paths = list(spec["sparse_paths"])
    use_no_cone = bool(spec.get("no_cone")) or any(
        p.startswith("/") or "*" in p or "." in pathlib.PurePosixPath(p).name
        for p in sparse_paths
    )
    sparse_cmd = ["git", "-C", str(repo_dir), "sparse-checkout", "set"]
    if use_no_cone:
        sparse_cmd.append("--no-cone")
    sparse_cmd.extend(sparse_paths)
    subprocess.run(
        sparse_cmd,
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    validate_spdx_source(spec["repo"], spec["spdx"], repo_dir=repo_dir)
    return repo_dir


def _version_sort_key(ver: str) -> tuple[int, tuple[int, ...], str]:
    """Sort date versions (YYYY-MM-DD / YYYY-MM) cleanly ahead of semver (7.5, 7.6)."""
    parts = ver.split("-")
    if len(parts) >= 2 and all(p.isdigit() for p in parts) and len(parts[0]) == 4:
        return (1, tuple(int(p) for p in parts), ver)
    dot_parts = ver.split(".")
    if all(p.isdigit() for p in dot_parts):
        return (0, tuple(int(p) for p in dot_parts), ver)
    return (0, (0,), ver)


def _pick_latest_version_dir(base_dir: pathlib.Path, spec_filename: str) -> tuple[str, pathlib.Path]:
    if not base_dir.is_dir():
        raise FileNotFoundError(f"Azure spec directory not found: {base_dir}")
    candidates: list[tuple[tuple[int, tuple[int, ...], str], str, pathlib.Path]] = []
    for child in base_dir.iterdir():
        if not child.is_dir():
            continue
        spec_file = child / spec_filename
        if spec_file.is_file():
            candidates.append((_version_sort_key(child.name), child.name, spec_file))
    if not candidates:
        raise FileNotFoundError(f"No {spec_filename} found under {base_dir}")
    candidates.sort(key=lambda item: item[0])
    _, ver, spec_file = candidates[-1]
    return ver, spec_file


def extract_azure_openapi_spec(
    spec_file: pathlib.Path,
    spec_rel: str,
    service_name: str,
    service_area: str,
    version_name: str,
) -> dict[str, Any]:
    data = json.loads(spec_file.read_text(encoding="utf-8"))
    op_ids: set[str] = set()
    headers: set[str] = set()
    x_ms_versions: set[str] = set()

    def _collect_param(param: Any) -> None:
        if not isinstance(param, dict):
            return
        if param.get("in") == "header":
            hname = str(param.get("name", "")).lower()
            if hname.startswith("x-ms-"):
                headers.add(hname)
            if hname == "x-ms-version":
                for val in param.get("enum", []) or []:
                    x_ms_versions.add(str(val))
                if param.get("default"):
                    x_ms_versions.add(str(param["default"]))

    for param in (data.get("parameters") or {}).values():
        _collect_param(param)

    for section in ("paths", "x-ms-paths"):
        paths_obj = data.get(section) or {}
        if not isinstance(paths_obj, dict):
            continue
        for path_item in paths_obj.values():
            if not isinstance(path_item, dict):
                continue
            for param in path_item.get("parameters") or []:
                _collect_param(param)
            for method, op_obj in path_item.items():
                if method.lower() not in ("get", "post", "put", "delete", "patch", "head", "options"):
                    continue
                if not isinstance(op_obj, dict):
                    continue
                oid = op_obj.get("operationId")
                if oid:
                    op_ids.add(str(oid))
                for param in op_obj.get("parameters") or []:
                    _collect_param(param)

    error_schemas = sorted(
        k for k in (data.get("definitions") or {}).keys() if "error" in str(k).lower()
    )
    info_ver = str((data.get("info") or {}).get("version") or version_name)
    x_ms_version = sorted(x_ms_versions)[-1] if x_ms_versions else (info_ver if "x-ms-version" in headers else "")
    ops_sorted = sorted(op_ids)
    return {
        "service": service_name,
        "serviceArea": service_area,
        "source": "azure-rest-api-specs",
        "specPath": spec_rel,
        "latestStableVersion": info_ver,
        "xMsVersion": x_ms_version,
        "requiredHeaders": sorted(headers),
        "errorSchemas": error_schemas,
        "operationCount": len(ops_sorted),
        "operations": ops_sorted,
    }


def extract_azure_typespec_contracts(azure_specs_dir: pathlib.Path) -> dict[str, dict[str, Any]]:
    """Scan Azure data-plane directories for TypeSpec (`main.tsp` / `client.tsp`) definitions."""
    results: dict[str, dict[str, Any]] = {}
    for area_name, rel_root in AZURE_TYPESPEC_AREAS:
        search_root = azure_specs_dir / rel_root
        if not search_root.is_dir():
            continue
        tsp_files: list[pathlib.Path] = []
        for pattern in ("main.tsp", "client.tsp"):
            for fp in sorted(search_root.rglob(pattern)):
                if area_name.lower() in str(fp.relative_to(search_root)).lower() or (
                    area_name == "OpenAIInference" and "openai" in str(fp).lower()
                ):
                    tsp_files.append(fp)
        if not tsp_files:
            continue
        files_rel: list[str] = []
        routes: set[str] = set()
        ops: set[str] = set()
        versions: set[str] = set()
        for fp in tsp_files:
            files_rel.append(str(fp.relative_to(azure_specs_dir)).replace("\\", "/"))
            txt = fp.read_text(encoding="utf-8", errors="replace")
            for m in re.finditer(r'@route\(\s*"([^"]+)"\s*\)', txt):
                routes.add(m.group(1))
            for m in re.finditer(r'\bop\s+([A-Za-z_][A-Za-z0-9_]*)(?:\s*(?:<|\()|\s+is\b)', txt):
                ops.add(m.group(1))
            ver_block = re.search(r'\benum\s+Versions\s*\{([^}]*)\}', txt, re.DOTALL)
            if ver_block:
                for vm in re.finditer(r'"([^"]+)"', ver_block.group(1)):
                    versions.add(vm.group(1))
        results[area_name] = {
            "spdx": "MIT",
            "files": sorted(set(files_rel)),
            "routes": sorted(routes),
            "operations": sorted(ops),
            "versions": sorted(versions),
        }
    return results


def clone_azure_specs(dest_dir: pathlib.Path) -> pathlib.Path:
    repo_dir = dest_dir / "azure-rest-api-specs"
    validate_spdx_source("https://github.com/Azure/azure-rest-api-specs.git", "MIT")
    subprocess.run(
        [
            "git",
            "clone",
            "--depth=1",
            "--filter=blob:none",
            "--sparse",
            "https://github.com/Azure/azure-rest-api-specs.git",
            str(repo_dir),
        ],
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    subprocess.run(
        ["git", "-C", str(repo_dir), "sparse-checkout", "set", *AZURE_SPARSE_DIRS],
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    validate_spdx_source("https://github.com/Azure/azure-rest-api-specs.git", "MIT", repo_dir=repo_dir)
    return repo_dir


def load_azure_snapshot(
    azure_specs_dir: pathlib.Path,
    existing_lock: dict[str, Any] | None = None,
) -> dict[str, dict[str, Any]]:
    validate_spdx_source("https://github.com/Azure/azure-rest-api-specs.git", "MIT", repo_dir=azure_specs_dir)
    snapshot: dict[str, dict[str, Any]] = {}
    for svc_name, cfg in sorted(AZURE_OPENAPI_SPECS.items()):
        ver, spec_file = _pick_latest_version_dir(azure_specs_dir / cfg["dir"], cfg["file"])
        spec_rel = str(spec_file.relative_to(azure_specs_dir)).replace("\\", "/")
        entry = extract_azure_openapi_spec(
            spec_file=spec_file,
            spec_rel=spec_rel,
            service_name=svc_name,
            service_area=cfg["serviceArea"],
            version_name=ver,
        )
        snapshot[f"azure:{svc_name}:{entry['latestStableVersion']}"] = entry

    # Preserve or seed supplemental non-OpenAPI data-plane contracts
    for k, default_entry in DEFAULT_AZURE_SUPPLEMENTAL_CONTRACTS.items():
        if existing_lock and k in existing_lock and isinstance(existing_lock[k], dict):
            snapshot[k] = dict(existing_lock[k])
        else:
            snapshot[k] = dict(default_entry)
    return snapshot


def _smithy_protocol_short_name(trait_id: str) -> str:
    mapping = {
        "aws.protocols#awsJson1_0": "json",
        "aws.protocols#awsJson1_1": "json",
        "aws.protocols#restJson1": "rest-json",
        "aws.protocols#restXml": "rest-xml",
        "aws.protocols#awsQuery": "query",
        "aws.protocols#ec2Query": "ec2",
        "smithy.protocols#rpcv2Cbor": "smithy-rpc-v2-cbor",
    }
    return mapping.get(trait_id, trait_id.split("#", 1)[-1])


def _find_smithy_model_file(smithy_dir: pathlib.Path, svc: str) -> pathlib.Path | None:
    models_root = smithy_dir / "models"
    if not models_root.is_dir():
        return None
    candidates = SMITHY_SERVICE_DIR_CANDIDATES.get(svc, (svc,))
    for cname in candidates:
        svc_dir = models_root / cname / "service"
        if not svc_dir.is_dir():
            continue
        ver_dirs = [d for d in svc_dir.iterdir() if d.is_dir()]
        if not ver_dirs:
            continue
        ver_dirs.sort(key=lambda d: _version_sort_key(d.name))
        latest_dir = ver_dirs[-1]
        json_files = sorted(latest_dir.glob("*.json"))
        if json_files:
            return json_files[0]
    return None


def load_aws_smithy_snapshot(smithy_dir: pathlib.Path) -> dict[str, dict[str, Any]]:
    """Extract AWS service contracts from official Smithy 2.0 JSON AST (`aws/api-models-aws`)."""
    validate_spdx_source("https://github.com/aws/api-models-aws.git", "Apache-2.0", repo_dir=smithy_dir)
    commit_sha = _git_head_sha(smithy_dir)
    snapshot: dict[str, dict[str, Any]] = {}

    for svc in TRACKED_AWS_SERVICES:
        model_file = _find_smithy_model_file(smithy_dir, svc)
        if model_file is None:
            continue
        ast_data = json.loads(model_file.read_text(encoding="utf-8"))
        shapes = ast_data.get("shapes") or {}
        svc_shape_id = ""
        svc_shape: dict[str, Any] = {}
        for sid, sdef in shapes.items():
            if isinstance(sdef, dict) and sdef.get("type") == "service":
                svc_shape_id = sid
                svc_shape = sdef
                break
        if not svc_shape:
            continue

        api_version = str(svc_shape.get("version") or model_file.parent.name)
        svc_traits = svc_shape.get("traits") or {}
        smithy_protocols = [
            t for t in svc_traits.keys() if t.startswith(("smithy.protocols#", "aws.protocols#"))
        ]
        short_protocols = [_smithy_protocol_short_name(t) for t in smithy_protocols]

        target_prefix = ""
        if svc_shape_id:
            ns_part, name_part = svc_shape_id.split("#", 1) if "#" in svc_shape_id else ("", svc_shape_id)
            if any(p in smithy_protocols for p in ("aws.protocols#awsJson1_0", "aws.protocols#awsJson1_1")):
                target_prefix = name_part or ns_part

        # Collect operations from service shape + attached resources recursively
        op_shape_ids: set[str] = set()
        for ref in svc_shape.get("operations") or []:
            if isinstance(ref, dict) and ref.get("target"):
                op_shape_ids.add(str(ref["target"]))

        seen_resources: set[str] = set()
        resource_queue: list[str] = [
            str(ref["target"])
            for ref in (svc_shape.get("resources") or [])
            if isinstance(ref, dict) and ref.get("target")
        ]
        while resource_queue:
            res_id = resource_queue.pop(0)
            if res_id in seen_resources:
                continue
            seen_resources.add(res_id)
            res_def = shapes.get(res_id)
            if not isinstance(res_def, dict):
                continue
            for key in ("create", "put", "read", "update", "delete", "list"):
                ref = res_def.get(key)
                if isinstance(ref, dict) and ref.get("target"):
                    op_shape_ids.add(str(ref["target"]))
            for list_key in ("operations", "collectionOperations"):
                for ref in res_def.get(list_key) or []:
                    if isinstance(ref, dict) and ref.get("target"):
                        op_shape_ids.add(str(ref["target"]))
            for ref in res_def.get("resources") or []:
                if isinstance(ref, dict) and ref.get("target"):
                    resource_queue.append(str(ref["target"]))

        op_names: list[str] = []
        http_error_codes: dict[str, dict[str, Any]] = {}
        bound_headers: dict[str, dict[str, Any]] = {}
        http_checksum_traits: dict[str, dict[str, Any]] = {}

        for op_id in sorted(op_shape_ids):
            op_name = op_id.split("#", 1)[-1]
            op_names.append(op_name)
            op_def = shapes.get(op_id)
            if not isinstance(op_def, dict):
                continue
            op_traits = op_def.get("traits") or {}

            # Errors -> smithy.api#httpError + smithy.api#retryable
            for err_ref in op_def.get("errors") or []:
                if not isinstance(err_ref, dict) or not err_ref.get("target"):
                    continue
                err_id = str(err_ref["target"])
                err_name = err_id.split("#", 1)[-1]
                err_def = shapes.get(err_id) or {}
                err_traits = err_def.get("traits") or {}
                http_err = err_traits.get("smithy.api#httpError")
                retryable = err_traits.get("smithy.api#retryable")
                if http_err is not None or retryable is not None:
                    http_error_codes[err_name] = {
                        "httpError": http_err,
                        "retryable": retryable,
                    }

            # Bound headers & checksum traits
            op_http_headers: list[str] = []
            op_prefix_headers: list[str] = []
            op_idempotency: list[str] = []

            hc_trait = op_traits.get("aws.protocols#httpChecksum")
            if isinstance(hc_trait, dict):
                normalized_hc = {k: (list(v) if isinstance(v, list) else v) for k, v in sorted(hc_trait.items())}
                http_checksum_traits[op_name] = normalized_hc

            in_ref = op_def.get("input")
            if isinstance(in_ref, dict) and in_ref.get("target"):
                in_def = shapes.get(str(in_ref["target"])) or {}
                for mem_name, mem_def in sorted((in_def.get("members") or {}).items()):
                    if not isinstance(mem_def, dict):
                        continue
                    mtraits = mem_def.get("traits") or {}
                    if "smithy.api#httpHeader" in mtraits:
                        op_http_headers.append(str(mtraits["smithy.api#httpHeader"]).lower())
                    if "smithy.api#httpPrefixHeaders" in mtraits:
                        op_prefix_headers.append(str(mtraits["smithy.api#httpPrefixHeaders"]).lower())
                    if "smithy.api#idempotencyToken" in mtraits:
                        op_idempotency.append(mem_name)

            if op_http_headers or op_prefix_headers or hc_trait is not None or op_idempotency:
                bh: dict[str, Any] = {}
                if op_http_headers:
                    bh["httpHeaders"] = sorted(set(op_http_headers))
                if op_prefix_headers:
                    bh["httpPrefixHeaders"] = sorted(set(op_prefix_headers))
                if hc_trait is not None:
                    bh["httpChecksum"] = http_checksum_traits.get(op_name, {})
                if op_idempotency:
                    bh["idempotencyTokenMembers"] = sorted(set(op_idempotency))
                bound_headers[op_name] = bh

        op_names_sorted = sorted(set(op_names))
        rel_model = str(model_file.relative_to(smithy_dir)).replace("\\", "/")
        entry: dict[str, Any] = {
            "service": svc,
            "protocol": short_protocols[0] if short_protocols else "",
            "protocols": short_protocols,
            "targetPrefix": target_prefix,
            "httpChecksumTraits": http_checksum_traits,
            "smithyCommitSha": commit_sha,
            "smithyModelPath": rel_model,
            "smithyProtocols": smithy_protocols,
            "httpErrorCodes": dict(sorted(http_error_codes.items())),
            "boundHeaders": dict(sorted(bound_headers.items())),
            "operationCount": len(op_names_sorted),
            "operations": op_names_sorted,
        }
        if svc == "stepfunctions":
            entry["aliases"] = ["states"]
        snapshot[f"aws:{svc}:{api_version}"] = entry

    return snapshot


def load_botocore_snapshot() -> dict[str, dict[str, Any]]:
    import botocore.session  # type: ignore

    sess = botocore.session.get_session()
    snapshot: dict[str, dict[str, Any]] = {}
    for svc in TRACKED_AWS_SERVICES:
        model = sess.get_service_model(svc)
        meta = model.metadata
        protocols = meta.get("protocols")
        if not protocols:
            proto = meta.get("protocol")
            protocols = [proto] if proto else []
        http_checksum_traits: dict[str, dict[str, Any]] = {}
        raw_op_names: Any = model.operation_names
        op_names_sorted: list[str] = sorted(raw_op_names)
        for op_name in op_names_sorted:
            op_model = model.operation_model(op_name)
            hc = getattr(op_model, "http_checksum", None)
            if hc:
                normalized_hc: dict[str, Any] = {}
                for hk, hv in sorted(hc.items()):
                    if isinstance(hv, list):
                        normalized_hc[hk] = list(hv)
                    else:
                        normalized_hc[hk] = hv
                http_checksum_traits[op_name] = normalized_hc

        entry: dict[str, Any] = {
            "service": svc,
            "protocol": meta.get("protocol"),
            "protocols": list(protocols),
            "targetPrefix": meta.get("targetPrefix", ""),
            "checksumFormat": meta.get("checksumFormat", ""),
            "httpChecksumTraits": http_checksum_traits,
            "operationCount": len(op_names_sorted),
            "operations": op_names_sorted,
        }
        if svc == "stepfunctions":
            entry["aliases"] = ["states"]
        snapshot[f"aws:{svc}:{model.api_version}"] = entry
    return snapshot


def _ast_extract_class_constants(
    py_file: pathlib.Path, target_classes: set[str] | None = None
) -> dict[str, dict[str, Any]]:
    """Extract constant attributes inside Python classes via stdlib `ast.parse()`."""
    tree = ast.parse(py_file.read_text(encoding="utf-8-sig"), filename=str(py_file))
    out: dict[str, dict[str, Any]] = {}

    def _const_val(node: ast.AST | None) -> tuple[bool, Any]:
        if isinstance(node, ast.Constant) and isinstance(node.value, (str, bytes, int, float, bool)):
            val = node.value.decode("utf-8", errors="replace") if isinstance(node.value, bytes) else node.value
            return True, val
        if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.USub) and isinstance(node.operand, ast.Constant):
            if isinstance(node.operand.value, (int, float)):
                return True, -node.operand.value
        return False, None

    for node in tree.body:
        if isinstance(node, ast.ClassDef):
            if target_classes is not None and node.name not in target_classes:
                continue
            cls_map: dict[str, Any] = {}
            for stmt in node.body:
                if isinstance(stmt, ast.Assign):
                    ok, val = _const_val(stmt.value)
                    if not ok:
                        continue
                    for tgt in stmt.targets:
                        if isinstance(tgt, ast.Name):
                            cls_map[tgt.id] = val
                elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name):
                    ok, val = _const_val(stmt.value)
                    if ok:
                        cls_map[stmt.target.id] = val
            if cls_map:
                out[node.name] = dict(sorted(cls_map.items()))
    return out


def _ast_extract_module_constants(py_file: pathlib.Path) -> dict[str, Any]:
    """Extract top-level scalar/dict/list constants from a Python module via `ast.parse()`."""
    tree = ast.parse(py_file.read_text(encoding="utf-8-sig"), filename=str(py_file))
    out: dict[str, Any] = {}

    def _eval_simple(node: ast.AST | None) -> tuple[bool, Any]:
        if isinstance(node, ast.Constant) and isinstance(node.value, (str, bytes, int, float, bool)):
            val = node.value.decode("utf-8", errors="replace") if isinstance(node.value, bytes) else node.value
            return True, val
        if isinstance(node, (ast.Tuple, ast.List, ast.Set)):
            items = []
            for elt in node.elts:
                ok, val = _eval_simple(elt)
                if ok:
                    items.append(val)
            return True, sorted(items) if isinstance(node, ast.Set) else items
        if isinstance(node, ast.Dict):
            d: dict[str, Any] = {}
            for k, v in zip(node.keys, node.values):
                okk, kv = _eval_simple(k)
                okv, vv = _eval_simple(v)
                if okk and okv:
                    d[str(kv)] = vv
            return True, d
        return False, None

    for node in tree.body:
        if isinstance(node, ast.Assign):
            ok, val = _eval_simple(node.value)
            if ok:
                for tgt in node.targets:
                    if isinstance(tgt, ast.Name):
                        out[tgt.id] = val
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.value:
            ok, val = _eval_simple(node.value)
            if ok:
                out[node.target.id] = val
    return dict(sorted(out.items()))


def extract_cosmos_sdk_contract(
    cosmos_sdk_dir: pathlib.Path,
    cosmos_dotnet_dir: pathlib.Path | None = None,
) -> dict[str, Any]:
    """Extract Cosmos DB NoSQL wire contract using Python `ast.parse()` + optional C# cross-check."""
    validate_spdx_source("https://github.com/Azure/azure-sdk-for-python.git", "MIT", repo_dir=cosmos_sdk_dir)
    base_candidates = [
        cosmos_sdk_dir / "sdk" / "cosmos" / "azure-cosmos" / "azure" / "cosmos",
        cosmos_sdk_dir / "azure" / "cosmos",
        cosmos_sdk_dir,
    ]
    cosmos_pkg_dir = next((p for p in base_candidates if (p / "http_constants.py").is_file()), None)
    if cosmos_pkg_dir is None:
        raise FileNotFoundError(
            f"Cosmos Python SDK http_constants.py not found under {cosmos_sdk_dir}"
        )

    target_classes = {
        "Versions",
        "HttpHeaders",
        "StatusCodes",
        "SubStatusCodes",
        "ResourceType",
        "PatchOperationType",
    }
    merged: dict[str, dict[str, Any]] = {}
    for fname in ("http_constants.py", "_constants.py"):
        fpath = cosmos_pkg_dir / fname
        if fpath.is_file():
            extracted = _ast_extract_class_constants(fpath, target_classes=target_classes)
            for cls_name, kv in extracted.items():
                merged.setdefault(cls_name, {}).update(kv)

    # Optional C# HttpConstants.cs cross-check
    dotnet_current_version = ""
    if cosmos_dotnet_dir is not None and cosmos_dotnet_dir.is_dir():
        validate_spdx_source(
            "https://github.com/Azure/azure-cosmos-dotnet-v3.git",
            "MIT",
            repo_dir=cosmos_dotnet_dir,
        )
        cs_candidates = [
            cosmos_dotnet_dir / "Microsoft.Azure.Cosmos" / "Direct" / "src" / "ServiceModel" / "Constants" / "HttpConstants.cs",
            cosmos_dotnet_dir / "HttpConstants.cs",
        ]
        cs_file = next((p for p in cs_candidates if p.is_file()), None)
        if cs_file is not None:
            cs_txt = cs_file.read_text(encoding="utf-8", errors="replace")
            m_ver = re.search(r'CurrentVersion\s*=\s*"([^"]+)"', cs_txt)
            if m_ver:
                dotnet_current_version = m_ver.group(1)

    return {
        "repo": "https://github.com/Azure/azure-sdk-for-python.git",
        "spdx": "MIT",
        "sha": _git_head_sha(cosmos_sdk_dir),
        "versions": dict(sorted((merged.get("Versions") or {}).items())),
        "dotnetCurrentVersion": dotnet_current_version,
        "httpHeaders": dict(sorted((merged.get("HttpHeaders") or {}).items())),
        "statusCodes": dict(sorted((merged.get("StatusCodes") or {}).items())),
        "subStatusCodes": dict(sorted((merged.get("SubStatusCodes") or {}).items())),
        "resourceTypes": dict(sorted((merged.get("ResourceType") or {}).items())),
        "patchOperationTypes": dict(sorted((merged.get("PatchOperationType") or {}).items())),
    }


def extract_amqp_sdk_contracts(amqp_sdk_dir: pathlib.Path) -> dict[str, Any]:
    """Extract Service Bus & Event Hubs AMQP 1.0 constants via stdlib `ast.parse()`."""
    validate_spdx_source("https://github.com/Azure/azure-sdk-for-python.git", "MIT", repo_dir=amqp_sdk_dir)
    sb_candidates = [
        amqp_sdk_dir / "sdk" / "servicebus" / "azure-servicebus" / "azure" / "servicebus" / "_common" / "constants.py",
        amqp_sdk_dir / "servicebus_constants.py",
    ]
    eh_candidates = [
        amqp_sdk_dir / "sdk" / "eventhub" / "azure-eventhub" / "azure" / "eventhub" / "_constants.py",
        amqp_sdk_dir / "eventhub_constants.py",
    ]
    sb_file = next((p for p in sb_candidates if p.is_file()), None)
    eh_file = next((p for p in eh_candidates if p.is_file()), None)
    if sb_file is None and eh_file is None:
        raise FileNotFoundError(
            f"Neither Service Bus constants.py nor Event Hubs _constants.py found under {amqp_sdk_dir}"
        )

    def _summarize_amqp_file(py_file: pathlib.Path | None) -> dict[str, Any]:
        if py_file is None:
            return {"managementOps": [], "amqpErrorSymbols": [], "frameProperties": {}}
        mods = _ast_extract_module_constants(py_file)
        classes = _ast_extract_class_constants(py_file, target_classes=None)

        mgmt_ops: set[str] = set()
        err_symbols: set[str] = set()
        frame_props: dict[str, Any] = {}

        def _inspect_kv(k: str, v: Any) -> None:
            ku = k.upper()
            if isinstance(v, str):
                if v.startswith("$") or "MANAGEMENT" in ku or "CBS" in ku:
                    mgmt_ops.add(f"{k}={v}")
                elif v.startswith(("amqp:", "com.microsoft:")) or "ERROR" in ku:
                    err_symbols.add(f"{k}={v}")
                elif any(tok in ku for tok in ("PROPERTY", "PROPERTIES", "HEADER", "OFFSET", "SEQUENCE", "SESSION", "PARTITION", "LOCK", "TARGET")):
                    frame_props[k] = v
            elif isinstance(v, dict):
                for dk, dv in v.items():
                    _inspect_kv(f"{k}.{dk}", dv)
            elif isinstance(v, list):
                for item in v:
                    if isinstance(item, str) and (item.startswith(("amqp:", "com.microsoft:", "$"))):
                        if item.startswith("$"):
                            mgmt_ops.add(item)
                        else:
                            err_symbols.add(item)

        for k, v in mods.items():
            _inspect_kv(k, v)
        for cls_name, cmap in classes.items():
            for ck, cv in cmap.items():
                _inspect_kv(f"{cls_name}.{ck}", cv)

        return {
            "managementOps": sorted(mgmt_ops),
            "amqpErrorSymbols": sorted(err_symbols),
            "frameProperties": dict(sorted(frame_props.items())),
        }

    return {
        "repo": "https://github.com/Azure/azure-sdk-for-python.git",
        "spdx": "MIT",
        "sha": _git_head_sha(amqp_sdk_dir),
        "servicebus": _summarize_amqp_file(sb_file),
        "eventhubs": _summarize_amqp_file(eh_file),
    }


def _strip_yaml_comment(line: str) -> str:
    in_single = False
    in_double = False
    for idx, ch in enumerate(line):
        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double
        elif ch == "#" and not in_single and not in_double:
            if idx == 0 or line[idx - 1].isspace():
                return line[:idx].rstrip()
    return line.rstrip()


def _unquote_yaml_scalar(val: str) -> str:
    val = val.strip()
    if len(val) >= 2 and ((val[0] == '"' and val[-1] == '"') or (val[0] == "'" and val[-1] == "'")):
        return val[1:-1]
    return val


OPENAI_SPEC_CANDIDATES: tuple[str, ...] = (
    "openapi.json",
    "openapi.yaml",
    "openapi.yml",
    "documented_spec.yml",
)


def _resolve_openai_spec_file(spec_path: pathlib.Path) -> pathlib.Path:
    if spec_path.is_file():
        return spec_path
    search_dir = spec_path if spec_path.is_dir() else spec_path.parent
    if search_dir.is_dir():
        for candidate in OPENAI_SPEC_CANDIDATES:
            cand_path = search_dir / candidate
            if cand_path.is_file():
                return cand_path
    return spec_path


def _collect_json_schema_props(
    sdef: dict[str, Any],
    all_schemas: dict[str, Any],
    seen: set[str],
) -> set[str]:
    props: set[str] = set()
    raw_props = sdef.get("properties")
    if isinstance(raw_props, dict):
        props.update(str(k) for k in raw_props.keys())
    all_of = sdef.get("allOf")
    if isinstance(all_of, list):
        for entry in all_of:
            if not isinstance(entry, dict):
                continue
            ref = entry.get("$ref")
            if isinstance(ref, str) and ref.startswith("#/components/schemas/"):
                target_name = ref.removeprefix("#/components/schemas/")
                if target_name not in seen:
                    seen.add(target_name)
                    target_def = all_schemas.get(target_name)
                    if isinstance(target_def, dict):
                        props.update(_collect_json_schema_props(target_def, all_schemas, seen))
            props.update(_collect_json_schema_props(entry, all_schemas, seen))
    return props


def extract_openai_openapi_contract(spec_file: pathlib.Path) -> dict[str, Any]:
    """Pure stdlib OpenAPI JSON + YAML extractor (never imports PyYAML)."""
    spec_file = _resolve_openai_spec_file(spec_file)
    raw = spec_file.read_text(encoding="utf-8")
    stripped = raw.lstrip()
    if stripped.startswith("{"):
        data = json.loads(raw)
        version = str((data.get("info") or {}).get("version") or "")
        endpoints: dict[str, dict[str, str]] = {}
        for p, pobj in sorted((data.get("paths") or {}).items()):
            if not isinstance(pobj, dict):
                continue
            methods: dict[str, str] = {}
            for m, mobj in sorted(pobj.items()):
                ml = str(m).lower()
                if ml in ("get", "post", "put", "delete", "patch", "head", "options") and isinstance(mobj, dict):
                    methods[ml] = str(mobj.get("operationId") or "")
            if methods:
                endpoints[str(p)] = methods
        all_schemas = (data.get("components") or {}).get("schemas") or {}
        schemas: dict[str, list[str]] = {}
        for sname, sdef in sorted(all_schemas.items()):
            if isinstance(sdef, dict):
                props = sorted(_collect_json_schema_props(sdef, all_schemas, {str(sname)}))
                schemas[str(sname)] = props
        return {
            "repo": "https://github.com/openai/openai-openapi.git",
            "spdx": "MIT",
            "specFile": spec_file.name,
            "version": version,
            "endpoints": endpoints,
            "schemas": schemas,
        }

    # Pure-stdlib YAML extractor for OpenAI documented_spec.yml
    http_methods = {"get", "post", "put", "delete", "patch", "head", "options"}
    version = ""
    endpoints = {}
    schemas = {}

    top_section = ""
    top_indent = -1
    in_components_schemas = False
    schemas_indent = -1

    cur_path = ""
    path_indent = -1
    cur_method = ""
    method_indent = -1

    cur_schema = ""
    schema_indent = -1
    schema_child_indent = -1
    props_indent = -1
    prop_key_indent = -1

    for raw_line in raw.splitlines():
        clean = _strip_yaml_comment(raw_line)
        if not clean.strip() or clean.strip() in ("---", "..."):
            continue
        indent = len(clean) - len(clean.lstrip(" "))
        content = clean.strip()
        if content.startswith("- "):
            continue
        m_quoted = re.match(r"""^(['"])(.+?)\1\s*:(?:\s*(.*))?$""", content)
        if m_quoted:
            key = m_quoted.group(2)
            val = _unquote_yaml_scalar(m_quoted.group(3) or "")
        else:
            if ":" not in content:
                continue
            key_raw, _, val_raw = content.partition(":")
            key = _unquote_yaml_scalar(key_raw)
            val = _unquote_yaml_scalar(val_raw)

        # Top-level sections
        if indent == 0 or (top_indent != -1 and indent <= top_indent and val == ""):
            top_section = key
            top_indent = indent
            in_components_schemas = False
            schemas_indent = -1
            cur_path = ""
            cur_method = ""
            cur_schema = ""
            schema_child_indent = -1
            props_indent = -1
            prop_key_indent = -1
            continue

        if top_section == "info" and key == "version" and val:
            version = val
            continue

        if top_section == "paths":
            if key.startswith("/"):
                cur_path = key
                path_indent = indent
                cur_method = ""
                method_indent = -1
                endpoints.setdefault(cur_path, {})
                continue
            if cur_path and indent > path_indent:
                if key.lower() in http_methods and (method_indent == -1 or indent <= method_indent):
                    cur_method = key.lower()
                    method_indent = indent
                    endpoints[cur_path].setdefault(cur_method, "")
                    continue
                if cur_method and indent > method_indent and key == "operationId" and val:
                    endpoints[cur_path][cur_method] = val
                    continue
            continue

        if top_section == "components":
            if key == "schemas" and val == "" and not in_components_schemas:
                in_components_schemas = True
                schemas_indent = indent
                cur_schema = ""
                schema_child_indent = -1
                props_indent = -1
                prop_key_indent = -1
                continue
            if in_components_schemas:
                if indent <= schemas_indent:
                    in_components_schemas = False
                    cur_schema = ""
                    schema_child_indent = -1
                    continue
                if schema_indent == -1 or indent == schema_indent:
                    cur_schema = key
                    schema_indent = indent
                    schemas.setdefault(cur_schema, [])
                    schema_child_indent = -1
                    props_indent = -1
                    prop_key_indent = -1
                    continue
                if cur_schema and indent > schema_indent:
                    if schema_child_indent == -1:
                        schema_child_indent = indent
                    if props_indent != -1:
                        if indent <= props_indent:
                            props_indent = -1
                            prop_key_indent = -1
                        else:
                            if prop_key_indent == -1 or indent == prop_key_indent:
                                prop_key_indent = indent
                                if key not in schemas[cur_schema]:
                                    schemas[cur_schema].append(key)
                            continue
                    if props_indent == -1 and key == "properties" and val == "" and indent <= schema_child_indent:
                        props_indent = indent
                        prop_key_indent = -1
                        continue

    return {
        "repo": "https://github.com/openai/openai-openapi.git",
        "spdx": "MIT",
        "specFile": spec_file.name,
        "version": version,
        "endpoints": {k: dict(sorted(v.items())) for k, v in sorted(endpoints.items()) if v},
        "schemas": {k: sorted(v) for k, v in sorted(schemas.items())},
    }


def extract_cosmos_sql_grammar(cosmos_dotnet_dir: pathlib.Path) -> dict[str, Any]:
    """Extract Cosmos DB SQL grammar, built-in scalar functions, operators & QueryFeatures."""
    validate_spdx_source(
        "https://github.com/Azure/azure-cosmos-dotnet-v3.git",
        "MIT",
        repo_dir=cosmos_dotnet_dir,
    )
    g4_candidates = [
        cosmos_dotnet_dir / "Microsoft.Azure.Cosmos" / "src" / "Query" / "Core" / "Parser" / "sql.g4",
        cosmos_dotnet_dir / "sql.g4",
    ]
    g4_file = next((p for p in g4_candidates if p.is_file()), None)
    if g4_file is None:
        raise FileNotFoundError(f"Cosmos sql.g4 not found under {cosmos_dotnet_dir}")

    g4_txt = g4_file.read_text(encoding="utf-8", errors="replace")
    parser_rules = sorted(set(re.findall(r"(?m)^\s*([a-z][A-Za-z0-9_]*)\s*:", g4_txt)))
    k_tokens = sorted(set(re.findall(r"(?m)^\s*(K_[A-Z0-9_]+)\s*:", g4_txt)))

    builtin_funcs: set[str] = set()
    fn_candidates = [
        cosmos_dotnet_dir / "Microsoft.Azure.Cosmos" / "src" / "SqlObjects" / "SqlFunctionCallScalarExpression.cs",
        cosmos_dotnet_dir / "SqlFunctionCallScalarExpression.cs",
    ]
    fn_file = next((p for p in fn_candidates if p.is_file()), None)
    if fn_file is not None:
        fn_txt = fn_file.read_text(encoding="utf-8", errors="replace")
        for m in re.finditer(r'public\s+const\s+string\s+[A-Za-z0-9_]+\s*=\s*"([^"]+)"', fn_txt):
            builtin_funcs.add(m.group(1))

    linq_dirs = [
        cosmos_dotnet_dir / "Microsoft.Azure.Cosmos" / "src" / "Linq" / "BuiltinFunctions",
        cosmos_dotnet_dir / "BuiltinFunctions",
    ]
    for ldir in linq_dirs:
        if ldir.is_dir():
            for cs_file in sorted(ldir.glob("*.cs")):
                cs_txt = cs_file.read_text(encoding="utf-8", errors="replace")
                for m in re.finditer(r'SqlFunctionCallScalarExpression\.Names\.([A-Za-z0-9_]+)|"([A-Z][A-Za-z0-9_]{1,40})"', cs_txt):
                    val = m.group(1) or m.group(2)
                    if val and val not in ("Cosmos", "System"):
                        builtin_funcs.add(val)

    operators: set[str] = set()
    for op_fname in ("SqlBinaryScalarOperatorKind.cs", "SqlUnaryScalarOperatorKind.cs"):
        for base in (cosmos_dotnet_dir / "Microsoft.Azure.Cosmos" / "src" / "SqlObjects", cosmos_dotnet_dir):
            op_file = base / op_fname
            if op_file.is_file():
                op_txt = op_file.read_text(encoding="utf-8", errors="replace")
                enum_m = re.search(r"enum\s+\w+[^{]*\{([^}]*)\}", op_txt, re.DOTALL)
                if enum_m:
                    for item in re.findall(r"(?m)^\s*([A-Za-z_][A-Za-z0-9_]*)\s*(?:=|,|$)", enum_m.group(1)):
                        operators.add(f"{op_fname[:-3]}.{item}")
                break

    query_features: dict[str, str] = {}
    qf_candidates = [
        cosmos_dotnet_dir / "Microsoft.Azure.Cosmos" / "src" / "Query" / "Core" / "QueryPlan" / "QueryFeature.cs",
        cosmos_dotnet_dir / "QueryFeature.cs",
    ]
    qf_file = next((p for p in qf_candidates if p.is_file()), None)
    if qf_file is not None:
        qf_txt = qf_file.read_text(encoding="utf-8", errors="replace")
        enum_m = re.search(r"enum\s+QueryFeatures?\b[^{]*\{([^}]*)\}", qf_txt, re.DOTALL)
        if enum_m:
            for line in enum_m.group(1).splitlines():
                line_s = line.split("//", 1)[0].strip().rstrip(",")
                if not line_s or line_s.startswith("["):
                    continue
                if "=" in line_s:
                    k, _, v = line_s.partition("=")
                    query_features[k.strip()] = v.strip()
                elif re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", line_s):
                    query_features[line_s] = ""

    return {
        "repo": "https://github.com/Azure/azure-cosmos-dotnet-v3.git",
        "spdx": "MIT",
        "sha": _git_head_sha(cosmos_dotnet_dir) or "a31010044dedd847b82bd24618b2f144b0172daf",
        "parserRules": parser_rules,
        "kTokens": k_tokens,
        "builtinFunctions": sorted(builtin_funcs),
        "operators": sorted(operators),
        "queryFeatures": dict(sorted(query_features.items())),
    }


def extract_partiql_grammar(partiql_dir: pathlib.Path) -> dict[str, Any]:
    """Extract DynamoDB PartiQL DML/expression subset from PartiQL ANTLR4 grammars."""
    validate_spdx_source("https://github.com/partiql/partiql-lang-kotlin.git", "Apache-2.0", repo_dir=partiql_dir)
    antlr_candidates = [
        partiql_dir / "partiql-parser" / "src" / "main" / "antlr",
        partiql_dir,
    ]
    antlr_dir = next(
        (p for p in antlr_candidates if (p / "PartiQLTokens.g4").is_file() or (p / "PartiQLParser.g4").is_file()),
        None,
    )
    if antlr_dir is None:
        raise FileNotFoundError(f"PartiQL ANTLR4 files not found under {partiql_dir}")

    def _is_excluded(name: str) -> bool:
        up = name.upper()
        parts = set(re.split(r"[_\W]+", up))
        if parts & PARTIQL_EXCLUDED_TOKENS:
            return True
        return any(
            sub in up
            for sub in (
                "REDSHIFT",
                "ICEBERG",
                "VACUUM",
                "PIVOT",
                "UNPIVOT",
                "GRANT",
                "REVOKE",
                "CATALOG",
                "SCHEMA",
                "CREATE",
                "DROP",
                "ALTER",
                "UNLOAD",
                "TRUNCATE",
                "EXTERNAL",
                "DATABASE",
            )
        )

    tokens: set[str] = set()
    tok_file = antlr_dir / "PartiQLTokens.g4"
    if tok_file.is_file():
        tok_txt = tok_file.read_text(encoding="utf-8", errors="replace")
        for tok in re.findall(r"(?m)^\s*([A-Z][A-Z0-9_]*)\s*:", tok_txt):
            if not _is_excluded(tok):
                tokens.add(tok)

    rules: set[str] = set()
    parser_file = antlr_dir / "PartiQLParser.g4"
    if parser_file.is_file():
        p_txt = parser_file.read_text(encoding="utf-8", errors="replace")
        for rule in re.findall(r"(?m)^\s*([a-z][A-Za-z0-9_]*)\s*:", p_txt):
            rl = rule.lower()
            if _is_excluded(rule):
                continue
            if any(rl.startswith(pref) for pref in PARTIQL_DDB_RULE_PREFIXES):
                rules.add(rule)

    return {
        "repo": "https://github.com/partiql/partiql-lang-kotlin.git",
        "spdx": "Apache-2.0",
        "sha": _git_head_sha(partiql_dir) or "561f13b409d4ba61ab28356e2a3fd887b4e5c794",
        "ddbSubsetTokens": sorted(tokens),
        "ddbSubsetRules": sorted(rules),
    }


def extract_event_ruler_ast(event_ruler_dir: pathlib.Path) -> dict[str, Any]:
    """Extract `MatchType.java` enum constants and `src/test/resources/` vector counts."""
    validate_spdx_source("https://github.com/aws/event-ruler.git", "Apache-2.0", repo_dir=event_ruler_dir)
    mt_candidates = [
        event_ruler_dir / "src" / "main" / "software" / "amazon" / "event" / "ruler" / "MatchType.java",
        event_ruler_dir / "MatchType.java",
    ]
    mt_file = next((p for p in mt_candidates if p.is_file()), None)
    if mt_file is None:
        raise FileNotFoundError(f"MatchType.java not found under {event_ruler_dir}")

    txt = mt_file.read_text(encoding="utf-8", errors="replace")
    # Strip /* ... */ and // ... comments
    txt_no_comments = re.sub(r"/\*.*?\*/", "", txt, flags=re.DOTALL)
    txt_no_comments = re.sub(r"//.*", "", txt_no_comments)
    enum_hdr = re.search(r"\benum\s+MatchType\s*\{", txt_no_comments)
    match_types: list[str] = []
    if enum_hdr:
        # Split enum constants with balanced paren/brace/quote tracking until top-level `;` or `}`.
        chunks: list[str] = []
        buf: list[str] = []
        paren_depth = 0
        brace_depth = 0
        in_sq = False
        in_dq = False
        escaped = False
        for ch in txt_no_comments[enum_hdr.end() :]:
            if escaped:
                buf.append(ch)
                escaped = False
                continue
            if ch == "\\" and (in_sq or in_dq):
                buf.append(ch)
                escaped = True
                continue
            if ch == "'" and not in_dq:
                in_sq = not in_sq
                buf.append(ch)
                continue
            if ch == '"' and not in_sq:
                in_dq = not in_dq
                buf.append(ch)
                continue
            if not in_sq and not in_dq:
                if ch == "(":
                    paren_depth += 1
                elif ch == ")" and paren_depth > 0:
                    paren_depth -= 1
                elif ch == "{":
                    brace_depth += 1
                elif ch == "}":
                    if brace_depth == 0 and paren_depth == 0:
                        chunks.append("".join(buf))
                        buf.clear()
                        break
                    if brace_depth > 0:
                        brace_depth -= 1
                elif ch == ";" and paren_depth == 0 and brace_depth == 0:
                    chunks.append("".join(buf))
                    buf.clear()
                    break
                elif ch == "," and paren_depth == 0 and brace_depth == 0:
                    chunks.append("".join(buf))
                    buf.clear()
                    continue
            buf.append(ch)
        if buf:
            chunks.append("".join(buf))

        for raw_item in chunks:
            item = raw_item.strip()
            while item.startswith("@"):
                m_ann = re.match(r"^@[A-Za-z_][A-Za-z0-9_.]*", item)
                if not m_ann:
                    break
                item = item[m_ann.end() :].lstrip()
                if item.startswith("("):
                    adepth = 0
                    aisq = False
                    aidq = False
                    aesc = False
                    end_idx = 0
                    for idx, ach in enumerate(item):
                        if aesc:
                            aesc = False
                            continue
                        if ach == "\\" and (aisq or aidq):
                            aesc = True
                            continue
                        if ach == "'" and not aidq:
                            aisq = not aisq
                        elif ach == '"' and not aisq:
                            aidq = not aidq
                        elif not aisq and not aidq:
                            if ach == "(":
                                adepth += 1
                            elif ach == ")":
                                adepth -= 1
                                if adepth == 0:
                                    end_idx = idx + 1
                                    break
                    if end_idx:
                        item = item[end_idx:].lstrip()
            m_name = re.match(r"^([A-Z][A-Z0-9_]*)\b", item)
            if m_name:
                match_types.append(m_name.group(1))

    res_dir = event_ruler_dir / "src" / "test" / "resources"
    vector_count = 0
    if res_dir.is_dir():
        for jfile in sorted(res_dir.rglob("*.json")):
            try:
                parsed = json.loads(jfile.read_text(encoding="utf-8-sig"))
                vector_count += len(parsed) if isinstance(parsed, list) else 1
            except (OSError, ValueError):
                vector_count += 1

    return {
        "repo": "https://github.com/aws/event-ruler.git",
        "spdx": "Apache-2.0",
        "sha": _git_head_sha(event_ruler_dir) or "a413c571262d53639667ebe22531d7066840a86e",
        "matchTypes": sorted(set(match_types)),
        "testVectorCount": vector_count,
    }


def extract_ddb_expr_sdk_ast(aws_go_sdk_dir: pathlib.Path) -> dict[str, Any]:
    """Extract DynamoDB expression builders/operators from `aws-sdk-go-v2`."""
    validate_spdx_source("https://github.com/aws/aws-sdk-go-v2.git", "Apache-2.0", repo_dir=aws_go_sdk_dir)
    expr_candidates = [
        aws_go_sdk_dir / "feature" / "dynamodb" / "expression",
        aws_go_sdk_dir,
    ]
    expr_dir = next((p for p in expr_candidates if (p / "condition.go").is_file()), None)
    if expr_dir is None:
        raise FileNotFoundError(f"feature/dynamodb/expression/condition.go not found under {aws_go_sdk_dir}")

    exported_funcs: set[str] = set()
    exported_consts: set[str] = set()
    for fname in ("condition.go", "update.go", "key_condition.go", "projection.go"):
        fpath = expr_dir / fname
        if not fpath.is_file():
            continue
        txt = fpath.read_text(encoding="utf-8", errors="replace")
        for m in re.finditer(r"(?m)^func\s+(?:\([^)]+\)\s+)?([A-Z][A-Za-z0-9_]*)\s*\(", txt):
            exported_funcs.add(m.group(1))
        for m in re.finditer(r'(?m)^\s*([A-Z][A-Za-z0-9_]*)\s+[A-Za-z0-9_]*\s*=\s*"([^"]+)"', txt):
            exported_consts.add(f"{m.group(1)}={m.group(2)}")

    return {
        "repo": "https://github.com/aws/aws-sdk-go-v2.git",
        "spdx": "Apache-2.0",
        "sha": _git_head_sha(aws_go_sdk_dir) or "6cc84f2cd1e7ee922ef0a3634930056cbbc4ac71",
        "exportedFunctions": sorted(exported_funcs),
        "operators": sorted(exported_consts),
    }


def extract_table_odata_ast(azure_dotnet_sdk_dir: pathlib.Path) -> dict[str, Any]:
    """Extract Azure Table OData `$filter` operators and typed literal formats."""
    validate_spdx_source("https://github.com/Azure/azure-sdk-for-net.git", "MIT", repo_dir=azure_dotnet_sdk_dir)
    base_candidates = [
        azure_dotnet_sdk_dir / "sdk" / "tables" / "Azure.Data.Tables" / "src",
        azure_dotnet_sdk_dir,
    ]
    tables_src = next(
        (p for p in base_candidates if (p / "Queryable" / "UriHelper.cs").is_file() or (p / "TableOdataFilter.cs").is_file()),
        None,
    )
    if tables_src is None:
        raise FileNotFoundError(f"Azure.Data.Tables UriHelper.cs / TableOdataFilter.cs not found under {azure_dotnet_sdk_dir}")

    operators: set[str] = set()
    uri_helper = tables_src / "Queryable" / "UriHelper.cs"
    if not uri_helper.is_file():
        uri_helper = tables_src / "UriHelper.cs"
    if uri_helper.is_file():
        txt = uri_helper.read_text(encoding="utf-8", errors="replace")
        for m in re.finditer(r'const\s+string\s+([A-Za-z0-9_]+)\s*=\s*"([^"]+)"', txt):
            operators.add(f"{m.group(1)}={m.group(2)}")

    literal_formats: set[str] = set()
    odata_filter = tables_src / "TableOdataFilter.cs"
    if odata_filter.is_file():
        txt = odata_filter.read_text(encoding="utf-8", errors="replace")
        for pat_name, rx in (
            ("int64_L", r'\{[^}]+\}L\b|(?i:append)\s*\(\s*["\']L["\']\s*\)|\+\s*["\']L["\']'),
            ("guid", r"guid'"),
            ("datetime", r"datetime'"),
            ("binary_X", r"X'"),
            ("binary", r"binary'"),
        ):
            if re.search(rx, txt):
                literal_formats.add(pat_name)

    return {
        "repo": "https://github.com/Azure/azure-sdk-for-net.git",
        "spdx": "MIT",
        "sha": _git_head_sha(azure_dotnet_sdk_dir) or "e9596a30f5c9c262db634085553c2426d25cce6d",
        "operators": sorted(operators),
        "literalFormats": sorted(literal_formats),
    }


def extract_sb_sqlfilter_ast(azure_dotnet_sdk_dir: pathlib.Path) -> dict[str, Any]:
    """Extract Azure Service Bus SQL-92 `SqlRuleFilter` & `SqlRuleAction` public surface."""
    validate_spdx_source("https://github.com/Azure/azure-sdk-for-net.git", "MIT", repo_dir=azure_dotnet_sdk_dir)
    base_candidates = [
        azure_dotnet_sdk_dir / "sdk" / "servicebus" / "Azure.Messaging.ServiceBus" / "src" / "Administration" / "Rules",
        azure_dotnet_sdk_dir,
    ]
    rules_dir = next(
        (p for p in base_candidates if (p / "SqlRuleFilter.cs").is_file() or (p / "SqlRuleAction.cs").is_file()),
        None,
    )
    if rules_dir is None:
        raise FileNotFoundError(f"ServiceBus SqlRuleFilter.cs / SqlRuleAction.cs not found under {azure_dotnet_sdk_dir}")

    members: set[str] = set()
    for fname in ("SqlRuleFilter.cs", "SqlRuleAction.cs"):
        fpath = rules_dir / fname
        if not fpath.is_file():
            continue
        cls_name = fname[:-3]
        txt = fpath.read_text(encoding="utf-8", errors="replace")
        for m in re.finditer(r"public\s+(?:override\s+|virtual\s+|static\s+|sealed\s+|abstract\s+|partial\s+)*[A-Za-z0-9_<>,\.\?\s]+\s+([A-Za-z0-9_]+)\s*(?:\{|=>|\()", txt):
            if re.search(r"\b(?:class|struct|interface|enum|record)\b", m.group(0)):
                continue
            mname = m.group(1)
            if mname not in ("class", "struct", "interface", "enum", "record", "if", "for", "while", "switch"):
                members.add(f"{cls_name}.{mname}")

    return {
        "repo": "https://github.com/Azure/azure-sdk-for-net.git",
        "spdx": "MIT",
        "sha": _git_head_sha(azure_dotnet_sdk_dir) or "e9596a30f5c9c262db634085553c2426d25cce6d",
        "surfaceMembers": sorted(members),
    }


def load_gcp_snapshot(go_mod_path: pathlib.Path, compose_path: pathlib.Path) -> dict[str, Any]:
    go_modules: dict[str, str] = {}
    if go_mod_path.is_file():
        mod_re = re.compile(r"^\s*(cloud\.google\.com/go(?:/[A-Za-z0-9._-]+)*)\s+(v[0-9A-Za-z._+-]+)\b")
        for line in go_mod_path.read_text(encoding="utf-8").splitlines():
            m = mod_re.match(line)
            if m:
                go_modules[m.group(1)] = m.group(2)

    emulator_images: dict[str, str] = {}
    if compose_path.is_file():
        in_services = False
        current_svc = ""
        for raw_line in compose_path.read_text(encoding="utf-8").splitlines():
            line = raw_line.split("#", 1)[0].rstrip()
            if not line.strip():
                continue
            if line == "services:":
                in_services = True
                continue
            if in_services and not raw_line.startswith(" "):
                in_services = False
                current_svc = ""
                continue
            if not in_services:
                continue
            m_svc = re.match(r"^  ([a-zA-Z0-9_-]+):\s*$", line)
            if m_svc:
                current_svc = m_svc.group(1)
                continue
            m_img = re.match(r"^\s+image:\s*([^\s]+)\s*$", line)
            if m_img and current_svc:
                emulator_images[current_svc] = m_img.group(1).strip("'\"")

    return {
        "goModPath": str(go_mod_path).replace("\\", "/"),
        "emulatorComposePath": str(compose_path).replace("\\", "/"),
        "goModules": dict(sorted(go_modules.items())),
        "emulatorImages": dict(sorted(emulator_images.items())),
    }


def _normalize_service_key(raw_key: str) -> str:
    parts = raw_key.split(":")
    if len(parts) >= 2 and parts[0] == "aws":
        svc = AWS_SERVICE_ALIASES.get(parts[1], parts[1])
        return f"aws:{svc}"
    if len(parts) >= 2 and parts[0] == "azure":
        return f"azure:{parts[1]}"
    return raw_key


def _extract_locked_ops(
    lock: dict[str, Any], cloud: str
) -> tuple[dict[str, set[str]], dict[str, dict[str, Any]]]:
    """Returns ({'aws:dynamodb': {'GetItem', ...}}, {'aws:dynamodb': entry_dict})."""
    ops_by_svc: dict[str, set[str]] = {}
    entries_by_svc: dict[str, dict[str, Any]] = {}
    for key, val in lock.items():
        if not isinstance(val, dict):
            continue
        if key.startswith("aws:") and cloud in ("aws", "both"):
            svc = _normalize_service_key(key)
            ops_by_svc[svc] = set(val.get("operations", []))
            entries_by_svc[svc] = val
        elif key.startswith("azure:") and cloud in ("azure", "both"):
            svc = _normalize_service_key(key)
            ops_by_svc[svc] = set(val.get("operations", []))
            entries_by_svc[svc] = val
    return ops_by_svc, entries_by_svc


def validate_lock_completeness(lock: dict[str, Any], cloud: str) -> list[str]:
    issues: list[str] = []
    if lock.get("schemaVersion") != LOCK_SCHEMA_VERSION:
        issues.append(
            f"- Lockfile `schemaVersion` must be `{LOCK_SCHEMA_VERSION}` (got `{lock.get('schemaVersion')}`)."
        )

    if cloud in ("aws", "both"):
        aws_svcs = {_normalize_service_key(k) for k in lock if k.startswith("aws:")}
        for svc in TRACKED_AWS_SERVICES:
            if f"aws:{svc}" not in aws_svcs:
                issues.append(f"- Lockfile missing tracked AWS service `aws:{svc}`.")
        for k, v in sorted(lock.items()):
            if k.startswith("aws:") and isinstance(v, dict):
                if not v.get("operations"):
                    issues.append(f"- Lockfile entry `{k}` has empty `operations`.")
                if "httpChecksumTraits" not in v:
                    issues.append(f"- Lockfile entry `{k}` missing `httpChecksumTraits` map.")

    if cloud in ("azure", "both"):
        azure_areas: set[str] = set()
        azure_svcs = {_normalize_service_key(k) for k in lock if k.startswith("azure:")}
        for k, v in sorted(lock.items()):
            if k.startswith("azure:") and isinstance(v, dict):
                area = v.get("serviceArea")
                if area:
                    azure_areas.add(area)
                if not v.get("operations"):
                    issues.append(f"- Lockfile entry `{k}` has empty `operations`.")
                wc = v.get("wireContract")
                if isinstance(wc, dict) and (wc.get("repo") or wc.get("spdx")):
                    try:
                        validate_spdx_source(str(wc.get("repo", "")), str(wc.get("spdx", "")), str(wc.get("sha", "")))
                    except ValueError as exc:
                        issues.append(f"- `{k}` wireContract SPDX violation: {exc}")
        for area in REQUIRED_AZURE_SERVICE_AREAS:
            if area not in azure_areas:
                issues.append(f"- Lockfile missing Azure service area `{area}`.")
        for req_svc in list(AZURE_OPENAPI_SPECS.keys()) + ["cosmos-nosql", "servicebus-runtime", "eventhubs", "openai"]:
            if f"azure:{req_svc}" not in azure_svcs:
                issues.append(f"- Lockfile missing Azure spec `azure:{req_svc}`.")

    # Validate SPDX compliance on typeSpecs and grammars blocks if present
    type_specs = lock.get("typeSpecs")
    if isinstance(type_specs, dict):
        for area, ts_data in sorted(type_specs.items()):
            if not isinstance(ts_data, dict):
                issues.append(f"- Lockfile typeSpecs `{area}` must be an object.")
                continue
            try:
                validate_spdx_source(
                    str(ts_data.get("repo", "https://github.com/Azure/azure-rest-api-specs.git")),
                    str(ts_data.get("spdx", "")),
                    str(ts_data.get("sha", "")),
                    require_sha=False,
                )
            except ValueError as exc:
                issues.append(f"- Lockfile typeSpecs `{area}` failed GOVERNANCE SPDX check: {exc}")

    grammars = lock.get("grammars")
    if isinstance(grammars, dict):
        for gname, gdata in sorted(grammars.items()):
            if not isinstance(gdata, dict):
                issues.append(f"- Lockfile grammar `{gname}` must be an object.")
                continue
            try:
                validate_spdx_source(
                    str(gdata.get("repo", "")),
                    str(gdata.get("spdx", "")),
                    str(gdata.get("sha", "")),
                    require_sha=True,
                )
            except ValueError as exc:
                issues.append(f"- Lockfile grammar `{gname}` failed GOVERNANCE SPDX check: {exc}")

    gcp = lock.get("gcp")
    if not isinstance(gcp, dict) or not gcp.get("goModules") or not gcp.get("emulatorImages"):
        issues.append("- Lockfile missing `gcp.goModules` or `gcp.emulatorImages`.")
    return issues


def validate_gcp_alignment(
    lock: dict[str, Any], go_mod_path: pathlib.Path, compose_path: pathlib.Path
) -> list[str]:
    issues: list[str] = []
    locked_gcp = lock.get("gcp") or {}
    live_gcp = load_gcp_snapshot(go_mod_path, compose_path)
    if live_gcp["goModules"] and locked_gcp.get("goModules") != live_gcp["goModules"]:
        issues.append(
            f"- **gcp**: `bridges/go.mod` `cloud.google.com/go*` versions drifted from lockfile (`{locked_gcp.get('goModules')}` vs `{live_gcp['goModules']}`)."
        )
    if live_gcp["emulatorImages"] and locked_gcp.get("emulatorImages") != live_gcp["emulatorImages"]:
        issues.append(
            f"- **gcp**: `docker-compose.emulators.yml` images drifted from lockfile (`{locked_gcp.get('emulatorImages')}` vs `{live_gcp['emulatorImages']}`)."
        )
    return issues


def _infer_op_cloud(op_entry: dict[str, Any], manifest: dict[str, Any]) -> str:
    sub = op_entry.get("subService", "")
    svcs = SUBSERVICE_TO_LOCK_SERVICES.get(sub)
    if svcs:
        return svcs[0].split(":", 1)[0]
    for ref in op_entry.get("upstreamOperations") or []:
        if ref.startswith("aws:"):
            return "aws"
        if ref.startswith("azure:"):
            return "azure"
    sc = manifest.get("sourceCloud", "")
    if sc in ("aws", "azure"):
        return sc
    return "multi-cloud"


def validate_manifest_coverage(
    lock: dict[str, Any], manifests_dir: pathlib.Path, cloud: str
) -> list[str]:
    issues: list[str] = []
    manifest_paths = sorted(manifests_dir.glob("*.manifest.json"))
    if not manifest_paths:
        return [f"- No `*.manifest.json` files found in `{manifests_dir}`."]

    locked_ops_by_svc, _ = _extract_locked_ops(lock, cloud)
    all_locked_ops_both, _ = _extract_locked_ops(lock, "both")
    classified_upstream: dict[str, set[str]] = {svc: set() for svc in locked_ops_by_svc}

    for mp in manifest_paths:
        m = json.loads(mp.read_text(encoding="utf-8"))
        manifest_op_names = {op.get("operation", "") for op in m.get("operations", [])}
        manifest_qualified = {
            f"{op.get('subService', '')}.{op.get('operation', '')}" for op in m.get("operations", [])
        }

        for op_entry in m.get("operations", []):
            op_name = op_entry.get("operation", "")
            sub = op_entry.get("subService", "")
            status = op_entry.get("status", "")
            if status not in VALID_STATUSES:
                issues.append(f"- `{mp.name}` (`{sub}.{op_name}`): invalid status `{status}`.")
            if status == "unsupported" and not str(op_entry.get("remediation") or "").strip():
                issues.append(
                    f"- `{mp.name}` (`{sub}.{op_name}`): `status=\"unsupported\"` requires a non-empty `remediation` string."
                )

            op_cloud = _infer_op_cloud(op_entry, m)
            upstream_refs = op_entry.get("upstreamOperations")
            if upstream_refs is not None:
                if not isinstance(upstream_refs, list) or not upstream_refs:
                    issues.append(
                        f"- `{mp.name}` (`{sub}.{op_name}`): `upstreamOperations` must be a non-empty list."
                    )
                    continue
                for ref in upstream_refs:
                    if ref.startswith("protocol:"):
                        continue
                    parts = ref.split(":", 2)
                    if len(parts) != 3 or parts[0] not in ("aws", "azure"):
                        issues.append(
                            f"- `{mp.name}` (`{sub}.{op_name}`): invalid `upstreamOperations` entry `{ref}` (expected `aws:<svc>:<op>`, `azure:<svc>:<op>`, or `protocol:<name>`)."
                        )
                        continue
                    ref_cloud, ref_svc, ref_op = parts
                    norm_svc = _normalize_service_key(f"{ref_cloud}:{ref_svc}")
                    if norm_svc not in all_locked_ops_both:
                        issues.append(
                            f"- `{mp.name}` (`{sub}.{op_name}`): references unknown locked service `{norm_svc}` in `{ref}`."
                        )
                    elif ref_op not in all_locked_ops_both[norm_svc]:
                        issues.append(
                            f"- `{mp.name}` (`{sub}.{op_name}`): references unknown upstream op `{ref_op}` in `{norm_svc}`."
                        )
                    elif norm_svc in classified_upstream:
                        classified_upstream[norm_svc].add(ref_op)
            else:
                candidate_svcs = SUBSERVICE_TO_LOCK_SERVICES.get(sub, ())
                matched = False
                for csvc in candidate_svcs:
                    if csvc in all_locked_ops_both and op_name in all_locked_ops_both[csvc]:
                        matched = True
                        if csvc in classified_upstream:
                            classified_upstream[csvc].add(op_name)
                        break
                if not matched and (cloud == "both" or op_cloud in (cloud, "multi-cloud")):
                    issues.append(
                        f"- `{mp.name}` (`{sub}.{op_name}`): manifest operation has no `upstreamOperations` mapping and does not match any locked upstream operation in `upstream-spec-lock.json`."
                    )

        up_cls = m.get("upstreamClassifications") or {}
        if not isinstance(up_cls, dict):
            issues.append(f"- `{mp.name}`: `upstreamClassifications` must be a JSON object.")
            continue
        for raw_svc, op_map in sorted(up_cls.items()):
            norm_svc = _normalize_service_key(raw_svc)
            ref_cloud = norm_svc.split(":", 1)[0]
            if not isinstance(op_map, dict):
                issues.append(f"- `{mp.name}`: `upstreamClassifications[{raw_svc!r}]` must be an object.")
                continue
            if norm_svc not in all_locked_ops_both:
                issues.append(
                    f"- `{mp.name}`: `upstreamClassifications` references unknown service `{raw_svc}`."
                )
                continue
            for op_name, meta in sorted(op_map.items()):
                if not isinstance(meta, dict):
                    issues.append(
                        f"- `{mp.name}` (`{norm_svc}:{op_name}`): classification entry must be an object."
                    )
                    continue
                st = meta.get("status", "")
                if st not in VALID_STATUSES:
                    issues.append(f"- `{mp.name}` (`{norm_svc}:{op_name}`): invalid status `{st}`.")
                if st == "unsupported" and not str(meta.get("remediation") or "").strip():
                    issues.append(
                        f"- `{mp.name}` (`{norm_svc}:{op_name}`): `status=\"unsupported\"` requires `remediation`."
                    )
                mop = meta.get("manifestOperation")
                if mop and mop not in manifest_op_names and mop not in manifest_qualified:
                    issues.append(
                        f"- `{mp.name}` (`{norm_svc}:{op_name}`): `manifestOperation={mop!r}` not found in manifest `operations[]`."
                    )
                if op_name not in all_locked_ops_both[norm_svc]:
                    issues.append(
                        f"- `{mp.name}` (`{norm_svc}:{op_name}`): classified operation does not exist in `upstream-spec-lock.json`."
                    )
                elif cloud == "both" or ref_cloud == cloud:
                    if norm_svc in classified_upstream:
                        classified_upstream[norm_svc].add(op_name)

    for svc_key in sorted(locked_ops_by_svc.keys()):
        missing = sorted(locked_ops_by_svc[svc_key] - classified_upstream.get(svc_key, set()))
        if missing:
            preview = ", ".join(missing[:10])
            suffix = f" (+{len(missing) - 10} more)" if len(missing) > 10 else ""
            issues.append(
                f"- **{svc_key}**: {len(missing)} unclassified upstream operation(s): `{preview}`{suffix}. "
                f"Add explicit classifications under `upstreamClassifications[\"{svc_key}\"]` (or `operations[].upstreamOperations`) in the owning `manifests/*.manifest.json`."
            )

    return issues


def _make_finding(
    *,
    tier: str,
    source: str,
    bridge_slug: str,
    sdk_language: str,
    sdk_version: str,
    service_key: str = "",
    operations_added: list[str] | None = None,
    summary: str,
    message: str,
) -> dict[str, Any]:
    return {
        "tier": tier,
        "source": source,
        "bridgeSlug": bridge_slug,
        "sdkLanguage": sdk_language,
        "sdkVersion": sdk_version,
        "serviceKey": service_key,
        "operationsAdded": sorted(set(operations_added or [])),
        "summary": summary,
        "message": message,
    }


def classify_live_drifts(
    lock: dict[str, Any],
    live_aws: dict[str, dict[str, Any]] | None,
    live_azure: dict[str, dict[str, Any]] | None,
    live_gcp: dict[str, Any] | None,
    *,
    aws_source: str = "botocore",
    live_typespecs: dict[str, dict[str, Any]] | None = None,
    live_cosmos_ast: dict[str, Any] | None = None,
    live_amqp_ast: dict[str, Any] | None = None,
    live_openai_spec: dict[str, Any] | None = None,
    live_grammars: dict[str, dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    findings: list[dict[str, Any]] = []

    if live_aws is not None:
        locked_aws_by_svc = {
            _normalize_service_key(k): (k, v)
            for k, v in lock.items()
            if k.startswith("aws:") and isinstance(v, dict)
        }
        for key, cur in sorted(live_aws.items()):
            svc_key = _normalize_service_key(key)
            slug = LOCK_SERVICE_TO_BRIDGE_SLUG.get(svc_key, svc_key)
            sdk_ver = str(cur.get("smithyCommitSha") or key.split(":")[-1])
            prev_pair = locked_aws_by_svc.get(svc_key)
            if not prev_pair:
                findings.append(
                    _make_finding(
                        tier="A_ADDITIVE",
                        source=aws_source,
                        bridge_slug=slug,
                        sdk_language="multi" if aws_source == "aws-smithy-ast" else "python",
                        sdk_version=sdk_ver,
                        service_key=svc_key,
                        operations_added=list(cur.get("operations", [])),
                        summary=f"Newly tracked AWS service model {key} ({cur['operationCount']} ops)",
                        message=f"- **{key}** [`A_ADDITIVE`]: Newly tracked AWS service model (`{cur['operationCount']}` ops).",
                    )
                )
                continue
            prev_key, prev = prev_pair
            if prev_key != key:
                findings.append(
                    _make_finding(
                        tier="B_SDK_WIRE",
                        source=aws_source,
                        bridge_slug=slug,
                        sdk_language="multi" if aws_source == "aws-smithy-ast" else "python",
                        sdk_version=sdk_ver,
                        service_key=svc_key,
                        summary=f"AWS API version shifted from {prev_key} to {key}",
                        message=f"- **{svc_key}** [`B_SDK_WIRE`]: AWS API version changed from `{prev_key}` to `{key}`.",
                    )
                )
            if cur.get("protocols") != prev.get("protocols"):
                findings.append(
                    _make_finding(
                        tier="B_SDK_WIRE",
                        source=aws_source,
                        bridge_slug=slug,
                        sdk_language="multi" if aws_source == "aws-smithy-ast" else "python",
                        sdk_version=sdk_ver,
                        service_key=svc_key,
                        summary=f"Wire protocols changed from {prev.get('protocols')} to {cur.get('protocols')}",
                        message=f"- **{key}** [`B_SDK_WIRE`]: Upstream wire `protocols` changed from `{prev.get('protocols')}` to `{cur.get('protocols')}`!",
                    )
                )
            if "smithyProtocols" in cur and "smithyProtocols" in prev and prev.get("smithyProtocols"):
                if cur.get("smithyProtocols") != prev.get("smithyProtocols"):
                    findings.append(
                        _make_finding(
                            tier="B_SDK_WIRE",
                            source="aws-smithy-ast",
                            bridge_slug=slug,
                            sdk_language="multi",
                            sdk_version=sdk_ver,
                            service_key=svc_key,
                            summary=f"Smithy protocols changed from {prev.get('smithyProtocols')} to {cur.get('smithyProtocols')}",
                            message=f"- **{key}** [`B_SDK_WIRE`]: Smithy `smithyProtocols` shifted from `{prev.get('smithyProtocols')}` to `{cur.get('smithyProtocols')}`.",
                        )
                    )
            if "checksumFormat" in cur and cur.get("checksumFormat") is not None and cur.get("checksumFormat") != prev.get("checksumFormat", ""):
                findings.append(
                    _make_finding(
                        tier="B_SDK_WIRE",
                        source=aws_source,
                        bridge_slug=slug,
                        sdk_language="multi" if aws_source == "aws-smithy-ast" else "python",
                        sdk_version=sdk_ver,
                        service_key=svc_key,
                        summary=f"checksumFormat changed from {prev.get('checksumFormat')} to {cur.get('checksumFormat')}",
                        message=f"- **{key}** [`B_SDK_WIRE`]: Upstream `checksumFormat` changed from `{prev.get('checksumFormat')}` to `{cur.get('checksumFormat')}`.",
                    )
                )
            if cur.get("httpChecksumTraits", {}) != prev.get("httpChecksumTraits", {}):
                findings.append(
                    _make_finding(
                        tier="B_SDK_WIRE",
                        source=aws_source,
                        bridge_slug=slug,
                        sdk_language="multi" if aws_source == "aws-smithy-ast" else "python",
                        sdk_version=sdk_ver,
                        service_key=svc_key,
                        summary=f"httpChecksumTraits changed on {key}",
                        message=f"- **{key}** [`B_SDK_WIRE`]: Upstream `httpChecksumTraits` changed!",
                    )
                )
            if "boundHeaders" in cur and (cur.get("boundHeaders") or {}) != (prev.get("boundHeaders") or {}):
                findings.append(
                    _make_finding(
                        tier="B_SDK_WIRE",
                        source="aws-smithy-ast",
                        bridge_slug=slug,
                        sdk_language="multi",
                        sdk_version=sdk_ver,
                        service_key=svc_key,
                        summary=f"Smithy boundHeaders / idempotencyToken / httpChecksum bindings shifted on {key}",
                        message=f"- **{key}** [`B_SDK_WIRE`]: Smithy `boundHeaders` changed!",
                    )
                )
            if "httpErrorCodes" in cur and (cur.get("httpErrorCodes") or {}) != (prev.get("httpErrorCodes") or {}):
                findings.append(
                    _make_finding(
                        tier="C_CLOUD_SEMANTIC",
                        source="aws-smithy-ast",
                        bridge_slug=slug,
                        sdk_language="multi",
                        sdk_version=sdk_ver,
                        service_key=svc_key,
                        summary=f"Smithy httpErrorCodes or retryable traits shifted on {key}",
                        message=f"- **{key}** [`C_CLOUD_SEMANTIC`]: Smithy `httpErrorCodes` / `retryable` traits changed!",
                    )
                )
            added_ops = sorted(set(cur["operations"]) - set(prev.get("operations", [])))
            removed_ops = sorted(set(prev.get("operations", [])) - set(cur["operations"]))
            if added_ops:
                findings.append(
                    _make_finding(
                        tier="A_ADDITIVE",
                        source=aws_source,
                        bridge_slug=slug,
                        sdk_language="multi" if aws_source == "aws-smithy-ast" else "python",
                        sdk_version=sdk_ver,
                        service_key=svc_key,
                        operations_added=added_ops,
                        summary=f"Upstream added {len(added_ops)} AWS op(s) on {svc_key}: {', '.join(added_ops[:5])}",
                        message=f"- **{key}** [`A_ADDITIVE`]: Upstream added {len(added_ops)} AWS op(s): `{', '.join(added_ops)}`",
                    )
                )
            if removed_ops:
                findings.append(
                    _make_finding(
                        tier="C_CLOUD_SEMANTIC",
                        source=aws_source,
                        bridge_slug=slug,
                        sdk_language="multi" if aws_source == "aws-smithy-ast" else "python",
                        sdk_version=sdk_ver,
                        service_key=svc_key,
                        summary=f"Upstream removed {len(removed_ops)} AWS op(s) on {svc_key}: {', '.join(removed_ops[:5])}",
                        message=f"- **{key}** [`C_CLOUD_SEMANTIC`]: Upstream removed {len(removed_ops)} AWS op(s): `{', '.join(removed_ops)}`",
                    )
                )

    if live_azure is not None:
        locked_az_by_svc = {
            _normalize_service_key(k): (k, v)
            for k, v in lock.items()
            if k.startswith("azure:") and isinstance(v, dict)
        }
        for key, cur in sorted(live_azure.items()):
            svc_key = _normalize_service_key(key)
            slug = LOCK_SERVICE_TO_BRIDGE_SLUG.get(svc_key, svc_key)
            sdk_ver = str(cur.get("latestStableVersion") or key.split(":")[-1])
            prev_pair = locked_az_by_svc.get(svc_key)
            if not prev_pair:
                findings.append(
                    _make_finding(
                        tier="A_ADDITIVE",
                        source="azure-rest-api-specs",
                        bridge_slug=slug,
                        sdk_language="multi",
                        sdk_version=sdk_ver,
                        service_key=svc_key,
                        operations_added=list(cur.get("operations", [])),
                        summary=f"Newly tracked Azure OpenAPI spec {key}",
                        message=f"- **{key}** [`A_ADDITIVE`]: Newly tracked Azure OpenAPI spec (`{cur['operationCount']}` ops).",
                    )
                )
                continue
            prev_key, prev = prev_pair
            if prev_key != key or cur.get("latestStableVersion") != prev.get("latestStableVersion"):
                findings.append(
                    _make_finding(
                        tier="B_SDK_WIRE",
                        source="azure-rest-api-specs",
                        bridge_slug=slug,
                        sdk_language="multi",
                        sdk_version=sdk_ver,
                        service_key=svc_key,
                        summary=f"Azure latestStableVersion changed from {prev.get('latestStableVersion')} to {cur.get('latestStableVersion')}",
                        message=f"- **{svc_key}** [`B_SDK_WIRE`]: Latest stable Azure version changed from `{prev.get('latestStableVersion')}` to `{cur.get('latestStableVersion')}`.",
                    )
                )
            if cur.get("xMsVersion") != prev.get("xMsVersion"):
                findings.append(
                    _make_finding(
                        tier="B_SDK_WIRE",
                        source="azure-rest-api-specs",
                        bridge_slug=slug,
                        sdk_language="multi",
                        sdk_version=sdk_ver,
                        service_key=svc_key,
                        summary=f"x-ms-version changed from {prev.get('xMsVersion')} to {cur.get('xMsVersion')}",
                        message=f"- **{key}** [`B_SDK_WIRE`]: `x-ms-version` changed from `{prev.get('xMsVersion')}` to `{cur.get('xMsVersion')}`.",
                    )
                )
            added_ops = sorted(set(cur["operations"]) - set(prev.get("operations", [])))
            removed_ops = sorted(set(prev.get("operations", [])) - set(cur["operations"]))
            if added_ops:
                findings.append(
                    _make_finding(
                        tier="A_ADDITIVE",
                        source="azure-rest-api-specs",
                        bridge_slug=slug,
                        sdk_language="multi",
                        sdk_version=sdk_ver,
                        service_key=svc_key,
                        operations_added=added_ops,
                        summary=f"Azure spec added {len(added_ops)} op(s) on {svc_key}",
                        message=f"- **{key}** [`A_ADDITIVE`]: Azure spec added {len(added_ops)} op(s): `{', '.join(added_ops)}`",
                    )
                )
            if removed_ops:
                findings.append(
                    _make_finding(
                        tier="C_CLOUD_SEMANTIC",
                        source="azure-rest-api-specs",
                        bridge_slug=slug,
                        sdk_language="multi",
                        sdk_version=sdk_ver,
                        service_key=svc_key,
                        summary=f"Azure spec removed {len(removed_ops)} op(s) on {svc_key}",
                        message=f"- **{key}** [`C_CLOUD_SEMANTIC`]: Azure spec removed {len(removed_ops)} op(s): `{', '.join(removed_ops)}`",
                    )
                )
            if sorted(cur.get("requiredHeaders", [])) != sorted(prev.get("requiredHeaders", [])):
                added_h = sorted(set(cur.get("requiredHeaders", [])) - set(prev.get("requiredHeaders", [])))
                removed_h = sorted(set(prev.get("requiredHeaders", [])) - set(cur.get("requiredHeaders", [])))
                if added_h or removed_h:
                    findings.append(
                        _make_finding(
                            tier="B_SDK_WIRE",
                            source="azure-rest-api-specs",
                            bridge_slug=slug,
                            sdk_language="multi",
                            sdk_version=sdk_ver,
                            service_key=svc_key,
                            summary=f"Azure x-ms-* headers drifted (added={added_h}, removed={removed_h})",
                            message=f"- **{key}** [`B_SDK_WIRE`]: Required `x-ms-*` headers drifted (added={added_h}, removed={removed_h}).",
                        )
                    )

    if live_typespecs is not None and isinstance(lock.get("typeSpecs"), dict):
        locked_ts = lock["typeSpecs"]
        for area, cur_ts in sorted(live_typespecs.items()):
            prev_ts = locked_ts.get(area)
            area_slug = {
                "BlobStorage": "azure-blob-storage",
                "KeyVault": "secrets-config-kms",
                "AppConfiguration": "secrets-config-kms",
                "EventGrid": "azure-eventgrid",
                "OpenAIInference": "genai-bedrock-aoai",
                "Tables": "azure-cosmos-nosql",
            }.get(area, area.lower())
            if prev_ts is None:
                findings.append(
                    _make_finding(
                        tier="A_ADDITIVE",
                        source="azure-rest-api-specs",
                        bridge_slug=area_slug,
                        sdk_language="multi",
                        sdk_version=",".join(cur_ts.get("versions", [])) or "typespec",
                        operations_added=list(cur_ts.get("operations", [])),
                        summary=f"New Azure TypeSpec detected for {area}",
                        message=f"- **TypeSpec {area}** [`A_ADDITIVE`]: Detected new `.tsp` surface ({len(cur_ts.get('operations', []))} ops).",
                    )
                )
                continue
            added_ops = sorted(set(cur_ts.get("operations", [])) - set(prev_ts.get("operations", [])))
            removed_ops = sorted(set(prev_ts.get("operations", [])) - set(cur_ts.get("operations", [])))
            if added_ops:
                findings.append(
                    _make_finding(
                        tier="A_ADDITIVE",
                        source="azure-rest-api-specs",
                        bridge_slug=area_slug,
                        sdk_language="multi",
                        sdk_version=",".join(cur_ts.get("versions", [])) or "typespec",
                        operations_added=added_ops,
                        summary=f"Azure TypeSpec {area} added ops: {', '.join(added_ops)}",
                        message=f"- **TypeSpec {area}** [`A_ADDITIVE`]: Added TypeSpec op(s): `{', '.join(added_ops)}`.",
                    )
                )
            if removed_ops:
                findings.append(
                    _make_finding(
                        tier="C_CLOUD_SEMANTIC",
                        source="azure-rest-api-specs",
                        bridge_slug=area_slug,
                        sdk_language="multi",
                        sdk_version=",".join(cur_ts.get("versions", [])) or "typespec",
                        summary=f"Azure TypeSpec {area} removed ops: {', '.join(removed_ops)}",
                        message=f"- **TypeSpec {area}** [`C_CLOUD_SEMANTIC`]: Removed TypeSpec op(s): `{', '.join(removed_ops)}`.",
                    )
                )
            if cur_ts.get("routes", []) != prev_ts.get("routes", []) or cur_ts.get("versions", []) != prev_ts.get("versions", []):
                findings.append(
                    _make_finding(
                        tier="B_SDK_WIRE",
                        source="azure-rest-api-specs",
                        bridge_slug=area_slug,
                        sdk_language="multi",
                        sdk_version=",".join(cur_ts.get("versions", [])) or "typespec",
                        summary=f"Azure TypeSpec {area} routes/versions drifted",
                        message=f"- **TypeSpec {area}** [`B_SDK_WIRE`]: TypeSpec `@route` or `Versions` enum drifted.",
                    )
                )

    if live_cosmos_ast is not None:
        cosmos_entry = next(
            (v for k, v in lock.items() if k.startswith("azure:cosmos-nosql:") and isinstance(v, dict)),
            {},
        )
        prev_wc = cosmos_entry.get("wireContract")
        if isinstance(prev_wc, dict) and prev_wc:
            ver_cur = (live_cosmos_ast.get("versions") or {}).get("CurrentVersion", "")
            ver_prev = (prev_wc.get("versions") or {}).get("CurrentVersion", "")
            sha_ver = str(live_cosmos_ast.get("sha") or ver_cur or "cosmos-sdk")
            if ver_cur and ver_prev and ver_cur != ver_prev:
                findings.append(
                    _make_finding(
                        tier="B_SDK_WIRE",
                        source="azure-cosmos-sdk-ast",
                        bridge_slug="azure-cosmos-nosql",
                        sdk_language="python",
                        sdk_version=sha_ver,
                        service_key="azure:cosmos-nosql",
                        summary=f"Cosmos Versions.CurrentVersion bumped {ver_prev} -> {ver_cur}",
                        message=f"- **azure:cosmos-nosql** [`B_SDK_WIRE`]: `Versions.CurrentVersion` bumped from `{ver_prev}` to `{ver_cur}`.",
                    )
                )
            dotnet_ver_cur = str(live_cosmos_ast.get("dotnetCurrentVersion") or "")
            dotnet_ver_prev = str(prev_wc.get("dotnetCurrentVersion") or "")
            if dotnet_ver_cur and dotnet_ver_prev and dotnet_ver_cur != dotnet_ver_prev:
                findings.append(
                    _make_finding(
                        tier="B_SDK_WIRE",
                        source="azure-cosmos-sdk-ast",
                        bridge_slug="azure-cosmos-nosql",
                        sdk_language="dotnet",
                        sdk_version=sha_ver,
                        service_key="azure:cosmos-nosql",
                        summary=f"Cosmos .NET HttpConstants.CurrentVersion bumped {dotnet_ver_prev} -> {dotnet_ver_cur}",
                        message=f"- **azure:cosmos-nosql** [`B_SDK_WIRE`]: .NET `HttpConstants.CurrentVersion` bumped from `{dotnet_ver_prev}` to `{dotnet_ver_cur}`.",
                    )
                )
            # StatusCodes / SubStatusCodes semantic changes
            for sc_field in ("statusCodes", "subStatusCodes"):
                prev_map = prev_wc.get(sc_field) or {}
                cur_map = live_cosmos_ast.get(sc_field) or {}
                changed_vals = [
                    k for k in set(prev_map) & set(cur_map) if prev_map[k] != cur_map[k]
                ]
                removed_keys = sorted(set(prev_map) - set(cur_map))
                added_keys = sorted(set(cur_map) - set(prev_map))
                if changed_vals or removed_keys:
                    findings.append(
                        _make_finding(
                            tier="C_CLOUD_SEMANTIC",
                            source="azure-cosmos-sdk-ast",
                            bridge_slug="azure-cosmos-nosql",
                            sdk_language="python",
                            sdk_version=sha_ver,
                            service_key="azure:cosmos-nosql",
                            summary=f"Cosmos {sc_field} semantics shifted (changed={changed_vals}, removed={removed_keys})",
                            message=f"- **azure:cosmos-nosql** [`C_CLOUD_SEMANTIC`]: Cosmos `{sc_field}` changed/removed: changed=`{changed_vals}`, removed=`{removed_keys}`.",
                        )
                    )
                elif added_keys and sc_field == "subStatusCodes":
                    findings.append(
                        _make_finding(
                            tier="A_ADDITIVE",
                            source="azure-cosmos-sdk-ast",
                            bridge_slug="azure-cosmos-nosql",
                            sdk_language="python",
                            sdk_version=sha_ver,
                            service_key="azure:cosmos-nosql",
                            summary=f"Cosmos added optional SubStatusCodes: {', '.join(added_keys)}",
                            message=f"- **azure:cosmos-nosql** [`A_ADDITIVE`]: Added optional `{sc_field}`: `{', '.join(added_keys)}`.",
                        )
                    )
                elif added_keys and sc_field == "statusCodes":
                    findings.append(
                        _make_finding(
                            tier="C_CLOUD_SEMANTIC",
                            source="azure-cosmos-sdk-ast",
                            bridge_slug="azure-cosmos-nosql",
                            sdk_language="python",
                            sdk_version=sha_ver,
                            service_key="azure:cosmos-nosql",
                            summary=f"Cosmos added StatusCodes: {', '.join(added_keys)}",
                            message=f"- **azure:cosmos-nosql** [`C_CLOUD_SEMANTIC`]: Added `StatusCodes`: `{', '.join(added_keys)}`.",
                        )
                    )
            # HttpHeaders
            prev_hdrs = prev_wc.get("httpHeaders") or {}
            cur_hdrs = live_cosmos_ast.get("httpHeaders") or {}
            added_hdrs = sorted(set(cur_hdrs) - set(prev_hdrs))
            removed_hdrs = sorted(set(prev_hdrs) - set(cur_hdrs))
            if removed_hdrs:
                findings.append(
                    _make_finding(
                        tier="B_SDK_WIRE",
                        source="azure-cosmos-sdk-ast",
                        bridge_slug="azure-cosmos-nosql",
                        sdk_language="python",
                        sdk_version=sha_ver,
                        service_key="azure:cosmos-nosql",
                        summary=f"Cosmos HttpHeaders removed: {', '.join(removed_hdrs)}",
                        message=f"- **azure:cosmos-nosql** [`B_SDK_WIRE`]: Removed `HttpHeaders`: `{', '.join(removed_hdrs)}`.",
                    )
                )
            if added_hdrs:
                wire_keywords = ("queryplan", "query_plan", "batch", "crosspartition", "isquery", "version", "required")
                req_added = [
                    h for h in added_hdrs
                    if any(w in h.lower() or w in str(cur_hdrs[h]).lower() for w in wire_keywords)
                ]
                opt_added = [h for h in added_hdrs if h not in req_added]
                if req_added:
                    findings.append(
                        _make_finding(
                            tier="B_SDK_WIRE",
                            source="azure-cosmos-sdk-ast",
                            bridge_slug="azure-cosmos-nosql",
                            sdk_language="python",
                            sdk_version=sha_ver,
                            service_key="azure:cosmos-nosql",
                            summary=f"Cosmos added query-plan/batch wire headers: {', '.join(req_added)}",
                            message=f"- **azure:cosmos-nosql** [`B_SDK_WIRE`]: Added Cosmos wire `HttpHeaders`: `{', '.join(req_added)}`.",
                        )
                    )
                if opt_added:
                    findings.append(
                        _make_finding(
                            tier="A_ADDITIVE",
                            source="azure-cosmos-sdk-ast",
                            bridge_slug="azure-cosmos-nosql",
                            sdk_language="python",
                            sdk_version=sha_ver,
                            service_key="azure:cosmos-nosql",
                            summary=f"Cosmos added optional HttpHeaders: {', '.join(opt_added)}",
                            message=f"- **azure:cosmos-nosql** [`A_ADDITIVE`]: Added optional Cosmos `HttpHeaders`: `{', '.join(opt_added)}`.",
                        )
                    )
            for rt_field in ("resourceTypes", "patchOperationTypes"):
                if (live_cosmos_ast.get(rt_field) or {}) != (prev_wc.get(rt_field) or {}):
                    findings.append(
                        _make_finding(
                            tier="B_SDK_WIRE",
                            source="azure-cosmos-sdk-ast",
                            bridge_slug="azure-cosmos-nosql",
                            sdk_language="python",
                            sdk_version=sha_ver,
                            service_key="azure:cosmos-nosql",
                            summary=f"Cosmos {rt_field} drifted",
                            message=f"- **azure:cosmos-nosql** [`B_SDK_WIRE`]: Cosmos `{rt_field}` drifted.",
                        )
                    )

    if live_amqp_ast is not None:
        sb_entry = next(
            (v for k, v in lock.items() if k.startswith("azure:servicebus-runtime:") and isinstance(v, dict)),
            {},
        )
        eh_entry = next(
            (v for k, v in lock.items() if k.startswith("azure:eventhubs:") and isinstance(v, dict)),
            {},
        )
        sha_ver = str(live_amqp_ast.get("sha") or "amqp-sdk")
        for sub_key, slug, entry in (
            ("servicebus", "azure-servicebus-queues", sb_entry),
            ("eventhubs", "azure-eventhubs", eh_entry),
        ):
            prev_wc = entry.get("wireContract")
            cur_sub = live_amqp_ast.get(sub_key) or {}
            if not isinstance(prev_wc, dict) or not prev_wc:
                continue
            for field in ("managementOps", "amqpErrorSymbols", "frameProperties"):
                if cur_sub.get(field) != prev_wc.get(field):
                    findings.append(
                        _make_finding(
                            tier="B_SDK_WIRE",
                            source="azure-amqp-sdk-ast",
                            bridge_slug=slug,
                            sdk_language="python",
                            sdk_version=sha_ver,
                            service_key=f"azure:{sub_key if sub_key == 'eventhubs' else 'servicebus-runtime'}",
                            summary=f"AMQP 1.0 {sub_key}.{field} constants drifted",
                            message=f"- **{slug}** [`B_SDK_WIRE`]: AMQP 1.0 `{sub_key}.{field}` constants drifted.",
                        )
                    )

    if live_openai_spec is not None:
        oa_entry = next(
            (v for k, v in lock.items() if k.startswith("azure:openai:") and isinstance(v, dict)),
            {},
        )
        prev_wc = oa_entry.get("wireContract")
        if isinstance(prev_wc, dict) and prev_wc:
            oa_ver = str(live_openai_spec.get("version") or "openai-openapi")
            prev_eps = prev_wc.get("endpoints") or {}
            cur_eps = live_openai_spec.get("endpoints") or {}
            added_eps = sorted(set(cur_eps) - set(prev_eps))
            removed_eps = sorted(set(prev_eps) - set(cur_eps))
            if removed_eps:
                findings.append(
                    _make_finding(
                        tier="C_CLOUD_SEMANTIC",
                        source="openai-openapi",
                        bridge_slug="genai-bedrock-aoai",
                        sdk_language="multi",
                        sdk_version=oa_ver,
                        service_key="azure:openai",
                        summary=f"OpenAI OpenAPI removed endpoints: {', '.join(removed_eps)}",
                        message=f"- **genai-bedrock-aoai** [`C_CLOUD_SEMANTIC`]: OpenAI spec removed endpoint(s): `{', '.join(removed_eps)}`.",
                    )
                )
            if added_eps:
                new_ops = []
                for ep in added_eps:
                    new_ops.extend(op for op in cur_eps[ep].values() if op)
                findings.append(
                    _make_finding(
                        tier="A_ADDITIVE",
                        source="openai-openapi",
                        bridge_slug="genai-bedrock-aoai",
                        sdk_language="multi",
                        sdk_version=oa_ver,
                        service_key="azure:openai",
                        operations_added=new_ops,
                        summary=f"OpenAI OpenAPI added endpoints: {', '.join(added_eps)}",
                        message=f"- **genai-bedrock-aoai** [`A_ADDITIVE`]: OpenAI spec added endpoint(s): `{', '.join(added_eps)}`.",
                    )
                )
            if (live_openai_spec.get("schemas") or {}) != (prev_wc.get("schemas") or {}):
                findings.append(
                    _make_finding(
                        tier="B_SDK_WIRE",
                        source="openai-openapi",
                        bridge_slug="genai-bedrock-aoai",
                        sdk_language="multi",
                        sdk_version=oa_ver,
                        service_key="azure:openai",
                        summary="OpenAI OpenAPI schemas/properties shifted",
                        message="- **genai-bedrock-aoai** [`B_SDK_WIRE`]: OpenAI OpenAPI `components.schemas` drifted.",
                    )
                )

    if live_grammars is not None:
        locked_grammars = lock.get("grammars") or {}
        for gname, cur_g in sorted(live_grammars.items()):
            prev_g = locked_grammars.get(gname)
            if not isinstance(prev_g, dict):
                continue
            gver = str(cur_g.get("sha") or prev_g.get("sha") or "")
            if gname == "cosmos-sql":
                if cur_g.get("queryFeatures", {}) != prev_g.get("queryFeatures", {}):
                    findings.append(
                        _make_finding(
                            tier="C_CLOUD_SEMANTIC",
                            source="cosmos-sql-grammar",
                            bridge_slug="azure-cosmos-nosql",
                            sdk_language="dotnet",
                            sdk_version=gver,
                            summary="Cosmos SQL QueryFeatures bitmask/flags shifted",
                            message="- **cosmos-sql** [`C_CLOUD_SEMANTIC`]: `QueryFeatures` flags shifted!",
                        )
                    )
                if cur_g.get("operators", []) != prev_g.get("operators", []) or cur_g.get("parserRules", []) != prev_g.get("parserRules", []) or cur_g.get("kTokens", []) != prev_g.get("kTokens", []):
                    findings.append(
                        _make_finding(
                            tier="B_SDK_WIRE",
                            source="cosmos-sql-grammar",
                            bridge_slug="azure-cosmos-nosql",
                            sdk_language="dotnet",
                            sdk_version=gver,
                            summary="Cosmos sql.g4 parser rules/tokens or scalar operators shifted",
                            message="- **cosmos-sql** [`B_SDK_WIRE`]: `sql.g4` rules/tokens or operator enums shifted.",
                        )
                    )
                added_fns = sorted(set(cur_g.get("builtinFunctions", [])) - set(prev_g.get("builtinFunctions", [])))
                removed_fns = sorted(set(prev_g.get("builtinFunctions", [])) - set(cur_g.get("builtinFunctions", [])))
                if removed_fns:
                    findings.append(
                        _make_finding(
                            tier="C_CLOUD_SEMANTIC",
                            source="cosmos-sql-grammar",
                            bridge_slug="azure-cosmos-nosql",
                            sdk_language="dotnet",
                            sdk_version=gver,
                            summary=f"Cosmos SQL removed built-in functions: {', '.join(removed_fns)}",
                            message=f"- **cosmos-sql** [`C_CLOUD_SEMANTIC`]: Removed built-in functions: `{', '.join(removed_fns)}`.",
                        )
                    )
                if added_fns:
                    findings.append(
                        _make_finding(
                            tier="A_ADDITIVE",
                            source="cosmos-sql-grammar",
                            bridge_slug="azure-cosmos-nosql",
                            sdk_language="dotnet",
                            sdk_version=gver,
                            operations_added=added_fns,
                            summary=f"Cosmos SQL added built-in functions: {', '.join(added_fns)}",
                            message=f"- **cosmos-sql** [`A_ADDITIVE`]: Added built-in scalar functions: `{', '.join(added_fns)}`.",
                        )
                    )
            elif gname == "ddb-partiql":
                if cur_g.get("ddbSubsetTokens", []) != prev_g.get("ddbSubsetTokens", []) or cur_g.get("ddbSubsetRules", []) != prev_g.get("ddbSubsetRules", []):
                    findings.append(
                        _make_finding(
                            tier="B_SDK_WIRE",
                            source="partiql-grammar",
                            bridge_slug="aws-dynamodb",
                            sdk_language="kotlin",
                            sdk_version=gver,
                            summary="DynamoDB PartiQL subset ANTLR4 tokens/rules drifted",
                            message="- **ddb-partiql** [`B_SDK_WIRE`]: DynamoDB PartiQL subset tokens/rules drifted.",
                        )
                    )
            elif gname == "sns-eventbridge-pattern":
                prev_mt = prev_g.get("matchTypes", [])
                cur_mt = cur_g.get("matchTypes", [])
                removed_mt = sorted(set(prev_mt) - set(cur_mt))
                added_mt = sorted(set(cur_mt) - set(prev_mt))
                if removed_mt:
                    findings.append(
                        _make_finding(
                            tier="C_CLOUD_SEMANTIC",
                            source="event-ruler-ast",
                            bridge_slug="aws-sqs-sns",
                            sdk_language="java",
                            sdk_version=gver,
                            summary=f"EventRuler MatchType removed: {', '.join(removed_mt)}",
                            message=f"- **sns-eventbridge-pattern** [`C_CLOUD_SEMANTIC`]: `MatchType.java` removed `{', '.join(removed_mt)}`.",
                        )
                    )
                elif added_mt:
                    findings.append(
                        _make_finding(
                            tier="B_SDK_WIRE",
                            source="event-ruler-ast",
                            bridge_slug="aws-sqs-sns",
                            sdk_language="java",
                            sdk_version=gver,
                            summary=f"EventRuler MatchType added: {', '.join(added_mt)}",
                            message=f"- **sns-eventbridge-pattern** [`B_SDK_WIRE`]: `MatchType.java` added `{', '.join(added_mt)}`.",
                        )
                    )
                elif cur_g.get("testVectorCount", 0) != prev_g.get("testVectorCount", 0):
                    findings.append(
                        _make_finding(
                            tier="A_ADDITIVE",
                            source="event-ruler-ast",
                            bridge_slug="aws-sqs-sns",
                            sdk_language="java",
                            sdk_version=gver,
                            summary=f"EventRuler test vector count changed {prev_g.get('testVectorCount', 0)} -> {cur_g.get('testVectorCount', 0)}",
                            message=f"- **sns-eventbridge-pattern** [`A_ADDITIVE`]: EventRuler test vector count changed `{prev_g.get('testVectorCount', 0)}` -> `{cur_g.get('testVectorCount', 0)}`.",
                        )
                    )
            elif gname == "ddb-expr":
                if cur_g.get("exportedFunctions", []) != prev_g.get("exportedFunctions", []) or cur_g.get("operators", []) != prev_g.get("operators", []):
                    findings.append(
                        _make_finding(
                            tier="B_SDK_WIRE",
                            source="ddb-expr-sdk-ast",
                            bridge_slug="aws-dynamodb",
                            sdk_language="go",
                            sdk_version=gver,
                            summary="aws-sdk-go-v2 DynamoDB expression builders/operators shifted",
                            message="- **ddb-expr** [`B_SDK_WIRE`]: `feature/dynamodb/expression` exported functions/operators shifted.",
                        )
                    )
            elif gname == "table-odata":
                if cur_g.get("operators", []) != prev_g.get("operators", []) or cur_g.get("literalFormats", []) != prev_g.get("literalFormats", []):
                    findings.append(
                        _make_finding(
                            tier="B_SDK_WIRE",
                            source="azure-table-odata-ast",
                            bridge_slug="azure-cosmos-nosql",
                            sdk_language="dotnet",
                            sdk_version=gver,
                            summary="Azure.Data.Tables OData operators/literal formats shifted",
                            message="- **table-odata** [`B_SDK_WIRE`]: `UriHelper.cs` / `TableOdataFilter.cs` drifted.",
                        )
                    )
            elif gname == "sb-sql92":
                if cur_g.get("surfaceMembers", []) != prev_g.get("surfaceMembers", []):
                    findings.append(
                        _make_finding(
                            tier="B_SDK_WIRE",
                            source="azure-sb-sqlfilter-ast",
                            bridge_slug="azure-servicebus-queues",
                            sdk_language="dotnet",
                            sdk_version=gver,
                            summary="Azure.Messaging.ServiceBus SqlRuleFilter/Action surface shifted",
                            message="- **sb-sql92** [`B_SDK_WIRE`]: `SqlRuleFilter.cs` / `SqlRuleAction.cs` public surface shifted.",
                        )
                    )

    if live_gcp is not None:
        locked_gcp = lock.get("gcp") or {}
        if live_gcp["goModules"] and locked_gcp.get("goModules") != live_gcp["goModules"]:
            findings.append(
                _make_finding(
                    tier="C_CLOUD_SEMANTIC",
                    source="gcp-dependency-lock",
                    bridge_slug="multi",
                    sdk_language="go",
                    sdk_version="go.mod",
                    summary="bridges/go.mod cloud.google.com/go* versions drifted from lockfile",
                    message="- **gcp** [`C_CLOUD_SEMANTIC`]: `bridges/go.mod` `cloud.google.com/go*` versions drifted from lockfile.",
                )
            )
        if live_gcp["emulatorImages"] and locked_gcp.get("emulatorImages") != live_gcp["emulatorImages"]:
            findings.append(
                _make_finding(
                    tier="C_CLOUD_SEMANTIC",
                    source="gcp-dependency-lock",
                    bridge_slug="multi",
                    sdk_language="multi",
                    sdk_version="emulators",
                    summary="docker-compose.emulators.yml images drifted from lockfile",
                    message="- **gcp** [`C_CLOUD_SEMANTIC`]: `conformance/emulators/docker-compose.emulators.yml` images drifted from lockfile.",
                )
            )

    return findings


def diff_live_vs_lock(
    lock: dict[str, Any],
    live_aws: dict[str, dict[str, Any]] | None,
    live_azure: dict[str, dict[str, Any]] | None,
    live_gcp: dict[str, Any] | None,
) -> list[str]:
    findings = classify_live_drifts(lock, live_aws, live_azure, live_gcp)
    return [f["message"] for f in findings]


def build_drift_payload_v1(
    findings: list[dict[str, Any]],
    report_text: str,
) -> dict[str, Any]:
    """Build deterministic `drift.payload.v1` JSON payload from findings."""
    if not findings:
        top_tier = "A_ADDITIVE"
        primary_source = "botocore"
        bridge_slug = "multi"
        sdk_language = "multi"
        sdk_version = ""
        ops_added: list[str] = []
        wire_summary = "No upstream drift detected"
    else:
        ordered = sorted(
            findings,
            key=lambda f: (-DRIFT_TIER_ORDER.get(f["tier"], 1), f["source"], f["bridgeSlug"]),
        )
        top_tier = ordered[0]["tier"]
        primary_source = ordered[0]["source"]
        slugs = sorted({f["bridgeSlug"] for f in findings if f.get("bridgeSlug")})
        bridge_slug = ",".join(slugs) if slugs else "multi"
        langs = {f["sdkLanguage"] for f in findings if f.get("sdkLanguage")}
        sdk_language = next(iter(langs)) if len(langs) == 1 else "multi"
        sdk_version = ordered[0].get("sdkVersion", "")
        ops_added = sorted({op for f in findings for op in f.get("operationsAdded", [])})
        summaries = [f["summary"] for f in ordered if f.get("summary")]
        wire_summary = "; ".join(summaries)[:500]

    report_sha = hashlib.sha256(report_text.encode("utf-8")).hexdigest()
    return {
        "schemaVersion": DRIFT_PAYLOAD_SCHEMA_VERSION,
        "driftClass": top_tier,
        "source": primary_source,
        "bridgeSlug": bridge_slug,
        "sdkLanguage": sdk_language,
        "sdkVersion": sdk_version,
        "operationsAdded": ops_added,
        "wireDiffSummary": wire_summary,
        "reportSha256": report_sha,
    }


def is_control_plane_op(op_name: str) -> bool:
    return op_name.startswith(CONTROL_PLANE_OP_PREFIXES) or bool(
        CONTROL_PLANE_PUT_POLICY_RE.match(op_name)
    )


def _build_manifest_owner_index(manifests_dir: pathlib.Path) -> tuple[dict[str, pathlib.Path], dict[str, pathlib.Path]]:
    svc_to_manifest: dict[str, pathlib.Path] = {}
    slug_to_manifest: dict[str, pathlib.Path] = {}
    for mp in sorted(manifests_dir.glob("*.manifest.json")):
        m = json.loads(mp.read_text(encoding="utf-8"))
        bid = str(m.get("bridgeId") or "")
        if bid:
            slug_to_manifest[bid] = mp
        for mod in m.get("terraformModules") or []:
            slug = str(mod).removeprefix("//terraform/modules/")
            if slug:
                slug_to_manifest[slug] = mp
        for raw_svc in (m.get("upstreamClassifications") or {}).keys():
            svc_to_manifest[_normalize_service_key(raw_svc)] = mp
        for op in m.get("operations") or []:
            for svc in SUBSERVICE_TO_LOCK_SERVICES.get(op.get("subService", ""), ()):
                svc_to_manifest.setdefault(svc, mp)
    return svc_to_manifest, slug_to_manifest


def _resolve_manifest_for_service(
    svc_key: str,
    svc_to_manifest: dict[str, pathlib.Path],
    slug_to_manifest: dict[str, pathlib.Path],
) -> pathlib.Path | None:
    if svc_key in svc_to_manifest:
        return svc_to_manifest[svc_key]
    slug = LOCK_SERVICE_TO_BRIDGE_SLUG.get(svc_key)
    if slug and slug in slug_to_manifest:
        return slug_to_manifest[slug]
    return None


def scaffold_unsupported_ops(
    lock: dict[str, Any],
    manifests_dir: pathlib.Path,
    cloud: str,
    embedded_dir: pathlib.Path | None = None,
    portal_script: pathlib.Path | None = None,
) -> list[str]:
    """Deterministically scaffold unclassified ops into `manifest['upstreamClassifications']`."""
    locked_ops_by_svc, _ = _extract_locked_ops(lock, cloud)
    svc_to_manifest, slug_to_manifest = _build_manifest_owner_index(manifests_dir)

    # Track operations already classified anywhere across manifests
    already_classified: dict[str, set[str]] = {svc: set() for svc in locked_ops_by_svc}
    manifest_cache: dict[pathlib.Path, dict[str, Any]] = {}
    for mp in sorted(manifests_dir.glob("*.manifest.json")):
        m = json.loads(mp.read_text(encoding="utf-8"))
        manifest_cache[mp] = m
        for op_entry in m.get("operations", []):
            sub = op_entry.get("subService", "")
            op_name = op_entry.get("operation", "")
            upstream_refs = op_entry.get("upstreamOperations")
            if upstream_refs:
                for ref in upstream_refs:
                    if ref.startswith(("aws:", "azure:")):
                        parts = ref.split(":", 2)
                        if len(parts) == 3:
                            ns = _normalize_service_key(f"{parts[0]}:{parts[1]}")
                            if ns in already_classified:
                                already_classified[ns].add(parts[2])
            else:
                for csvc in SUBSERVICE_TO_LOCK_SERVICES.get(sub, ()):
                    if csvc in already_classified and op_name in locked_ops_by_svc[csvc]:
                        already_classified[csvc].add(op_name)
        for raw_svc, op_map in (m.get("upstreamClassifications") or {}).items():
            ns = _normalize_service_key(raw_svc)
            if ns in already_classified and isinstance(op_map, dict):
                already_classified[ns].update(op_map.keys())

    modified_manifests: set[pathlib.Path] = set()
    scaffolded: list[str] = []

    for svc_key in sorted(locked_ops_by_svc.keys()):
        missing_ops = sorted(locked_ops_by_svc[svc_key] - already_classified.get(svc_key, set()))
        if not missing_ops:
            continue
        owner_mp = _resolve_manifest_for_service(svc_key, svc_to_manifest, slug_to_manifest)
        if owner_mp is None:
            raise ValueError(
                f"Cannot resolve owning manifest for service {svc_key!r} in {manifests_dir}"
            )
        m = manifest_cache[owner_mp]
        up_cls = m.setdefault("upstreamClassifications", {})
        svc_cls = up_cls.setdefault(svc_key, {})
        for op_name in missing_ops:
            if op_name in svc_cls:
                continue
            if is_control_plane_op(op_name):
                svc_cls[op_name] = {"status": "ddl_guarded"}
            else:
                svc_cls[op_name] = {
                    "status": "unsupported",
                    "remediation": DEFAULT_UNSUPPORTED_REMEDIATION,
                }
            scaffolded.append(f"{owner_mp.name}:{svc_key}:{op_name}->{svc_cls[op_name]['status']}")
            modified_manifests.add(owner_mp)

    for mp in sorted(modified_manifests):
        m = manifest_cache[mp]
        if isinstance(m.get("upstreamClassifications"), dict):
            m["upstreamClassifications"] = {
                sk: dict(sorted(omap.items()))
                for sk, omap in sorted(m["upstreamClassifications"].items())
            }
        mp.write_text(json.dumps(m, indent=2) + "\n", encoding="utf-8")

    if embedded_dir is not None and embedded_dir.is_dir():
        for mp in sorted(manifests_dir.glob("*.manifest.json")):
            shutil.copy2(mp, embedded_dir / mp.name)

    if portal_script is not None and portal_script.is_file():
        subprocess.run([sys.executable, str(portal_script)], check=True)

    return scaffolded


def _write_report(report_out: str, body: str) -> None:
    if not report_out:
        return
    out_path = pathlib.Path(report_out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(body, encoding="utf-8")


def _write_payload(payload_out: str, payload: dict[str, Any]) -> None:
    if not payload_out:
        return
    out_path = pathlib.Path(payload_out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _merge_aws_smithy_and_botocore(
    smithy_snap: dict[str, dict[str, Any]] | None,
    botocore_snap: dict[str, dict[str, Any]] | None,
    existing_lock: dict[str, Any],
) -> dict[str, dict[str, Any]] | None:
    if smithy_snap is None and botocore_snap is None:
        return None
    if smithy_snap is not None and botocore_snap is None:
        return smithy_snap
    if smithy_snap is None and botocore_snap is not None:
        # Preserve existing v2.1 Smithy fields if present on existing_lock
        prev_by_svc = {
            _normalize_service_key(k): v
            for k, v in existing_lock.items()
            if k.startswith("aws:") and isinstance(v, dict)
        }
        merged: dict[str, dict[str, Any]] = {}
        for k, entry in botocore_snap.items():
            e = dict(entry)
            prev = prev_by_svc.get(_normalize_service_key(k), {})
            for skey in ("smithyCommitSha", "smithyModelPath", "smithyProtocols", "httpErrorCodes", "boundHeaders"):
                if skey in prev and skey not in e:
                    e[skey] = prev[skey]
            merged[k] = e
        return merged

    assert smithy_snap is not None and botocore_snap is not None
    boto_by_svc = {_normalize_service_key(k): v for k, v in botocore_snap.items()}
    merged = {}
    for k, s_entry in smithy_snap.items():
        e = dict(s_entry)
        b_entry = boto_by_svc.get(_normalize_service_key(k))
        if b_entry:
            if not e.get("checksumFormat") and b_entry.get("checksumFormat"):
                e["checksumFormat"] = b_entry["checksumFormat"]
            if not e.get("targetPrefix") and b_entry.get("targetPrefix"):
                e["targetPrefix"] = b_entry["targetPrefix"]
            if b_entry.get("httpChecksumTraits") and not e.get("httpChecksumTraits"):
                e["httpChecksumTraits"] = b_entry["httpChecksumTraits"]
            # Keep union of Smithy AST ops and botocore ops if botocore has legacy ops
            merged_ops = sorted(set(e.get("operations", [])) | set(b_entry.get("operations", [])))
            e["operations"] = merged_ops
            e["operationCount"] = len(merged_ops)
        merged[k] = e
    return merged


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Multi-cloud upstream API spec, wire-contract & grammar drift engine (F31 + F45c)."
    )
    parser.add_argument("--cloud", choices=["both", "aws", "azure"], default="both")
    parser.add_argument("--baseline-file", default="conformance/vectors/upstream-spec-lock.json")
    parser.add_argument("--manifests-dir", default="manifests")
    parser.add_argument("--live-upstream", action="store_true")
    parser.add_argument("--update-lock", action="store_true")
    parser.add_argument("--fetch-all-upstream", action="store_true")
    parser.add_argument("--scaffold-unsupported-ops", action="store_true")
    parser.add_argument("--embedded-manifests-dir", default="tools/bridge-compass/internal/manifests/embedded")
    parser.add_argument("--portal-script", default="")
    parser.add_argument("--azure-specs-dir", default="")
    parser.add_argument("--aws-smithy-dir", default="")
    parser.add_argument("--cosmos-sdk-dir", default="")
    parser.add_argument("--amqp-sdk-dir", default="")
    parser.add_argument("--openai-spec-file", default="")
    parser.add_argument("--cosmos-dotnet-dir", default="")
    parser.add_argument("--partiql-dir", default="")
    parser.add_argument("--event-ruler-dir", default="")
    parser.add_argument("--aws-go-sdk-dir", default="")
    parser.add_argument("--azure-dotnet-sdk-dir", default="")
    parser.add_argument("--go-mod", default="bridges/go.mod")
    parser.add_argument("--emulator-compose", default="conformance/emulators/docker-compose.emulators.yml")
    parser.add_argument("--report-out", default="")
    parser.add_argument("--payload-out", default="")
    args = parser.parse_args(argv)

    lock_path = pathlib.Path(args.baseline_file)
    manifests_dir = pathlib.Path(args.manifests_dir)
    go_mod_path = pathlib.Path(args.go_mod)
    compose_path = pathlib.Path(args.emulator_compose)

    existing_lock: dict[str, Any] = {}
    if lock_path.exists():
        existing_lock = json.loads(lock_path.read_text(encoding="utf-8"))

    any_extra_source_flag = any(
        [
            args.aws_smithy_dir,
            args.cosmos_sdk_dir,
            args.amqp_sdk_dir,
            args.openai_spec_file,
            args.cosmos_dotnet_dir,
            args.partiql_dir,
            args.event_ruler_dir,
            args.aws_go_sdk_dir,
            args.azure_dotnet_sdk_dir,
            args.fetch_all_upstream,
        ]
    )

    if args.update_lock or args.live_upstream or any_extra_source_flag:
        tmp_clone_dir: pathlib.Path | None = None
        try:
            if args.fetch_all_upstream:
                tmp_clone_dir = pathlib.Path(tempfile.mkdtemp(prefix="upstream-f45c-"))

            # 1. AWS Smithy + optional botocore
            smithy_dir: pathlib.Path | None = pathlib.Path(args.aws_smithy_dir) if args.aws_smithy_dir else None
            if smithy_dir is None and args.fetch_all_upstream and args.cloud in ("aws", "both"):
                assert tmp_clone_dir is not None
                smithy_dir = _sparse_clone_repo(tmp_clone_dir, "aws-smithy")

            smithy_snap = load_aws_smithy_snapshot(smithy_dir) if (smithy_dir and args.cloud in ("aws", "both")) else None
            botocore_snap: dict[str, dict[str, Any]] | None = None
            if args.cloud in ("aws", "both") and (args.update_lock or args.live_upstream):
                try:
                    botocore_snap = load_botocore_snapshot()
                except ModuleNotFoundError:
                    if smithy_snap is None and not args.scaffold_unsupported_ops:
                        raise

            live_aws = _merge_aws_smithy_and_botocore(smithy_snap, botocore_snap, existing_lock)
            aws_source = "aws-smithy-ast" if smithy_snap is not None else "botocore"

            # 2. Azure OpenAPI + TypeSpec
            live_azure: dict[str, dict[str, Any]] | None = None
            live_typespecs: dict[str, dict[str, Any]] | None = None
            if args.cloud in ("azure", "both") and (args.azure_specs_dir or args.live_upstream or args.update_lock or args.fetch_all_upstream):
                if args.azure_specs_dir:
                    az_dir = pathlib.Path(args.azure_specs_dir)
                elif not args.scaffold_unsupported_ops or args.fetch_all_upstream or args.live_upstream or args.update_lock:
                    if tmp_clone_dir is None:
                        tmp_clone_dir = pathlib.Path(tempfile.mkdtemp(prefix="azure-specs-"))
                    az_dir = clone_azure_specs(tmp_clone_dir)
                else:
                    az_dir = None  # type: ignore[assignment]
                if az_dir is not None:
                    live_azure = load_azure_snapshot(az_dir, existing_lock=existing_lock)
                    live_typespecs = extract_azure_typespec_contracts(az_dir)

            # 3. Non-Smithy wire contracts
            cosmos_sdk_dir = pathlib.Path(args.cosmos_sdk_dir) if args.cosmos_sdk_dir else None
            amqp_sdk_dir = pathlib.Path(args.amqp_sdk_dir) if args.amqp_sdk_dir else None
            if args.fetch_all_upstream and (cosmos_sdk_dir is None or amqp_sdk_dir is None):
                assert tmp_clone_dir is not None
                py_sdk = _sparse_clone_repo(tmp_clone_dir, "azure-sdk-for-python")
                cosmos_sdk_dir = cosmos_sdk_dir or py_sdk
                amqp_sdk_dir = amqp_sdk_dir or py_sdk

            cosmos_dotnet_dir = pathlib.Path(args.cosmos_dotnet_dir) if args.cosmos_dotnet_dir else None
            if args.fetch_all_upstream and cosmos_dotnet_dir is None:
                assert tmp_clone_dir is not None
                cosmos_dotnet_dir = _sparse_clone_repo(tmp_clone_dir, "azure-cosmos-dotnet-v3")

            live_cosmos_ast = (
                extract_cosmos_sdk_contract(cosmos_sdk_dir, cosmos_dotnet_dir=cosmos_dotnet_dir)
                if cosmos_sdk_dir is not None
                else None
            )
            live_amqp_ast = extract_amqp_sdk_contracts(amqp_sdk_dir) if amqp_sdk_dir is not None else None

            openai_spec_file = pathlib.Path(args.openai_spec_file) if args.openai_spec_file else None
            if args.fetch_all_upstream and openai_spec_file is None:
                assert tmp_clone_dir is not None
                oa_dir = _sparse_clone_repo(tmp_clone_dir, "openai-openapi")
                openai_spec_file = _resolve_openai_spec_file(oa_dir)
            live_openai_spec = (
                extract_openai_openapi_contract(openai_spec_file)
                if openai_spec_file is not None
                else None
            )

            # 4. 6 SQL/DSL Grammars
            partiql_dir = pathlib.Path(args.partiql_dir) if args.partiql_dir else None
            event_ruler_dir = pathlib.Path(args.event_ruler_dir) if args.event_ruler_dir else None
            aws_go_sdk_dir = pathlib.Path(args.aws_go_sdk_dir) if args.aws_go_sdk_dir else None
            azure_dotnet_sdk_dir = pathlib.Path(args.azure_dotnet_sdk_dir) if args.azure_dotnet_sdk_dir else None

            if args.fetch_all_upstream:
                assert tmp_clone_dir is not None
                partiql_dir = partiql_dir or _sparse_clone_repo(tmp_clone_dir, "partiql-lang-kotlin")
                event_ruler_dir = event_ruler_dir or _sparse_clone_repo(tmp_clone_dir, "event-ruler")
                aws_go_sdk_dir = aws_go_sdk_dir or _sparse_clone_repo(tmp_clone_dir, "aws-sdk-go-v2")
                azure_dotnet_sdk_dir = azure_dotnet_sdk_dir or _sparse_clone_repo(tmp_clone_dir, "azure-sdk-for-net")

            live_grammars: dict[str, dict[str, Any]] = {}
            if cosmos_dotnet_dir is not None:
                live_grammars["cosmos-sql"] = extract_cosmos_sql_grammar(cosmos_dotnet_dir)
            if partiql_dir is not None:
                live_grammars["ddb-partiql"] = extract_partiql_grammar(partiql_dir)
            if event_ruler_dir is not None:
                live_grammars["sns-eventbridge-pattern"] = extract_event_ruler_ast(event_ruler_dir)
            if aws_go_sdk_dir is not None:
                live_grammars["ddb-expr"] = extract_ddb_expr_sdk_ast(aws_go_sdk_dir)
            if azure_dotnet_sdk_dir is not None:
                live_grammars["table-odata"] = extract_table_odata_ast(azure_dotnet_sdk_dir)
                live_grammars["sb-sql92"] = extract_sb_sqlfilter_ast(azure_dotnet_sdk_dir)

            live_gcp = load_gcp_snapshot(go_mod_path, compose_path)

            if args.update_lock:
                new_lock: dict[str, Any] = {"schemaVersion": LOCK_SCHEMA_VERSION, "gcp": live_gcp}
                if live_aws is not None:
                    prev_aws_by_svc = {
                        _normalize_service_key(k): v
                        for k, v in existing_lock.items()
                        if k.startswith("aws:") and isinstance(v, dict)
                    }
                    for k, entry in live_aws.items():
                        e = dict(entry)
                        if "checksumFormat" not in e:
                            prev_aws = prev_aws_by_svc.get(_normalize_service_key(k), {})
                            e["checksumFormat"] = prev_aws.get("checksumFormat", "")
                        new_lock[k] = e
                else:
                    for k, v in existing_lock.items():
                        if k.startswith("aws:"):
                            new_lock[k] = v
                if live_azure is not None:
                    new_lock.update(live_azure)
                else:
                    for k, v in existing_lock.items():
                        if k.startswith("azure:"):
                            new_lock[k] = v

                # Attach wire-contract AST metadata onto supplemental Azure entries
                if live_cosmos_ast is not None:
                    for k, v in new_lock.items():
                        if k.startswith("azure:cosmos-nosql:") and isinstance(v, dict):
                            v["wireContract"] = live_cosmos_ast
                if live_amqp_ast is not None:
                    for k, v in new_lock.items():
                        if k.startswith("azure:servicebus-runtime:") and isinstance(v, dict):
                            v["wireContract"] = {
                                "repo": live_amqp_ast["repo"],
                                "spdx": live_amqp_ast["spdx"],
                                "sha": live_amqp_ast["sha"],
                                **live_amqp_ast["servicebus"],
                            }
                        if k.startswith("azure:eventhubs:") and isinstance(v, dict):
                            v["wireContract"] = {
                                "repo": live_amqp_ast["repo"],
                                "spdx": live_amqp_ast["spdx"],
                                "sha": live_amqp_ast["sha"],
                                **live_amqp_ast["eventhubs"],
                            }
                if live_openai_spec is not None:
                    for k, v in new_lock.items():
                        if k.startswith("azure:openai:") and isinstance(v, dict):
                            v["wireContract"] = live_openai_spec

                if live_typespecs:
                    prev_ts = dict(existing_lock.get("typeSpecs") or {})
                    prev_ts.update(live_typespecs)
                    new_lock["typeSpecs"] = prev_ts
                elif "typeSpecs" in existing_lock:
                    new_lock["typeSpecs"] = existing_lock["typeSpecs"]

                if live_grammars:
                    prev_g = dict(existing_lock.get("grammars") or {})
                    prev_g.update(live_grammars)
                    new_lock["grammars"] = prev_g
                elif "grammars" in existing_lock:
                    new_lock["grammars"] = existing_lock["grammars"]

                if args.scaffold_unsupported_ops:
                    embedded_dir = pathlib.Path(args.embedded_manifests_dir) if args.embedded_manifests_dir else None
                    portal_script = pathlib.Path(args.portal_script) if args.portal_script else None
                    scaffolded = scaffold_unsupported_ops(
                        new_lock,
                        manifests_dir,
                        args.cloud,
                        embedded_dir=embedded_dir,
                        portal_script=portal_script,
                    )
                    if scaffolded:
                        print(f"Scaffolded {len(scaffolded)} upstream op(s) into {manifests_dir}.")

                lock_path.parent.mkdir(parents=True, exist_ok=True)
                lock_path.write_text(json.dumps(new_lock, indent=2, sort_keys=True) + "\n", encoding="utf-8")
                print(f"Wrote upstream API lockfile v{LOCK_SCHEMA_VERSION} to {lock_path}.")
                return 0

            if not existing_lock:
                msg = f"Baseline lockfile missing: {lock_path}"
                _write_report(args.report_out, f"## Upstream API Drift Error\n\n{msg}\n")
                print(msg, file=sys.stderr)
                return 2

            if args.scaffold_unsupported_ops:
                # Build merged effective lock for scaffolding newly added live ops too
                eff_lock = dict(existing_lock)
                if live_aws:
                    for k, v in live_aws.items():
                        eff_lock[k] = v
                if live_azure:
                    for k, v in live_azure.items():
                        eff_lock[k] = v
                embedded_dir = pathlib.Path(args.embedded_manifests_dir) if args.embedded_manifests_dir else None
                portal_script = pathlib.Path(args.portal_script) if args.portal_script else None
                scaffolded = scaffold_unsupported_ops(
                    eff_lock,
                    manifests_dir,
                    args.cloud,
                    embedded_dir=embedded_dir,
                    portal_script=portal_script,
                )
                print(f"Scaffolded {len(scaffolded)} upstream op(s) into {manifests_dir}.")

            issues = validate_lock_completeness(existing_lock, args.cloud)
            findings = classify_live_drifts(
                existing_lock,
                live_aws,
                live_azure,
                live_gcp,
                aws_source=aws_source,
                live_typespecs=live_typespecs if live_typespecs else None,
                live_cosmos_ast=live_cosmos_ast,
                live_amqp_ast=live_amqp_ast,
                live_openai_spec=live_openai_spec,
                live_grammars=live_grammars if live_grammars else None,
            )
            issues.extend(f["message"] for f in findings)
            manifest_issues = validate_manifest_coverage(existing_lock, manifests_dir, args.cloud)
            for mi in manifest_issues:
                issues.append(mi)
                findings.append(
                    _make_finding(
                        tier="C_CLOUD_SEMANTIC" if "remediation" in mi or "invalid" in mi else "A_ADDITIVE",
                        source="botocore",
                        bridge_slug="multi",
                        sdk_language="multi",
                        sdk_version="",
                        summary=mi.lstrip("- ").strip(),
                        message=mi,
                    )
                )
        except ValueError as exc:
            msg = f"Governance / validation failure: {exc}"
            _write_report(args.report_out, f"## Upstream API Drift Error\n\n{msg}\n")
            print(msg, file=sys.stderr)
            return 2
        finally:
            if tmp_clone_dir is not None:
                shutil.rmtree(tmp_clone_dir, ignore_errors=True)
    else:
        if not existing_lock:
            msg = f"Baseline lockfile missing: {lock_path}"
            _write_report(args.report_out, f"## Upstream API Drift Error\n\n{msg}\n")
            print(msg, file=sys.stderr)
            return 2

        if args.scaffold_unsupported_ops:
            embedded_dir = pathlib.Path(args.embedded_manifests_dir) if args.embedded_manifests_dir else None
            portal_script = pathlib.Path(args.portal_script) if args.portal_script else None
            scaffolded = scaffold_unsupported_ops(
                existing_lock,
                manifests_dir,
                args.cloud,
                embedded_dir=embedded_dir,
                portal_script=portal_script,
            )
            print(f"Scaffolded {len(scaffolded)} upstream op(s) into {manifests_dir}.")

        issues = validate_lock_completeness(existing_lock, args.cloud)
        gcp_issues = validate_gcp_alignment(existing_lock, go_mod_path, compose_path)
        issues.extend(gcp_issues)
        manifest_issues = validate_manifest_coverage(existing_lock, manifests_dir, args.cloud)
        issues.extend(manifest_issues)
        findings = []
        for gi in gcp_issues:
            findings.append(
                _make_finding(
                    tier="C_CLOUD_SEMANTIC",
                    source="gcp-dependency-lock",
                    bridge_slug="multi",
                    sdk_language="go",
                    sdk_version="",
                    summary=gi.lstrip("- ").strip(),
                    message=gi,
                )
            )
        for mi in manifest_issues:
            findings.append(
                _make_finding(
                    tier="C_CLOUD_SEMANTIC" if "remediation" in mi or "invalid" in mi else "A_ADDITIVE",
                    source="botocore",
                    bridge_slug="multi",
                    sdk_language="multi",
                    sdk_version="",
                    summary=mi.lstrip("- ").strip(),
                    message=mi,
                )
            )

    if issues:
        core_report = (
            "## Upstream AWS/Azure API Specification Drift or Unclassified Operations Detected\n\n"
            + "\n".join(issues)
            + "\n\n### Recommended Action\n"
            "1. Classify every upstream operation in the owning `manifests/*.manifest.json` (`supported`, `discovery_only`, `ddl_guarded`, `dev_only`, or `unsupported` with `remediation`).\n"
            "2. Sync `tools/bridge-compass/internal/manifests/embedded/*.manifest.json` and run `python3 scripts/generate_portal.py`.\n"
            "3. Run `gh workflow run weekly-golden-vectors.yml -f mode=seed_pr` if upstream API specs changed.\n"
        )
        payload = build_drift_payload_v1(findings, core_report)
        full_report = (
            core_report
            + "\n<!-- drift-payload-json:\n"
            + json.dumps(payload, indent=2, sort_keys=True)
            + "\n-->\n"
        )
        _write_report(args.report_out, full_report)
        _write_payload(args.payload_out, payload)
        print(full_report)
        return 2

    locked_ops, _ = _extract_locked_ops(existing_lock, args.cloud)
    total_ops = sum(len(v) for v in locked_ops.values())
    print(
        f"OK: upstream-spec-lock.json v{LOCK_SCHEMA_VERSION} validated for cloud={args.cloud} "
        f"({len(locked_ops)} service models, {total_ops} operations, 100% manifest coverage)."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
