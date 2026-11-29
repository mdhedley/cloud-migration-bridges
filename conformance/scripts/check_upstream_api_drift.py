#!/usr/bin/env python3
"""Multi-cloud upstream API specification lock & manifest coverage validator (F31).

Supports two modes:
1. Default hermetic mode (PR CI & local):
   - Validates `conformance/vectors/upstream-spec-lock.json` v2 completeness for
     selected `--cloud` (`both`, `aws`, `azure`).
   - Verifies GCP target dependencies in `bridges/go.mod` and emulator image
     tags/digests in `conformance/emulators/docker-compose.emulators.yml` match
     the committed lockfile.
   - Enforces 100% classification of all locked AWS & Azure operations AND 100%
     mapping of all `manifests/*.manifest.json` operations (with `remediation`
     on every `unsupported` entry). Exits 2 on any unclassified or unmapped op.
2. Live upstream mode (`--live-upstream` or `--update-lock`):
   - Probes installed `botocore` Smithy models (Tier-1 + Tier-2 + `sts`,
     including `http_checksum` operation traits and `stepfunctions`/`states`).
   - Inspects `Azure/azure-rest-api-specs` (via `--azure-specs-dir` or sparse
     `git clone --depth=1 --filter=blob:none --sparse`) across all OpenAPI-backed
     data-plane specs, preserving supplemental non-OpenAPI data-plane contracts.
   - Inspects `bridges/go.mod` and `conformance/emulators/docker-compose.emulators.yml`.
   - With `--update-lock`, writes the updated lockfile and exits 0.
   - Without `--update-lock`, diffs live upstream specs against the lockfile AND
     enforces 100% manifest coverage, writing a Markdown report to `--report-out`
     and exiting 2 on drift.
"""

from __future__ import annotations

import argparse
import json
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
from typing import Any

LOCK_SCHEMA_VERSION = "2.0"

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

AZURE_SPARSE_DIRS: tuple[str, ...] = (
    "specification/storage/data-plane",
    "specification/cosmos-db/data-plane",
    "specification/servicebus/data-plane",
    "specification/eventgrid/data-plane",
    "specification/keyvault/data-plane",
    "specification/appconfiguration/data-plane",
)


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


def clone_azure_specs(dest_dir: pathlib.Path) -> pathlib.Path:
    repo_dir = dest_dir / "azure-rest-api-specs"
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
    return repo_dir


def load_azure_snapshot(
    azure_specs_dir: pathlib.Path,
    existing_lock: dict[str, Any] | None = None,
) -> dict[str, dict[str, Any]]:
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
        for op_name in sorted(model.operation_names):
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
            "operationCount": len(model.operation_names),
            "operations": sorted(model.operation_names),
        }
        if svc == "stepfunctions":
            entry["aliases"] = ["states"]
        snapshot[f"aws:{svc}:{model.api_version}"] = entry
    return snapshot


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
        for area in REQUIRED_AZURE_SERVICE_AREAS:
            if area not in azure_areas:
                issues.append(f"- Lockfile missing Azure service area `{area}`.")
        for req_svc in list(AZURE_OPENAPI_SPECS.keys()) + ["cosmos-nosql", "servicebus-runtime", "eventhubs", "openai"]:
            if f"azure:{req_svc}" not in azure_svcs:
                issues.append(f"- Lockfile missing Azure spec `azure:{req_svc}`.")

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

        # 1. Validate every operation in `operations[]`
        for op_entry in m.get("operations", []):
            op_name = op_entry.get("operation", "")
            sub = op_entry.get("subService", "")
            status = op_entry.get("status", "")
            if status not in VALID_STATUSES:
                issues.append(
                    f"- `{mp.name}` (`{sub}.{op_name}`): invalid status `{status}`."
                )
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
                # Auto-match via subService -> locked service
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

        # 2. Validate explicit `upstreamClassifications`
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
                    issues.append(
                        f"- `{mp.name}` (`{norm_svc}:{op_name}`): invalid status `{st}`."
                    )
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

    # 3. Verify 100% of locked upstream ops for `--cloud` are classified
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


def diff_live_vs_lock(
    lock: dict[str, Any],
    live_aws: dict[str, dict[str, Any]] | None,
    live_azure: dict[str, dict[str, Any]] | None,
    live_gcp: dict[str, Any] | None,
) -> list[str]:
    drifts: list[str] = []

    if live_aws is not None:
        locked_aws_by_svc = {
            _normalize_service_key(k): (k, v)
            for k, v in lock.items()
            if k.startswith("aws:") and isinstance(v, dict)
        }
        for key, cur in sorted(live_aws.items()):
            svc_key = _normalize_service_key(key)
            prev_pair = locked_aws_by_svc.get(svc_key)
            if not prev_pair:
                drifts.append(f"- **{key}**: Newly tracked AWS service model (`{cur['operationCount']}` ops).")
                continue
            prev_key, prev = prev_pair
            if prev_key != key:
                drifts.append(f"- **{svc_key}**: AWS API version changed from `{prev_key}` to `{key}`.")
            if cur.get("protocols") != prev.get("protocols"):
                drifts.append(
                    f"- **{key}**: Upstream wire `protocols` changed from `{prev.get('protocols')}` to `{cur.get('protocols')}`!"
                )
            if cur.get("checksumFormat", "") != prev.get("checksumFormat", ""):
                drifts.append(
                    f"- **{key}**: Upstream `checksumFormat` changed from `{prev.get('checksumFormat')}` to `{cur.get('checksumFormat')}`."
                )
            if cur.get("httpChecksumTraits", {}) != prev.get("httpChecksumTraits", {}):
                drifts.append(f"- **{key}**: Upstream `httpChecksumTraits` changed!")
            added_ops = sorted(set(cur["operations"]) - set(prev.get("operations", [])))
            removed_ops = sorted(set(prev.get("operations", [])) - set(cur["operations"]))
            if added_ops:
                drifts.append(f"- **{key}**: Upstream added {len(added_ops)} AWS op(s): `{', '.join(added_ops)}`")
            if removed_ops:
                drifts.append(f"- **{key}**: Upstream removed {len(removed_ops)} AWS op(s): `{', '.join(removed_ops)}`")

    if live_azure is not None:
        locked_az_by_svc = {
            _normalize_service_key(k): (k, v)
            for k, v in lock.items()
            if k.startswith("azure:") and isinstance(v, dict)
        }
        for key, cur in sorted(live_azure.items()):
            svc_key = _normalize_service_key(key)
            prev_pair = locked_az_by_svc.get(svc_key)
            if not prev_pair:
                drifts.append(f"- **{key}**: Newly tracked Azure OpenAPI spec (`{cur['operationCount']}` ops).")
                continue
            prev_key, prev = prev_pair
            if prev_key != key or cur.get("latestStableVersion") != prev.get("latestStableVersion"):
                drifts.append(
                    f"- **{svc_key}**: Latest stable Azure version changed from `{prev.get('latestStableVersion')}` to `{cur.get('latestStableVersion')}`."
                )
            if cur.get("xMsVersion") != prev.get("xMsVersion"):
                drifts.append(
                    f"- **{key}**: `x-ms-version` changed from `{prev.get('xMsVersion')}` to `{cur.get('xMsVersion')}`."
                )
            added_ops = sorted(set(cur["operations"]) - set(prev.get("operations", [])))
            removed_ops = sorted(set(prev.get("operations", [])) - set(cur["operations"]))
            if added_ops:
                drifts.append(f"- **{key}**: Azure spec added {len(added_ops)} op(s): `{', '.join(added_ops)}`")
            if removed_ops:
                drifts.append(f"- **{key}**: Azure spec removed {len(removed_ops)} op(s): `{', '.join(removed_ops)}`")
            if sorted(cur.get("requiredHeaders", [])) != sorted(prev.get("requiredHeaders", [])):
                added_h = sorted(set(cur.get("requiredHeaders", [])) - set(prev.get("requiredHeaders", [])))
                removed_h = sorted(set(prev.get("requiredHeaders", [])) - set(cur.get("requiredHeaders", [])))
                if added_h or removed_h:
                    drifts.append(
                        f"- **{key}**: Required `x-ms-*` headers drifted (added={added_h}, removed={removed_h})."
                    )

    if live_gcp is not None:
        locked_gcp = lock.get("gcp") or {}
        if live_gcp["goModules"] and locked_gcp.get("goModules") != live_gcp["goModules"]:
            drifts.append("- **gcp**: `bridges/go.mod` `cloud.google.com/go*` versions drifted from lockfile.")
        if live_gcp["emulatorImages"] and locked_gcp.get("emulatorImages") != live_gcp["emulatorImages"]:
            drifts.append("- **gcp**: `conformance/emulators/docker-compose.emulators.yml` images drifted from lockfile.")

    return drifts


def _write_report(report_out: str, body: str) -> None:
    if not report_out:
        return
    out_path = pathlib.Path(report_out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(body, encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Multi-cloud upstream API spec lock & 100% manifest classification checker."
    )
    parser.add_argument("--cloud", choices=["both", "aws", "azure"], default="both")
    parser.add_argument("--baseline-file", default="conformance/vectors/upstream-spec-lock.json")
    parser.add_argument("--manifests-dir", default="manifests")
    parser.add_argument("--live-upstream", action="store_true")
    parser.add_argument("--update-lock", action="store_true")
    parser.add_argument("--azure-specs-dir", default="")
    parser.add_argument("--go-mod", default="bridges/go.mod")
    parser.add_argument("--emulator-compose", default="conformance/emulators/docker-compose.emulators.yml")
    parser.add_argument("--report-out", default="")
    args = parser.parse_args(argv)

    lock_path = pathlib.Path(args.baseline_file)
    manifests_dir = pathlib.Path(args.manifests_dir)
    go_mod_path = pathlib.Path(args.go_mod)
    compose_path = pathlib.Path(args.emulator_compose)

    existing_lock: dict[str, Any] = {}
    if lock_path.exists():
        existing_lock = json.loads(lock_path.read_text(encoding="utf-8"))

    if args.update_lock or args.live_upstream:
        live_aws = load_botocore_snapshot() if args.cloud in ("aws", "both") else None
        live_azure: dict[str, dict[str, Any]] | None = None
        tmp_clone_dir: pathlib.Path | None = None
        try:
            if args.cloud in ("azure", "both"):
                if args.azure_specs_dir:
                    az_dir = pathlib.Path(args.azure_specs_dir)
                else:
                    tmp_clone_dir = pathlib.Path(tempfile.mkdtemp(prefix="azure-specs-"))
                    az_dir = clone_azure_specs(tmp_clone_dir)
                live_azure = load_azure_snapshot(az_dir, existing_lock=existing_lock)
        finally:
            if tmp_clone_dir is not None:
                shutil.rmtree(tmp_clone_dir, ignore_errors=True)
        live_gcp = load_gcp_snapshot(go_mod_path, compose_path)

        if args.update_lock:
            new_lock: dict[str, Any] = {"schemaVersion": LOCK_SCHEMA_VERSION, "gcp": live_gcp}
            if live_aws is not None:
                new_lock.update(live_aws)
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
            lock_path.parent.mkdir(parents=True, exist_ok=True)
            lock_path.write_text(json.dumps(new_lock, indent=2, sort_keys=True) + "\n", encoding="utf-8")
            print(f"Wrote upstream API lockfile v{LOCK_SCHEMA_VERSION} to {lock_path}.")
            return 0

        if not existing_lock:
            msg = f"Baseline lockfile missing: {lock_path}"
            _write_report(args.report_out, f"## Upstream API Drift Error\n\n{msg}\n")
            print(msg, file=sys.stderr)
            return 2

        issues = validate_lock_completeness(existing_lock, args.cloud)
        issues.extend(diff_live_vs_lock(existing_lock, live_aws, live_azure, live_gcp))
        issues.extend(validate_manifest_coverage(existing_lock, manifests_dir, args.cloud))
    else:
        if not existing_lock:
            msg = f"Baseline lockfile missing: {lock_path}"
            _write_report(args.report_out, f"## Upstream API Drift Error\n\n{msg}\n")
            print(msg, file=sys.stderr)
            return 2
        issues = validate_lock_completeness(existing_lock, args.cloud)
        issues.extend(validate_gcp_alignment(existing_lock, go_mod_path, compose_path))
        issues.extend(validate_manifest_coverage(existing_lock, manifests_dir, args.cloud))

    if issues:
        report = (
            "## Upstream AWS/Azure API Specification Drift or Unclassified Operations Detected\n\n"
            + "\n".join(issues)
            + "\n\n### Recommended Action\n"
            "1. Classify every upstream operation in the owning `manifests/*.manifest.json` (`supported`, `discovery_only`, `ddl_guarded`, `dev_only`, or `unsupported` with `remediation`).\n"
            "2. Sync `tools/bridge-compass/internal/manifests/embedded/*.manifest.json` and run `python3 scripts/generate_portal.py`.\n"
            "3. Run `gh workflow run weekly-golden-vectors.yml -f mode=seed_pr` if upstream API specs changed.\n"
        )
        _write_report(args.report_out, report)
        print(report)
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
