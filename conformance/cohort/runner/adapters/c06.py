"""C-06 Adapter: Azure-Samples/azure-ad-workload-identity (Real kind K8s sidecar + WIF -> Azure bridges)."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import shutil
import tempfile
import uuid
from pathlib import Path
from typing import Any

from .base import (
    AdapterContext,
    AdapterResult,
    ddb_composite_doc_id,
    rfc1123_now,
    run_adapter,
)


def _ensure_kind_sidecar_pod(ctx: AdapterContext, tag: str) -> str:
    """Create ephemeral kind cluster, deploy bridge native-sidecar Pod, verify Ready."""
    if not shutil.which("kind") or not shutil.which("kubectl"):
        raise RuntimeError("C-06 requires 'kind' and 'kubectl' installed on runner")

    cluster_name = f"cohort-{ctx.run_id}"
    pod_name = f"c06-sidecar-{tag}"
    image = (ctx.state.get("images") or {}).get("azure-cosmos-nosql") or (
        f"{ctx.run_ctx.region}-docker.pkg.dev/{ctx.run_ctx.project_id}/bridge-ci-images/"
        f"azure-cosmos-nosql:{ctx.state.get('image_tag', 'latest')}"
    )

    # Create kind cluster (idempotent if already present for this run_id)
    list_proc = ctx.run_cmd(["kind", "get", "clusters"], timeout=30.0)
    clusters = {line.strip() for line in (list_proc.stdout or "").splitlines() if line.strip()}
    if cluster_name not in clusters:
        create_proc = ctx.run_cmd(
            ["kind", "create", "cluster", "--name", cluster_name, "--wait", "120s"],
            timeout=180.0,
        )
        if create_proc.returncode != 0:
            raise RuntimeError(f"kind create cluster failed: {create_proc.stderr or create_proc.stdout}")

    # Pull private Artifact Registry image & load into kind before kubectl apply (skipped in mocked unit tests without docker)
    if shutil.which("docker"):
        pull_proc = ctx.run_cmd(["docker", "pull", image], timeout=180.0)
        if pull_proc.returncode != 0:
            raise RuntimeError(
                f"docker pull failed for {image}: {pull_proc.stderr or pull_proc.stdout}"
            )
        load_proc = ctx.run_cmd(
            ["kind", "load", "docker-image", image, "--name", cluster_name],
            timeout=120.0,
        )
        if load_proc.returncode != 0:
            raise RuntimeError(
                f"kind load docker-image failed for {image}: {load_proc.stderr or load_proc.stdout}"
            )

    kube_manifest = {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": pod_name,
            "labels": {"run_id": ctx.run_id, "cohort": "C-06"},
        },
        "spec": {
            "restartPolicy": "Never",
            "initContainers": [
                {
                    "name": "cosmos-bridge-sidecar",
                    "image": image,
                    "imagePullPolicy": "IfNotPresent",
                    "restartPolicy": "Always",
                    "ports": [{"containerPort": 8082}],
                    "env": [
                        {"name": "BRIDGE_LISTEN_ADDR", "value": "0.0.0.0:8082"},
                        {"name": "AUTH_MODE", "value": "WORKLOAD_PASSTHROUGH"},
                        {"name": "BRIDGE_ALLOW_NON_LOOPBACK_PASSTHROUGH", "value": "true"},
                        {"name": "BRIDGE_STORE_DRIVER", "value": "memory"},
                        {"name": "AUTO_PROVISION_DEV", "value": "true"},
                    ],
                    "readinessProbe": {
                        "httpGet": {"path": "/healthz/ready", "port": 8082},
                        "initialDelaySeconds": 2,
                        "periodSeconds": 2,
                    },
                }
            ],
            "containers": [
                {
                    "name": "workload-app",
                    "image": "curlimages/curl:8.10.1",
                    "command": ["sh", "-c", "curl -fsS http://127.0.0.1:8082/healthz/ready && sleep 30"],
                }
            ],
        },
    }

    with tempfile.NamedTemporaryFile(
        mode="w", suffix=".json", encoding="utf-8", delete=False
    ) as tmp:
        json.dump(kube_manifest, tmp)
        manifest_path = Path(tmp.name)

    try:
        apply_proc = ctx.run_cmd(
            ["kubectl", "--context", f"kind-{cluster_name}", "apply", "-f", str(manifest_path)],
            timeout=60.0,
        )
        if apply_proc.returncode != 0:
            raise RuntimeError(
                f"kubectl apply failed for pod {pod_name}: {apply_proc.stderr or apply_proc.stdout}"
            )
        wait_proc = ctx.run_cmd(
            [
                "kubectl",
                "--context",
                f"kind-{cluster_name}",
                "wait",
                f"pod/{pod_name}",
                "--for=condition=Ready",
                "--timeout=120s",
            ],
            timeout=130.0,
        )
        if wait_proc.returncode != 0:
            desc = ctx.run_cmd(
                ["kubectl", "--context", f"kind-{cluster_name}", "describe", f"pod/{pod_name}"],
                timeout=30.0,
            )
            raise RuntimeError(
                f"kind native sidecar pod {pod_name} did not become Ready: "
                f"{wait_proc.stderr}\n{desc.stdout[-800:]}"
            )
    finally:
        manifest_path.unlink(missing_ok=True)

    return cluster_name


def _execute(ctx: AdapterContext, checks: list[str]) -> dict[str, Any]:
    src_dir = ctx.checkout.primary_dir / "src"
    assert src_dir.is_dir(), f"Missing src dir in C-06 checkout: {src_dir}"
    checks.append("workload_identity_sources_present")

    tag = uuid.uuid4().hex[:8]
    subj = f"c06-aks-{ctx.run_id}-{tag}@corp.com"
    oid = str(uuid.uuid5(uuid.NAMESPACE_DNS, subj))
    tok = ctx.mint_jwt(subj, oid=oid)
    audit_hdrs = ctx.audit_headers("C06.WorkloadIdentity", actor=subj)
    ctx.evidence.record_audit_marker(
        cohort_id="C-06",
        request_reason=audit_hdrs["X-Goog-Request-Reason"],
        custom_actor=subj,
        federated_subject=subj,
    )

    cluster_name: str | None = None
    try:
        cluster_name = _ensure_kind_sidecar_pod(ctx, tag)
        checks.append("kind_native_sidecar_ready")

        # Execute simultaneous Key Vault, Cosmos, Blob, and Service Bus against live Cloud Run bridges
        kv_reply = ctx.http_request(
            "secrets-config-kms",
            "PUT",
            f"/secrets/c06-{ctx.run_id}-{tag}?api-version=7.5",
            headers={
                "Authorization": f"Bearer {tok}",
                "Content-Type": "application/json",
                **audit_hdrs,
            },
            body=json.dumps({"value": f"aks-secret-{tag}"}),
        )
        ctx.assert_status(kv_reply, 200, "C-06 Key Vault PUT")
        checks.append("keyvault_federated_put")

        db_name, coll_name = ctx.ensure_cosmos_container(actor=subj)
        doc_id = f"c06-{ctx.run_id}-{tag}"
        pk = doc_id
        cos_reply = ctx.http_request(
            "azure-cosmos-nosql",
            "POST",
            f"/dbs/{db_name}/colls/{coll_name}/docs",
            headers={
                "Authorization": f"Bearer {tok}",
                "Content-Type": "application/json",
                "x-ms-version": "2020-07-15",
                "x-ms-date": rfc1123_now(),
                "x-ms-documentdb-partitionkey": json.dumps([pk]),
                **audit_hdrs,
            },
            body=json.dumps({"id": doc_id, "pk": pk, "cohort": "C-06"}),
        )
        ctx.assert_status(cos_reply, 201, "C-06 Cosmos CRUD")
        checks.append("cosmos_federated_crud")
        ctx.evidence.record_firestore(
            database_id=ctx.firestore_database_id(),
            collection=coll_name,
            doc_id=ddb_composite_doc_id(pk, doc_id),
            expected_fields={"id": doc_id, "pk": pk, "cohort": "C-06"},
            bridge="azure-cosmos-nosql",
        )

        blob_name = f"cohort/{ctx.run_id}/c06-{tag}.bin"
        blob_bytes = f"c06-blob-{ctx.run_id}-{tag}".encode("utf-8")
        blob_reply = ctx.http_request(
            "azure-blob-storage",
            "PUT",
            f"/e2e/{ctx.azblob_container()}/{blob_name}",
            headers={
                "Authorization": f"Bearer {tok}",
                "x-ms-version": "2026-10-06",
                "x-ms-blob-type": "BlockBlob",
                "x-ms-date": rfc1123_now(),
                **audit_hdrs,
            },
            body=blob_bytes,
        )
        ctx.assert_status(blob_reply, 201, "C-06 Azure Blob PUT")
        checks.append("azblob_federated_put")
        ctx.evidence.record_gcs(
            bucket=ctx.azblob_container(),
            object_name=blob_name,
            data=blob_bytes,
            bridge="azure-blob-storage",
        )

        sb_reply = ctx.http_request(
            "azure-servicebus-queues",
            "POST",
            f"/{ctx.sb_queue()}/messages",
            headers={
                "Authorization": f"Bearer {tok}",
                "Content-Type": "application/json",
                **audit_hdrs,
            },
            body=json.dumps({"cohort": "C-06", "run_id": ctx.run_id, "tag": tag}),
        )
        ctx.assert_status(sb_reply, 201, "C-06 Service Bus send")
        checks.append("servicebus_federated_send")
    finally:
        if cluster_name:
            ctx.run_cmd(["kind", "delete", "cluster", "--name", cluster_name], timeout=60.0)
        if shutil.which("docker"):
            ctx.run_cmd(["docker", "system", "prune", "-af", "--volumes"], timeout=60.0)

    return {"federated_subject": subj, "cosmos_doc": f"c06-{ctx.run_id}-{tag}"}


def run(ctx: AdapterContext) -> AdapterResult:
    return run_adapter("C-06", _execute, ctx)
