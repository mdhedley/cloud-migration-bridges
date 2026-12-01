"""Zero-orphan teardown and straggler verification (`destroy.py`).

1. Ensures enable_bigtable=false / destroys Terraform stack on layer3-train/${RUN_ID}
   (retrying once on transient GCP lock errors).
2. Scans gcloud across Spanner, Bigtable, Cloud Run, Pub/Sub topics & subscriptions,
   GCS buckets, Secret Manager secrets, Cloud Tasks queues, Eventarc buses/channels/triggers,
   and Firestore databases for labels.ci_ephemeral=true + labels.run_id=${RUN_ID} (and
   cohort-${RUN_ID} prefix).
3. Force-deletes any stragglers, re-scans, and hard-fails if any orphan remains!
"""

from __future__ import annotations

import argparse
import datetime
import json
import os
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Sequence

from .cli import (
    REPO_ROOT_DEFAULT,
    TERRAFORM_DIR_DEFAULT,
    RunnerValidationError,
    redact_secrets,
    resolve_run_id,
    resolve_state_file,
    validate_gcp_project_id,
    validate_gcp_region,
    validate_run_id,
)
from .up import (
    DEFAULT_TF_TRANSIENT_BACKOFFS,
    declared_terraform_variables,
    is_transient_terraform_error,
)

sys.dont_write_bytecode = True


@dataclass(frozen=True)
class OrphanResource:
    resource_type: str
    identifier: str
    delete_cmd: tuple[str, ...]
    labels: dict[str, str]


def _extract_labels(obj: dict[str, Any]) -> dict[str, str]:
    labels: dict[str, str] = {}
    raw = obj.get("labels")
    if isinstance(raw, dict):
        labels.update({str(k): str(v) for k, v in raw.items()})
    meta = obj.get("metadata")
    if isinstance(meta, dict) and isinstance(meta.get("labels"), dict):
        labels.update({str(k): str(v) for k, v in meta["labels"].items()})
    return labels


def _short_name(full_name: str) -> str:
    return str(full_name or "").rstrip("/").split("/")[-1]


def _matches_run(obj: dict[str, Any], name_id: str, run_id: str) -> bool:
    labels = _extract_labels(obj)
    if labels.get("ci_ephemeral") == "true" and labels.get("run_id") == run_id:
        return True
    if labels.get("run_id") == run_id:
        return True
    short = _short_name(name_id)
    if f"cohort-{run_id}" in short or f"-{run_id}-" in short or short.endswith(f"-{run_id}"):
        return True
    return False


def _parse_rfc3339_epoch(raw: Any) -> int | None:
    text = str(raw or "").strip()
    if not text:
        return None
    try:
        dt = datetime.datetime.fromisoformat(text.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=datetime.timezone.utc)
        return int(dt.timestamp())
    except ValueError:
        return None


def _is_expired_labeled(obj: dict[str, Any], cur_now: int) -> tuple[bool, str]:
    labels = _extract_labels(obj)
    if labels.get("ci_ephemeral") != "true":
        return False, ""
    exp_raw = labels.get("expires_epoch", "").strip()
    if not exp_raw or not exp_raw.isascii() or not exp_raw.isdigit():
        return False, ""
    if int(exp_raw) < cur_now:
        return True, labels.get("run_id", "").strip()
    return False, ""


def _is_protected_tfstate_bucket(project_id: str, name: str) -> bool:
    return not name or name == f"{project_id}-tfstate" or name.endswith("-tfstate")


def _is_protected_firestore_db(name: str) -> bool:
    return not name or name == "(default)"


def _list_gcloud_json(
    exec_fn: Callable[..., subprocess.CompletedProcess[str]],
    cmd: list[str],
) -> list[dict[str, Any]]:
    proc = exec_fn(
        cmd,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    if proc.returncode != 0:
        stderr_low = (proc.stderr or "").lower()
        if "not enabled" in stderr_low or "listed 0 items" in stderr_low:
            return []
        if not proc.stdout.strip():
            return []
    raw = (proc.stdout or "").strip()
    if not raw:
        return []
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return []
    return [item for item in parsed if isinstance(item, dict)] if isinstance(parsed, list) else []


def scan_run_orphans(
    *,
    project_id: str,
    region: str,
    run_id: str,
    run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> list[OrphanResource]:
    """Scan all 11 ephemeral GCP resource types for resources owned by run_id in dependency order."""
    exec_fn = run_cmd or subprocess.run
    orphans: list[OrphanResource] = []

    def _list_json(cmd: list[str]) -> list[dict[str, Any]]:
        return _list_gcloud_json(exec_fn, cmd)

    # 1. Eventarc triggers -> channels -> message-buses (triggers & channels before buses)
    for subcmd, rtype in (
        ("triggers", "eventarc_trigger"),
        ("channels", "eventarc_channel"),
        ("message-buses", "eventarc_message_bus"),
    ):
        for item in _list_json(
            [
                "gcloud",
                "eventarc",
                subcmd,
                "list",
                f"--project={project_id}",
                f"--location={region}",
                "--format=json",
            ]
        ):
            name = _short_name(str(item.get("name", "")))
            if name and _matches_run(item, name, run_id):
                orphans.append(
                    OrphanResource(
                        rtype,
                        name,
                        (
                            "gcloud",
                            "eventarc",
                            subcmd,
                            "delete",
                            name,
                            f"--project={project_id}",
                            f"--location={region}",
                            "--quiet",
                        ),
                        _extract_labels(item),
                    )
                )

    # 2. Cloud Run services
    for item in _list_json(
        [
            "gcloud",
            "run",
            "services",
            "list",
            f"--project={project_id}",
            f"--region={region}",
            "--format=json",
        ]
    ):
        meta = item.get("metadata") if isinstance(item.get("metadata"), dict) else {}
        name = _short_name(str(meta.get("name") or item.get("name") or ""))
        if name and _matches_run(item, name, run_id):
            orphans.append(
                OrphanResource(
                    "cloud_run_service",
                    name,
                    (
                        "gcloud",
                        "run",
                        "services",
                        "delete",
                        name,
                        f"--project={project_id}",
                        f"--region={region}",
                        "--quiet",
                    ),
                    _extract_labels(item),
                )
            )

    # 3. Pub/Sub subscriptions (delete before topics)
    for item in _list_json(
        ["gcloud", "pubsub", "subscriptions", "list", f"--project={project_id}", "--format=json"]
    ):
        name = _short_name(str(item.get("name", "")))
        if name and _matches_run(item, name, run_id):
            orphans.append(
                OrphanResource(
                    "pubsub_subscription",
                    name,
                    ("gcloud", "pubsub", "subscriptions", "delete", name, f"--project={project_id}", "--quiet"),
                    _extract_labels(item),
                )
            )

    # 4. Pub/Sub topics
    for item in _list_json(
        ["gcloud", "pubsub", "topics", "list", f"--project={project_id}", "--format=json"]
    ):
        name = _short_name(str(item.get("name", "")))
        if name and _matches_run(item, name, run_id):
            orphans.append(
                OrphanResource(
                    "pubsub_topic",
                    name,
                    ("gcloud", "pubsub", "topics", "delete", name, f"--project={project_id}", "--quiet"),
                    _extract_labels(item),
                )
            )

    # 5. Firestore databases (never touch (default))
    for item in _list_json(
        ["gcloud", "firestore", "databases", "list", f"--project={project_id}", "--format=json"]
    ):
        name = _short_name(str(item.get("name", "")))
        if _is_protected_firestore_db(name):
            continue
        if _matches_run(item, name, run_id):
            orphans.append(
                OrphanResource(
                    "firestore_database",
                    name,
                    (
                        "gcloud",
                        "firestore",
                        "databases",
                        "delete",
                        f"--database={name}",
                        f"--project={project_id}",
                        "--quiet",
                    ),
                    _extract_labels(item),
                )
            )

    # 6. Spanner instances
    for item in _list_json(
        ["gcloud", "spanner", "instances", "list", f"--project={project_id}", "--format=json"]
    ):
        name = _short_name(str(item.get("name", "")))
        if name and _matches_run(item, name, run_id):
            orphans.append(
                OrphanResource(
                    "spanner_instance",
                    name,
                    ("gcloud", "spanner", "instances", "delete", name, f"--project={project_id}", "--quiet"),
                    _extract_labels(item),
                )
            )

    # 7. Bigtable instances
    for item in _list_json(
        ["gcloud", "bigtable", "instances", "list", f"--project={project_id}", "--format=json"]
    ):
        name = _short_name(str(item.get("name", "")))
        if name and _matches_run(item, name, run_id):
            orphans.append(
                OrphanResource(
                    "bigtable_instance",
                    name,
                    ("gcloud", "bigtable", "instances", "delete", name, f"--project={project_id}", "--quiet"),
                    _extract_labels(item),
                )
            )

    # 8. GCS buckets (never touch -tfstate persistent bucket)
    for item in _list_json(
        ["gcloud", "storage", "buckets", "list", f"--project={project_id}", "--format=json"]
    ):
        raw_name = str(item.get("name") or item.get("id") or "")
        name = raw_name.removeprefix("gs://").rstrip("/")
        if _is_protected_tfstate_bucket(project_id, name):
            continue
        if _matches_run(item, name, run_id):
            orphans.append(
                OrphanResource(
                    "gcs_bucket",
                    name,
                    ("gcloud", "storage", "rm", "-r", f"gs://{name}", "--quiet"),
                    _extract_labels(item),
                )
            )

    # 9. Secret Manager secrets
    for item in _list_json(
        ["gcloud", "secrets", "list", f"--project={project_id}", "--format=json"]
    ):
        name = _short_name(str(item.get("name", "")))
        if name and _matches_run(item, name, run_id):
            orphans.append(
                OrphanResource(
                    "secret_manager_secret",
                    name,
                    ("gcloud", "secrets", "delete", name, f"--project={project_id}", "--quiet"),
                    _extract_labels(item),
                )
            )

    # 10. Cloud Tasks queues
    for item in _list_json(
        [
            "gcloud",
            "tasks",
            "queues",
            "list",
            f"--project={project_id}",
            f"--location={region}",
            "--format=json",
        ]
    ):
        name = _short_name(str(item.get("name", "")))
        if name and _matches_run(item, name, run_id):
            orphans.append(
                OrphanResource(
                    "cloud_tasks_queue",
                    name,
                    (
                        "gcloud",
                        "tasks",
                        "queues",
                        "delete",
                        name,
                        f"--project={project_id}",
                        f"--location={region}",
                        "--quiet",
                    ),
                    _extract_labels(item),
                )
            )

    # 11. Cloud Workflows
    for item in _list_json(
        [
            "gcloud",
            "workflows",
            "list",
            f"--project={project_id}",
            f"--location={region}",
            "--format=json",
        ]
    ):
        name = _short_name(str(item.get("name", "")))
        if name and _matches_run(item, name, run_id):
            orphans.append(
                OrphanResource(
                    "cloud_workflow",
                    name,
                    (
                        "gcloud",
                        "workflows",
                        "delete",
                        name,
                        f"--project={project_id}",
                        f"--location={region}",
                        "--quiet",
                    ),
                    _extract_labels(item),
                )
            )

    return orphans


def scan_expired_ephemeral_orphans(
    project_id: str,
    region: str,
    *,
    now: int | None = None,
    exclude_run_id: str | None = None,
    run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> list[OrphanResource]:
    """Scan all ephemeral GCP resources past labels.expires_epoch (+ aged label-less cohort resources)."""
    exec_fn = run_cmd or subprocess.run
    cur_now = int(now if now is not None else time.time())
    expired_run_ids: set[str] = set()

    def _list_json(cmd: list[str]) -> list[dict[str, Any]]:
        return _list_gcloud_json(exec_fn, cmd)

    def _excluded(obj: dict[str, Any], name_id: str) -> bool:
        return bool(exclude_run_id and _matches_run(obj, name_id, exclude_run_id))

    # 1. Eventarc triggers -> channels -> message-buses
    ea_orphans: list[OrphanResource] = []
    for subcmd, rtype in (
        ("triggers", "eventarc_trigger"),
        ("channels", "eventarc_channel"),
        ("message-buses", "eventarc_message_bus"),
    ):
        for item in _list_json(
            [
                "gcloud",
                "eventarc",
                subcmd,
                "list",
                f"--project={project_id}",
                f"--location={region}",
                "--format=json",
            ]
        ):
            name = _short_name(str(item.get("name", "")))
            if not name or _excluded(item, name):
                continue
            expired, rid = _is_expired_labeled(item, cur_now)
            if expired:
                if rid:
                    expired_run_ids.add(rid)
                ea_orphans.append(
                    OrphanResource(
                        rtype,
                        name,
                        (
                            "gcloud",
                            "eventarc",
                            subcmd,
                            "delete",
                            name,
                            f"--project={project_id}",
                            f"--location={region}",
                            "--quiet",
                        ),
                        _extract_labels(item),
                    )
                )

    # 2. Cloud Run services
    run_orphans: list[OrphanResource] = []
    for item in _list_json(
        [
            "gcloud",
            "run",
            "services",
            "list",
            f"--project={project_id}",
            f"--region={region}",
            "--format=json",
        ]
    ):
        meta = item.get("metadata") if isinstance(item.get("metadata"), dict) else {}
        name = _short_name(str(meta.get("name") or item.get("name") or ""))
        if not name or _excluded(item, name):
            continue
        expired, rid = _is_expired_labeled(item, cur_now)
        if expired:
            if rid:
                expired_run_ids.add(rid)
            run_orphans.append(
                OrphanResource(
                    "cloud_run_service",
                    name,
                    (
                        "gcloud",
                        "run",
                        "services",
                        "delete",
                        name,
                        f"--project={project_id}",
                        f"--region={region}",
                        "--quiet",
                    ),
                    _extract_labels(item),
                )
            )

    # 3. Pub/Sub subscriptions (before topics)
    pubsub_sub_orphans: list[OrphanResource] = []
    for item in _list_json(
        ["gcloud", "pubsub", "subscriptions", "list", f"--project={project_id}", "--format=json"]
    ):
        name = _short_name(str(item.get("name", "")))
        if not name or _excluded(item, name):
            continue
        expired, rid = _is_expired_labeled(item, cur_now)
        if expired:
            if rid:
                expired_run_ids.add(rid)
            pubsub_sub_orphans.append(
                OrphanResource(
                    "pubsub_subscription",
                    name,
                    ("gcloud", "pubsub", "subscriptions", "delete", name, f"--project={project_id}", "--quiet"),
                    _extract_labels(item),
                )
            )

    # 4. Pub/Sub topics
    pubsub_topic_orphans: list[OrphanResource] = []
    for item in _list_json(
        ["gcloud", "pubsub", "topics", "list", f"--project={project_id}", "--format=json"]
    ):
        name = _short_name(str(item.get("name", "")))
        if not name or _excluded(item, name):
            continue
        expired, rid = _is_expired_labeled(item, cur_now)
        if expired:
            if rid:
                expired_run_ids.add(rid)
            pubsub_topic_orphans.append(
                OrphanResource(
                    "pubsub_topic",
                    name,
                    ("gcloud", "pubsub", "topics", "delete", name, f"--project={project_id}", "--quiet"),
                    _extract_labels(item),
                )
            )

    # 5. Spanner instances
    spanner_orphans: list[OrphanResource] = []
    for item in _list_json(
        ["gcloud", "spanner", "instances", "list", f"--project={project_id}", "--format=json"]
    ):
        name = _short_name(str(item.get("name", "")))
        if not name or _excluded(item, name):
            continue
        expired, rid = _is_expired_labeled(item, cur_now)
        if expired:
            if rid:
                expired_run_ids.add(rid)
            spanner_orphans.append(
                OrphanResource(
                    "spanner_instance",
                    name,
                    ("gcloud", "spanner", "instances", "delete", name, f"--project={project_id}", "--quiet"),
                    _extract_labels(item),
                )
            )

    # 6. Bigtable instances
    bigtable_orphans: list[OrphanResource] = []
    for item in _list_json(
        ["gcloud", "bigtable", "instances", "list", f"--project={project_id}", "--format=json"]
    ):
        name = _short_name(str(item.get("name", "")))
        if not name or _excluded(item, name):
            continue
        expired, rid = _is_expired_labeled(item, cur_now)
        if expired:
            if rid:
                expired_run_ids.add(rid)
            bigtable_orphans.append(
                OrphanResource(
                    "bigtable_instance",
                    name,
                    ("gcloud", "bigtable", "instances", "delete", name, f"--project={project_id}", "--quiet"),
                    _extract_labels(item),
                )
            )

    # 7. GCS buckets (never touch -tfstate persistent bucket)
    gcs_orphans: list[OrphanResource] = []
    for item in _list_json(
        ["gcloud", "storage", "buckets", "list", f"--project={project_id}", "--format=json"]
    ):
        raw_name = str(item.get("name") or item.get("id") or "")
        name = raw_name.removeprefix("gs://").rstrip("/")
        if _is_protected_tfstate_bucket(project_id, name) or _excluded(item, name):
            continue
        expired, rid = _is_expired_labeled(item, cur_now)
        if expired:
            if rid:
                expired_run_ids.add(rid)
            gcs_orphans.append(
                OrphanResource(
                    "gcs_bucket",
                    name,
                    ("gcloud", "storage", "rm", "-r", f"gs://{name}", "--quiet"),
                    _extract_labels(item),
                )
            )

    # 8. Secret Manager secrets
    secret_orphans: list[OrphanResource] = []
    for item in _list_json(
        ["gcloud", "secrets", "list", f"--project={project_id}", "--format=json"]
    ):
        name = _short_name(str(item.get("name", "")))
        if not name or _excluded(item, name):
            continue
        expired, rid = _is_expired_labeled(item, cur_now)
        if expired:
            if rid:
                expired_run_ids.add(rid)
            secret_orphans.append(
                OrphanResource(
                    "secret_manager_secret",
                    name,
                    ("gcloud", "secrets", "delete", name, f"--project={project_id}", "--quiet"),
                    _extract_labels(item),
                )
            )

    # 9. Firestore databases (never touch (default))
    firestore_orphans: list[OrphanResource] = []
    for item in _list_json(
        ["gcloud", "firestore", "databases", "list", f"--project={project_id}", "--format=json"]
    ):
        name = _short_name(str(item.get("name", "")))
        if _is_protected_firestore_db(name) or _excluded(item, name):
            continue
        expired_lbl, _ = _is_expired_labeled(item, cur_now)
        matched_rid = any(name == f"cohort-{rid}" for rid in expired_run_ids)
        create_ep = _parse_rfc3339_epoch(item.get("createTime"))
        aged_cohort = (
            name.startswith("cohort-")
            and create_ep is not None
            and create_ep < (cur_now - 3600)
        )
        if expired_lbl or matched_rid or aged_cohort:
            firestore_orphans.append(
                OrphanResource(
                    "firestore_database",
                    name,
                    (
                        "gcloud",
                        "firestore",
                        "databases",
                        "delete",
                        f"--database={name}",
                        f"--project={project_id}",
                        "--quiet",
                    ),
                    _extract_labels(item),
                )
            )

    # 10. Cloud Tasks queues (label-less API; matched via expired_run_ids)
    tasks_orphans: list[OrphanResource] = []
    for item in _list_json(
        [
            "gcloud",
            "tasks",
            "queues",
            "list",
            f"--project={project_id}",
            f"--location={region}",
            "--format=json",
        ]
    ):
        name = _short_name(str(item.get("name", "")))
        if not name or _excluded(item, name):
            continue
        expired_lbl, _ = _is_expired_labeled(item, cur_now)
        matched_rid = any(name == f"cohort-{rid}-tasks" for rid in expired_run_ids)
        if expired_lbl or matched_rid:
            tasks_orphans.append(
                OrphanResource(
                    "cloud_tasks_queue",
                    name,
                    (
                        "gcloud",
                        "tasks",
                        "queues",
                        "delete",
                        name,
                        f"--project={project_id}",
                        f"--location={region}",
                        "--quiet",
                    ),
                    _extract_labels(item),
                )
            )

    # 11. Cloud Workflows (label-less; matched via expired_run_ids or aged cohort-*-c11-*)
    workflow_orphans: list[OrphanResource] = []
    for item in _list_json(
        [
            "gcloud",
            "workflows",
            "list",
            f"--project={project_id}",
            f"--location={region}",
            "--format=json",
        ]
    ):
        name = _short_name(str(item.get("name", "")))
        if not name or _excluded(item, name):
            continue
        expired_lbl, _ = _is_expired_labeled(item, cur_now)
        matched_rid = any(name.startswith(f"cohort-{rid}-c11-") for rid in expired_run_ids)
        create_ep = _parse_rfc3339_epoch(item.get("createTime"))
        aged_cohort = (
            name.startswith("cohort-")
            and "-c11-" in name
            and create_ep is not None
            and create_ep < (cur_now - 3600)
        )
        if expired_lbl or matched_rid or aged_cohort:
            workflow_orphans.append(
                OrphanResource(
                    "cloud_workflow",
                    name,
                    (
                        "gcloud",
                        "workflows",
                        "delete",
                        name,
                        f"--project={project_id}",
                        f"--location={region}",
                        "--quiet",
                    ),
                    _extract_labels(item),
                )
            )

    return [
        *ea_orphans,
        *run_orphans,
        *pubsub_sub_orphans,
        *pubsub_topic_orphans,
        *firestore_orphans,
        *spanner_orphans,
        *bigtable_orphans,
        *gcs_orphans,
        *secret_orphans,
        *tasks_orphans,
        *workflow_orphans,
    ]


def _destroy_kind_clusters(
    run_id: str, run_cmd: Callable[..., subprocess.CompletedProcess[str]]
) -> None:
    cluster_name = f"cohort-{run_id}"
    try:
        proc = run_cmd(
            ["kind", "delete", "cluster", "--name", cluster_name],
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        if proc.returncode == 0:
            print(f"[cohort-destroy] Deleted local kind cluster {cluster_name}")
    except FileNotFoundError:
        pass


def _run_terraform_destroy(
    *,
    project_id: str,
    region: str,
    run_id: str,
    expires_epoch: int,
    image_tag: str,
    active_bridges: list[str],
    terraform_dir: Path,
    oidc_jwks_json: str | None = None,
    run_cmd: Callable[..., subprocess.CompletedProcess[str]],
    sleep_fn: Callable[[float], None] = time.sleep,
) -> None:
    if not terraform_dir.is_dir():
        return

    init_cmd = [
        "terraform",
        f"-chdir={terraform_dir}",
        "init",
        "-reconfigure",
        "-input=false",
        "-no-color",
        f"-backend-config=bucket={project_id}-tfstate",
        f"-backend-config=prefix=layer3-train/{run_id}",
    ]
    max_attempts = 4
    for attempt in range(max_attempts):
        init_proc = run_cmd(init_cmd, capture_output=True, text=True, timeout=300, check=False)
        if init_proc.returncode == 0:
            break
        init_err = (init_proc.stderr or init_proc.stdout or f"rc={init_proc.returncode}").strip()
        if is_transient_terraform_error(init_err) and attempt + 1 < max_attempts:
            delay = DEFAULT_TF_TRANSIENT_BACKOFFS[
                min(attempt, len(DEFAULT_TF_TRANSIENT_BACKOFFS) - 1)
            ]
            sys.stderr.write(
                redact_secrets(
                    f"[cohort-destroy] WARNING: transient terraform init error "
                    f"(attempt {attempt + 1}/{max_attempts}), retrying in {delay:g}s: "
                    f"{init_err[:300]}\n"
                )
            )
            sleep_fn(delay)
            continue
        raise RuntimeError(
            redact_secrets(f"terraform init failed during destroy: {init_proc.stderr or init_proc.stdout}")
        )

    declared = declared_terraform_variables(terraform_dir)
    cand_vars: dict[str, Any] = {
        "project_id": project_id,
        "region": region,
        "run_id": run_id,
        "expires_epoch": expires_epoch,
        "image_tag": image_tag,
        "image_registry": f"{region}-docker.pkg.dev/{project_id}/bridge-ci-images",
        "active_bridges": active_bridges,
        "enable_bigtable": False,
    }
    sa_email = os.environ.get("GCP_CI_TRAIN_SA", "").strip()
    if sa_email:
        cand_vars["ci_train_sa_email"] = sa_email
    sts_kms = os.environ.get("GCP_STS_KMS_KEY_ID", "").strip()
    if sts_kms:
        cand_vars["sts_session_kms_key_id"] = sts_kms
    cohort_kms = os.environ.get("GCP_COHORT_TEST_KMS_KEY_ID", "").strip()
    if cohort_kms:
        cand_vars["cohort_test_kms_key_id"] = cohort_kms
    fed_pool = os.environ.get("GCP_FEDERATED_TEST_POOL", "").strip()
    if fed_pool:
        cand_vars["federated_pool_id"] = fed_pool
    if oidc_jwks_json:
        cand_vars["oidc_jwks_json"] = oidc_jwks_json
    elif "oidc_jwks_json" in declared:
        cand_vars["oidc_jwks_json"] = '{"keys":[]}'

    tf_vars = {k: v for k, v in cand_vars.items() if not declared or k in declared}

    import tempfile

    with tempfile.NamedTemporaryFile(
        mode="w", suffix=".destroy.tfvars.json", encoding="utf-8", delete=False
    ) as tmp:
        json.dump(tf_vars, tmp, indent=2)
        tmp_path = Path(tmp.name)

    cmd_kwargs: dict[str, Any] = {
        "capture_output": True,
        "text": True,
        "timeout": 900,
        "check": False,
    }
    if tf_vars.get("oidc_jwks_json"):
        eff_env = dict(os.environ)
        eff_env["TF_VAR_oidc_jwks_json"] = str(tf_vars["oidc_jwks_json"])
        cmd_kwargs["env"] = eff_env

    try:
        destroy_cmd = [
            "terraform",
            f"-chdir={terraform_dir}",
            "destroy",
            "-auto-approve",
            "-input=false",
            "-no-color",
            f"-var-file={tmp_path}",
        ]
        last_err = ""
        for attempt in range(max_attempts):
            proc = run_cmd(destroy_cmd, **cmd_kwargs)
            if proc.returncode == 0:
                return
            last_err = (proc.stderr or proc.stdout or f"rc={proc.returncode}").strip()
            if is_transient_terraform_error(last_err) and attempt + 1 < max_attempts:
                delay = DEFAULT_TF_TRANSIENT_BACKOFFS[
                    min(attempt, len(DEFAULT_TF_TRANSIENT_BACKOFFS) - 1)
                ]
                sys.stderr.write(
                    redact_secrets(
                        f"[cohort-destroy] WARNING: transient terraform destroy error "
                        f"(attempt {attempt + 1}/{max_attempts}), retrying in {delay:g}s: "
                        f"{last_err[:300]}\n"
                    )
                )
                sleep_fn(delay)
                continue
            break
        raise RuntimeError(redact_secrets(f"terraform destroy failed: {last_err}"))
    finally:
        tmp_path.unlink(missing_ok=True)


def _dedupe_orphans(orphans: Sequence[OrphanResource]) -> list[OrphanResource]:
    seen: set[tuple[str, str]] = set()
    out: list[OrphanResource] = []
    for res in orphans:
        key = (res.resource_type, res.identifier)
        if key not in seen:
            seen.add(key)
            out.append(res)
    return out


def destroy_and_verify_zero_orphans(
    *,
    project_id: str,
    region: str,
    run_id: str = "",
    state_file: Path | None = None,
    terraform_dir: Path = TERRAFORM_DIR_DEFAULT,
    skip_terraform: bool = False,
    sweep_expired: bool = False,
    sweep_expired_only: bool = False,
    now: int | None = None,
    settle_seconds: float = 3.0,
    run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> dict[str, Any]:
    exec_fn = run_cmd or subprocess.run
    exclude_rid = run_id or None

    if sweep_expired_only:
        stragglers = scan_expired_ephemeral_orphans(
            project_id,
            region,
            now=now,
            exclude_run_id=exclude_rid,
            run_cmd=exec_fn,
        )
        deleted: list[str] = []
        for res in stragglers:
            proc = exec_fn(
                list(res.delete_cmd), capture_output=True, text=True, timeout=120, check=False
            )
            if proc.returncode == 0:
                deleted.append(f"{res.resource_type}:{res.identifier}")

        if stragglers:
            if settle_seconds > 0:
                time.sleep(settle_seconds)
            remaining = scan_expired_ephemeral_orphans(
                project_id,
                region,
                now=now,
                exclude_run_id=exclude_rid,
                run_cmd=exec_fn,
            )
        else:
            remaining = []

        summary: dict[str, Any] = {
            "run_id": run_id or "expired-sweep",
            "project_id": project_id,
            "region": region,
            "terraform_error": None,
            "stragglers_found": [f"{r.resource_type}:{r.identifier}" for r in stragglers],
            "stragglers_deleted": deleted,
            "remaining_orphans": [f"{r.resource_type}:{r.identifier}" for r in remaining],
        }
        if remaining:
            raise RuntimeError(
                f"Expired straggler sweep FAILED; remaining={summary['remaining_orphans']}"
            )
        return summary

    if not run_id:
        raise RunnerValidationError("RUN_ID is required unless --sweep-expired-only is set")

    target_state = resolve_state_file(run_id, state_file)
    state_data: dict[str, Any] = {}
    if target_state.is_file():
        try:
            state_data = json.loads(target_state.read_text(encoding="utf-8"))
        except Exception:
            state_data = {}

    expires_epoch = int(state_data.get("expires_epoch") or (int(time.time()) + 2700))
    image_tag = str(state_data.get("image_tag") or "0" * 40)
    active_bridges = list(state_data.get("active_bridges") or [])
    tf_dir = Path(state_data.get("terraform_dir") or terraform_dir)
    oidc_jwks_json = str((state_data.get("oidc") or {}).get("jwks_json") or "") or None

    _destroy_kind_clusters(run_id, exec_fn)

    tf_error: str | None = None
    if not skip_terraform:
        try:
            _run_terraform_destroy(
                project_id=project_id,
                region=region,
                run_id=run_id,
                expires_epoch=expires_epoch,
                image_tag=image_tag,
                active_bridges=active_bridges,
                terraform_dir=tf_dir,
                oidc_jwks_json=oidc_jwks_json,
                run_cmd=exec_fn,
            )
        except Exception as exc:
            tf_error = str(exc)

    stragglers = scan_run_orphans(
        project_id=project_id, region=region, run_id=run_id, run_cmd=exec_fn
    )
    if sweep_expired:
        expired = scan_expired_ephemeral_orphans(
            project_id,
            region,
            now=now,
            exclude_run_id=run_id,
            run_cmd=exec_fn,
        )
        stragglers = _dedupe_orphans([*stragglers, *expired])

    deleted = []
    for res in stragglers:
        proc = exec_fn(
            list(res.delete_cmd), capture_output=True, text=True, timeout=120, check=False
        )
        if proc.returncode == 0:
            deleted.append(f"{res.resource_type}:{res.identifier}")

    if stragglers:
        # Give GCP control plane a moment to settle deletions before verification re-scan.
        if settle_seconds > 0:
            time.sleep(settle_seconds)
        remaining = scan_run_orphans(
            project_id=project_id, region=region, run_id=run_id, run_cmd=exec_fn
        )
        if sweep_expired:
            remaining_expired = scan_expired_ephemeral_orphans(
                project_id,
                region,
                now=now,
                exclude_run_id=run_id,
                run_cmd=exec_fn,
            )
            remaining = _dedupe_orphans([*remaining, *remaining_expired])
    else:
        remaining = []

    if target_state.is_file() and not remaining and tf_error is None:
        target_state.unlink(missing_ok=True)

    summary = {
        "run_id": run_id,
        "project_id": project_id,
        "region": region,
        "terraform_error": tf_error,
        "stragglers_found": [f"{r.resource_type}:{r.identifier}" for r in stragglers],
        "stragglers_deleted": deleted,
        "remaining_orphans": [f"{r.resource_type}:{r.identifier}" for r in remaining],
    }
    if remaining:
        raise RuntimeError(
            f"Zero-orphan verification FAILED for RUN_ID={run_id}; remaining={summary['remaining_orphans']}"
        )
    if tf_error is not None:
        raise RuntimeError(f"Terraform destroy reported error (0 orphans remain): {tf_error}")
    return summary


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="cohort-destroy",
        description="Destroy Layer 3 ephemeral Terraform stack and enforce zero-orphan teardown.",
    )
    parser.add_argument("--project-id", default=None)
    parser.add_argument("--region", default=None)
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--state-file", type=Path, default=None)
    parser.add_argument("--terraform-dir", type=Path, default=TERRAFORM_DIR_DEFAULT)
    parser.add_argument("--skip-terraform", action="store_true")
    parser.add_argument("--sweep-expired", action="store_true")
    parser.add_argument("--sweep-expired-only", action="store_true")
    args = parser.parse_args(list(argv) if argv is not None else None)

    try:
        project_id = validate_gcp_project_id(args.project_id)
        region = validate_gcp_region(args.region)
        env_sweep = os.environ.get("SWEEP_EXPIRED", "").strip().lower() in ("1", "true", "yes")
        sweep_expired = bool(args.sweep_expired or env_sweep)
        sweep_expired_only = bool(args.sweep_expired_only)
        if sweep_expired_only:
            if args.run_id:
                run_id = validate_run_id(args.run_id)
            elif os.environ.get("RUN_ID", "").strip() or os.environ.get("GITHUB_RUN_ID", "").strip():
                run_id = resolve_run_id(None)
            else:
                run_id = ""
        else:
            run_id = resolve_run_id(args.run_id)
        summary = destroy_and_verify_zero_orphans(
            project_id=project_id,
            region=region,
            run_id=run_id,
            state_file=args.state_file,
            terraform_dir=args.terraform_dir,
            skip_terraform=args.skip_terraform,
            sweep_expired=sweep_expired,
            sweep_expired_only=sweep_expired_only,
        )
    except (RunnerValidationError, RuntimeError, ValueError) as exc:
        sys.stderr.write(f"ERROR: {redact_secrets(str(exc))}\n")
        return 1

    print(
        f"[cohort-destroy] RUN_ID={summary['run_id']} zero-orphan teardown verified "
        f"(stragglers_purged={len(summary['stragglers_deleted'])})"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
