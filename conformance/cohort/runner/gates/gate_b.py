"""Gate B: Stage 3 Native GCP Coexistence Readback.

Connects directly with native GCP Python SDKs (`google-cloud-firestore`,
`google-cloud-spanner`, `google-cloud-storage`, `google-cloud-pubsub`,
`google-cloud-bigtable`) via lazy imports to read back data written in Gate A
and assert `BILINGUAL_NATIVE` readability with zero opaque wrapper corruption.
"""

from __future__ import annotations

import hashlib
import json
import sys
from typing import Any

from ..adapters.base import GateEvidence
from ..cli import RunContext

sys.dont_write_bytecode = True

STRICT_WRAPPER_KEYS: frozenset[str] = frozenset({"_ddb_raw", "_cosmos_raw"})


def validate_bilingual_native_document(
    data: dict[str, Any] | None,
    expected_fields: dict[str, Any],
    label: str,
) -> None:
    """Assert document exists in native format (never STRICT_ENVELOPE) and matches fields."""
    if not isinstance(data, dict) or not data:
        raise AssertionError(f"Gate B ({label}): missing or empty native document")

    bad_keys = STRICT_WRAPPER_KEYS.intersection(data.keys())
    if bad_keys:
        raise AssertionError(
            f"Gate B ({label}): opaque STRICT_ENVELOPE wrapper key(s) {sorted(bad_keys)} found in BILINGUAL_NATIVE doc"
        )

    for key, exp_val in expected_fields.items():
        if key not in data:
            raise AssertionError(
                f"Gate B ({label}): missing expected native field {key!r}; present={sorted(data.keys())}"
            )
        actual = data[key]
        if isinstance(exp_val, bool):
            if actual is not exp_val:
                raise AssertionError(f"Gate B ({label}) field {key!r}: expected {exp_val!r}, got {actual!r}")
        elif isinstance(exp_val, (int, float)) and not isinstance(actual, bool):
            if abs(float(actual) - float(exp_val)) > 1e-9:
                raise AssertionError(f"Gate B ({label}) field {key!r}: expected {exp_val!r}, got {actual!r}")
        elif actual != exp_val:
            raise AssertionError(f"Gate B ({label}) field {key!r}: expected {exp_val!r}, got {actual!r}")


def validate_spanner_row(
    fields_json_val: Any,
    expected_fields: dict[str, Any],
    label: str,
) -> None:
    if isinstance(fields_json_val, str):
        parsed = json.loads(fields_json_val)
    elif isinstance(fields_json_val, dict):
        parsed = fields_json_val
    else:
        raise AssertionError(
            f"Gate B ({label}): Spanner fields_json expected JSON object/str, got {type(fields_json_val).__name__}"
        )
    validate_bilingual_native_document(parsed, expected_fields, label)


def validate_bigtable_cell(
    raw_bytes: bytes,
    expected_fields: dict[str, Any],
    label: str,
) -> None:
    if not raw_bytes:
        raise AssertionError(f"Gate B ({label}): empty Bigtable d:doc cell")
    parsed = json.loads(raw_bytes.decode("utf-8"))
    validate_bilingual_native_document(parsed, expected_fields, label)


def validate_gcs_object_bytes(
    actual_bytes: bytes,
    expected_sha256: str,
    expected_size: int,
    label: str,
) -> None:
    if len(actual_bytes) != expected_size:
        raise AssertionError(
            f"Gate B ({label}): GCS byte length mismatch: expected {expected_size}, got {len(actual_bytes)}"
        )
    actual_sha = hashlib.sha256(actual_bytes).hexdigest()
    if actual_sha != expected_sha256:
        raise AssertionError(
            f"Gate B ({label}): GCS SHA-256 mismatch: expected {expected_sha256}, got {actual_sha}"
        )


def validate_pubsub_message_payload(
    payload: bytes,
    expected_body: str,
    label: str,
) -> None:
    text = payload.decode("utf-8", errors="replace")
    if expected_body not in text:
        raise AssertionError(
            f"Gate B ({label}): Pub/Sub payload mismatch: expected {expected_body!r} in {text[:200]!r}"
        )


def verify_bigtable_rows(
    *,
    project_id: str,
    rows: list[dict[str, Any]],
) -> dict[str, Any]:
    """Read recorded Bigtable rows directly via google-cloud-bigtable before C-12 destroys BT."""
    if not rows:
        return {"passed": False, "checked": 0, "errors": ["No Bigtable rows recorded in Gate A"]}

    from google.cloud import bigtable  # type: ignore[import-untyped]

    client = bigtable.Client(project=project_id, admin=False)
    verified = 0
    errors: list[str] = []
    for entry in rows:
        try:
            inst = client.instance(entry["instance_id"])
            tbl = inst.table(entry.get("table_name") or "bridge_kv")
            row_key = f"{entry['collection']}\x00{entry['doc_id']}".encode("utf-8")
            row = tbl.read_row(row_key)
            if row is None:
                raise AssertionError(f"Bigtable row not found for {entry['collection']}/{entry['doc_id']}")
            cells = row.cells.get("d", {}).get(b"doc", [])
            if not cells:
                raise AssertionError(f"Bigtable row missing d:doc cell for {entry['doc_id']}")
            validate_bigtable_cell(
                cells[0].value,
                entry["expected_fields"],
                f"bigtable:{entry['collection']}/{entry['doc_id']}",
            )
            verified += 1
        except Exception as exc:
            errors.append(f"{type(exc).__name__}: {exc}")

    return {"passed": not errors and verified > 0, "checked": verified, "errors": errors}


def run_gate_b(
    *,
    run_ctx: RunContext,
    state: dict[str, Any],
    evidence: GateEvidence,
) -> dict[str, Any]:
    """Execute Stage 3 native SDK readback across Firestore, Spanner, GCS, Pub/Sub, and Bigtable."""
    errors: list[str] = []
    verified_counts = {
        "firestore": 0,
        "spanner": 0,
        "gcs": 0,
        "pubsub": 0,
        "bigtable": 0,
    }

    # 1. Firestore native readback
    if evidence.firestore_docs:
        from google.cloud import firestore  # type: ignore[import-untyped]

        clients: dict[str, Any] = {}
        for item in evidence.firestore_docs:
            db_id = item["database_id"]
            if db_id not in clients:
                clients[db_id] = firestore.Client(project=run_ctx.project_id, database=db_id)
            try:
                snap = clients[db_id].collection(item["collection"]).document(item["doc_id"]).get()
                if not snap.exists:
                    raise AssertionError(
                        f"Firestore doc {item['collection']}/{item['doc_id']} not found in db {db_id}"
                    )
                validate_bilingual_native_document(
                    snap.to_dict(),
                    item["expected_fields"],
                    f"firestore:{item['collection']}/{item['doc_id']}",
                )
                verified_counts["firestore"] += 1
            except Exception as exc:
                errors.append(f"firestore:{item['doc_id']}: {exc}")

    # 2. Spanner native readback (bridge_documents)
    if evidence.spanner_rows:
        from google.cloud import spanner  # type: ignore[import-untyped]

        sp_client = spanner.Client(project=run_ctx.project_id)
        for item in evidence.spanner_rows:
            try:
                inst = sp_client.instance(item["instance_id"])
                db = inst.database(item["database_id"])
                with db.snapshot() as snap:
                    row = snap.read(
                        table="bridge_documents",
                        columns=["fields_json"],
                        keyset=spanner.KeySet(keys=[[item["collection"], item["doc_id"]]]),
                    )
                    rows_list = list(row)
                if not rows_list:
                    raise AssertionError(
                        f"Spanner row {item['collection']}/{item['doc_id']} not found"
                    )
                validate_spanner_row(
                    rows_list[0][0],
                    item["expected_fields"],
                    f"spanner:{item['collection']}/{item['doc_id']}",
                )
                verified_counts["spanner"] += 1
            except Exception as exc:
                errors.append(f"spanner:{item['doc_id']}: {exc}")

    # 3. GCS native readback
    if evidence.gcs_objects:
        from google.cloud import storage  # type: ignore[import-untyped]

        gcs_client = storage.Client(project=run_ctx.project_id)
        for item in evidence.gcs_objects:
            try:
                blob = gcs_client.bucket(item["bucket"]).blob(item["object_name"])
                if not blob.exists():
                    raise AssertionError(
                        f"GCS object gs://{item['bucket']}/{item['object_name']} not found"
                    )
                raw = blob.download_as_bytes()
                validate_gcs_object_bytes(
                    raw,
                    item["expected_sha256"],
                    int(item["expected_size"]),
                    f"gcs:{item['bucket']}/{item['object_name']}",
                )
                verified_counts["gcs"] += 1
            except Exception as exc:
                errors.append(f"gcs:{item['object_name']}: {exc}")

    # 4. Pub/Sub topic/subscription existence & message check
    tf_outs = dict(state.get("terraform_outputs") or {})
    pubsub_topics = list(tf_outs.get("pubsub_topics") or [])
    topic_prefix = str(tf_outs.get("pubsub_topic_prefix") or "").strip()
    if topic_prefix and not pubsub_topics:
        pubsub_topics = [f"{topic_prefix}-std", f"{topic_prefix}-fifo"]
    if evidence.pubsub_messages or pubsub_topics:
        from google.cloud import pubsub_v1  # type: ignore[import-untyped]

        pub_client = pubsub_v1.PublisherClient()
        sub_client = pubsub_v1.SubscriberClient()
        for tname in pubsub_topics[:3]:
            try:
                topic_path = (
                    tname
                    if str(tname).startswith("projects/")
                    else pub_client.topic_path(run_ctx.project_id, str(tname))
                )
                pub_client.get_topic(request={"topic": topic_path})
                verified_counts["pubsub"] += 1
            except Exception as exc:
                errors.append(f"pubsub_topic:{tname}: {exc}")
        for msg in evidence.pubsub_messages:
            try:
                sub_path = sub_client.subscription_path(run_ctx.project_id, msg["subscription"])
                resp = sub_client.pull(request={"subscription": sub_path, "max_messages": 10}, timeout=15.0)
                if not resp.received_messages:
                    raise AssertionError(f"No Pub/Sub messages pulled from {sub_path}")
                ack_ids = [rm.ack_id for rm in resp.received_messages]
                matched = any(
                    msg["expected_body"] in rm.message.data.decode("utf-8", errors="replace")
                    for rm in resp.received_messages
                )
                sub_client.acknowledge(request={"subscription": sub_path, "ack_ids": ack_ids})
                if not matched:
                    raise AssertionError(f"Expected payload {msg['expected_body']!r} not found in pulled messages")
                verified_counts["pubsub"] += 1
            except Exception as exc:
                errors.append(f"pubsub_msg:{msg.get('subscription')}: {exc}")

    # 5. Include C-12 Bigtable Gate B results collected before teardown
    for bt_res in evidence.bigtable_gate_b_results:
        verified_counts["bigtable"] += int(bt_res.get("checked", 0))
        errors.extend(bt_res.get("errors") or [])

    total_verified = sum(verified_counts.values())
    if total_verified == 0 and not errors:
        errors.append("Gate B verified 0 native GCP artifacts (vacuous Gate B prohibited)")

    return {
        "gate": "B",
        "passed": not errors and total_verified > 0,
        "verified_counts": verified_counts,
        "total_verified": total_verified,
        "errors": errors,
    }
