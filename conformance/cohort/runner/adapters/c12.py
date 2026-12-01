"""C-12 Adapter: ElectroDB + MassTransit + EntityFramework.Docs (Firestore + Spanner + 480s Bigtable)."""

from __future__ import annotations

import concurrent.futures
import json
import subprocess
import time
import uuid
from typing import Any, Callable

from ..catalog import verify_license_file_on_disk
from ..cli import RunContext, redact_secrets
from ..up import (
    DEFAULT_TF_TRANSIENT_BACKOFFS,
    build_terraform_vars,
    is_transient_terraform_error,
    terraform_apply,
    wait_for_services_ready,
)
from .base import AdapterContext, AdapterResult, ddb_composite_doc_id, rfc1123_now, run_adapter

BIGTABLE_WINDOW_TIMEOUT_SECONDS = 480.0


def run_bigtable_window(
    *,
    run_ctx: RunContext,
    active_bridges: list[str],
    image_tag: str,
    image_registry: str | None,
    oidc_jwks_json: str | None = None,
    timeout_seconds: float = BIGTABLE_WINDOW_TIMEOUT_SECONDS,
    tf_apply_fn: Callable[..., dict[str, Any]] | None = None,
    ready_wait_fn: Callable[..., dict[str, int]] | None = None,
    workload_fn: Callable[[dict[str, Any]], dict[str, Any]],
    gate_b_bigtable_fn: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
    run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Provision 1-node Bigtable, execute C-12 Bigtable + Gate B within 480s, and ALWAYS destroy in finally."""
    apply_fn = tf_apply_fn or (
        lambda vars_dict: terraform_apply(
            ctx=run_ctx, tf_vars=vars_dict, run_cmd=run_cmd, sleep_fn=sleep_fn
        )
    )
    wait_fn = ready_wait_fn or (
        lambda urls: wait_for_services_ready(
            urls, timeout_seconds=180.0, ctx=run_ctx, run_cmd=run_cmd
        )
    )

    bt_vars_on = build_terraform_vars(
        ctx=run_ctx,
        active_bridges=active_bridges,
        image_tag=image_tag,
        image_registry=image_registry,
        enable_bigtable=True,
        oidc_jwks_json=oidc_jwks_json,
    )
    bt_vars_off = build_terraform_vars(
        ctx=run_ctx,
        active_bridges=active_bridges,
        image_tag=image_tag,
        image_registry=image_registry,
        enable_bigtable=False,
        oidc_jwks_json=oidc_jwks_json,
    )

    t_start = time.monotonic()
    destroy_error: str | None = None
    bt_outputs: dict[str, Any] = {}
    try:
        bt_outputs = apply_fn(bt_vars_on)
        svc_urls = dict(bt_outputs.get("service_urls") or {})
        bt_urls = {
            b: svc_urls[b]
            for b in ("aws-dynamodb", "azure-cosmos-nosql")
            if svc_urls.get(b)
        }
        if bt_urls:
            wait_fn(bt_urls)

        remaining_budget = timeout_seconds - (time.monotonic() - t_start)
        if remaining_budget <= 0:
            raise TimeoutError(f"C-12 Bigtable window exceeded {timeout_seconds}s before workload")
        pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        try:
            fut = pool.submit(workload_fn, bt_outputs)
            try:
                work_res = fut.result(timeout=remaining_budget)
            except concurrent.futures.TimeoutError as exc:
                fut.cancel()
                raise TimeoutError(
                    f"C-12 Bigtable workload exceeded {timeout_seconds}s hard timeout"
                ) from exc
        finally:
            pool.shutdown(wait=False, cancel_futures=True)

        gate_b_res: dict[str, Any] = {}
        if gate_b_bigtable_fn is not None:
            rem2 = timeout_seconds - (time.monotonic() - t_start)
            if rem2 <= 0:
                raise TimeoutError(
                    f"C-12 Bigtable window exceeded {timeout_seconds}s before Gate B readback"
                )
            pool2 = concurrent.futures.ThreadPoolExecutor(max_workers=1)
            try:
                fut2 = pool2.submit(gate_b_bigtable_fn, bt_outputs)
                try:
                    gate_b_res = fut2.result(timeout=rem2)
                except concurrent.futures.TimeoutError as exc:
                    fut2.cancel()
                    raise TimeoutError(
                        f"C-12 Bigtable Gate B exceeded {timeout_seconds}s hard timeout"
                    ) from exc
            finally:
                pool2.shutdown(wait=False, cancel_futures=True)

        return {
            "duration_seconds": round(time.monotonic() - t_start, 3),
            "workload": work_res,
            "gate_b_bigtable": gate_b_res,
        }
    finally:
        # ALWAYS immediately tear down Bigtable even on failure or timeout!
        off_outputs: dict[str, Any] = {}
        max_attempts = 4 if tf_apply_fn is not None else 1
        for attempt in range(max_attempts):
            try:
                off_outputs = apply_fn(bt_vars_off) or {}
                destroy_error = None
                break
            except Exception as exc:
                destroy_error = redact_secrets(str(exc))
                if (
                    tf_apply_fn is not None
                    and is_transient_terraform_error(destroy_error)
                    and attempt + 1 < max_attempts
                ):
                    delay = DEFAULT_TF_TRANSIENT_BACKOFFS[
                        min(attempt, len(DEFAULT_TF_TRANSIENT_BACKOFFS) - 1)
                    ]
                    sleep_fn(delay)
                    continue
                break
        if destroy_error is not None:
            raise RuntimeError(
                f"CRITICAL: Bigtable teardown (enable_bigtable=false) failed in finally: {destroy_error}"
            )
        restored_svc_urls = dict(
            off_outputs.get("service_urls") or bt_outputs.get("service_urls") or {}
        )
        restored_urls = {
            b: restored_svc_urls[b]
            for b in ("aws-dynamodb", "azure-cosmos-nosql")
            if restored_svc_urls.get(b)
        }
        if restored_urls:
            wait_fn(restored_urls)


def _execute(ctx: AdapterContext, checks: list[str]) -> dict[str, Any]:
    # Verify ElectroDB examples + MassTransit + EntityFramework.Docs (MIT LICENSE-CODE)
    assert (ctx.checkout.primary_dir / "examples").is_dir()
    for comp in ctx.entry.companions:
        cdir = ctx.checkout.companion_dirs[comp.repository]
        if comp.license_file:
            verify_license_file_on_disk(
                cdir, comp.spdx_license, comp.license_file, f"C-12 {comp.repository}"
            )
    checks.append("c12_companions_and_license_code_verified")

    tag = uuid.uuid4().hex[:8]
    actor = f"c12-{ctx.run_id}-{tag}@corp.com"
    tok = ctx.mint_jwt(actor)
    audit_hdrs = ctx.audit_headers("C12.EnterpriseNoSQL", actor=actor)
    oidc_jwks_json = str((ctx.state.get("oidc") or {}).get("jwks_json") or "") or None

    # Phase 1: Live Firestore/Spanner single-table ElectroDB pattern + TransactWriteItems + pagination
    ddb = ctx.make_boto3_client("dynamodb", "aws-dynamodb", audit_op="dynamodb.TransactWriteItems", actor=actor)
    table = ctx.ensure_ddb_table(ddb, actor=actor)
    pk_val = f"electro-{ctx.run_id}-{tag}"

    # Write 25 items via BatchWriteItem + TransactWriteItems to exercise pagination & txns
    batch_reqs = [
        {
            "PutRequest": {
                "Item": {
                    "PK": {"S": pk_val},
                    "SK": {"S": f"item-{i:03d}"},
                    "GSI1PK": {"S": f"gsi-{tag}"},
                    "GSI1SK": {"S": f"ord-{i:03d}"},
                    "seq": {"N": str(i)},
                }
            }
        }
        for i in range(25)
    ]
    ddb.batch_write_item(RequestItems={table: batch_reqs})
    tx_sk = "tx-001"
    ddb.transact_write_items(
        TransactItems=[
            {
                "Put": {
                    "TableName": table,
                    "Item": {
                        "PK": {"S": pk_val},
                        "SK": {"S": tx_sk},
                        "txMarker": {"S": "committed"},
                    },
                    "ConditionExpression": "attribute_not_exists(PK)",
                }
            }
        ]
    )
    # Paginated query check
    pages = 0
    last_key = None
    total_count = 0
    while True:
        q_kwargs: dict[str, Any] = {
            "TableName": table,
            "KeyConditionExpression": "PK = :pk",
            "ExpressionAttributeValues": {":pk": {"S": pk_val}},
            "Limit": 10,
        }
        if last_key:
            q_kwargs["ExclusiveStartKey"] = last_key
        q_res = ddb.query(**q_kwargs)
        pages += 1
        total_count += len(q_res.get("Items") or [])
        last_key = q_res.get("LastEvaluatedKey")
        if not last_key:
            break
    if total_count < 26 or pages < 2:
        raise AssertionError(f"C-12 DynamoDB pagination failed: pages={pages} total={total_count}")
    checks.append(f"dynamodb_pagination_and_transact:{total_count}")

    ctx.evidence.record_firestore(
        database_id=ctx.firestore_database_id(),
        collection=table,
        doc_id=ddb_composite_doc_id(pk_val, tx_sk),
        expected_fields={"PK": pk_val, "SK": tx_sk, "txMarker": "committed"},
        bridge="aws-dynamodb",
    )

    # Phase 1b: Live SPANNER profile check (toggle nosql_backend_profile=SPANNER, write + record, restore)
    sp_pk = f"electro-sp-{ctx.run_id}-{tag}"
    sp_sk = "sp-001"
    sp_vars_on = build_terraform_vars(
        ctx=ctx.run_ctx,
        active_bridges=list(ctx.state.get("active_bridges") or []),
        image_tag=str(ctx.state.get("image_tag") or ""),
        image_registry=ctx.state.get("image_registry") or None,
        enable_bigtable=False,
        nosql_backend_profile="SPANNER",
        oidc_jwks_json=oidc_jwks_json,
    )
    sp_vars_off = build_terraform_vars(
        ctx=ctx.run_ctx,
        active_bridges=list(ctx.state.get("active_bridges") or []),
        image_tag=str(ctx.state.get("image_tag") or ""),
        image_registry=ctx.state.get("image_registry") or None,
        enable_bigtable=False,
        nosql_backend_profile="FIRESTORE_ENTERPRISE",
        oidc_jwks_json=oidc_jwks_json,
    )
    try:
        sp_outs = terraform_apply(ctx=ctx.run_ctx, tf_vars=sp_vars_on)
        sp_urls = {
            b: (sp_outs.get("service_urls") or {}).get(b, "")
            for b in ("aws-dynamodb", "azure-cosmos-nosql")
            if (sp_outs.get("service_urls") or {}).get(b)
        }
        if sp_urls:
            wait_for_services_ready(sp_urls, timeout_seconds=180.0)
        ctx.ensure_ddb_table(ddb, actor=actor, force=True)
        ddb.put_item(
            TableName=table,
            Item={"PK": {"S": sp_pk}, "SK": {"S": sp_sk}, "profile": {"S": "SPANNER"}},
        )
        ctx.evidence.record_spanner(
            instance_id=ctx.spanner_instance_id(),
            database_id=ctx.spanner_database_id("ddb"),
            collection=table,
            doc_id=ddb_composite_doc_id(sp_pk, sp_sk),
            expected_fields={"PK": sp_pk, "SK": sp_sk, "profile": "SPANNER"},
            bridge="aws-dynamodb",
        )
        checks.append("dynamodb_spanner_profile_verified")
    finally:
        terraform_apply(ctx=ctx.run_ctx, tf_vars=sp_vars_off)
        restored_urls = {
            b: (ctx.state.get("service_urls") or {}).get(b, "")
            for b in ("aws-dynamodb", "azure-cosmos-nosql")
            if (ctx.state.get("service_urls") or {}).get(b)
        }
        if restored_urls:
            wait_for_services_ready(restored_urls, timeout_seconds=180.0)
        ctx.ensure_ddb_table(ddb, actor=actor, force=True)

    # EF Core Cosmos _etag + MassTransit Service Bus lock/session check
    db_name, coll_name = ctx.ensure_cosmos_container(actor=actor, force=True)
    doc_id = f"c12-ef-{tag}"
    cos_hdrs = {
        "Authorization": f"Bearer {tok}",
        "Content-Type": "application/json",
        "x-ms-version": "2020-07-15",
        "x-ms-date": rfc1123_now(),
        "x-ms-documentdb-partitionkey": json.dumps([doc_id]),
        **audit_hdrs,
    }
    r_cos = ctx.http_request(
        "azure-cosmos-nosql",
        "POST",
        f"/dbs/{db_name}/colls/{coll_name}/docs",
        headers=cos_hdrs,
        body=json.dumps({"id": doc_id, "pk": doc_id, "efVersion": 1}),
    )
    ctx.assert_status(r_cos, 201, "C-12 EF Core Cosmos create")
    r_sb = ctx.http_request(
        "azure-servicebus-queues",
        "POST",
        f"/{ctx.sb_queue()}/messages",
        headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json", **audit_hdrs},
        body=json.dumps({"massTransit": True, "tag": tag}),
    )
    ctx.assert_status(r_sb, 201, "C-12 MassTransit Service Bus send")
    checks.append("efcore_cosmos_and_masstransit_sb")

    # Phase 2: Isolated 480s Bigtable try/finally window
    from ..gates.gate_b import verify_bigtable_rows

    def _bt_workload(bt_outputs: dict[str, Any]) -> dict[str, Any]:
        bt_inst = str(bt_outputs.get("bigtable_instance_name") or "").split("/")[-1] or ctx.bigtable_instance_id()
        ctx.ensure_ddb_table(ddb, actor=actor, force=True)
        bt_db, bt_coll = ctx.ensure_cosmos_container(actor=actor, force=True)
        bt_pk = f"c12-bt-{tag}"
        bt_sk = "row-1"
        ddb.put_item(
            TableName=table,
            Item={"PK": {"S": bt_pk}, "SK": {"S": bt_sk}, "profile": {"S": "BIGTABLE"}},
        )
        ctx.evidence.record_bigtable(
            instance_id=bt_inst,
            table_name="bridge_kv",
            collection=table,
            doc_id=ddb_composite_doc_id(bt_pk, bt_sk),
            expected_fields={"PK": bt_pk, "SK": bt_sk, "profile": "BIGTABLE"},
            bridge="aws-dynamodb",
        )
        bt_cos_id = f"c12-bt-cos-{tag}"
        r_bt_cos = ctx.http_request(
            "azure-cosmos-nosql",
            "POST",
            f"/dbs/{bt_db}/colls/{bt_coll}/docs",
            headers={
                **cos_hdrs,
                "x-ms-documentdb-partitionkey": json.dumps([bt_cos_id]),
            },
            body=json.dumps({"id": bt_cos_id, "pk": bt_cos_id, "profile": "BIGTABLE"}),
        )
        ctx.assert_status(r_bt_cos, 201, "C-12 Cosmos Bigtable create")
        return {"ddb_bt_pk": bt_pk, "cosmos_bt_id": bt_cos_id, "bigtable_instance": bt_inst}

    def _bt_gate_b(_: dict[str, Any]) -> dict[str, Any]:
        res = verify_bigtable_rows(
            project_id=ctx.run_ctx.project_id,
            rows=ctx.evidence.bigtable_rows,
        )
        ctx.evidence.bigtable_gate_b_results.append(res)
        if not res.get("passed"):
            raise AssertionError(f"Gate B Bigtable readback failed: {res}")
        return res

    bt_summary = run_bigtable_window(
        run_ctx=ctx.run_ctx,
        active_bridges=list(ctx.state.get("active_bridges") or []),
        image_tag=str(ctx.state.get("image_tag") or ""),
        image_registry=ctx.state.get("image_registry") or None,
        oidc_jwks_json=oidc_jwks_json,
        timeout_seconds=BIGTABLE_WINDOW_TIMEOUT_SECONDS,
        workload_fn=_bt_workload,
        gate_b_bigtable_fn=_bt_gate_b,
    )
    checks.append("bigtable_480s_window_verified_and_destroyed")
    return {"ddb_total_items": total_count, "bigtable_window": bt_summary}


def run(ctx: AdapterContext) -> AdapterResult:
    return run_adapter("C-12", _execute, ctx)
