"""C-10 Adapter: Azure-Samples/functions-e2e-http-to-eventhubs + event-grid-python-public-consume-events."""

from __future__ import annotations

import json
import uuid
from typing import Any

from .base import AdapterContext, AdapterResult, iso_utc_now, rfc1123_now, run_adapter


def _execute(ctx: AdapterContext, checks: list[str]) -> dict[str, Any]:
    assert (ctx.checkout.primary_dir / "src").is_dir()
    comp_dir = next(iter(ctx.checkout.companion_dirs.values()))
    py_files = list(comp_dir.rglob("*.py"))[:3]
    if py_files:
        proc = ctx.run_cmd(["python3", "-m", "py_compile", *[str(p) for p in py_files]], cwd=comp_dir, timeout=60.0)
        if proc.returncode != 0:
            raise RuntimeError(f"C-10 Python consumer compile failed: {proc.stderr}")
    checks.append("functions_eventgrid_sources_compiled")

    tag = uuid.uuid4().hex[:8]
    actor = f"c10-{ctx.run_id}-{tag}@corp.com"
    tok = ctx.mint_jwt(actor)
    audit_hdrs = ctx.audit_headers("C10.AzureFunctions", actor=actor)
    auth = {"Authorization": f"Bearer {tok}", **audit_hdrs}

    # 1. Event Grid SubscriptionValidationEvent handshake on serverless-runtime-shims
    val_code = str(uuid.uuid4())
    r_wh = ctx.http_request(
        "serverless-runtime-shims",
        "POST",
        "/_shim/azure/webhook",
        headers={"Content-Type": "application/json", "aeg-event-type": "SubscriptionValidation"},
        body=json.dumps(
            [
                {
                    "id": f"c10-{tag}",
                    "eventType": "Microsoft.EventGrid.SubscriptionValidationEvent",
                    "subject": "",
                    "eventTime": iso_utc_now(),
                    "data": {"validationCode": val_code},
                    "dataVersion": "1.0",
                }
            ]
        ),
    )
    ctx.assert_status(r_wh, 200, "C-10 Azure Functions Event Grid validation")
    if r_wh.json().get("validationResponse") != val_code:
        raise AssertionError(f"C-10 validationResponse mismatch: {r_wh.text()}")
    checks.append("azure_functions_eventgrid_validation")

    # 2. Event Grid publish + Event Hubs batch + BlobCheckpointStore
    r_eg = ctx.http_request(
        "azure-eventgrid",
        "POST",
        f"/topics/{ctx.eg_topic()}/api/events?api-version=2018-01-01",
        headers={**auth, "Content-Type": "application/json"},
        body=json.dumps(
            [
                {
                    "id": f"c10-eg-{tag}",
                    "subject": f"/c10/{tag}",
                    "eventType": "Acme.Functions.Trigger",
                    "eventTime": iso_utc_now(),
                    "data": {"run_id": ctx.run_id},
                    "dataVersion": "1.0",
                }
            ]
        ),
    )
    ctx.assert_status(r_eg, 200, "C-10 Event Grid publish")

    r_eh = ctx.http_request(
        "azure-eventhubs",
        "POST",
        f"/{ctx.eventhub_name()}/messages?api-version=2014-01",
        headers={**auth, "Content-Type": "application/vnd.microsoft.servicebus.json"},
        body=json.dumps([{"Body": f"c10-eh-{tag}"}]),
    )
    ctx.assert_status(r_eh, 201, "C-10 Event Hubs batch ingest")

    ckpt_name = f"cohort/{ctx.run_id}/c10-ckpt-{tag}.json"
    ckpt_body = json.dumps({"offset": "10", "sequenceNumber": 1}).encode("utf-8")
    r_bp = ctx.http_request(
        "azure-blob-storage",
        "PUT",
        f"/e2e/{ctx.azblob_container()}/{ckpt_name}",
        headers={
            **auth,
            "x-ms-version": "2026-10-06",
            "x-ms-blob-type": "BlockBlob",
            "x-ms-date": rfc1123_now(),
        },
        body=ckpt_body,
    )
    ctx.assert_status(r_bp, 201, "C-10 BlobCheckpointStore PUT")
    ctx.evidence.record_gcs(
        bucket=ctx.azblob_container(),
        object_name=ckpt_name,
        data=ckpt_body,
        bridge="azure-blob-storage",
    )
    checks.append("eventhubs_blob_checkpoint_store")
    return {"checkpoint_blob": ckpt_name}


def run(ctx: AdapterContext) -> AdapterResult:
    return run_adapter("C-10", _execute, ctx)
