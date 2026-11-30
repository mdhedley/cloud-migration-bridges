"""C-07 Adapter: Azure-Samples/azure-spring-boot-samples (Spring Cloud Azure full integration)."""

from __future__ import annotations

import json
import uuid
from typing import Any

from .base import AdapterContext, AdapterResult, iso_utc_now, rfc1123_now, run_adapter


def _execute(ctx: AdapterContext, checks: list[str]) -> dict[str, Any]:
    primary = ctx.checkout.primary_dir
    for sub in ("cosmos", "servicebus", "eventgrid", "eventhubs", "storage", "keyvault", "appconfiguration"):
        assert (primary / sub).is_dir(), f"Missing Spring Azure subpath {sub}"
    checks.append("spring_azure_7_subpaths_present")

    tag = uuid.uuid4().hex[:8]
    actor = f"c07-{ctx.run_id}-{tag}@corp.com"
    tok = ctx.mint_jwt(actor)
    audit_hdrs = ctx.audit_headers("C07.SpringAzure", actor=actor)
    auth = {"Authorization": f"Bearer {tok}", **audit_hdrs}

    # 1. App Configuration PUT
    r_ac = ctx.http_request(
        "secrets-config-kms",
        "PUT",
        f"/kv/c07:{ctx.run_id}:{tag}?api-version=1.0",
        headers={**auth, "Content-Type": "application/vnd.microsoft.appconfig.kv+json"},
        body=json.dumps({"value": "spring-azure-ok"}),
    )
    ctx.assert_status(r_ac, 200, "C-07 App Config PUT")

    # 2. Cosmos SQL Query
    db_name, coll_name = ctx.ensure_cosmos_container(actor=actor)
    r_q = ctx.http_request(
        "azure-cosmos-nosql",
        "POST",
        f"/dbs/{db_name}/colls/{coll_name}/docs",
        headers={
            **auth,
            "Content-Type": "application/query+json",
            "x-ms-version": "2020-07-15",
            "x-ms-date": rfc1123_now(),
            "x-ms-documentdb-isquery": "True",
            "x-ms-documentdb-query-enablecrosspartition": "True",
        },
        body=json.dumps({"query": "SELECT TOP 5 * FROM c", "parameters": []}),
    )
    ctx.assert_status(r_q, 200, "C-07 Cosmos SQL query")

    # 3. Blob PUT + Range 206
    blob_name = f"cohort/{ctx.run_id}/c07-{tag}.bin"
    blob_body = b"spring-azure-blob-payload"
    r_bp = ctx.http_request(
        "azure-blob-storage",
        "PUT",
        f"/e2e/{ctx.azblob_container()}/{blob_name}",
        headers={
            **auth,
            "x-ms-version": "2026-10-06",
            "x-ms-blob-type": "BlockBlob",
            "x-ms-date": rfc1123_now(),
        },
        body=blob_body,
    )
    ctx.assert_status(r_bp, 201, "C-07 Blob PUT")
    ctx.evidence.record_gcs(
        bucket=ctx.azblob_container(),
        object_name=blob_name,
        data=blob_body,
        bridge="azure-blob-storage",
    )

    r_br = ctx.http_request(
        "azure-blob-storage",
        "GET",
        f"/e2e/{ctx.azblob_container()}/{blob_name}",
        headers={**auth, "x-ms-version": "2026-10-06", "x-ms-range": "bytes=0-5", "x-ms-date": rfc1123_now()},
    )
    ctx.assert_status(r_br, 206, "C-07 Blob Range 206")

    # 4. Event Grid publish + Event Hubs ingest + Service Bus send
    r_eg = ctx.http_request(
        "azure-eventgrid",
        "POST",
        f"/topics/{ctx.eg_topic()}/api/events?api-version=2018-01-01",
        headers={**auth, "Content-Type": "application/json"},
        body=json.dumps(
            [
                {
                    "id": f"c07-{tag}",
                    "subject": f"/c07/{tag}",
                    "eventType": "Spring.Azure.Event",
                    "eventTime": iso_utc_now(),
                    "data": {"run_id": ctx.run_id},
                    "dataVersion": "1.0",
                }
            ]
        ),
    )
    ctx.assert_status(r_eg, 200, "C-07 Event Grid publish")

    r_eh = ctx.http_request(
        "azure-eventhubs",
        "POST",
        f"/{ctx.eventhub_name()}/messages?api-version=2014-01",
        headers={**auth, "Content-Type": "application/vnd.microsoft.servicebus.json"},
        body=json.dumps([{"Body": f"c07-eh-{tag}"}]),
    )
    ctx.assert_status(r_eh, 201, "C-07 Event Hubs ingest")

    r_sb = ctx.http_request(
        "azure-servicebus-queues",
        "POST",
        f"/{ctx.sb_queue()}/messages",
        headers={**auth, "Content-Type": "application/json"},
        body=json.dumps({"cohort": "C-07", "tag": tag}),
    )
    ctx.assert_status(r_sb, 201, "C-07 Service Bus send")
    checks.append("spring_azure_full_bridge_matrix")
    return {"blob_name": blob_name}


def run(ctx: AdapterContext) -> AdapterResult:
    return run_adapter("C-07", _execute, ctx)
