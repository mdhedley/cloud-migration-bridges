"""C-09 Adapter: Azure-Samples/azure-app-configuration-sample."""

from __future__ import annotations

import json
import uuid
from typing import Any

from .base import AdapterContext, AdapterResult, iso_utc_now, run_adapter


def _execute(ctx: AdapterContext, checks: list[str]) -> dict[str, Any]:
    assert any(ctx.checkout.primary_dir.rglob("*.cs")) or any(
        ctx.checkout.primary_dir.rglob("*.csproj")
    ), "C-09 checkout missing .NET sources"
    checks.append("appconfig_dotnet_sample_present")

    tag = uuid.uuid4().hex[:8]
    actor = f"c09-{ctx.run_id}-{tag}@corp.com"
    tok = ctx.mint_jwt(actor)
    audit_hdrs = ctx.audit_headers("C09.AppConfigRefresh", actor=actor)
    auth = {"Authorization": f"Bearer {tok}", **audit_hdrs}

    sent_path = f"/kv/c09:sentinel:{ctx.run_id}:{tag}?api-version=1.0"
    r1 = ctx.http_request(
        "secrets-config-kms",
        "PUT",
        sent_path,
        headers={**auth, "Content-Type": "application/vnd.microsoft.appconfig.kv+json"},
        body=json.dumps({"value": "v1"}),
    )
    ctx.assert_status(r1, 200, "C-09 AppConfig v1")
    etag1 = (r1.json().get("etag") if r1.body else None) or r1.headers.get("etag", "")
    if not etag1:
        raise AssertionError("C-09 AppConfig v1 missing etag")

    r2 = ctx.http_request(
        "secrets-config-kms",
        "PUT",
        sent_path,
        headers={**auth, "Content-Type": "application/vnd.microsoft.appconfig.kv+json"},
        body=json.dumps({"value": "v2"}),
    )
    ctx.assert_status(r2, 200, "C-09 AppConfig v2")

    inm = etag1 if str(etag1).startswith('"') else f'"{etag1}"'
    r_ref = ctx.http_request(
        "secrets-config-kms",
        "GET",
        sent_path,
        headers={**auth, "If-None-Match": inm},
    )
    ctx.assert_status(r_ref, 200, "C-09 AppConfig mutated sentinel returns 200")
    if r_ref.json().get("value") != "v2":
        raise AssertionError(f"C-09 expected value 'v2', got {r_ref.text()}")
    checks.append("appconfig_sentinel_etag_refresh")

    r_eg = ctx.http_request(
        "azure-eventgrid",
        "POST",
        f"/topics/{ctx.eg_topic()}/api/events?api-version=2018-01-01",
        headers={**auth, "Content-Type": "application/json"},
        body=json.dumps(
            [
                {
                    "id": f"c09-{tag}",
                    "subject": sent_path,
                    "eventType": "Microsoft.AppConfiguration.KeyValueModified",
                    "eventTime": iso_utc_now(),
                    "data": {"key": f"c09:sentinel:{ctx.run_id}:{tag}"},
                    "dataVersion": "1.0",
                }
            ]
        ),
    )
    ctx.assert_status(r_eg, 200, "C-09 Event Grid push-refresh event")

    r_sb = ctx.http_request(
        "azure-servicebus-queues",
        "POST",
        f"/{ctx.sb_queue()}/messages",
        headers={**auth, "Content-Type": "application/json"},
        body=json.dumps({"event": "KeyValueModified", "tag": tag}),
    )
    ctx.assert_status(r_sb, 201, "C-09 Service Bus notify")
    checks.append("eventgrid_servicebus_push_refresh")
    return {"sentinel_key": sent_path}


def run(ctx: AdapterContext) -> AdapterResult:
    return run_adapter("C-09", _execute, ctx)
