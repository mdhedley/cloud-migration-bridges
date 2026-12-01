"""C-08 Adapter: Azure-Samples/todo-csharp-cosmos-sql + Node/Python/Go Cosmos quickstarts."""

from __future__ import annotations

import json
import shutil
import tempfile
import uuid
from typing import Any

from .base import (
    AdapterContext,
    AdapterResult,
    ddb_composite_doc_id,
    rfc1123_now,
    run_adapter,
)


def _execute(ctx: AdapterContext, checks: list[str]) -> dict[str, Any]:
    if shutil.which("dotnet") and any((ctx.checkout.primary_dir / "src").rglob("*.csproj")):
        with tempfile.TemporaryDirectory(prefix="cohort-c08-nuget-") as nuget_tmp:
            nuget_env = {
                "NUGET_PACKAGES": nuget_tmp,
                "DOTNET_CLI_HOME": nuget_tmp,
            }
            proc = ctx.run_cmd(
                ["dotnet", "restore", "--no-cache", "--packages", nuget_tmp],
                cwd=ctx.checkout.primary_dir / "src",
                env=nuget_env,
                timeout=120.0,
            )
            if proc.returncode == 0:
                checks.append("dotnet_todo_cosmos_restored")

    for repo_url, cdir in ctx.checkout.companion_dirs.items():
        if "python" in repo_url and any(cdir.rglob("*.py")):
            py_files = sorted(cdir.rglob("*.py"))[:3]
            proc = ctx.run_cmd(["python3", "-m", "py_compile", *[str(p) for p in py_files]], cwd=cdir, timeout=60.0)
            if proc.returncode != 0:
                raise RuntimeError(f"C-08 Python quickstart compile failed: {proc.stderr}")
            checks.append("python_cosmos_table_quickstart_compiled")

    tag = uuid.uuid4().hex[:8]
    actor = f"c08-{ctx.run_id}-{tag}@corp.com"
    tok = ctx.mint_jwt(actor)
    audit_hdrs = ctx.audit_headers("C08.CosmosMultiLang", actor=actor)
    auth = {"Authorization": f"Bearer {tok}", **audit_hdrs}

    r_kv = ctx.http_request(
        "secrets-config-kms",
        "PUT",
        f"/secrets/c08-{tag}?api-version=7.5",
        headers={**auth, "Content-Type": "application/json"},
        body=json.dumps({"value": "cosmos-quickstart-ok"}),
    )
    ctx.assert_status(r_kv, 200, "C-08 Key Vault PUT")

    db_name, coll_name = ctx.ensure_cosmos_container(actor=actor)
    pk = f"c08-{ctx.run_id}-{tag}"
    doc_id = f"todo-{tag}"
    base_h = {
        **auth,
        "Content-Type": "application/json",
        "x-ms-version": "2020-07-15",
        "x-ms-date": rfc1123_now(),
        "x-ms-documentdb-partitionkey": json.dumps([pk]),
    }
    r_cr = ctx.http_request(
        "azure-cosmos-nosql",
        "POST",
        f"/dbs/{db_name}/colls/{coll_name}/docs",
        headers=base_h,
        body=json.dumps({"id": doc_id, "pk": pk, "done": False, "title": "Layer3 Todo"}),
    )
    ctx.assert_status(r_cr, 201, "C-08 Cosmos create")
    etag = r_cr.headers.get("etag", "")
    if not etag:
        raise AssertionError("C-08 Cosmos create missing etag")

    r_ok = ctx.http_request(
        "azure-cosmos-nosql",
        "PUT",
        f"/dbs/{db_name}/colls/{coll_name}/docs/{doc_id}",
        headers={**base_h, "If-Match": etag},
        body=json.dumps({"id": doc_id, "pk": pk, "done": True, "title": "Layer3 Todo"}),
    )
    ctx.assert_status(r_ok, 200, "C-08 Cosmos If-Match update")

    r_412 = ctx.http_request(
        "azure-cosmos-nosql",
        "PUT",
        f"/dbs/{db_name}/colls/{coll_name}/docs/{doc_id}",
        headers={**base_h, "If-Match": '"stale-etag"'},
        body=json.dumps({"id": doc_id, "pk": pk, "done": False}),
    )
    ctx.assert_status(r_412, 412, "C-08 Cosmos stale If-Match 412")
    checks.append("cosmos_etag_optimistic_concurrency")
    ctx.evidence.record_firestore(
        database_id=ctx.firestore_database_id(),
        collection=coll_name,
        doc_id=ddb_composite_doc_id(pk, doc_id),
        expected_fields={"id": doc_id, "pk": pk, "done": True},
        bridge="azure-cosmos-nosql",
    )

    # Azure Table API $filter
    tbl = "vectable"
    r_tp = ctx.http_request(
        "azure-cosmos-nosql",
        "POST",
        f"/{tbl}",
        headers={
            **auth,
            "x-ms-version": "2019-02-02",
            "x-ms-date": rfc1123_now(),
            "Accept": "application/json;odata=minimalmetadata",
            "Content-Type": "application/json",
        },
        body=json.dumps({"PartitionKey": pk, "RowKey": "r1", "Val": "ok"}),
    )
    ctx.assert_status(r_tp, 201, "C-08 Azure Table POST")
    r_tg = ctx.http_request(
        "azure-cosmos-nosql",
        "GET",
        f"/{tbl}()?$filter=PartitionKey%20eq%20'{pk}'",
        headers={
            **auth,
            "x-ms-version": "2019-02-02",
            "x-ms-date": rfc1123_now(),
            "Accept": "application/json;odata=minimalmetadata",
        },
    )
    ctx.assert_status(r_tg, 200, "C-08 Azure Table GET $filter")
    checks.append("azure_table_odata_filter")
    return {"cosmos_doc": doc_id}


def run(ctx: AdapterContext) -> AdapterResult:
    return run_adapter("C-08", _execute, ctx)
