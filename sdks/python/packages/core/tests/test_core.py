"""Comprehensive test suite for cloud_migration_bridges.core."""

from __future__ import annotations

import asyncio
import importlib.metadata
import json
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest

from cloud_migration_bridges.core import (
    AuditActor,
    AuditDecision,
    AuditProfile,
    AuthMode,
    BridgeClient,
    GCPIdentity,
    GCPIdentityType,
    GCPTarget,
    OperationCategory,
    SchemaMode,
    SourceOperation,
    SourcePrincipal,
    TraceContext,
    build_audit_headers,
    build_audit_record,
    compute_key_hash,
    current_audit_actor,
    extract_pubsub_actor_subject,
    extract_trace_context,
    format_azure_diagnostic_id,
    format_azure_legacy_request_id,
    format_bridge_header,
    format_cloud_trace_context,
    format_request_reason,
    format_spanner_request_tag,
    format_w3c_traceparent,
    format_workforce_principal,
    format_workload_principal,
    format_xray_trace_id,
    gcs_custom_audit_headers,
    inject_pubsub_audit_attributes,
    is_bridge_metadata_key,
    normalize_trace_id,
    parse_audit_profile,
    parse_azure_diagnostic_id,
    parse_cloud_trace_context,
    parse_schema_mode,
    parse_w3c_traceparent,
    parse_xray_trace_id,
    pubsub_audit_attributes,
    sanitize_header_value,
    sanitize_kv_value,
    schema_mode_from_env,
    should_emit_audit_record,
    strip_bridge_metadata,
)
from cloud_migration_bridges.core._whitespace import trim_go_space


def _load_golden() -> dict[str, Any]:
    env_path = os.environ.get("STAGE2_CORE_GOLDEN_PATH")
    if env_path:
        path = Path(env_path)
        assert path.is_file(), f"STAGE2_CORE_GOLDEN_PATH does not exist: {path}"
        return json.loads(path.read_text(encoding="utf-8"))

    cur = Path(__file__).resolve().parent
    searched: list[str] = []
    for _ in range(10):
        candidate = cur / "conformance" / "vectors" / "stage2-core.golden.json"
        searched.append(str(candidate))
        if candidate.is_file():
            return json.loads(candidate.read_text(encoding="utf-8"))
        if cur.parent == cur:
            break
        cur = cur.parent
    raise FileNotFoundError(f"stage2-core.golden.json not found; searched: {searched}")


GOLDEN = _load_golden()


def test_golden_schema_mode() -> None:
    assert GOLDEN["schemaVersion"] == "stage2-core.vectors.v1"

    for tc in GOLDEN["schemaMode"]["parse"]:
        if tc["expectError"]:
            with pytest.raises(ValueError):
                parse_schema_mode(tc["input"])
        else:
            assert parse_schema_mode(tc["input"]).value == tc["expected"], tc["name"]

    for tc in GOLDEN["schemaMode"]["envPrecedence"]:
        if tc["expectError"]:
            with pytest.raises(ValueError):
                schema_mode_from_env(tc["env"])
        else:
            assert schema_mode_from_env(tc["env"]).value == tc["expected"], tc["name"]

    for tc in GOLDEN["schemaMode"]["metadataKeys"]:
        assert is_bridge_metadata_key(tc["key"]) is tc["isBridgeMetadata"], tc["key"]

    for tc in GOLDEN["schemaMode"]["formatBridgeHeader"]:
        assert format_bridge_header(tc["input"]) == tc["expected"]

    original = {
        "_bridge_meta": "1",
        "_bridge_types": "2",
        "X-Bridge-Actor-Token": "secret",
        "pk": "ORD#1",
    }
    stripped = strip_bridge_metadata(original)
    assert stripped == {"pk": "ORD#1"}
    assert len(original) == 4


def test_golden_sanitization() -> None:
    for tc in GOLDEN["sanitization"]["headerValue"]:
        assert sanitize_header_value(tc["input"], tc["maxLen"]) == tc["expected"], tc["name"]

    for tc in GOLDEN["sanitization"]["kvValue"]:
        assert sanitize_kv_value(tc["input"], tc["maxLen"]) == tc["expected"], tc["name"]


def test_golden_request_reason() -> None:
    for tc in GOLDEN["requestReason"]:
        got = format_request_reason(tc["actor"], tc["srcOp"], tc["traceId"], max_len=tc["maxLen"])
        assert got == tc["expected"], tc["name"]


def test_golden_gcs_custom_audit_headers() -> None:
    for tc in GOLDEN["gcsCustomAuditHeaders"]:
        inp = tc["input"]
        got = gcs_custom_audit_headers(
            actor=inp["actor"],
            oid=inp["oid"],
            src_op=inp["srcOp"],
            tenant=inp["tenant"],
        )
        assert len(got) <= 4
        assert got == tc["expected"], tc["name"]


def test_golden_spanner_request_tag() -> None:
    for tc in GOLDEN["spannerRequestTag"]:
        inp = tc["input"]
        got = format_spanner_request_tag(
            actor=inp["actor"],
            operation=inp["operation"],
            trace_id=inp["traceId"],
            table=inp["table"],
            collection=inp["collection"],
            max_len=tc["maxLen"],
        )
        assert got == tc["expected"], tc["name"]


def test_golden_pubsub_audit_attributes() -> None:
    for tc in GOLDEN["pubsubAuditAttributes"]["build"]:
        assert pubsub_audit_attributes(tc["actor"]) == tc["expected"], tc["name"]

    for tc in GOLDEN["pubsubAuditAttributes"]["extract"]:
        assert extract_pubsub_actor_subject(tc["attributes"]) == tc["expected"], tc["name"]

    base = {"existing": "v1"}
    injected = inject_pubsub_audit_attributes(base, "alice@corp.com")
    assert base == {"existing": "v1"}
    assert injected == {
        "existing": "v1",
        "ce-actorsubject": "alice@corp.com",
        "x-bridge-audit-actor": "alice@corp.com",
    }


def test_golden_principals() -> None:
    for tc in GOLDEN["principals"]["workforce"]:
        assert format_workforce_principal(tc["poolId"], tc["subject"]) == tc["expected"], tc["name"]

    for tc in GOLDEN["principals"]["workload"]:
        assert format_workload_principal(tc["poolId"], tc["subject"]) == tc["expected"], tc["name"]


def test_golden_trace_normalization() -> None:
    for tc in GOLDEN["traceNormalization"]["roundTrip"]:
        expected = TraceContext(tc["traceId"], tc["spanId"], tc["flags"])

        w3c = parse_w3c_traceparent(tc["w3cTraceparent"])
        assert w3c == expected, tc["name"]
        assert format_w3c_traceparent(w3c) == tc["w3cTraceparent"]
        assert format_xray_trace_id(w3c) == tc["awsXRay"]
        assert format_azure_diagnostic_id(w3c) == tc["azureDiagnosticId"]
        assert format_azure_legacy_request_id(w3c) == tc["azureLegacyRequestId"]
        assert format_cloud_trace_context(w3c) == tc["gcpCloudTraceContext"]

        assert parse_xray_trace_id(tc["awsXRay"]) == expected
        assert parse_azure_diagnostic_id(tc["azureDiagnosticId"]) == expected
        assert parse_azure_diagnostic_id(tc["azureLegacyRequestId"]) == TraceContext(
            tc["traceId"], tc["spanId"], 1
        )
        assert parse_cloud_trace_context(tc["gcpCloudTraceContext"]) == expected

    parsers = {
        "w3c": parse_w3c_traceparent,
        "xray": parse_xray_trace_id,
        "azure": parse_azure_diagnostic_id,
        "gcp": parse_cloud_trace_context,
    }

    for tc in GOLDEN["traceNormalization"]["parseEdgeCases"]:
        got = parsers[tc["format"]](tc["input"])
        exp = tc["expected"]
        assert got == TraceContext(exp["traceId"], exp["spanId"], exp["flags"]), tc["name"]

    for tc in GOLDEN["traceNormalization"]["invalid"]:
        with pytest.raises(ValueError):
            parsers[tc["format"]](tc["input"])

    for tc in GOLDEN["traceNormalization"]["extractPrecedence"]:
        got = extract_trace_context(tc["headers"])
        assert got is not None and got.trace_id == tc["expectedTraceId"], tc["name"]


def test_golden_key_hash_and_empty_salt_fail_closed() -> None:
    for tc in GOLDEN["keyHash"]:
        assert compute_key_hash(tc["rawKey"], tc["salt"]) == tc["expected"], tc["name"]

    with pytest.raises(ValueError):
        compute_key_hash("ssn:123-45-6789", b"")
    with pytest.raises(ValueError):
        compute_key_hash("ssn:123-45-6789", "")


def test_golden_audit_profile_matrix() -> None:
    for tc in GOLDEN["auditProfileMatrix"]:
        profile = parse_audit_profile(tc["profile"])
        got = should_emit_audit_record(
            profile,
            AuditDecision(tc["decision"]),
            OperationCategory(tc["category"]),
            force_emit=tc["forceEmit"],
            data_read_sample_rate=tc["dataReadSampleRate"],
        )
        assert got is tc["expectedEmit"], tc


def test_golden_audit_record_v1() -> None:
    v1 = GOLDEN["auditRecordV1"]
    allow_rec = build_audit_record(
        decision=AuditDecision.ALLOW,
        category=OperationCategory.DATA_WRITE,
        auth_mode=AuthMode.FEDERATED_PRINCIPAL,
        actor_verified=True,
        source_principal=SourcePrincipal(
            cloud="aws",
            arn="arn:aws:sts::123456789012:assumed-role/ClinicalReader/dr.smith@hospital.org",
            federated_subject="dr.smith@hospital.org",
            tenant_id="clinic-west",
        ),
        gcp_identity=GCPIdentity(
            type=GCPIdentityType.WORKFORCE_FEDERATION,
            principal="principal://iam.googleapis.com/locations/global/workforcePools/entra-prod/subject/dr.smith@hospital.org",
        ),
        source_operation=SourceOperation(
            service="dynamodb",
            action="PutItem",
            resource="PatientCharts",
            raw_key=v1["allowInputRawKey"],
        ),
        gcp_target=GCPTarget(
            service="spanner.googleapis.com",
            resource="projects/my-gcp-prod/instances/hipaa/databases/ehr/tables/PatientCharts",
        ),
        trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
        timestamp=v1["timestamp"],
        salt=v1["salt"],
        log_raw_keys=False,
    )
    allow_json = allow_rec.to_json()
    assert v1["allowInputRawKey"] not in allow_json
    assert json.loads(allow_json) == v1["allowRedactedExpected"]

    deny_rec = build_audit_record(
        decision=AuditDecision.DENY,
        auth_mode=AuthMode.FEDERATED_PRINCIPAL,
        actor_verified=False,
        source_principal=SourcePrincipal(cloud="aws"),
        source_operation=SourceOperation(
            service="dynamodb",
            action="CreateTable",
            resource="orders",
        ),
        reason="control-plane writes managed by Terraform",
        error_code="AccessDenied",
        timestamp=v1["timestamp"],
        salt=v1["salt"],
    )
    assert json.loads(deny_rec.to_json()) == v1["denyExpected"]


class _FakeNativeClient:
    def __init__(self, name: str) -> None:
        self.name = name


def test_bridge_client_escape_hatch_schema_mode_and_nesting() -> None:
    native = _FakeNativeClient("firestore-1")
    client = BridgeClient(native)
    assert client.native is native
    assert client.schema_mode == SchemaMode.BILINGUAL_NATIVE

    strict = BridgeClient(native, schema_mode="strict_envelope")
    assert strict.schema_mode == SchemaMode.STRICT_ENVELOPE

    with pytest.raises(ValueError):
        BridgeClient(native, schema_mode="INVALID")

    assert current_audit_actor() is None
    assert client.effective_audit_actor() is None

    with client.with_audit_actor("outer@corp.com", tenant="t-outer") as scoped_outer:
        assert scoped_outer is client
        assert client.effective_audit_actor() == AuditActor(actor="outer@corp.com", tenant="t-outer")
        with client.with_audit_actor("inner@corp.com", tenant="t-inner"):
            assert client.effective_audit_actor() == AuditActor(
                actor="inner@corp.com", tenant="t-inner"
            )
            with client.with_audit_actor("deep@corp.com"):
                assert client.effective_audit_actor() == AuditActor(actor="deep@corp.com")
            assert client.effective_audit_actor() == AuditActor(
                actor="inner@corp.com", tenant="t-inner"
            )
        assert client.effective_audit_actor() == AuditActor(actor="outer@corp.com", tenant="t-outer")
    assert current_audit_actor() is None


def test_scope_exception_unwinding_and_idempotent_exit() -> None:
    client = BridgeClient(_FakeNativeClient("spanner-1"))

    with client.with_audit_actor("outer@corp.com"):
        with pytest.raises(RuntimeError, match="boom"):
            with client.with_audit_actor("inner@corp.com"):
                assert current_audit_actor() == AuditActor(actor="inner@corp.com")
                raise RuntimeError("boom")
        assert current_audit_actor() == AuditActor(actor="outer@corp.com")
    assert current_audit_actor() is None

    # Idempotent double/triple __exit__
    scope = client.with_audit_actor("idempotent@corp.com")
    scope.__enter__()
    assert current_audit_actor() == AuditActor(actor="idempotent@corp.com")
    scope.__exit__(None, None, None)
    assert current_audit_actor() is None
    scope.__exit__(None, None, None)
    scope.__exit__(None, None, None)
    assert current_audit_actor() is None


def test_bound_vs_ambient_precedence() -> None:
    native = _FakeNativeClient("gcs-1")
    base = BridgeClient(native)
    bound = base.for_audit_actor("bound@corp.com", tenant="clinic-a")
    assert bound.native is native
    assert base.bound_audit_actor is None
    assert bound.effective_audit_actor() == AuditActor(actor="bound@corp.com", tenant="clinic-a")

    with bound.with_audit_actor("ambient@corp.com"):
        assert bound.effective_audit_actor() == AuditActor(actor="ambient@corp.com")
    assert bound.effective_audit_actor() == AuditActor(actor="bound@corp.com", tenant="clinic-a")


def test_async_and_thread_isolation() -> None:
    client = BridgeClient(_FakeNativeClient("pubsub-1"))

    async def worker(idx: int) -> None:
        actor_name = f"async-{idx}@corp.com"
        async with client.with_audit_actor(actor_name, oidc_token=f"secret-{idx}"):
            await asyncio.sleep(0)
            eff = client.effective_audit_actor()
            assert eff is not None and eff.actor == actor_name
            await asyncio.sleep(0)
            hdrs = client.build_audit_headers(src_op="sqs.SendMessage")
            assert hdrs.request_reason == f"actor={actor_name};src=sqs.SendMessage"

    async def failing_worker() -> None:
        async with client.with_audit_actor("outer-async@corp.com"):
            with pytest.raises(ValueError, match="async-boom"):
                async with client.with_audit_actor("inner-async@corp.com"):
                    await asyncio.sleep(0)
                    raise ValueError("async-boom")
            eff = client.effective_audit_actor()
            assert eff is not None and eff.actor == "outer-async@corp.com"

    async def run_all() -> None:
        await asyncio.gather(*(worker(i) for i in range(24)), failing_worker())
        assert current_audit_actor() is None

    asyncio.run(run_all())

    def thread_worker(idx: int) -> str:
        actor_name = f"thread-{idx}@corp.com"
        with client.with_audit_actor(actor_name):
            eff = client.effective_audit_actor()
            assert eff is not None
            return eff.actor

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(thread_worker, range(24)))
    assert results == [f"thread-{i}@corp.com" for i in range(24)]
    assert current_audit_actor() is None


def test_audit_actor_secret_redaction_and_zero_runtime_deps() -> None:
    secret_jwt = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJhbGljZSJ9.SUPER_SECRET_SIG"
    actor = AuditActor(
        actor="alice@corp.com",
        oid="oid-1",
        oidc_token=secret_jwt,
        tenant="clinic-west",
        src_op="dynamodb.PutItem",
        trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
    )

    assert secret_jwt not in repr(actor)
    assert "[REDACTED]" in repr(actor)
    assert secret_jwt not in str(actor)
    assert secret_jwt not in json.dumps(actor.to_dict())

    hdrs = build_audit_headers(actor=actor)
    assert secret_jwt not in hdrs.request_reason
    assert secret_jwt not in hdrs.spanner_request_tag
    assert all(secret_jwt not in v for v in hdrs.to_http_headers(include_gcs=True).values())
    assert all(secret_jwt not in v for v in hdrs.to_grpc_metadata(include_gcs=True).values())
    assert all(secret_jwt not in v for v in hdrs.pubsub_attributes.values())

    # Verify minimal runtime dependencies declared on distribution metadata (wasmtime only)
    requires = importlib.metadata.requires("cloud-migration-bridges-core") or []
    assert requires == ["wasmtime>=51.0.0"]


def test_go_whitespace_parity_and_control_char_fail_closed() -> None:
    expected_go_spaces = {
        0x0009,
        0x000A,
        0x000B,
        0x000C,
        0x000D,
        0x0020,
        0x0085,
        0x00A0,
        0x1680,
        *range(0x2000, 0x200B),
        0x2028,
        0x2029,
        0x202F,
        0x205F,
        0x3000,
    }
    trimmed_codepoints = {
        cp
        for cp in range(0x110000)
        if not (0xD800 <= cp <= 0xDFFF) and trim_go_space(chr(cp)) == ""
    }
    assert trimmed_codepoints == expected_go_spaces

    tid = "deadbeef0123456789abcdef01234567"
    sid = "0000000000000001"
    w3c_valid = f"00-{tid}-{sid}-01"
    xray_valid = f"Root=1-{tid[:8]}-{tid[8:]};Parent={sid};Sampled=1"
    azure_valid = f"|{tid}.{sid}."
    gcp_valid = f"{tid}/1;o=1"
    expected_tc = TraceContext(trace_id=tid, span_id=sid, trace_flags=1)

    for ch in ("\x00", "\x01", "\x1c", "\x1d", "\x1e", "\x1f", "\ufeff"):
        with pytest.raises(ValueError):
            parse_schema_mode(ch)
        with pytest.raises(ValueError):
            parse_schema_mode(f"{ch}STRICT_ENVELOPE{ch}")
        with pytest.raises(ValueError):
            schema_mode_from_env({"SCHEMA_MODE": ch, "DATA_MODE": "STRICT_ENVELOPE"})
        with pytest.raises(ValueError):
            schema_mode_from_env({"SCHEMA_MODE": f"{ch}STRICT_ENVELOPE{ch}"})
        with pytest.raises(ValueError):
            parse_audit_profile(ch)
        with pytest.raises(ValueError):
            parse_audit_profile(f"{ch}minimal{ch}")
        with pytest.raises(ValueError):
            parse_w3c_traceparent(f"{ch}{w3c_valid}{ch}")
        with pytest.raises(ValueError):
            parse_xray_trace_id(f"{ch}{xray_valid}{ch}")
        with pytest.raises(ValueError):
            parse_xray_trace_id(f"Root=1-{tid[:8]}-{tid[8:]};Parent={sid};Sampled={ch}1")
        with pytest.raises(ValueError):
            parse_azure_diagnostic_id(f"{ch}{azure_valid}{ch}")
        with pytest.raises(ValueError):
            parse_cloud_trace_context(f"{ch}{gcp_valid}{ch}")
        with pytest.raises(ValueError):
            parse_cloud_trace_context(f"{tid}{ch}/1;o=1")
        with pytest.raises(ValueError):
            parse_cloud_trace_context(f"{tid}/{ch}1;o=1")

        assert normalize_trace_id(f"{ch}{w3c_valid}{ch}") == ""
        assert normalize_trace_id(f"{ch}{tid}{ch}") == ""
        assert format_bridge_header(f"{ch}x-bridge-foo") == f"x-bridge-{ch}x-bridge-foo"
        assert (
            extract_pubsub_actor_subject(
                {"ce-actorsubject": ch, "x-bridge-audit-actor": "fallback@corp.com"}
            )
            == ch
        )
        assert (
            format_workforce_principal(f"{ch}my-pool{ch}", "alice@corp.com")
            == f"principal://iam.googleapis.com/locations/global/workforcePools/{ch}my-pool{ch}/subject/alice@corp.com"
        )
        assert (
            format_workload_principal(
                f"{ch}projects/123/locations/global/workloadIdentityPools/p{ch}",
                "alice@corp.com",
            )
            == f"principal://iam.googleapis.com/{ch}projects/123/locations/global/workloadIdentityPools/p{ch}/subject/alice@corp.com"
        )

    for sp in ("\t", "\x0b", "\x0c", "\x85", "\xa0", "\u1680", "\u2003", "\u2028", "\u2029", "\u3000"):
        assert parse_schema_mode(sp) == SchemaMode.BILINGUAL_NATIVE
        assert parse_schema_mode(f"{sp}STRICT_ENVELOPE{sp}") == SchemaMode.STRICT_ENVELOPE
        assert (
            schema_mode_from_env({"SCHEMA_MODE": sp, "DATA_MODE": "STRICT_ENVELOPE"})
            == SchemaMode.STRICT_ENVELOPE
        )
        assert parse_audit_profile(sp) == AuditProfile.MUTATIONS_AND_DENIALS
        assert parse_audit_profile(f"{sp}minimal{sp}") == AuditProfile.MINIMAL
        assert parse_w3c_traceparent(f"{sp}{w3c_valid}{sp}") == expected_tc
        assert parse_xray_trace_id(f"{sp}{xray_valid}{sp}") == expected_tc
        assert parse_azure_diagnostic_id(f"{sp}{azure_valid}{sp}") == expected_tc
        assert parse_cloud_trace_context(f"{sp}{gcp_valid}{sp}") == expected_tc
        assert normalize_trace_id(f"{sp}{w3c_valid}{sp}") == tid
        assert normalize_trace_id(f"{sp}{tid}{sp}") == tid
        assert format_bridge_header(f"{sp}X-Bridge-Foo{sp}") == "x-bridge-foo"
        assert (
            extract_pubsub_actor_subject(
                {"ce-actorsubject": sp, "x-bridge-audit-actor": "fallback@corp.com"}
            )
            == "fallback@corp.com"
        )
        assert (
            format_workforce_principal(f"{sp}my-pool{sp}", "alice@corp.com")
            == "principal://iam.googleapis.com/locations/global/workforcePools/my-pool/subject/alice@corp.com"
        )
        assert (
            format_workload_principal(
                f"{sp}projects/123/locations/global/workloadIdentityPools/p{sp}",
                "alice@corp.com",
            )
            == "principal://iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/p/subject/alice@corp.com"
        )

