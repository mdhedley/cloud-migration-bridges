"""4-layer audit attribution, sanitization, keyHash, and bridge.audit.v1 records."""

from __future__ import annotations

import hashlib
import hmac
import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any

from ._whitespace import trim_go_space
from .schema_mode import META_HEADER_AUDIT_ACTOR
from .trace import normalize_trace_id

DEFAULT_MAX_REQUEST_REASON_LEN = 256
HARD_MAX_REQUEST_REASON_LEN = 512
MAX_GCS_CUSTOM_AUDIT_VALUE_LEN = 256
MAX_SPANNER_REQUEST_TAG_LEN = 256
MAX_PUBSUB_AUDIT_ATTR_LEN = 256

HEADER_REQUEST_REASON = "X-Goog-Request-Reason"
METADATA_REQUEST_REASON = "x-goog-request-reason"

HEADER_GCS_AUDIT_ACTOR = "x-goog-custom-audit-actor"
HEADER_GCS_AUDIT_OID = "x-goog-custom-audit-oid"
HEADER_GCS_AUDIT_SRC_OP = "x-goog-custom-audit-src-op"
HEADER_GCS_AUDIT_TENANT = "x-goog-custom-audit-tenant"

ATTR_CE_ACTOR_SUBJECT = "ce-actorsubject"
ATTR_BRIDGE_AUDIT_ACTOR = META_HEADER_AUDIT_ACTOR

AUDIT_SCHEMA_VERSION_V1 = "bridge.audit.v1"


class AuthMode(StrEnum):
    FEDERATED_PRINCIPAL = "FEDERATED_PRINCIPAL"
    VERIFIED_HMAC_MAPPING = "VERIFIED_HMAC_MAPPING"
    WORKLOAD_PASSTHROUGH = "WORKLOAD_PASSTHROUGH"


class AuditProfile(StrEnum):
    MUTATIONS_AND_DENIALS = "mutations_and_denials"
    COMPLIANCE_STRICT = "compliance_strict"
    MINIMAL = "minimal"


class AuditDecision(StrEnum):
    ALLOW = "ALLOW"
    DENY = "DENY"


class OperationCategory(StrEnum):
    DATA_READ = "DATA_READ"
    DATA_WRITE = "DATA_WRITE"
    ADMIN_READ = "ADMIN_READ"
    ADMIN_WRITE = "ADMIN_WRITE"
    AUTH = "AUTH"
    DENY = "DENY"


class GCPIdentityType(StrEnum):
    WORKFORCE_FEDERATION = "WORKFORCE_FEDERATION"
    WORKLOAD_FEDERATION = "WORKLOAD_FEDERATION"
    SA_IMPERSONATION = "SA_IMPERSONATION"
    WORKLOAD_ADC = "WORKLOAD_ADC"
    NONE = "NONE"


def parse_audit_profile(raw: str | AuditProfile | None) -> AuditProfile:
    if isinstance(raw, AuditProfile):
        return raw
    if raw is None or trim_go_space(raw) == "":
        return AuditProfile.MUTATIONS_AND_DENIALS
    trimmed = trim_go_space(raw).lower()
    for member in AuditProfile:
        if member.value == trimmed:
            return member
    raise ValueError(f"invalid AUDIT_PROFILE {raw!r}")


@dataclass(frozen=True, slots=True)
class AuditActor:
    """Immutable per-request caller identity.

    oidc_token is strictly secret and is excluded from repr, str, dict, JSON,
    and all synthesized GCP audit headers.
    """

    actor: str = ""
    oid: str = ""
    reason: str = ""
    oidc_token: str = field(default="", repr=False)
    tenant: str = ""
    src_op: str = ""
    trace_id: str = ""
    auth_mode: AuthMode = AuthMode.FEDERATED_PRINCIPAL
    actor_verified: bool = False
    cloud: str = ""
    arn: str = ""
    access_key_id: str = ""

    def __repr__(self) -> str:
        token_display = "[REDACTED]" if self.oidc_token else ""
        return (
            f"AuditActor(actor={self.actor!r}, oid={self.oid!r}, "
            f"reason={self.reason!r}, oidc_token={token_display!r}, "
            f"tenant={self.tenant!r}, src_op={self.src_op!r}, "
            f"trace_id={self.trace_id!r}, auth_mode={self.auth_mode.value!r}, "
            f"actor_verified={self.actor_verified!r}, cloud={self.cloud!r}, "
            f"arn={self.arn!r}, access_key_id={self.access_key_id!r})"
        )

    def __str__(self) -> str:
        return self.__repr__()

    def to_dict(self) -> dict[str, Any]:
        """Serialize non-secret actor metadata (never includes oidc_token)."""
        out: dict[str, Any] = {
            "authMode": self.auth_mode.value,
            "actorVerified": self.actor_verified,
        }
        if self.actor:
            out["actor"] = self.actor
        if self.oid:
            out["oid"] = self.oid
        if self.reason:
            out["reason"] = self.reason
        if self.tenant:
            out["tenant"] = self.tenant
        if self.src_op:
            out["srcOp"] = self.src_op
        if self.trace_id:
            out["traceId"] = self.trace_id
        if self.cloud:
            out["cloud"] = self.cloud
        if self.arn:
            out["arn"] = self.arn
        if self.access_key_id:
            out["accessKeyId"] = self.access_key_id
        return out


def sanitize_header_value(s: str, max_len: int = 0) -> str:
    """Keep printable ASCII [0x20..0x7E], strip spaces at ends, bound to max_len."""
    if not s:
        return ""
    out = "".join(ch for ch in s if 0x20 <= ord(ch) <= 0x7E).strip(" ")
    if max_len > 0 and len(out) > max_len:
        out = out[:max_len].rstrip(" ")
    return out


def sanitize_kv_value(s: str, max_len: int = 0) -> str:
    """Sanitize structured k=v value: drop <0x20 or >=0x7F, map ';', '=', ' ' -> '_'."""
    if not s:
        return ""
    chars: list[str] = []
    for ch in s:
        code = ord(ch)
        if code < 0x20 or code >= 0x7F:
            continue
        if ch in (";", "=", " "):
            chars.append("_")
        else:
            chars.append(ch)
    out = "".join(chars)
    if max_len > 0 and len(out) > max_len:
        out = out[:max_len]
    return out


def _clamp_request_reason_max(max_len: int) -> int:
    if max_len <= 0:
        return DEFAULT_MAX_REQUEST_REASON_LEN
    if max_len > HARD_MAX_REQUEST_REASON_LEN:
        return HARD_MAX_REQUEST_REASON_LEN
    return max_len


def _join_non_empty(sep: str, *parts: str) -> str:
    return sep.join(p for p in parts if p)


def format_workforce_principal(workforce_pool_id: str, subject: str) -> str:
    pool = trim_go_space(workforce_pool_id).strip("/")
    sub = sanitize_header_value(subject, 256)
    if not pool or not sub:
        return ""
    if pool.startswith("principal://"):
        if "/subject/" in pool:
            return pool
        return f"{pool}/subject/{sub}"
    host, sep, _ = pool.partition("/")
    if sep and host == "iam.googleapis.com":
        return f"principal://{pool}/subject/{sub}"
    if "workforcePools/" in pool:
        return f"principal://iam.googleapis.com/{pool}/subject/{sub}"
    return (
        f"principal://iam.googleapis.com/locations/global/"
        f"workforcePools/{pool}/subject/{sub}"
    )


def format_workload_principal(workload_pool_id: str, subject: str) -> str:
    pool = trim_go_space(workload_pool_id).strip("/")
    sub = sanitize_header_value(subject, 256)
    if not pool or not sub:
        return ""
    if pool.startswith("principal://"):
        if "/subject/" in pool:
            return pool
        return f"{pool}/subject/{sub}"
    host, sep, _ = pool.partition("/")
    if sep and host == "iam.googleapis.com":
        return f"principal://{pool}/subject/{sub}"
    return f"principal://iam.googleapis.com/{pool}/subject/{sub}"


def format_request_reason(
    actor: str,
    src_op: str,
    trace_id: str,
    max_len: int = DEFAULT_MAX_REQUEST_REASON_LEN,
) -> str:
    """Format X-Goog-Request-Reason preserving trace= > src= > actor=."""
    limit = _clamp_request_reason_max(max_len)
    clean_actor = sanitize_kv_value(actor, 0)
    clean_src = sanitize_kv_value(src_op, 0)
    clean_trace = sanitize_kv_value(trace_id, 0)

    trace_part = f"trace={clean_trace}" if clean_trace else ""
    src_part = f"src={clean_src}" if clean_src else ""
    actor_part = f"actor={clean_actor}" if clean_actor else ""

    full = _join_non_empty(";", actor_part, src_part, trace_part)
    if len(full) <= limit:
        return full

    if len(trace_part) > limit:
        return trace_part[:limit]

    tail = trace_part
    if src_part:
        candidate = _join_non_empty(";", src_part, trace_part)
        if len(candidate) <= limit:
            tail = candidate
        else:
            sep_len = 1 if trace_part else 0
            avail_src = limit - len(trace_part) - sep_len
            if avail_src > len("src="):
                tail = _join_non_empty(";", src_part[:avail_src], trace_part)

    if not actor_part:
        return tail

    sep_len = 1 if tail else 0
    avail_actor = limit - len(tail) - sep_len
    if avail_actor <= len("actor="):
        return tail
    return _join_non_empty(";", actor_part[:avail_actor], tail)


def gcs_custom_audit_headers(
    actor: str = "",
    oid: str = "",
    src_op: str = "",
    tenant: str = "",
) -> dict[str, str]:
    """Return strictly <= 4 ASCII-sanitized GCS custom audit headers."""
    out: dict[str, str] = {}
    if v := sanitize_header_value(actor, MAX_GCS_CUSTOM_AUDIT_VALUE_LEN):
        out[HEADER_GCS_AUDIT_ACTOR] = v
    if v := sanitize_header_value(oid, MAX_GCS_CUSTOM_AUDIT_VALUE_LEN):
        out[HEADER_GCS_AUDIT_OID] = v
    if v := sanitize_header_value(src_op, MAX_GCS_CUSTOM_AUDIT_VALUE_LEN):
        out[HEADER_GCS_AUDIT_SRC_OP] = v
    if v := sanitize_header_value(tenant, MAX_GCS_CUSTOM_AUDIT_VALUE_LEN):
        out[HEADER_GCS_AUDIT_TENANT] = v
    return out


def format_spanner_request_tag(
    actor: str = "",
    operation: str = "",
    trace_id: str = "",
    table: str = "",
    collection: str = "",
    max_len: int = MAX_SPANNER_REQUEST_TAG_LEN,
) -> str:
    """Format Cloud Spanner RequestTag right-truncated at max_len (default 256)."""
    limit = MAX_SPANNER_REQUEST_TAG_LEN if max_len <= 0 else max_len
    parts: list[str] = []
    if v := sanitize_kv_value(actor, 0):
        parts.append(f"actor={v}")
    if v := sanitize_kv_value(operation, 0):
        parts.append(f"op={v}")
    if v := sanitize_kv_value(trace_id, 0):
        parts.append(f"trace={v}")
    if v := sanitize_kv_value(table, 0):
        parts.append(f"table={v}")
    if v := sanitize_kv_value(collection, 0):
        parts.append(f"coll={v}")
    tag = ";".join(parts)
    if len(tag) > limit:
        tag = tag[:limit]
    return tag


def pubsub_audit_attributes(actor: str) -> dict[str, str]:
    clean = sanitize_header_value(actor, MAX_PUBSUB_AUDIT_ATTR_LEN)
    if not clean:
        return {}
    return {
        ATTR_CE_ACTOR_SUBJECT: clean,
        ATTR_BRIDGE_AUDIT_ACTOR: clean,
    }


def inject_pubsub_audit_attributes(
    attrs: Mapping[str, str] | None,
    actor: str,
) -> dict[str, str]:
    out = dict(attrs) if attrs else {}
    out.update(pubsub_audit_attributes(actor))
    return out


def extract_pubsub_actor_subject(attrs: Mapping[str, str] | None) -> str:
    if not attrs:
        return ""
    ce = trim_go_space(attrs.get(ATTR_CE_ACTOR_SUBJECT, ""))
    if ce:
        return ce
    return trim_go_space(attrs.get(ATTR_BRIDGE_AUDIT_ACTOR, ""))


def compute_key_hash(raw_key: str, salt: bytes | str) -> str:
    """Compute salted HMAC-SHA256 'sha256:<64-lower-hex>'.

    Returns '' when raw_key is empty; raises ValueError when raw_key is non-empty
    and salt is empty (fail-closed).
    """
    if raw_key == "":
        return ""
    salt_bytes = salt.encode("utf-8") if isinstance(salt, str) else bytes(salt)
    if len(salt_bytes) == 0:
        raise ValueError("keyHash salt must be non-empty")
    digest = hmac.new(salt_bytes, raw_key.encode("utf-8"), hashlib.sha256).hexdigest()
    return f"sha256:{digest}"


def should_emit_audit_record(
    profile: AuditProfile | str,
    decision: AuditDecision | str,
    category: OperationCategory | str = "",
    *,
    force_emit: bool = False,
    data_read_sample_rate: float = 0.0,
    rand_float: Callable[[], float] | None = None,
) -> bool:
    """Evaluate AUDIT_PROFILE emission policy. DENY ALWAYS returns True."""
    prof = parse_audit_profile(profile)
    dec = AuditDecision(decision) if isinstance(decision, str) else decision
    if dec == AuditDecision.DENY:
        return True
    if force_emit:
        return True
    if prof == AuditProfile.COMPLIANCE_STRICT:
        return True
    cat_val = category.value if isinstance(category, OperationCategory) else category
    if prof == AuditProfile.MINIMAL:
        return cat_val in (
            OperationCategory.ADMIN_READ.value,
            OperationCategory.ADMIN_WRITE.value,
        )
    if cat_val == OperationCategory.DATA_READ.value:
        if data_read_sample_rate <= 0.0:
            return False
        if data_read_sample_rate >= 1.0:
            return True
        if rand_float is None:
            return False
        return rand_float() < data_read_sample_rate
    return True


@dataclass(frozen=True, slots=True)
class DelegationHop:
    principal_subject: str = ""
    service_account_email: str = ""

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        if self.principal_subject:
            out["principalSubject"] = self.principal_subject
        if self.service_account_email:
            out["serviceAccountEmail"] = self.service_account_email
        return out


@dataclass(frozen=True, slots=True)
class SourcePrincipal:
    cloud: str = ""
    arn: str = ""
    access_key_id: str = ""
    oid: str = ""
    federated_subject: str = ""
    tenant_id: str = ""

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        if self.cloud:
            out["cloud"] = self.cloud
        if self.arn:
            out["arn"] = self.arn
        if self.access_key_id:
            out["accessKeyId"] = self.access_key_id
        if self.oid:
            out["oid"] = self.oid
        if self.federated_subject:
            out["federatedSubject"] = self.federated_subject
        if self.tenant_id:
            out["tenantId"] = self.tenant_id
        return out


@dataclass(frozen=True, slots=True)
class GCPIdentity:
    type: GCPIdentityType = GCPIdentityType.NONE
    principal: str = ""
    delegation_info: tuple[DelegationHop, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"type": self.type.value}
        if self.principal:
            out["principal"] = self.principal
        if self.delegation_info:
            out["delegationInfo"] = [hop.to_dict() for hop in self.delegation_info]
        return out


@dataclass(frozen=True, slots=True)
class SourceOperation:
    service: str
    action: str
    resource: str = ""
    key_hash: str = ""
    raw_key: str = ""

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "service": self.service,
            "action": self.action,
        }
        if self.resource:
            out["resource"] = self.resource
        if self.key_hash:
            out["keyHash"] = self.key_hash
        if self.raw_key:
            out["rawKey"] = self.raw_key
        return out


@dataclass(frozen=True, slots=True)
class GCPTarget:
    service: str = ""
    resource: str = ""

    @property
    def is_empty(self) -> bool:
        return not self.service and not self.resource

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        if self.service:
            out["service"] = self.service
        if self.resource:
            out["resource"] = self.resource
        return out


@dataclass(frozen=True, slots=True)
class AuditRecord:
    """Canonical Layer 4 bridge.audit.v1 structured audit record."""

    source_principal: SourcePrincipal
    gcp_identity: GCPIdentity
    source_operation: SourceOperation
    schema_version: str = AUDIT_SCHEMA_VERSION_V1
    timestamp: str = ""
    severity: str = ""
    decision: AuditDecision = AuditDecision.ALLOW
    category: OperationCategory | None = None
    auth_mode: AuthMode = AuthMode.FEDERATED_PRINCIPAL
    actor_verified: bool = False
    gcp_target: GCPTarget | None = None
    trace_id: str = ""
    reason: str = ""
    error_code: str = ""
    cache_hit: bool = False

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "schemaVersion": self.schema_version,
            "timestamp": self.timestamp,
            "severity": self.severity,
            "decision": self.decision.value,
        }
        if self.category is not None:
            out["category"] = self.category.value
        out["authMode"] = self.auth_mode.value
        out["actorVerified"] = self.actor_verified
        out["sourcePrincipal"] = self.source_principal.to_dict()
        out["gcpIdentity"] = self.gcp_identity.to_dict()
        out["sourceOperation"] = self.source_operation.to_dict()
        if self.gcp_target is not None and not self.gcp_target.is_empty:
            out["gcpTarget"] = self.gcp_target.to_dict()
        if self.trace_id:
            out["traceId"] = self.trace_id
        if self.reason:
            out["reason"] = self.reason
        if self.error_code:
            out["errorCode"] = self.error_code
        if self.cache_hit:
            out["cacheHit"] = True
        return out

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), separators=(",", ":"), ensure_ascii=False)


def build_audit_record(
    *,
    source_operation: SourceOperation,
    source_principal: SourcePrincipal | None = None,
    gcp_identity: GCPIdentity | None = None,
    decision: AuditDecision = AuditDecision.ALLOW,
    category: OperationCategory | None = None,
    auth_mode: AuthMode = AuthMode.FEDERATED_PRINCIPAL,
    actor_verified: bool = False,
    gcp_target: GCPTarget | None = None,
    trace_id: str = "",
    reason: str = "",
    error_code: str = "",
    cache_hit: bool = False,
    severity: str = "",
    timestamp: str = "",
    salt: bytes | str = b"",
    log_raw_keys: bool = False,
) -> AuditRecord:
    """Normalize a bridge.audit.v1 record with keyHash and rawKey redaction."""
    final_ts = timestamp or datetime.now(UTC).isoformat().replace("+00:00", "Z")
    final_category = category
    if decision == AuditDecision.DENY:
        final_severity = "WARNING"
        if final_category is None:
            final_category = OperationCategory.DENY
    else:
        final_severity = severity or "NOTICE"

    op = source_operation
    if op.raw_key:
        key_hash = op.key_hash or compute_key_hash(op.raw_key, salt)
        raw_key = op.raw_key if log_raw_keys else ""
        op = SourceOperation(
            service=op.service,
            action=op.action,
            resource=op.resource,
            key_hash=key_hash,
            raw_key=raw_key,
        )

    final_target = None if (gcp_target is None or gcp_target.is_empty) else gcp_target
    return AuditRecord(
        schema_version=AUDIT_SCHEMA_VERSION_V1,
        timestamp=final_ts,
        severity=final_severity,
        decision=decision,
        category=final_category,
        auth_mode=auth_mode,
        actor_verified=actor_verified,
        source_principal=source_principal or SourcePrincipal(),
        gcp_identity=gcp_identity or GCPIdentity(),
        source_operation=op,
        gcp_target=final_target,
        trace_id=trace_id,
        reason=reason,
        error_code=error_code,
        cache_hit=cache_hit,
    )


@dataclass(frozen=True, slots=True)
class AuditHeaders:
    """Synthesized Layers 2–3 GCP audit metadata (never contains oidc_token)."""

    request_reason: str
    gcs_headers: dict[str, str]
    spanner_request_tag: str
    pubsub_attributes: dict[str, str]
    trace_id: str

    def to_http_headers(self, *, include_gcs: bool = False) -> dict[str, str]:
        out: dict[str, str] = {}
        if self.request_reason:
            out[HEADER_REQUEST_REASON] = self.request_reason
        if include_gcs:
            out.update(self.gcs_headers)
        return out

    def to_grpc_metadata(self, *, include_gcs: bool = False) -> dict[str, str]:
        out: dict[str, str] = {}
        if self.request_reason:
            out[METADATA_REQUEST_REASON] = self.request_reason
        if include_gcs:
            out.update(self.gcs_headers)
        return out


def build_audit_headers(
    *,
    actor: AuditActor | None = None,
    src_op: str = "",
    gcs_src_op: str = "",
    trace_id: str = "",
    table: str = "",
    collection: str = "",
    max_reason_len: int = DEFAULT_MAX_REQUEST_REASON_LEN,
) -> AuditHeaders:
    eff = actor or AuditActor()
    resolved_src_op = src_op or eff.src_op
    resolved_gcs_op = gcs_src_op or resolved_src_op
    raw_trace = trace_id or eff.trace_id
    resolved_trace = normalize_trace_id(raw_trace) or sanitize_kv_value(raw_trace, 64)

    return AuditHeaders(
        request_reason=format_request_reason(
            eff.actor, resolved_src_op, resolved_trace, max_len=max_reason_len
        ),
        gcs_headers=gcs_custom_audit_headers(
            actor=eff.actor,
            oid=eff.oid,
            src_op=resolved_gcs_op,
            tenant=eff.tenant,
        ),
        spanner_request_tag=format_spanner_request_tag(
            actor=eff.actor,
            operation=resolved_src_op,
            trace_id=resolved_trace,
            table=table,
            collection=collection,
        ),
        pubsub_attributes=pubsub_audit_attributes(eff.actor),
        trace_id=resolved_trace,
    )
