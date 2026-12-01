"""Bidirectional trace normalization matching Stage 1 bridgecore/telemetry."""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from dataclasses import dataclass

from ._whitespace import trim_go_space

HEADER_W3C_TRACEPARENT = "traceparent"
HEADER_W3C_TRACESTATE = "tracestate"
HEADER_AWS_XRAY_TRACE_ID = "X-Amzn-Trace-Id"
HEADER_AZURE_DIAGNOSTIC_ID = "Diagnostic-Id"
HEADER_AZURE_REQUEST_ID = "Request-Id"
HEADER_GCP_CLOUD_TRACE_CTX = "X-Cloud-Trace-Context"

_ZERO_TRACE_ID = "0" * 32
_ZERO_SPAN_ID = "0" * 16
_MAX_UINT64 = (1 << 64) - 1


def _is_lower_hex(s: str) -> bool:
    return all(("0" <= ch <= "9") or ("a" <= ch <= "f") for ch in s)


def _derive_fallback_span_id(trace_id: str) -> str:
    span_id = trace_id[16:32]
    if span_id == _ZERO_SPAN_ID:
        return "0000000000000001"
    return span_id


@dataclass(frozen=True, slots=True)
class TraceContext:
    """Normalized 128-bit trace ID, 64-bit span ID, and 8-bit W3C trace flags."""

    trace_id: str
    span_id: str
    trace_flags: int = 0

    @property
    def is_valid(self) -> bool:
        return (
            len(self.trace_id) == 32
            and _is_lower_hex(self.trace_id)
            and self.trace_id != _ZERO_TRACE_ID
            and len(self.span_id) == 16
            and _is_lower_hex(self.span_id)
            and self.span_id != _ZERO_SPAN_ID
            and 0 <= self.trace_flags <= 0xFF
        )

    @property
    def is_sampled(self) -> bool:
        return (self.trace_flags & 0x01) != 0


def parse_w3c_traceparent(raw: str) -> TraceContext:
    """Parse W3C traceparent '00-<32 lower hex>-<16 lower hex>-<2 lower hex>'."""
    s = trim_go_space(raw)
    parts = s.split("-")
    if len(parts) != 4:
        raise ValueError("traceparent must have 4 dash-separated segments")
    ver, tid, sid, flags_hex = parts
    if len(ver) != 2 or not _is_lower_hex(ver) or ver == "ff":
        raise ValueError(f"invalid traceparent version {ver!r}")
    if len(tid) != 32 or not _is_lower_hex(tid) or tid == _ZERO_TRACE_ID:
        raise ValueError("invalid traceparent trace-id")
    if len(sid) != 16 or not _is_lower_hex(sid) or sid == _ZERO_SPAN_ID:
        raise ValueError("invalid traceparent parent-id")
    if len(flags_hex) != 2 or not _is_lower_hex(flags_hex):
        raise ValueError("invalid traceparent flags")
    return TraceContext(trace_id=tid, span_id=sid, trace_flags=int(flags_hex, 16))


def format_w3c_traceparent(tc: TraceContext) -> str:
    """Format TraceContext as canonical W3C traceparent."""
    if not tc.is_valid:
        raise ValueError("invalid trace context")
    return f"00-{tc.trace_id}-{tc.span_id}-{tc.trace_flags:02x}"


def parse_xray_trace_id(raw: str) -> TraceContext:
    """Parse AWS X-Ray X-Amzn-Trace-Id header."""
    s = trim_go_space(raw)
    if not s:
        raise ValueError("empty X-Amzn-Trace-Id")

    root_val = ""
    parent_val = ""
    sampled_val = ""
    has_sampled = False

    for seg in s.split(";"):
        seg = trim_go_space(seg)
        if not seg or "=" not in seg:
            continue
        k, v = seg.split("=", 1)
        k_lower = trim_go_space(k).lower()
        v = trim_go_space(v)
        if k_lower == "root":
            root_val = v
        elif k_lower == "parent":
            parent_val = v
        elif k_lower == "sampled":
            sampled_val = v
            has_sampled = True

    if not root_val:
        raise ValueError("X-Amzn-Trace-Id missing Root")
    root_parts = root_val.split("-")
    if (
        len(root_parts) != 3
        or root_parts[0] != "1"
        or len(root_parts[1]) != 8
        or len(root_parts[2]) != 24
    ):
        raise ValueError(f"invalid X-Ray Root {root_val!r}")

    tid = (root_parts[1] + root_parts[2]).lower()
    if not _is_lower_hex(tid) or tid == _ZERO_TRACE_ID:
        raise ValueError("invalid or zero X-Ray TraceID")

    if parent_val:
        sid = parent_val.lower()
        if len(sid) != 16 or not _is_lower_hex(sid) or sid == _ZERO_SPAN_ID:
            raise ValueError(f"invalid X-Ray Parent {parent_val!r}")
    else:
        sid = _derive_fallback_span_id(tid)

    flags = 0x00
    if has_sampled:
        if sampled_val == "1":
            flags = 0x01
        elif sampled_val in ("0", "?", ""):
            flags = 0x00
        else:
            raise ValueError(f"invalid X-Ray Sampled={sampled_val!r}")

    return TraceContext(trace_id=tid, span_id=sid, trace_flags=flags)


def format_xray_trace_id(tc: TraceContext) -> str:
    """Format TraceContext into AWS X-Ray X-Amzn-Trace-Id format."""
    if not tc.is_valid:
        raise ValueError("invalid trace context")
    sampled = 1 if tc.is_sampled else 0
    return f"Root=1-{tc.trace_id[:8]}-{tc.trace_id[8:32]};Parent={tc.span_id};Sampled={sampled}"


def parse_azure_diagnostic_id(raw: str) -> TraceContext:
    """Parse modern W3C Azure Diagnostic-Id or legacy hierarchical '|...' Request-Id."""
    s = trim_go_space(raw)
    if not s:
        raise ValueError("empty Azure Diagnostic-Id")
    if not s.startswith("|"):
        return parse_w3c_traceparent(s)

    trimmed = s[1:].rstrip("._")
    if not trimmed:
        raise ValueError("empty hierarchical Azure Request-Id")

    segs = trimmed.split(".")
    root = segs[0]
    if not root:
        raise ValueError("empty root in Azure Request-Id")

    lower_root = root.lower()
    if len(lower_root) == 32 and _is_lower_hex(lower_root) and lower_root != _ZERO_TRACE_ID:
        tid = lower_root
    else:
        digest = bytearray(hashlib.sha256(root.encode("utf-8")).digest()[:16])
        if all(b == 0 for b in digest):
            digest[15] = 1
        tid = digest.hex()

    sid = ""
    if len(segs) >= 2:
        lower_last = segs[-1].lower()
        if len(lower_last) == 16 and _is_lower_hex(lower_last) and lower_last != _ZERO_SPAN_ID:
            sid = lower_last
    if not sid:
        digest8 = bytearray(hashlib.sha256(s.encode("utf-8")).digest()[:8])
        if all(b == 0 for b in digest8):
            digest8[7] = 1
        sid = digest8.hex()

    return TraceContext(trace_id=tid, span_id=sid, trace_flags=0x01)


def format_azure_diagnostic_id(tc: TraceContext) -> str:
    """Format TraceContext as modern W3C Azure Diagnostic-Id."""
    return format_w3c_traceparent(tc)


def format_azure_legacy_request_id(tc: TraceContext) -> str:
    """Format TraceContext as legacy hierarchical Azure Request-Id."""
    if not tc.is_valid:
        raise ValueError("invalid trace context")
    return f"|{tc.trace_id}.{tc.span_id}."


def parse_cloud_trace_context(raw: str) -> TraceContext:
    """Parse GCP X-Cloud-Trace-Context '<32hex>/<uint64-decimal>[;o=0|1]'."""
    s = trim_go_space(raw)
    if not s:
        raise ValueError("empty X-Cloud-Trace-Context")

    if ";" in s:
        trace_and_span, opts = s.split(";", 1)
        has_opts = True
    else:
        trace_and_span, opts, has_opts = s, "", False

    if "/" not in trace_and_span:
        raise ValueError("X-Cloud-Trace-Context missing '/'")

    tid_raw, span_dec_raw = trace_and_span.split("/", 1)
    tid = trim_go_space(tid_raw).lower()
    if len(tid) != 32 or not _is_lower_hex(tid) or tid == _ZERO_TRACE_ID:
        raise ValueError("invalid Cloud Trace trace-id")

    span_dec = trim_go_space(span_dec_raw)
    if not span_dec or not span_dec.isascii() or not span_dec.isdigit():
        raise ValueError(f"invalid Cloud Trace span-id {span_dec_raw!r}")
    span_u64 = int(span_dec)
    if span_u64 < 0 or span_u64 > _MAX_UINT64:
        raise ValueError(f"Cloud Trace span-id out of uint64 range: {span_dec_raw!r}")

    if span_u64 == 0:
        sid = _derive_fallback_span_id(tid)
    else:
        sid = f"{span_u64:016x}"

    flags = 0x00
    if has_opts:
        for tok in opts.split(";"):
            tok = trim_go_space(tok)
            if tok.startswith("o="):
                val = tok[2:]
                if val == "1":
                    flags = 0x01
                elif val == "0":
                    flags = 0x00
                else:
                    raise ValueError(f"invalid Cloud Trace option {tok!r}")

    return TraceContext(trace_id=tid, span_id=sid, trace_flags=flags)


def format_cloud_trace_context(tc: TraceContext) -> str:
    """Format TraceContext as GCP X-Cloud-Trace-Context."""
    if not tc.is_valid:
        raise ValueError("invalid trace context")
    span_u64 = int(tc.span_id, 16)
    sampled = 1 if tc.is_sampled else 0
    return f"{tc.trace_id}/{span_u64};o={sampled}"


def _get_header_fold(headers: Mapping[str, str], target: str) -> str:
    if target in headers and headers[target]:
        return headers[target]
    lower_target = target.lower()
    if lower_target in headers and headers[lower_target]:
        return headers[lower_target]
    for k, v in headers.items():
        if k.lower() == lower_target and v:
            return v
    return ""


def extract_trace_context(headers: Mapping[str, str] | None) -> TraceContext | None:
    """Extract TraceContext with strict precedence and malformed fallthrough.

    Precedence: traceparent -> X-Amzn-Trace-Id -> Diagnostic-Id -> Request-Id -> X-Cloud-Trace-Context.
    """
    if not headers:
        return None

    candidates = (
        (HEADER_W3C_TRACEPARENT, parse_w3c_traceparent),
        (HEADER_AWS_XRAY_TRACE_ID, parse_xray_trace_id),
        (HEADER_AZURE_DIAGNOSTIC_ID, parse_azure_diagnostic_id),
        (HEADER_AZURE_REQUEST_ID, parse_azure_diagnostic_id),
        (HEADER_GCP_CLOUD_TRACE_CTX, parse_cloud_trace_context),
    )
    for header_name, parser in candidates:
        raw = _get_header_fold(headers, header_name)
        if raw:
            try:
                return parser(raw)
            except ValueError:
                continue
    return None


def normalize_trace_id(raw: str) -> str:
    """Normalize a 32-hex trace ID or any supported trace header to 32 lowercase hex."""
    s = trim_go_space(raw)
    if not s:
        return ""
    lower = s.lower()
    if len(lower) == 32 and _is_lower_hex(lower) and lower != _ZERO_TRACE_ID:
        return lower
    for parser in (
        parse_w3c_traceparent,
        parse_xray_trace_id,
        parse_azure_diagnostic_id,
        parse_cloud_trace_context,
    ):
        try:
            return parser(s).trace_id
        except ValueError:
            continue
    return ""
