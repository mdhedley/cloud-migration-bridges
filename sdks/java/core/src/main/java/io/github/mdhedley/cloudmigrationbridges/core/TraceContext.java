package io.github.mdhedley.cloudmigrationbridges.core;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/**
 * Bidirectional trace context normalization matching Stage 1 bridgecore/telemetry.
 * Uses unsigned 64-bit arithmetic for GCP X-Cloud-Trace-Context span IDs.
 */
public record TraceContext(String traceId, String spanId, int traceFlags) {

    public static final String HEADER_W3C_TRACEPARENT = "traceparent";
    public static final String HEADER_W3C_TRACESTATE = "tracestate";
    public static final String HEADER_AWS_XRAY_TRACE_ID = "X-Amzn-Trace-Id";
    public static final String HEADER_AZURE_DIAGNOSTIC_ID = "Diagnostic-Id";
    public static final String HEADER_AZURE_REQUEST_ID = "Request-Id";
    public static final String HEADER_GCP_CLOUD_TRACE_CTX = "X-Cloud-Trace-Context";

    private static final String ZERO_TRACE_ID = "00000000000000000000000000000000";
    private static final String ZERO_SPAN_ID = "0000000000000000";
    private static final HexFormat HEX = HexFormat.of();

    public boolean isValid() {
        return traceId != null
                && traceId.length() == 32
                && isLowerHex(traceId)
                && !ZERO_TRACE_ID.equals(traceId)
                && spanId != null
                && spanId.length() == 16
                && isLowerHex(spanId)
                && !ZERO_SPAN_ID.equals(spanId)
                && traceFlags >= 0
                && traceFlags <= 0xFF;
    }

    public boolean isSampled() {
        return (traceFlags & 0x01) != 0;
    }

    public static TraceContext parseW3CTraceparent(String raw) {
        String s = AuditSanitizer.trimSpace(raw);
        String[] parts = s.split("-", -1);
        if (parts.length != 4) {
            throw new IllegalArgumentException("traceparent must have 4 dash-separated segments");
        }
        String ver = parts[0];
        String tid = parts[1];
        String sid = parts[2];
        String flagsHex = parts[3];
        if (ver.length() != 2 || !isLowerHex(ver) || "ff".equals(ver)) {
            throw new IllegalArgumentException("invalid traceparent version \"" + ver + "\"");
        }
        if (tid.length() != 32 || !isLowerHex(tid) || ZERO_TRACE_ID.equals(tid)) {
            throw new IllegalArgumentException("invalid traceparent trace-id");
        }
        if (sid.length() != 16 || !isLowerHex(sid) || ZERO_SPAN_ID.equals(sid)) {
            throw new IllegalArgumentException("invalid traceparent parent-id");
        }
        if (flagsHex.length() != 2 || !isLowerHex(flagsHex)) {
            throw new IllegalArgumentException("invalid traceparent flags");
        }
        int flags = Integer.parseInt(flagsHex, 16);
        return new TraceContext(tid, sid, flags);
    }

    public String toW3CTraceparent() {
        requireValid();
        return String.format(Locale.ROOT, "00-%s-%s-%02x", traceId, spanId, traceFlags);
    }

    public static TraceContext parseXRayTraceId(String raw) {
        String s = AuditSanitizer.trimSpace(raw);
        if (s.isEmpty()) {
            throw new IllegalArgumentException("empty X-Amzn-Trace-Id");
        }

        String rootVal = "";
        String parentVal = "";
        String sampledVal = "";
        boolean hasSampled = false;

        for (String rawSeg : s.split(";", -1)) {
            String seg = AuditSanitizer.trimSpace(rawSeg);
            if (seg.isEmpty()) {
                continue;
            }
            int eq = seg.indexOf('=');
            if (eq < 0) {
                continue;
            }
            String k = AuditSanitizer.trimSpace(seg.substring(0, eq));
            String v = AuditSanitizer.trimSpace(seg.substring(eq + 1));
            if ("Root".equalsIgnoreCase(k)) {
                rootVal = v;
            } else if ("Parent".equalsIgnoreCase(k)) {
                parentVal = v;
            } else if ("Sampled".equalsIgnoreCase(k)) {
                sampledVal = v;
                hasSampled = true;
            }
        }

        if (rootVal.isEmpty()) {
            throw new IllegalArgumentException("X-Amzn-Trace-Id missing Root");
        }
        String[] rootParts = rootVal.split("-", -1);
        if (rootParts.length != 3
                || !"1".equals(rootParts[0])
                || rootParts[1].length() != 8
                || rootParts[2].length() != 24) {
            throw new IllegalArgumentException("invalid X-Ray Root \"" + rootVal + "\"");
        }
        String tid = (rootParts[1] + rootParts[2]).toLowerCase(Locale.ROOT);
        if (!isLowerHex(tid) || ZERO_TRACE_ID.equals(tid)) {
            throw new IllegalArgumentException("invalid or zero X-Ray TraceID");
        }

        String sid;
        if (!parentVal.isEmpty()) {
            String pHex = parentVal.toLowerCase(Locale.ROOT);
            if (pHex.length() != 16 || !isLowerHex(pHex) || ZERO_SPAN_ID.equals(pHex)) {
                throw new IllegalArgumentException("invalid X-Ray Parent \"" + parentVal + "\"");
            }
            sid = pHex;
        } else {
            sid = deriveFallbackSpanId(tid);
        }

        int flags = 0x00;
        if (hasSampled) {
            flags = switch (sampledVal) {
                case "1" -> 0x01;
                case "0", "?", "" -> 0x00;
                default -> throw new IllegalArgumentException("invalid X-Ray Sampled=\"" + sampledVal + "\"");
            };
        }

        return new TraceContext(tid, sid, flags);
    }

    public String toXRayTraceId() {
        requireValid();
        int sampled = isSampled() ? 1 : 0;
        return "Root=1-" + traceId.substring(0, 8) + "-" + traceId.substring(8, 32)
                + ";Parent=" + spanId + ";Sampled=" + sampled;
    }

    public static TraceContext parseAzureDiagnosticId(String raw) {
        String s = AuditSanitizer.trimSpace(raw);
        if (s.isEmpty()) {
            throw new IllegalArgumentException("empty Azure Diagnostic-Id");
        }
        if (!s.startsWith("|")) {
            return parseW3CTraceparent(s);
        }

        String trimmed = s.substring(1);
        int end = trimmed.length();
        while (end > 0 && (trimmed.charAt(end - 1) == '.' || trimmed.charAt(end - 1) == '_')) {
            end--;
        }
        trimmed = trimmed.substring(0, end);
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException("empty hierarchical Azure Request-Id");
        }

        String[] segs = trimmed.split("\\.", -1);
        String root = segs[0];
        if (root.isEmpty()) {
            throw new IllegalArgumentException("empty root in Azure Request-Id");
        }

        String lowerRoot = root.toLowerCase(Locale.ROOT);
        String tid;
        if (lowerRoot.length() == 32 && isLowerHex(lowerRoot) && !ZERO_TRACE_ID.equals(lowerRoot)) {
            tid = lowerRoot;
        } else {
            tid = sha256PrefixNonZeroHex(root, 16);
        }

        String sid = "";
        if (segs.length >= 2) {
            String lowerLast = segs[segs.length - 1].toLowerCase(Locale.ROOT);
            if (lowerLast.length() == 16 && isLowerHex(lowerLast) && !ZERO_SPAN_ID.equals(lowerLast)) {
                sid = lowerLast;
            }
        }
        if (sid.isEmpty()) {
            sid = sha256PrefixNonZeroHex(s, 8);
        }

        return new TraceContext(tid, sid, 0x01);
    }

    public String toAzureDiagnosticId() {
        return toW3CTraceparent();
    }

    public String toAzureLegacyRequestId() {
        requireValid();
        return "|" + traceId + "." + spanId + ".";
    }

    public static TraceContext parseCloudTraceContext(String raw) {
        String s = AuditSanitizer.trimSpace(raw);
        if (s.isEmpty()) {
            throw new IllegalArgumentException("empty X-Cloud-Trace-Context");
        }

        int semi = s.indexOf(';');
        String traceAndSpan = semi >= 0 ? s.substring(0, semi) : s;
        String opts = semi >= 0 ? s.substring(semi + 1) : "";
        boolean hasOpts = semi >= 0;

        int slash = traceAndSpan.indexOf('/');
        if (slash < 0) {
            throw new IllegalArgumentException("X-Cloud-Trace-Context missing '/'");
        }

        String tid = AuditSanitizer.trimSpace(traceAndSpan.substring(0, slash)).toLowerCase(Locale.ROOT);
        if (tid.length() != 32 || !isLowerHex(tid) || ZERO_TRACE_ID.equals(tid)) {
            throw new IllegalArgumentException("invalid Cloud Trace trace-id");
        }

        String spanDec = AuditSanitizer.trimSpace(traceAndSpan.substring(slash + 1));
        if (spanDec.isEmpty() || !isAsciiDigits(spanDec)) {
            throw new IllegalArgumentException("invalid Cloud Trace span-id \"" + spanDec + "\"");
        }
        long spanU64;
        try {
            spanU64 = Long.parseUnsignedLong(spanDec, 10);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Cloud Trace span-id out of uint64 range: \"" + spanDec + "\"", e);
        }

        String sid = spanU64 == 0L
                ? deriveFallbackSpanId(tid)
                : String.format(Locale.ROOT, "%016x", spanU64);

        int flags = 0x00;
        if (hasOpts) {
            for (String rawTok : opts.split(";", -1)) {
                String tok = AuditSanitizer.trimSpace(rawTok);
                if (tok.startsWith("o=")) {
                    String val = tok.substring(2);
                    flags = switch (val) {
                        case "1" -> 0x01;
                        case "0" -> 0x00;
                        default -> throw new IllegalArgumentException("invalid Cloud Trace option \"" + tok + "\"");
                    };
                }
            }
        }

        return new TraceContext(tid, sid, flags);
    }

    public String toCloudTraceContext() {
        requireValid();
        long spanU64 = Long.parseUnsignedLong(spanId, 16);
        int sampled = isSampled() ? 1 : 0;
        return traceId + "/" + Long.toUnsignedString(spanU64) + ";o=" + sampled;
    }

    public static Optional<TraceContext> extract(Map<String, String> headers) {
        if (headers == null || headers.isEmpty()) {
            return Optional.empty();
        }
        String v;
        if (!(v = getHeaderFold(headers, HEADER_W3C_TRACEPARENT)).isEmpty()) {
            try { return Optional.of(parseW3CTraceparent(v)); } catch (IllegalArgumentException ignored) {}
        }
        if (!(v = getHeaderFold(headers, HEADER_AWS_XRAY_TRACE_ID)).isEmpty()) {
            try { return Optional.of(parseXRayTraceId(v)); } catch (IllegalArgumentException ignored) {}
        }
        if (!(v = getHeaderFold(headers, HEADER_AZURE_DIAGNOSTIC_ID)).isEmpty()) {
            try { return Optional.of(parseAzureDiagnosticId(v)); } catch (IllegalArgumentException ignored) {}
        }
        if (!(v = getHeaderFold(headers, HEADER_AZURE_REQUEST_ID)).isEmpty()) {
            try { return Optional.of(parseAzureDiagnosticId(v)); } catch (IllegalArgumentException ignored) {}
        }
        if (!(v = getHeaderFold(headers, HEADER_GCP_CLOUD_TRACE_CTX)).isEmpty()) {
            try { return Optional.of(parseCloudTraceContext(v)); } catch (IllegalArgumentException ignored) {}
        }
        return Optional.empty();
    }

    public static String normalizeTraceId(String raw) {
        if (raw == null) {
            return "";
        }
        String s = AuditSanitizer.trimSpace(raw);
        if (s.isEmpty()) {
            return "";
        }
        String lower = s.toLowerCase(Locale.ROOT);
        if (lower.length() == 32 && isLowerHex(lower) && !ZERO_TRACE_ID.equals(lower)) {
            return lower;
        }
        try { return parseW3CTraceparent(s).traceId(); } catch (IllegalArgumentException ignored) {}
        try { return parseXRayTraceId(s).traceId(); } catch (IllegalArgumentException ignored) {}
        try { return parseAzureDiagnosticId(s).traceId(); } catch (IllegalArgumentException ignored) {}
        try { return parseCloudTraceContext(s).traceId(); } catch (IllegalArgumentException ignored) {}
        return "";
    }

    private void requireValid() {
        if (!isValid()) {
            throw new IllegalArgumentException("invalid trace context");
        }
    }

    private static String getHeaderFold(Map<String, String> headers, String target) {
        String v = headers.get(target);
        if (v != null && !v.isEmpty()) {
            return v;
        }
        String lower = target.toLowerCase(Locale.ROOT);
        v = headers.get(lower);
        if (v != null && !v.isEmpty()) {
            return v;
        }
        for (Map.Entry<String, String> e : headers.entrySet()) {
            if (e.getKey() != null && e.getKey().equalsIgnoreCase(target)
                    && e.getValue() != null && !e.getValue().isEmpty()) {
                return e.getValue();
            }
        }
        return "";
    }

    private static String deriveFallbackSpanId(String tid) {
        String sid = tid.substring(16, 32);
        return ZERO_SPAN_ID.equals(sid) ? "0000000000000001" : sid;
    }

    private static String sha256PrefixNonZeroHex(String input, int byteLen) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] full = md.digest(input.getBytes(StandardCharsets.UTF_8));
            byte[] out = new byte[byteLen];
            System.arraycopy(full, 0, out, 0, byteLen);
            boolean allZero = true;
            for (byte b : out) {
                if (b != 0) {
                    allZero = false;
                    break;
                }
            }
            if (allZero) {
                out[byteLen - 1] = 1;
            }
            return HEX.formatHex(out);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private static boolean isLowerHex(String s) {
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) {
                return false;
            }
        }
        return true;
    }

    private static boolean isAsciiDigits(String s) {
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < '0' || c > '9') {
                return false;
            }
        }
        return true;
    }
}
