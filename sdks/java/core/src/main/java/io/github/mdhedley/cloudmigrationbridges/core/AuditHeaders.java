package io.github.mdhedley.cloudmigrationbridges.core;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Synthesized Layers 2–3 GCP audit metadata (never carries oidcToken).
 */
public record AuditHeaders(
        String requestReason,
        Map<String, String> gcsHeaders,
        String spannerRequestTag,
        Map<String, String> pubsubAttributes,
        String traceId) {

    public AuditHeaders {
        requestReason = requestReason == null ? "" : requestReason;
        gcsHeaders = gcsHeaders == null ? Map.of() : Map.copyOf(gcsHeaders);
        spannerRequestTag = spannerRequestTag == null ? "" : spannerRequestTag;
        pubsubAttributes = pubsubAttributes == null ? Map.of() : Map.copyOf(pubsubAttributes);
        traceId = traceId == null ? "" : traceId;
    }

    public Map<String, String> toHttpHeaders(boolean includeGcs) {
        Map<String, String> out = new LinkedHashMap<>();
        if (!requestReason.isEmpty()) {
            out.put(AuditSanitizer.HEADER_REQUEST_REASON, requestReason);
        }
        if (includeGcs) {
            out.putAll(gcsHeaders);
        }
        return Collections.unmodifiableMap(out);
    }

    public Map<String, String> toGrpcMetadata(boolean includeGcs) {
        Map<String, String> out = new LinkedHashMap<>();
        if (!requestReason.isEmpty()) {
            out.put(AuditSanitizer.METADATA_REQUEST_REASON, requestReason);
        }
        if (includeGcs) {
            out.putAll(gcsHeaders);
        }
        return Collections.unmodifiableMap(out);
    }

    public static AuditHeaders build(AuditHeaderOptions options) {
        AuditHeaderOptions opts = options == null ? AuditHeaderOptions.builder().build() : options;
        AuditActor eff = opts.actor() != null ? opts.actor() : AuditActor.builder().build();

        String srcOp = !opts.srcOp().isEmpty() ? opts.srcOp() : eff.srcOp();
        String gcsSrcOp = !opts.gcsSrcOp().isEmpty() ? opts.gcsSrcOp() : srcOp;
        String rawTrace = !opts.traceId().isEmpty() ? opts.traceId() : eff.traceId();
        String traceId = TraceContext.normalizeTraceId(rawTrace);
        if (traceId.isEmpty()) {
            traceId = AuditSanitizer.sanitizeKVValue(rawTrace, 64);
        }

        return new AuditHeaders(
                AuditSanitizer.formatRequestReason(eff.actor(), srcOp, traceId, opts.maxReasonLen()),
                AuditSanitizer.gcsCustomAuditHeaders(eff.actor(), eff.oid(), gcsSrcOp, eff.tenant()),
                AuditSanitizer.formatSpannerRequestTag(eff.actor(), srcOp, traceId, opts.table(), opts.collection()),
                AuditSanitizer.pubsubAuditAttributes(eff.actor()),
                traceId);
    }
}
