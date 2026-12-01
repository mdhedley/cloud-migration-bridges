package io.github.mdhedley.cloudmigrationbridges.core;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Sanitization and Layers 1–3 audit header/tag builders matching Stage 1 bridgecore/audit.
 */
public final class AuditSanitizer {
    public static final int DEFAULT_MAX_REQUEST_REASON_LEN = 256;
    public static final int HARD_MAX_REQUEST_REASON_LEN = 512;
    public static final int MAX_GCS_CUSTOM_AUDIT_VALUE_LEN = 256;
    public static final int MAX_SPANNER_REQUEST_TAG_LEN = 256;
    public static final int MAX_PUBSUB_AUDIT_ATTR_LEN = 256;

    public static final String HEADER_REQUEST_REASON = "X-Goog-Request-Reason";
    public static final String METADATA_REQUEST_REASON = "x-goog-request-reason";

    public static final String HEADER_GCS_AUDIT_ACTOR = "x-goog-custom-audit-actor";
    public static final String HEADER_GCS_AUDIT_OID = "x-goog-custom-audit-oid";
    public static final String HEADER_GCS_AUDIT_SRC_OP = "x-goog-custom-audit-src-op";
    public static final String HEADER_GCS_AUDIT_TENANT = "x-goog-custom-audit-tenant";

    public static final String ATTR_CE_ACTOR_SUBJECT = "ce-actorsubject";
    public static final String ATTR_BRIDGE_AUDIT_ACTOR = SchemaMode.META_HEADER_AUDIT_ACTOR;

    private AuditSanitizer() {}

    public static String sanitizeHeaderValue(String s, int maxLen) {
        if (s == null || s.isEmpty()) {
            return "";
        }
        StringBuilder sb = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c >= 0x20 && c <= 0x7E) {
                sb.append(c);
            }
        }
        String out = trimSpaces(sb.toString());
        if (maxLen > 0 && out.length() > maxLen) {
            out = trimTrailingSpaces(out.substring(0, maxLen));
        }
        return out;
    }

    public static String sanitizeKVValue(String s, int maxLen) {
        if (s == null || s.isEmpty()) {
            return "";
        }
        StringBuilder sb = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < 0x20 || c >= 0x7F) {
                continue;
            }
            if (c == ';' || c == '=' || c == ' ') {
                sb.append('_');
            } else {
                sb.append(c);
            }
        }
        String out = sb.toString();
        if (maxLen > 0 && out.length() > maxLen) {
            out = out.substring(0, maxLen);
        }
        return out;
    }

    public static String formatWorkforcePrincipal(String workforcePoolId, String subject) {
        String pool = trimSlashes(trimSpace(workforcePoolId));
        String sub = sanitizeHeaderValue(subject, 256);
        if (pool.isEmpty() || sub.isEmpty()) {
            return "";
        }
        if (pool.startsWith("principal://")) {
            return pool.contains("/subject/") ? pool : pool + "/subject/" + sub;
        }
        if (pool.startsWith("iam.googleapis.com/")) {
            return "principal://" + pool + "/subject/" + sub;
        }
        if (pool.contains("workforcePools/")) {
            return "principal://iam.googleapis.com/" + pool + "/subject/" + sub;
        }
        return "principal://iam.googleapis.com/locations/global/workforcePools/" + pool + "/subject/" + sub;
    }

    public static String formatWorkloadPrincipal(String workloadPoolId, String subject) {
        String pool = trimSlashes(trimSpace(workloadPoolId));
        String sub = sanitizeHeaderValue(subject, 256);
        if (pool.isEmpty() || sub.isEmpty()) {
            return "";
        }
        if (pool.startsWith("principal://")) {
            return pool.contains("/subject/") ? pool : pool + "/subject/" + sub;
        }
        if (pool.startsWith("iam.googleapis.com/")) {
            return "principal://" + pool + "/subject/" + sub;
        }
        return "principal://iam.googleapis.com/" + pool + "/subject/" + sub;
    }

    public static String formatRequestReason(String actor, String srcOp, String traceId) {
        return formatRequestReason(actor, srcOp, traceId, DEFAULT_MAX_REQUEST_REASON_LEN);
    }

    public static String formatRequestReason(String actor, String srcOp, String traceId, int maxLen) {
        int limit = clampRequestReasonMax(maxLen);
        String cleanActor = sanitizeKVValue(actor, 0);
        String cleanSrc = sanitizeKVValue(srcOp, 0);
        String cleanTrace = sanitizeKVValue(traceId, 0);

        String tracePart = cleanTrace.isEmpty() ? "" : "trace=" + cleanTrace;
        String srcPart = cleanSrc.isEmpty() ? "" : "src=" + cleanSrc;
        String actorPart = cleanActor.isEmpty() ? "" : "actor=" + cleanActor;

        String full = joinNonEmpty(";", actorPart, srcPart, tracePart);
        if (full.length() <= limit) {
            return full;
        }

        if (tracePart.length() > limit) {
            return tracePart.substring(0, limit);
        }

        String tail = tracePart;
        if (!srcPart.isEmpty()) {
            String candidate = joinNonEmpty(";", srcPart, tracePart);
            if (candidate.length() <= limit) {
                tail = candidate;
            } else {
                int sepLen = tracePart.isEmpty() ? 0 : 1;
                int availSrc = limit - tracePart.length() - sepLen;
                if (availSrc > "src=".length()) {
                    tail = joinNonEmpty(";", srcPart.substring(0, availSrc), tracePart);
                }
            }
        }

        if (actorPart.isEmpty()) {
            return tail;
        }

        int sepLen = tail.isEmpty() ? 0 : 1;
        int availActor = limit - tail.length() - sepLen;
        if (availActor <= "actor=".length()) {
            return tail;
        }
        return joinNonEmpty(";", actorPart.substring(0, availActor), tail);
    }

    public static Map<String, String> gcsCustomAuditHeaders(
            String actor, String oid, String srcOp, String tenant) {
        Map<String, String> out = new LinkedHashMap<>(4);
        String a = sanitizeHeaderValue(actor, MAX_GCS_CUSTOM_AUDIT_VALUE_LEN);
        if (!a.isEmpty()) out.put(HEADER_GCS_AUDIT_ACTOR, a);
        String o = sanitizeHeaderValue(oid, MAX_GCS_CUSTOM_AUDIT_VALUE_LEN);
        if (!o.isEmpty()) out.put(HEADER_GCS_AUDIT_OID, o);
        String s = sanitizeHeaderValue(srcOp, MAX_GCS_CUSTOM_AUDIT_VALUE_LEN);
        if (!s.isEmpty()) out.put(HEADER_GCS_AUDIT_SRC_OP, s);
        String t = sanitizeHeaderValue(tenant, MAX_GCS_CUSTOM_AUDIT_VALUE_LEN);
        if (!t.isEmpty()) out.put(HEADER_GCS_AUDIT_TENANT, t);
        return Collections.unmodifiableMap(out);
    }

    public static String formatSpannerRequestTag(
            String actor, String operation, String traceId, String table, String collection) {
        return formatSpannerRequestTag(actor, operation, traceId, table, collection, MAX_SPANNER_REQUEST_TAG_LEN);
    }

    public static String formatSpannerRequestTag(
            String actor, String operation, String traceId, String table, String collection, int maxLen) {
        int limit = maxLen <= 0 ? MAX_SPANNER_REQUEST_TAG_LEN : maxLen;
        List<String> parts = new ArrayList<>(5);
        String a = sanitizeKVValue(actor, 0);
        if (!a.isEmpty()) parts.add("actor=" + a);
        String op = sanitizeKVValue(operation, 0);
        if (!op.isEmpty()) parts.add("op=" + op);
        String tr = sanitizeKVValue(traceId, 0);
        if (!tr.isEmpty()) parts.add("trace=" + tr);
        String tbl = sanitizeKVValue(table, 0);
        if (!tbl.isEmpty()) parts.add("table=" + tbl);
        String coll = sanitizeKVValue(collection, 0);
        if (!coll.isEmpty()) parts.add("coll=" + coll);
        String tag = String.join(";", parts);
        return tag.length() > limit ? tag.substring(0, limit) : tag;
    }

    public static Map<String, String> pubsubAuditAttributes(String actor) {
        String clean = sanitizeHeaderValue(actor, MAX_PUBSUB_AUDIT_ATTR_LEN);
        if (clean.isEmpty()) {
            return Map.of();
        }
        Map<String, String> out = new LinkedHashMap<>(2);
        out.put(ATTR_CE_ACTOR_SUBJECT, clean);
        out.put(ATTR_BRIDGE_AUDIT_ACTOR, clean);
        return Collections.unmodifiableMap(out);
    }

    public static Map<String, String> injectPubSubAuditAttributes(Map<String, String> attrs, String actor) {
        Map<String, String> out = new LinkedHashMap<>();
        if (attrs != null) {
            out.putAll(attrs);
        }
        out.putAll(pubsubAuditAttributes(actor));
        return out;
    }

    public static String extractPubSubActorSubject(Map<String, String> attrs) {
        if (attrs == null || attrs.isEmpty()) {
            return "";
        }
        String ce = trimSpace(attrs.get(ATTR_CE_ACTOR_SUBJECT));
        if (!ce.isEmpty()) {
            return ce;
        }
        return trimSpace(attrs.get(ATTR_BRIDGE_AUDIT_ACTOR));
    }

    private static int clampRequestReasonMax(int maxLen) {
        if (maxLen <= 0) return DEFAULT_MAX_REQUEST_REASON_LEN;
        if (maxLen > HARD_MAX_REQUEST_REASON_LEN) return HARD_MAX_REQUEST_REASON_LEN;
        return maxLen;
    }

    private static String joinNonEmpty(String sep, String... parts) {
        StringBuilder sb = new StringBuilder();
        for (String p : parts) {
            if (p != null && !p.isEmpty()) {
                if (!sb.isEmpty()) sb.append(sep);
                sb.append(p);
            }
        }
        return sb.toString();
    }

    private static String trimSpaces(String s) {
        int start = 0;
        int end = s.length();
        while (start < end && s.charAt(start) == ' ') start++;
        while (end > start && s.charAt(end - 1) == ' ') end--;
        return s.substring(start, end);
    }

    private static String trimTrailingSpaces(String s) {
        int end = s.length();
        while (end > 0 && s.charAt(end - 1) == ' ') end--;
        return s.substring(0, end);
    }

    private static String trimSlashes(String s) {
        int start = 0;
        int end = s.length();
        while (start < end && s.charAt(start) == '/') start++;
        while (end > start && s.charAt(end - 1) == '/') end--;
        return s.substring(start, end);
    }

    /**
     * Trims leading and trailing Unicode whitespace matching Go's {@code strings.TrimSpace}
     * ({@code unicode.IsSpace}): ASCII {@code \t \n \v \f \r ' '}, Latin-1 {@code U+0085}/{@code U+00A0},
     * and Unicode Zs/Zl/Zp space characters. Unlike {@link String#trim()}, ASCII control
     * characters such as NUL ({@code \u0000}) and SOH ({@code \u0001}) are preserved so callers
     * fail closed on control-char-injected inputs.
     */
    static String trimSpace(String value) {
        if (value == null || value.isEmpty()) {
            return "";
        }
        int start = 0;
        int end = value.length();
        while (start < end) {
            int cp = value.codePointAt(start);
            if (!isGoSpace(cp)) {
                break;
            }
            start += Character.charCount(cp);
        }
        while (end > start) {
            int cp = value.codePointBefore(end);
            if (!isGoSpace(cp)) {
                break;
            }
            end -= Character.charCount(cp);
        }
        return (start == 0 && end == value.length()) ? value : value.substring(start, end);
    }

    private static boolean isGoSpace(int cp) {
        if (cp <= 0xFF) {
            return cp == '\t'
                    || cp == '\n'
                    || cp == 0x0B
                    || cp == '\f'
                    || cp == '\r'
                    || cp == ' '
                    || cp == 0x85
                    || cp == 0xA0;
        }
        return Character.isSpaceChar(cp);
    }
}
