package io.github.mdhedley.cloudmigrationbridges.core;

import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

/**
 * Canonical Layer 4 Cloud Logging JSON schema ("bridge.audit.v1") with a pure-JDK
 * zero-dependency RFC 8259 JSON serializer.
 */
public record AuditRecord(
        String schemaVersion,
        String timestamp,
        String severity,
        AuditDecision decision,
        OperationCategory category,
        AuthMode authMode,
        boolean actorVerified,
        SourcePrincipal sourcePrincipal,
        GCPIdentity gcpIdentity,
        SourceOperation sourceOperation,
        GCPTarget gcpTarget,
        String traceId,
        String reason,
        String errorCode,
        boolean cacheHit) {

    public static final String SCHEMA_VERSION_V1 = "bridge.audit.v1";

    public record DelegationHop(String principalSubject, String serviceAccountEmail) {
        public DelegationHop {
            principalSubject = principalSubject == null ? "" : principalSubject;
            serviceAccountEmail = serviceAccountEmail == null ? "" : serviceAccountEmail;
        }
    }

    public record SourcePrincipal(
            String cloud,
            String arn,
            String accessKeyId,
            String oid,
            String federatedSubject,
            String tenantId) {
        public SourcePrincipal {
            cloud = cloud == null ? "" : cloud;
            arn = arn == null ? "" : arn;
            accessKeyId = accessKeyId == null ? "" : accessKeyId;
            oid = oid == null ? "" : oid;
            federatedSubject = federatedSubject == null ? "" : federatedSubject;
            tenantId = tenantId == null ? "" : tenantId;
        }

        public static SourcePrincipal empty() {
            return new SourcePrincipal("", "", "", "", "", "");
        }
    }

    public record GCPIdentity(
            GCPIdentityType type,
            String principal,
            List<DelegationHop> delegationInfo) {
        public GCPIdentity {
            type = type == null ? GCPIdentityType.NONE : type;
            principal = principal == null ? "" : principal;
            delegationInfo = delegationInfo == null ? List.of() : List.copyOf(delegationInfo);
        }

        public static GCPIdentity none() {
            return new GCPIdentity(GCPIdentityType.NONE, "", List.of());
        }
    }

    public record SourceOperation(
            String service,
            String action,
            String resource,
            String keyHash,
            String rawKey) {
        public SourceOperation {
            service = service == null ? "" : service;
            action = action == null ? "" : action;
            resource = resource == null ? "" : resource;
            keyHash = keyHash == null ? "" : keyHash;
            rawKey = rawKey == null ? "" : rawKey;
        }
    }

    public record GCPTarget(String service, String resource) {
        public GCPTarget {
            service = service == null ? "" : service;
            resource = resource == null ? "" : resource;
        }

        public boolean isEmpty() {
            return service.isEmpty() && resource.isEmpty();
        }
    }

    public static Builder builder(SourceOperation sourceOperation) {
        return new Builder(sourceOperation);
    }

    public String toJson() {
        StringBuilder sb = new StringBuilder(256);
        sb.append('{');
        boolean first = true;
        first = appendStrField(sb, "schemaVersion", schemaVersion, first);
        first = appendStrField(sb, "timestamp", timestamp, first);
        first = appendStrField(sb, "severity", severity, first);
        first = appendStrField(sb, "decision", decision.wireValue(), first);
        if (category != null) {
            first = appendStrField(sb, "category", category.wireValue(), first);
        }
        first = appendStrField(sb, "authMode", authMode.wireValue(), first);
        first = appendBoolField(sb, "actorVerified", actorVerified, first);

        first = appendRawField(sb, "sourcePrincipal", serializeSourcePrincipal(sourcePrincipal), first);
        first = appendRawField(sb, "gcpIdentity", serializeGcpIdentity(gcpIdentity), first);
        first = appendRawField(sb, "sourceOperation", serializeSourceOperation(sourceOperation), first);
        if (gcpTarget != null && !gcpTarget.isEmpty()) {
            first = appendRawField(sb, "gcpTarget", serializeGcpTarget(gcpTarget), first);
        }
        if (!traceId.isEmpty()) {
            first = appendStrField(sb, "traceId", traceId, first);
        }
        if (!reason.isEmpty()) {
            first = appendStrField(sb, "reason", reason, first);
        }
        if (!errorCode.isEmpty()) {
            first = appendStrField(sb, "errorCode", errorCode, first);
        }
        if (cacheHit) {
            appendBoolField(sb, "cacheHit", true, first);
        }
        sb.append('}');
        return sb.toString();
    }

    private static String serializeSourcePrincipal(SourcePrincipal sp) {
        StringBuilder sb = new StringBuilder("{");
        boolean first = true;
        if (!sp.cloud().isEmpty()) first = appendStrField(sb, "cloud", sp.cloud(), first);
        if (!sp.arn().isEmpty()) first = appendStrField(sb, "arn", sp.arn(), first);
        if (!sp.accessKeyId().isEmpty()) first = appendStrField(sb, "accessKeyId", sp.accessKeyId(), first);
        if (!sp.oid().isEmpty()) first = appendStrField(sb, "oid", sp.oid(), first);
        if (!sp.federatedSubject().isEmpty()) first = appendStrField(sb, "federatedSubject", sp.federatedSubject(), first);
        if (!sp.tenantId().isEmpty()) appendStrField(sb, "tenantId", sp.tenantId(), first);
        sb.append('}');
        return sb.toString();
    }

    private static String serializeGcpIdentity(GCPIdentity id) {
        StringBuilder sb = new StringBuilder("{");
        boolean first = true;
        first = appendStrField(sb, "type", id.type().wireValue(), first);
        if (!id.principal().isEmpty()) {
            first = appendStrField(sb, "principal", id.principal(), first);
        }
        if (!id.delegationInfo().isEmpty()) {
            StringBuilder arr = new StringBuilder("[");
            for (int i = 0; i < id.delegationInfo().size(); i++) {
                if (i > 0) arr.append(',');
                DelegationHop hop = id.delegationInfo().get(i);
                arr.append('{');
                boolean hFirst = true;
                if (!hop.principalSubject().isEmpty()) {
                    hFirst = appendStrField(arr, "principalSubject", hop.principalSubject(), hFirst);
                }
                if (!hop.serviceAccountEmail().isEmpty()) {
                    appendStrField(arr, "serviceAccountEmail", hop.serviceAccountEmail(), hFirst);
                }
                arr.append('}');
            }
            arr.append(']');
            appendRawField(sb, "delegationInfo", arr.toString(), first);
        }
        sb.append('}');
        return sb.toString();
    }

    private static String serializeSourceOperation(SourceOperation op) {
        StringBuilder sb = new StringBuilder("{");
        boolean first = true;
        first = appendStrField(sb, "service", op.service(), first);
        first = appendStrField(sb, "action", op.action(), first);
        if (!op.resource().isEmpty()) first = appendStrField(sb, "resource", op.resource(), first);
        if (!op.keyHash().isEmpty()) first = appendStrField(sb, "keyHash", op.keyHash(), first);
        if (!op.rawKey().isEmpty()) appendStrField(sb, "rawKey", op.rawKey(), first);
        sb.append('}');
        return sb.toString();
    }

    private static String serializeGcpTarget(GCPTarget t) {
        StringBuilder sb = new StringBuilder("{");
        boolean first = true;
        if (!t.service().isEmpty()) first = appendStrField(sb, "service", t.service(), first);
        if (!t.resource().isEmpty()) appendStrField(sb, "resource", t.resource(), first);
        sb.append('}');
        return sb.toString();
    }

    private static boolean appendStrField(StringBuilder sb, String key, String value, boolean first) {
        if (!first) sb.append(',');
        appendJsonString(sb, key);
        sb.append(':');
        appendJsonString(sb, value);
        return false;
    }

    private static boolean appendBoolField(StringBuilder sb, String key, boolean value, boolean first) {
        if (!first) sb.append(',');
        appendJsonString(sb, key);
        sb.append(':').append(value ? "true" : "false");
        return false;
    }

    private static boolean appendRawField(StringBuilder sb, String key, String rawJson, boolean first) {
        if (!first) sb.append(',');
        appendJsonString(sb, key);
        sb.append(':').append(rawJson);
        return false;
    }

    private static void appendJsonString(StringBuilder sb, String s) {
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        sb.append('"');
    }

    public static final class Builder {
        private final SourceOperation sourceOperation;
        private String timestamp = "";
        private String severity = "";
        private AuditDecision decision = AuditDecision.ALLOW;
        private OperationCategory category;
        private AuthMode authMode = AuthMode.FEDERATED_PRINCIPAL;
        private boolean actorVerified = false;
        private SourcePrincipal sourcePrincipal = SourcePrincipal.empty();
        private GCPIdentity gcpIdentity = GCPIdentity.none();
        private GCPTarget gcpTarget;
        private String traceId = "";
        private String reason = "";
        private String errorCode = "";
        private boolean cacheHit = false;
        private byte[] salt;
        private boolean logRawKeys = false;

        private Builder(SourceOperation sourceOperation) {
            this.sourceOperation = Objects.requireNonNull(sourceOperation, "sourceOperation must not be null");
        }

        public Builder timestamp(String timestamp) { this.timestamp = timestamp; return this; }
        public Builder severity(String severity) { this.severity = severity; return this; }
        public Builder decision(AuditDecision decision) { this.decision = decision; return this; }
        public Builder category(OperationCategory category) { this.category = category; return this; }
        public Builder authMode(AuthMode authMode) { this.authMode = authMode; return this; }
        public Builder actorVerified(boolean actorVerified) { this.actorVerified = actorVerified; return this; }
        public Builder sourcePrincipal(SourcePrincipal sourcePrincipal) { this.sourcePrincipal = sourcePrincipal; return this; }
        public Builder gcpIdentity(GCPIdentity gcpIdentity) { this.gcpIdentity = gcpIdentity; return this; }
        public Builder gcpTarget(GCPTarget gcpTarget) { this.gcpTarget = gcpTarget; return this; }
        public Builder traceId(String traceId) { this.traceId = traceId; return this; }
        public Builder reason(String reason) { this.reason = reason; return this; }
        public Builder errorCode(String errorCode) { this.errorCode = errorCode; return this; }
        public Builder cacheHit(boolean cacheHit) { this.cacheHit = cacheHit; return this; }
        public Builder salt(byte[] salt) { this.salt = salt; return this; }
        public Builder salt(String salt) {
            this.salt = salt == null ? null : salt.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            return this;
        }
        public Builder logRawKeys(boolean logRawKeys) { this.logRawKeys = logRawKeys; return this; }

        public AuditRecord build() {
            AuditDecision dec = decision == null ? AuditDecision.ALLOW : decision;
            String ts = (timestamp == null || timestamp.isEmpty()) ? Instant.now().toString() : timestamp;
            OperationCategory cat = category;
            String sev;
            if (dec == AuditDecision.DENY) {
                sev = "WARNING";
                if (cat == null) {
                    cat = OperationCategory.DENY;
                }
            } else {
                sev = (severity == null || severity.isEmpty()) ? "NOTICE" : severity;
            }
            AuthMode mode = authMode == null ? AuthMode.FEDERATED_PRINCIPAL : authMode;

            SourceOperation op = sourceOperation;
            if (!op.rawKey().isEmpty()) {
                String kh = op.keyHash().isEmpty()
                        ? AuditKeyHasher.computeKeyHash(op.rawKey(), salt)
                        : op.keyHash();
                String rk = logRawKeys ? op.rawKey() : "";
                op = new SourceOperation(op.service(), op.action(), op.resource(), kh, rk);
            }

            GCPTarget tgt = (gcpTarget == null || gcpTarget.isEmpty()) ? null : gcpTarget;
            return new AuditRecord(
                    SCHEMA_VERSION_V1,
                    ts,
                    sev,
                    dec,
                    cat,
                    mode,
                    actorVerified,
                    sourcePrincipal == null ? SourcePrincipal.empty() : sourcePrincipal,
                    gcpIdentity == null ? GCPIdentity.none() : gcpIdentity,
                    op,
                    tgt,
                    traceId == null ? "" : traceId,
                    reason == null ? "" : reason,
                    errorCode == null ? "" : errorCode,
                    cacheHit);
        }
    }
}
