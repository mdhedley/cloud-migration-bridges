package io.github.mdhedley.cloudmigrationbridges.core;

import java.util.Objects;

/**
 * Immutable per-request caller identity.
 * {@code oidcToken} is strictly secret and is redacted in {@link #toString()}
 * and omitted from JavaBean/Jackson JSON serialization (no {@code getOidcToken()} getter).
 */
public final class AuditActor {
    private final String actor;
    private final String oid;
    private final String reason;
    private final String oidcToken;
    private final String tenant;
    private final String srcOp;
    private final String traceId;
    private final AuthMode authMode;
    private final boolean actorVerified;
    private final String cloud;
    private final String arn;
    private final String accessKeyId;

    public AuditActor(
            String actor,
            String oid,
            String reason,
            String oidcToken,
            String tenant,
            String srcOp,
            String traceId,
            AuthMode authMode,
            boolean actorVerified,
            String cloud,
            String arn,
            String accessKeyId) {
        this.actor = actor == null ? "" : actor;
        this.oid = oid == null ? "" : oid;
        this.reason = reason == null ? "" : reason;
        this.oidcToken = oidcToken == null ? "" : oidcToken;
        this.tenant = tenant == null ? "" : tenant;
        this.srcOp = srcOp == null ? "" : srcOp;
        this.traceId = traceId == null ? "" : traceId;
        this.authMode = authMode == null ? AuthMode.FEDERATED_PRINCIPAL : authMode;
        this.actorVerified = actorVerified;
        this.cloud = cloud == null ? "" : cloud;
        this.arn = arn == null ? "" : arn;
        this.accessKeyId = accessKeyId == null ? "" : accessKeyId;
    }

    public String actor() { return actor; }
    public String oid() { return oid; }
    public String reason() { return reason; }
    public String oidcToken() { return oidcToken; }
    public String tenant() { return tenant; }
    public String srcOp() { return srcOp; }
    public String traceId() { return traceId; }
    public AuthMode authMode() { return authMode; }
    public boolean actorVerified() { return actorVerified; }
    public String cloud() { return cloud; }
    public String arn() { return arn; }
    public String accessKeyId() { return accessKeyId; }

    // JavaBean getters for zero-dependency Jackson serialization (deliberately omits getOidcToken)
    public String getActor() { return actor; }
    public String getOid() { return oid; }
    public String getReason() { return reason; }
    public String getTenant() { return tenant; }
    public String getSrcOp() { return srcOp; }
    public String getTraceId() { return traceId; }
    public AuthMode getAuthMode() { return authMode; }
    public boolean isActorVerified() { return actorVerified; }
    public String getCloud() { return cloud; }
    public String getArn() { return arn; }
    public String getAccessKeyId() { return accessKeyId; }

    public static Builder builder() {
        return new Builder();
    }

    public static AuditActor of(String actor) {
        return builder().actor(actor).build();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof AuditActor other)) return false;
        return actorVerified == other.actorVerified
                && Objects.equals(actor, other.actor)
                && Objects.equals(oid, other.oid)
                && Objects.equals(reason, other.reason)
                && Objects.equals(oidcToken, other.oidcToken)
                && Objects.equals(tenant, other.tenant)
                && Objects.equals(srcOp, other.srcOp)
                && Objects.equals(traceId, other.traceId)
                && authMode == other.authMode
                && Objects.equals(cloud, other.cloud)
                && Objects.equals(arn, other.arn)
                && Objects.equals(accessKeyId, other.accessKeyId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                actor, oid, reason, oidcToken, tenant, srcOp, traceId,
                authMode, actorVerified, cloud, arn, accessKeyId);
    }

    @Override
    public String toString() {
        String redactedToken = oidcToken.isEmpty() ? "" : "[REDACTED]";
        return "AuditActor["
                + "actor=" + actor
                + ", oid=" + oid
                + ", reason=" + reason
                + ", oidcToken=" + redactedToken
                + ", tenant=" + tenant
                + ", srcOp=" + srcOp
                + ", traceId=" + traceId
                + ", authMode=" + authMode
                + ", actorVerified=" + actorVerified
                + ", cloud=" + cloud
                + ", arn=" + arn
                + ", accessKeyId=" + accessKeyId
                + "]";
    }

    public static final class Builder {
        private String actor = "";
        private String oid = "";
        private String reason = "";
        private String oidcToken = "";
        private String tenant = "";
        private String srcOp = "";
        private String traceId = "";
        private AuthMode authMode = AuthMode.FEDERATED_PRINCIPAL;
        private boolean actorVerified = false;
        private String cloud = "";
        private String arn = "";
        private String accessKeyId = "";

        private Builder() {}

        public Builder actor(String actor) { this.actor = actor; return this; }
        public Builder oid(String oid) { this.oid = oid; return this; }
        public Builder reason(String reason) { this.reason = reason; return this; }
        public Builder oidcToken(String oidcToken) { this.oidcToken = oidcToken; return this; }
        public Builder tenant(String tenant) { this.tenant = tenant; return this; }
        public Builder srcOp(String srcOp) { this.srcOp = srcOp; return this; }
        public Builder traceId(String traceId) { this.traceId = traceId; return this; }
        public Builder authMode(AuthMode authMode) { this.authMode = authMode; return this; }
        public Builder actorVerified(boolean actorVerified) { this.actorVerified = actorVerified; return this; }
        public Builder cloud(String cloud) { this.cloud = cloud; return this; }
        public Builder arn(String arn) { this.arn = arn; return this; }
        public Builder accessKeyId(String accessKeyId) { this.accessKeyId = accessKeyId; return this; }

        public AuditActor build() {
            return new AuditActor(
                    actor, oid, reason, oidcToken, tenant, srcOp, traceId,
                    authMode, actorVerified, cloud, arn, accessKeyId);
        }
    }
}
