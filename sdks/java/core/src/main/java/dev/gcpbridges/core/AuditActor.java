package dev.gcpbridges.core;

/**
 * Immutable per-request caller identity.
 * {@code oidcToken} is strictly secret and is redacted in {@link #toString()}.
 */
public record AuditActor(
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

    public AuditActor {
        actor = actor == null ? "" : actor;
        oid = oid == null ? "" : oid;
        reason = reason == null ? "" : reason;
        oidcToken = oidcToken == null ? "" : oidcToken;
        tenant = tenant == null ? "" : tenant;
        srcOp = srcOp == null ? "" : srcOp;
        traceId = traceId == null ? "" : traceId;
        authMode = authMode == null ? AuthMode.FEDERATED_PRINCIPAL : authMode;
        cloud = cloud == null ? "" : cloud;
        arn = arn == null ? "" : arn;
        accessKeyId = accessKeyId == null ? "" : accessKeyId;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static AuditActor of(String actor) {
        return builder().actor(actor).build();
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
