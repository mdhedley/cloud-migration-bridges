package io.github.mdhedley.cloudmigrationbridges.core;

/**
 * Options for synthesizing Layers 2–3 GCP audit headers.
 */
public record AuditHeaderOptions(
        AuditActor actor,
        String srcOp,
        String gcsSrcOp,
        String traceId,
        String table,
        String collection,
        int maxReasonLen) {

    public AuditHeaderOptions {
        srcOp = srcOp == null ? "" : srcOp;
        gcsSrcOp = gcsSrcOp == null ? "" : gcsSrcOp;
        traceId = traceId == null ? "" : traceId;
        table = table == null ? "" : table;
        collection = collection == null ? "" : collection;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private AuditActor actor;
        private String srcOp = "";
        private String gcsSrcOp = "";
        private String traceId = "";
        private String table = "";
        private String collection = "";
        private int maxReasonLen = AuditSanitizer.DEFAULT_MAX_REQUEST_REASON_LEN;

        private Builder() {}

        public Builder actor(AuditActor actor) { this.actor = actor; return this; }
        public Builder srcOp(String srcOp) { this.srcOp = srcOp; return this; }
        public Builder gcsSrcOp(String gcsSrcOp) { this.gcsSrcOp = gcsSrcOp; return this; }
        public Builder traceId(String traceId) { this.traceId = traceId; return this; }
        public Builder table(String table) { this.table = table; return this; }
        public Builder collection(String collection) { this.collection = collection; return this; }
        public Builder maxReasonLen(int maxReasonLen) { this.maxReasonLen = maxReasonLen; return this; }

        public AuditHeaderOptions build() {
            return new AuditHeaderOptions(actor, srcOp, gcsSrcOp, traceId, table, collection, maxReasonLen);
        }
    }
}
