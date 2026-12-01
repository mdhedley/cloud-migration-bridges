package io.github.mdhedley.cloudmigrationbridges.core;

import java.util.function.DoubleSupplier;

/**
 * AUDIT_PROFILE emission policy matching Stage 1 bridgecore/audit.
 * DENY records ALWAYS emit under every profile.
 */
public final class AuditPolicy {
    private AuditPolicy() {}

    public static boolean shouldEmit(
            AuditProfile profile,
            AuditDecision decision,
            OperationCategory category,
            boolean forceEmit,
            double dataReadSampleRate,
            DoubleSupplier randDouble) {
        if (decision == AuditDecision.DENY) {
            return true;
        }
        if (forceEmit) {
            return true;
        }
        AuditProfile effective = profile == null ? AuditProfile.MUTATIONS_AND_DENIALS : profile;
        if (effective == AuditProfile.COMPLIANCE_STRICT) {
            return true;
        }
        if (effective == AuditProfile.MINIMAL) {
            return category == OperationCategory.ADMIN_READ || category == OperationCategory.ADMIN_WRITE;
        }
        if (category == OperationCategory.DATA_READ) {
            if (dataReadSampleRate <= 0.0) {
                return false;
            }
            if (dataReadSampleRate >= 1.0) {
                return true;
            }
            return randDouble != null && randDouble.getAsDouble() < dataReadSampleRate;
        }
        return true;
    }
}
