package io.github.mdhedley.cloudmigrationbridges.core;

import java.util.Locale;

public enum AuditProfile {
    MUTATIONS_AND_DENIALS("mutations_and_denials"),
    COMPLIANCE_STRICT("compliance_strict"),
    MINIMAL("minimal");

    private final String wireValue;

    AuditProfile(String wireValue) {
        this.wireValue = wireValue;
    }

    public String wireValue() {
        return wireValue;
    }

    public static AuditProfile parse(String raw) {
        String trimmed = AuditSanitizer.trimSpace(raw);
        if (trimmed.isEmpty()) {
            return MUTATIONS_AND_DENIALS;
        }
        String lower = trimmed.toLowerCase(Locale.ROOT);
        for (AuditProfile p : values()) {
            if (p.wireValue.equals(lower)) {
                return p;
            }
        }
        throw new IllegalArgumentException("invalid AUDIT_PROFILE \"" + raw + "\"");
    }
}
