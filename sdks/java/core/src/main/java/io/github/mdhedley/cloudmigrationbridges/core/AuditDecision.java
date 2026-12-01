package io.github.mdhedley.cloudmigrationbridges.core;

public enum AuditDecision {
    ALLOW("ALLOW"),
    DENY("DENY");

    private final String wireValue;

    AuditDecision(String wireValue) {
        this.wireValue = wireValue;
    }

    public String wireValue() {
        return wireValue;
    }
}
