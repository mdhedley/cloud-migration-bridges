package dev.gcpbridges.core;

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
