package io.github.mdhedley.cloudmigrationbridges.core;

public enum GCPIdentityType {
    WORKFORCE_FEDERATION("WORKFORCE_FEDERATION"),
    WORKLOAD_FEDERATION("WORKLOAD_FEDERATION"),
    SA_IMPERSONATION("SA_IMPERSONATION"),
    WORKLOAD_ADC("WORKLOAD_ADC"),
    NONE("NONE");

    private final String wireValue;

    GCPIdentityType(String wireValue) {
        this.wireValue = wireValue;
    }

    public String wireValue() {
        return wireValue;
    }
}
