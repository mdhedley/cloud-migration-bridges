package io.github.mdhedley.cloudmigrationbridges.core;

public enum AuthMode {
    FEDERATED_PRINCIPAL("FEDERATED_PRINCIPAL"),
    VERIFIED_HMAC_MAPPING("VERIFIED_HMAC_MAPPING"),
    WORKLOAD_PASSTHROUGH("WORKLOAD_PASSTHROUGH");

    private final String wireValue;

    AuthMode(String wireValue) {
        this.wireValue = wireValue;
    }

    public String wireValue() {
        return wireValue;
    }
}
