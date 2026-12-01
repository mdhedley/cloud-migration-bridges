package io.github.mdhedley.cloudmigrationbridges.core;

public enum OperationCategory {
    DATA_READ("DATA_READ"),
    DATA_WRITE("DATA_WRITE"),
    ADMIN_READ("ADMIN_READ"),
    ADMIN_WRITE("ADMIN_WRITE"),
    AUTH("AUTH"),
    DENY("DENY");

    private final String wireValue;

    OperationCategory(String wireValue) {
        this.wireValue = wireValue;
    }

    public String wireValue() {
        return wireValue;
    }
}
