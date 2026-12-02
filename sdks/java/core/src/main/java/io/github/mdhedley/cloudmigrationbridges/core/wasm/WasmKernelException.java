package io.github.mdhedley.cloudmigrationbridges.core.wasm;

/**
 * Structured error returned by the Wasm bridge kernel (StatusErr 0x01 envelope or host scan cap).
 */
public class WasmKernelException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public static final String ORIGIN_BRIDGE_SEMANTIC_STRICT = "bridge-semantic-strict";
    public static final String ORIGIN_BRIDGE_VALIDATION = "bridge-validation";

    private final int httpStatus;
    private final String code;
    private final int subStatus;
    private final boolean hasSubStatus;
    private final String errorOrigin;
    private final String kind;

    public WasmKernelException(
            int httpStatus,
            String code,
            int subStatus,
            boolean hasSubStatus,
            String errorOrigin,
            String kind,
            String message) {
        super(message == null ? "" : message);
        this.httpStatus = httpStatus;
        this.code = code == null ? "" : code;
        this.subStatus = subStatus;
        this.hasSubStatus = hasSubStatus;
        this.errorOrigin = errorOrigin == null ? "" : errorOrigin;
        this.kind = kind == null ? "" : kind;
    }

    public WasmKernelException(
            int httpStatus,
            String code,
            int subStatus,
            boolean hasSubStatus,
            String errorOrigin,
            String kind,
            String message,
            Throwable cause) {
        super(message == null ? "" : message, cause);
        this.httpStatus = httpStatus;
        this.code = code == null ? "" : code;
        this.subStatus = subStatus;
        this.hasSubStatus = hasSubStatus;
        this.errorOrigin = errorOrigin == null ? "" : errorOrigin;
        this.kind = kind == null ? "" : kind;
    }

    public int httpStatus() {
        return httpStatus;
    }

    public String code() {
        return code;
    }

    public int subStatus() {
        return subStatus;
    }

    public boolean hasSubStatus() {
        return hasSubStatus;
    }

    public String errorOrigin() {
        return errorOrigin;
    }

    public String kind() {
        return kind;
    }
}
