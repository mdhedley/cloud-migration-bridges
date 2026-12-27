package io.github.mdhedley.cloudmigrationbridges.azure.blob;

import com.google.cloud.storage.StorageException;

/** Typed Azure Blob Storage exception mapped from Cloud Storage errors and protocol validations. */
public class AzureBlobBridgeException extends RuntimeException {
    private static final long serialVersionUID = 1L;
    private final String code;
    private final int statusCode;

    public AzureBlobBridgeException(String code, String message, int statusCode) {
        this(code, message, statusCode, null);
    }

    public AzureBlobBridgeException(String code, String message, int statusCode, Throwable cause) {
        super(code + ": " + message, cause);
        this.code = code;
        this.statusCode = statusCode;
    }

    public String code() {
        return code;
    }

    public int statusCode() {
        return statusCode;
    }

    public static AzureBlobBridgeException mapStorageException(
            StorageException ex, String container, String blob) {
        int httpStatus = ex.getCode();
        String message = ex.getMessage() != null && !ex.getMessage().isBlank()
                ? ex.getMessage()
                : "Cloud Storage error (" + httpStatus + ")";
        if (httpStatus == 404) {
            String errCode = (blob != null && !blob.isEmpty()) ? "BlobNotFound" : "ContainerNotFound";
            return new AzureBlobBridgeException(errCode, message, 404, ex);
        }
        if (httpStatus == 403) {
            return new AzureBlobBridgeException("AuthorizationFailure", message, 403, ex);
        }
        if (httpStatus == 409) {
            String errCode = (blob != null && !blob.isEmpty()) ? "BlobAlreadyExists" : "ContainerAlreadyExists";
            return new AzureBlobBridgeException(errCode, message, 409, ex);
        }
        if (httpStatus == 412) {
            return new AzureBlobBridgeException("ConditionNotMet", message, 412, ex);
        }
        if (httpStatus == 416) {
            return new AzureBlobBridgeException("InvalidRange", message, 416, ex);
        }
        if (httpStatus == 429 || httpStatus == 503) {
            return new AzureBlobBridgeException("ServerBusy", message, 503, ex);
        }
        if (httpStatus == 400) {
            return new AzureBlobBridgeException("InvalidHeaderValue", message, 400, ex);
        }
        String fallbackCode = ex.getReason() != null && !ex.getReason().isBlank()
                ? ex.getReason()
                : "AzureBlobBridgeError";
        return new AzureBlobBridgeException(fallbackCode, message, httpStatus > 0 ? httpStatus : 500, ex);
    }
}
