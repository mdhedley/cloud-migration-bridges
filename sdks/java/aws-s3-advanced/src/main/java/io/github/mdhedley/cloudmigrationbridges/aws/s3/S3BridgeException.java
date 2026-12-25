package io.github.mdhedley.cloudmigrationbridges.aws.s3;

import com.google.cloud.storage.StorageException;

/** Typed S3 exception mapped from Cloud Storage errors and S3 protocol validations. */
public class S3BridgeException extends RuntimeException {
    private static final long serialVersionUID = 1L;
    private final String code;
    private final int statusCode;

    public S3BridgeException(String code, String message, int statusCode) {
        this(code, message, statusCode, null);
    }

    public S3BridgeException(String code, String message, int statusCode, Throwable cause) {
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

    public static S3BridgeException mapStorageException(StorageException ex, String bucket, String key) {
        int httpStatus = ex.getCode();
        String message = ex.getMessage() != null && !ex.getMessage().isBlank()
                ? ex.getMessage()
                : "Cloud Storage error (" + httpStatus + ")";
        if (httpStatus == 404) {
            String errCode = (key != null && !key.isEmpty()) ? "NoSuchKey" : "NoSuchBucket";
            return new S3BridgeException(errCode, message, 404, ex);
        }
        if (httpStatus == 403) {
            return new S3BridgeException("AccessDenied", message, 403, ex);
        }
        if (httpStatus == 412) {
            return new S3BridgeException("PreconditionFailed", message, 412, ex);
        }
        if (httpStatus == 416) {
            return new S3BridgeException("InvalidRange", message, 416, ex);
        }
        if (httpStatus == 429 || httpStatus == 503) {
            return new S3BridgeException("SlowDown", message, 503, ex);
        }
        if (httpStatus == 400) {
            return new S3BridgeException("InvalidArgument", message, 400, ex);
        }
        if (httpStatus >= 500) {
            return new S3BridgeException("InternalError", message, httpStatus, ex);
        }
        String fallbackCode = ex.getReason() != null && !ex.getReason().isBlank()
                ? ex.getReason()
                : "S3BridgeError";
        return new S3BridgeException(fallbackCode, message, httpStatus > 0 ? httpStatus : 500, ex);
    }
}
