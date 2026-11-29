package dev.gcpbridges.aws.kinesis;

import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.StatusCode;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

/** Typed AWS Kinesis Data Streams exceptions mapped cleanly from Cloud Pub/Sub errors. */
public class KinesisBridgeException extends RuntimeException {
    private static final long serialVersionUID = 1L;
    private final String code;
    private final int statusCode;

    public KinesisBridgeException(String code, String message, int statusCode, Throwable cause) {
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

    public static final class ValidationException extends KinesisBridgeException {
        private static final long serialVersionUID = 1L;

        public ValidationException(String message) {
            super("ValidationException", message, 400, null);
        }
    }

    public static final class InvalidArgumentException extends KinesisBridgeException {
        private static final long serialVersionUID = 1L;

        public InvalidArgumentException(String message) {
            super("InvalidArgumentException", message, 400, null);
        }
    }

    public static final class ResourceNotFoundException extends KinesisBridgeException {
        private static final long serialVersionUID = 1L;

        public ResourceNotFoundException(String message, Throwable cause) {
            super("ResourceNotFoundException", message, 400, cause);
        }
    }

    public static final class ResourceInUseException extends KinesisBridgeException {
        private static final long serialVersionUID = 1L;

        public ResourceInUseException(String message, Throwable cause) {
            super("ResourceInUseException", message, 400, cause);
        }
    }

    public static final class ExpiredIteratorException extends KinesisBridgeException {
        private static final long serialVersionUID = 1L;

        public ExpiredIteratorException(String message) {
            super("ExpiredIteratorException", message, 400, null);
        }
    }

    public static final class ProvisionedThroughputExceededException extends KinesisBridgeException {
        private static final long serialVersionUID = 1L;

        public ProvisionedThroughputExceededException(String message, Throwable cause) {
            super("ProvisionedThroughputExceededException", message, 400, cause);
        }
    }

    public static final class AccessDeniedException extends KinesisBridgeException {
        private static final long serialVersionUID = 1L;

        public AccessDeniedException(String message, Throwable cause) {
            super("AccessDeniedException", message, 400, cause);
        }
    }

    public static final class TransientServiceException extends KinesisBridgeException {
        private static final long serialVersionUID = 1L;

        public TransientServiceException(String code, String message, Throwable cause) {
            super(code, message, 503, cause);
        }
    }

    public static KinesisBridgeException mapGcpException(Throwable err) {
        if (err instanceof KinesisBridgeException kbe) {
            return kbe;
        }
        Throwable cur = err;
        while (cur != null) {
            if (cur instanceof ApiException apiEx && apiEx.getStatusCode() != null) {
                StatusCode.Code code = apiEx.getStatusCode().getCode();
                return switch (code) {
                    case NOT_FOUND -> new ResourceNotFoundException(apiEx.getMessage(), err);
                    case ALREADY_EXISTS -> new ResourceInUseException(apiEx.getMessage(), err);
                    case PERMISSION_DENIED, UNAUTHENTICATED -> new AccessDeniedException(apiEx.getMessage(), err);
                    case INVALID_ARGUMENT, FAILED_PRECONDITION -> new InvalidArgumentException(apiEx.getMessage());
                    case RESOURCE_EXHAUSTED -> new ProvisionedThroughputExceededException(apiEx.getMessage(), err);
                    case UNAVAILABLE, DEADLINE_EXCEEDED, ABORTED, INTERNAL ->
                        new TransientServiceException("ServiceUnavailable", apiEx.getMessage(), err);
                    default -> new TransientServiceException("InternalFailure", apiEx.getMessage(), err);
                };
            }
            if (cur instanceof StatusRuntimeException sre) {
                Status.Code code = sre.getStatus().getCode();
                return switch (code) {
                    case NOT_FOUND -> new ResourceNotFoundException(sre.getMessage(), err);
                    case ALREADY_EXISTS -> new ResourceInUseException(sre.getMessage(), err);
                    case PERMISSION_DENIED, UNAUTHENTICATED -> new AccessDeniedException(sre.getMessage(), err);
                    case INVALID_ARGUMENT, FAILED_PRECONDITION -> new InvalidArgumentException(sre.getMessage());
                    case RESOURCE_EXHAUSTED -> new ProvisionedThroughputExceededException(sre.getMessage(), err);
                    case UNAVAILABLE, DEADLINE_EXCEEDED, ABORTED, INTERNAL ->
                        new TransientServiceException("ServiceUnavailable", sre.getMessage(), err);
                    default -> new TransientServiceException("InternalFailure", sre.getMessage(), err);
                };
            }
            cur = cur.getCause();
        }
        return new TransientServiceException("InternalFailure", err.getMessage() != null ? err.getMessage() : "unknown error", err);
    }
}
