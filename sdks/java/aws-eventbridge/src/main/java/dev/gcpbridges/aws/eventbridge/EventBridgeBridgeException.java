package dev.gcpbridges.aws.eventbridge;

import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.StatusCode;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.concurrent.ExecutionException;

/** Domain exception hierarchy for Stage 2 AWS EventBridge bridge clients. */
public class EventBridgeBridgeException extends RuntimeException {
    private static final long serialVersionUID = 1L;
    private final String code;
    private final int statusCode;

    public EventBridgeBridgeException(String code, String message, int statusCode) {
        super(code + ": " + message);
        this.code = code;
        this.statusCode = statusCode;
    }

    public EventBridgeBridgeException(String code, String message, int statusCode, Throwable cause) {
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

    public static final class ValidationException extends EventBridgeBridgeException {
        private static final long serialVersionUID = 1L;

        public ValidationException(String message) {
            super("ValidationException", message, 400);
        }
    }

    public static final class InvalidEventPatternException extends EventBridgeBridgeException {
        private static final long serialVersionUID = 1L;

        public InvalidEventPatternException(String message) {
            super("InvalidEventPatternException", message, 400);
        }
    }

    public static final class ResourceNotFoundException extends EventBridgeBridgeException {
        private static final long serialVersionUID = 1L;

        public ResourceNotFoundException(String message) {
            super("ResourceNotFoundException", message, 400);
        }
    }

    public static final class AccessDeniedException extends EventBridgeBridgeException {
        private static final long serialVersionUID = 1L;

        public AccessDeniedException(String message) {
            super("AccessDeniedException", message, 403);
        }
    }

    public static final class TransientServiceException extends EventBridgeBridgeException {
        private static final long serialVersionUID = 1L;

        public TransientServiceException(String code, String message, Throwable cause) {
            super(code, message, 503, cause);
        }
    }

    public static EventBridgeBridgeException mapPubSubException(Throwable t) {
        if (t instanceof EventBridgeBridgeException eb) {
            return eb;
        }
        if (t instanceof ExecutionException && t.getCause() != null) {
            return mapPubSubException(t.getCause());
        }
        if (t instanceof ApiException ae) {
            StatusCode.Code c = ae.getStatusCode().getCode();
            return switch (c) {
                case NOT_FOUND -> new ResourceNotFoundException(ae.getMessage());
                case PERMISSION_DENIED, UNAUTHENTICATED -> new AccessDeniedException(ae.getMessage());
                case INVALID_ARGUMENT, FAILED_PRECONDITION -> new ValidationException(ae.getMessage());
                case UNAVAILABLE, DEADLINE_EXCEEDED, INTERNAL, RESOURCE_EXHAUSTED, ABORTED ->
                    new TransientServiceException("ServiceUnavailable", ae.getMessage(), ae);
                default -> new TransientServiceException("InternalException", ae.getMessage(), ae);
            };
        }
        if (t instanceof StatusRuntimeException sre) {
            Status.Code c = sre.getStatus().getCode();
            return switch (c) {
                case NOT_FOUND -> new ResourceNotFoundException(sre.getMessage());
                case PERMISSION_DENIED, UNAUTHENTICATED -> new AccessDeniedException(sre.getMessage());
                case INVALID_ARGUMENT, FAILED_PRECONDITION -> new ValidationException(sre.getMessage());
                case UNAVAILABLE, DEADLINE_EXCEEDED, INTERNAL, RESOURCE_EXHAUSTED, ABORTED ->
                    new TransientServiceException("ServiceUnavailable", sre.getMessage(), sre);
                default -> new TransientServiceException("InternalException", sre.getMessage(), sre);
            };
        }
        return new TransientServiceException("InternalException", String.valueOf(t.getMessage()), t);
    }
}
