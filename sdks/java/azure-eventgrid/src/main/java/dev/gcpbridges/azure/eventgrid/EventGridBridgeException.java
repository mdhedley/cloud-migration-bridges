package dev.gcpbridges.azure.eventgrid;

import com.google.api.gax.rpc.ApiException;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

/**
 * Typed Azure Event Grid exception hierarchy mapped cleanly from gRPC / GCP API errors.
 */
public class EventGridBridgeException extends RuntimeException {
    private static final long serialVersionUID = 1L;
    private final String code;
    private final int statusCode;

    public EventGridBridgeException(String message, String code, int statusCode) {
        super(message);
        this.code = code;
        this.statusCode = statusCode;
    }

    public EventGridBridgeException(String message, String code, int statusCode, Throwable cause) {
        super(message, cause);
        this.code = code;
        this.statusCode = statusCode;
    }

    public String code() {
        return code;
    }

    public int statusCode() {
        return statusCode;
    }

    public static final class ValidationException extends EventGridBridgeException {
        private static final long serialVersionUID = 1L;

        public ValidationException(String message) {
            super(message, "BadRequest", 400);
        }
    }

    public static final class PayloadTooLargeException extends EventGridBridgeException {
        private static final long serialVersionUID = 1L;

        public PayloadTooLargeException(String message) {
            super(message, "PayloadTooLarge", 413);
        }
    }

    public static final class ResourceNotFoundException extends EventGridBridgeException {
        private static final long serialVersionUID = 1L;

        public ResourceNotFoundException(String message, Throwable cause) {
            super(message, "ResourceNotFound", 404, cause);
        }
    }

    public static final class UnauthorizedException extends EventGridBridgeException {
        private static final long serialVersionUID = 1L;

        public UnauthorizedException(String message, Throwable cause) {
            super(message, "Unauthorized", 401, cause);
        }
    }

    public static final class ForbiddenException extends EventGridBridgeException {
        private static final long serialVersionUID = 1L;

        public ForbiddenException(String message, Throwable cause) {
            super(message, "Forbidden", 403, cause);
        }
    }

    public static final class TokenLostException extends EventGridBridgeException {
        private static final long serialVersionUID = 1L;

        public TokenLostException(String message) {
            super(message, "TokenLost", 404);
        }
    }

    public static final class TransientServiceException extends EventGridBridgeException {
        private static final long serialVersionUID = 1L;

        public TransientServiceException(String message, String code, int statusCode, Throwable cause) {
            super(message, code, statusCode, cause);
        }
    }

    public static EventGridBridgeException mapGcpException(RuntimeException ex) {
        if (ex instanceof EventGridBridgeException egEx) {
            return egEx;
        }
        Status.Code grpcCode = extractGrpcCode(ex);
        String msg = ex.getMessage() == null ? "Event Grid backend error" : ex.getMessage();
        return switch (grpcCode) {
            case INVALID_ARGUMENT -> new ValidationException(msg);
            case NOT_FOUND -> new ResourceNotFoundException(msg, ex);
            case UNAUTHENTICATED -> new UnauthorizedException(msg, ex);
            case PERMISSION_DENIED -> new ForbiddenException(msg, ex);
            case RESOURCE_EXHAUSTED -> new TransientServiceException(msg, "TooManyRequests", 429, ex);
            case UNAVAILABLE, DEADLINE_EXCEEDED, ABORTED ->
                    new TransientServiceException(msg, "ServiceUnavailable", 503, ex);
            default -> new EventGridBridgeException(msg, "InternalServerError", 500, ex);
        };
    }

    static Status.Code extractGrpcCode(Throwable ex) {
        Throwable cur = ex;
        while (cur != null) {
            if (cur instanceof ApiException apiEx && apiEx.getStatusCode() != null) {
                return switch (apiEx.getStatusCode().getCode()) {
                    case INVALID_ARGUMENT -> Status.Code.INVALID_ARGUMENT;
                    case NOT_FOUND -> Status.Code.NOT_FOUND;
                    case UNAUTHENTICATED -> Status.Code.UNAUTHENTICATED;
                    case PERMISSION_DENIED -> Status.Code.PERMISSION_DENIED;
                    case RESOURCE_EXHAUSTED -> Status.Code.RESOURCE_EXHAUSTED;
                    case UNAVAILABLE -> Status.Code.UNAVAILABLE;
                    case DEADLINE_EXCEEDED -> Status.Code.DEADLINE_EXCEEDED;
                    case ABORTED -> Status.Code.ABORTED;
                    case ALREADY_EXISTS -> Status.Code.ALREADY_EXISTS;
                    default -> Status.Code.UNKNOWN;
                };
            }
            if (cur instanceof StatusRuntimeException sre) {
                return sre.getStatus().getCode();
            }
            cur = cur.getCause();
        }
        return Status.Code.UNKNOWN;
    }
}
