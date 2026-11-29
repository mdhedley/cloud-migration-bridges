package dev.gcpbridges.azure.eventhubs;

import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.StatusCode;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

/**
 * Base exception for Azure Event Hubs Stage 2 wrappers.
 */
public class EventHubsBridgeException extends RuntimeException {
    private static final long serialVersionUID = 1L;
    private final String errorCode;
    private final int statusCode;

    public EventHubsBridgeException(String errorCode, String message, int statusCode, Throwable cause) {
        super(errorCode + ": " + message, cause);
        this.errorCode = errorCode;
        this.statusCode = statusCode;
    }

    public String errorCode() {
        return errorCode;
    }

    public int statusCode() {
        return statusCode;
    }

    public static final class MessagingEntityNotFoundException extends EventHubsBridgeException {
        private static final long serialVersionUID = 1L;

        public MessagingEntityNotFoundException(String message, Throwable cause) {
            super("MessagingEntityNotFound", message, 404, cause);
        }
    }

    public static final class MessagingEntityAlreadyExistsException extends EventHubsBridgeException {
        private static final long serialVersionUID = 1L;

        public MessagingEntityAlreadyExistsException(String message, Throwable cause) {
            super("MessagingEntityAlreadyExists", message, 409, cause);
        }
    }

    public static final class MessageSizeExceededException extends EventHubsBridgeException {
        private static final long serialVersionUID = 1L;

        public MessageSizeExceededException(String message) {
            super("MessageSizeExceeded", message, 413, null);
        }
    }

    public static final class UnauthorizedAccessException extends EventHubsBridgeException {
        private static final long serialVersionUID = 1L;

        public UnauthorizedAccessException(String message, Throwable cause) {
            super("UnauthorizedAccess", message, 403, cause);
        }
    }

    public static final class ServiceBusyException extends EventHubsBridgeException {
        private static final long serialVersionUID = 1L;

        public ServiceBusyException(String message, Throwable cause) {
            super("ServiceBusy", message, 503, cause);
        }
    }

    public static final class ServiceTimeoutException extends EventHubsBridgeException {
        private static final long serialVersionUID = 1L;

        public ServiceTimeoutException(String message, Throwable cause) {
            super("ServiceTimeout", message, 504, cause);
        }
    }

    public static final class InvalidArgumentException extends EventHubsBridgeException {
        private static final long serialVersionUID = 1L;

        public InvalidArgumentException(String message, Throwable cause) {
            super("InvalidArgument", message, 400, cause);
        }
    }

    public static EventHubsBridgeException mapGcpException(Throwable err) {
        if (err instanceof EventHubsBridgeException e) {
            return e;
        }
        StatusCode.Code apiCode = extractApiCode(err);
        if (apiCode != null) {
            String msg = err.getMessage() != null ? err.getMessage() : apiCode.name();
            return switch (apiCode) {
                case NOT_FOUND -> new MessagingEntityNotFoundException(msg, err);
                case ALREADY_EXISTS -> new MessagingEntityAlreadyExistsException(msg, err);
                case INVALID_ARGUMENT, OUT_OF_RANGE -> new InvalidArgumentException(msg, err);
                case PERMISSION_DENIED, UNAUTHENTICATED -> new UnauthorizedAccessException(msg, err);
                case RESOURCE_EXHAUSTED, UNAVAILABLE, ABORTED, INTERNAL -> new ServiceBusyException(msg, err);
                case DEADLINE_EXCEEDED -> new ServiceTimeoutException(msg, err);
                default -> new EventHubsBridgeException(apiCode.name(), msg, 500, err);
            };
        }
        Status.Code grpcCode = extractGrpcCode(err);
        if (grpcCode != null) {
            String msg = err.getMessage() != null ? err.getMessage() : grpcCode.name();
            return switch (grpcCode) {
                case NOT_FOUND -> new MessagingEntityNotFoundException(msg, err);
                case ALREADY_EXISTS -> new MessagingEntityAlreadyExistsException(msg, err);
                case INVALID_ARGUMENT, OUT_OF_RANGE -> new InvalidArgumentException(msg, err);
                case PERMISSION_DENIED, UNAUTHENTICATED -> new UnauthorizedAccessException(msg, err);
                case RESOURCE_EXHAUSTED, UNAVAILABLE, ABORTED, INTERNAL -> new ServiceBusyException(msg, err);
                case DEADLINE_EXCEEDED -> new ServiceTimeoutException(msg, err);
                default -> new EventHubsBridgeException(grpcCode.name(), msg, 500, err);
            };
        }
        String msg = err != null && err.getMessage() != null ? err.getMessage() : "Unknown Event Hubs error";
        return new EventHubsBridgeException("EventHubsError", msg, 500, err);
    }

    private static StatusCode.Code extractApiCode(Throwable err) {
        Throwable cur = err;
        while (cur != null) {
            if (cur instanceof ApiException api && api.getStatusCode() != null) {
                return api.getStatusCode().getCode();
            }
            cur = cur.getCause();
        }
        return null;
    }

    private static Status.Code extractGrpcCode(Throwable err) {
        Throwable cur = err;
        while (cur != null) {
            if (cur instanceof StatusRuntimeException sre) {
                return sre.getStatus().getCode();
            }
            cur = cur.getCause();
        }
        return null;
    }
}
