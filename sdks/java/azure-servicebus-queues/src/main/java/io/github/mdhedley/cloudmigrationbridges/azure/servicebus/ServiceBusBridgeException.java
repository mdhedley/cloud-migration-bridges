package io.github.mdhedley.cloudmigrationbridges.azure.servicebus;

import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.StatusCode;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

/**
 * Base exception for Azure Service Bus and Queue Storage Stage 2 wrappers.
 */
public class ServiceBusBridgeException extends RuntimeException {
    private static final long serialVersionUID = 1L;
    private final String errorCode;
    private final int statusCode;

    public ServiceBusBridgeException(String errorCode, String message, int statusCode, Throwable cause) {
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

    public static final class MessagingEntityNotFoundException extends ServiceBusBridgeException {
        private static final long serialVersionUID = 1L;

        public MessagingEntityNotFoundException(String message, Throwable cause) {
            super("MessagingEntityNotFound", message, 404, cause);
        }
    }

    public static final class MessagingEntityAlreadyExistsException extends ServiceBusBridgeException {
        private static final long serialVersionUID = 1L;

        public MessagingEntityAlreadyExistsException(String message, Throwable cause) {
            super("MessagingEntityAlreadyExists", message, 409, cause);
        }
    }

    public static final class MessageLockLostException extends ServiceBusBridgeException {
        private static final long serialVersionUID = 1L;

        public MessageLockLostException(String message, Throwable cause) {
            super("MessageLockLost", message, 410, cause);
        }
    }

    public static final class MessageSizeExceededException extends ServiceBusBridgeException {
        private static final long serialVersionUID = 1L;

        public MessageSizeExceededException(String message) {
            super("MessageSizeExceeded", message, 413, null);
        }
    }

    public static final class PopReceiptMismatchException extends ServiceBusBridgeException {
        private static final long serialVersionUID = 1L;

        public PopReceiptMismatchException(String message) {
            super("PopReceiptMismatch", message, 400, null);
        }
    }

    public static final class UnauthorizedAccessException extends ServiceBusBridgeException {
        private static final long serialVersionUID = 1L;

        public UnauthorizedAccessException(String message, Throwable cause) {
            super("UnauthorizedAccess", message, 403, cause);
        }
    }

    public static final class ServiceBusyException extends ServiceBusBridgeException {
        private static final long serialVersionUID = 1L;

        public ServiceBusyException(String message, Throwable cause) {
            super("ServiceBusy", message, 503, cause);
        }
    }

    public static final class ServiceTimeoutException extends ServiceBusBridgeException {
        private static final long serialVersionUID = 1L;

        public ServiceTimeoutException(String message, Throwable cause) {
            super("ServiceTimeout", message, 504, cause);
        }
    }

    public static final class InvalidArgumentException extends ServiceBusBridgeException {
        private static final long serialVersionUID = 1L;

        public InvalidArgumentException(String message, Throwable cause) {
            super("InvalidArgument", message, 400, cause);
        }
    }

    public static boolean isAlreadyExists(Throwable err) {
        if (err instanceof MessagingEntityAlreadyExistsException) {
            return true;
        }
        if (err instanceof ApiException api && api.getStatusCode().getCode() == StatusCode.Code.ALREADY_EXISTS) {
            return true;
        }
        if (err instanceof StatusRuntimeException sre && sre.getStatus().getCode() == Status.Code.ALREADY_EXISTS) {
            return true;
        }
        return err != null && err.getCause() != null && err.getCause() != err && isAlreadyExists(err.getCause());
    }

    public static RuntimeException mapPubSubException(Throwable err) {
        if (err instanceof ServiceBusBridgeException sbe) {
            return sbe;
        }
        Status.Code grpcCode = null;
        if (err instanceof ApiException api) {
            grpcCode = switch (api.getStatusCode().getCode()) {
                case NOT_FOUND -> Status.Code.NOT_FOUND;
                case ALREADY_EXISTS -> Status.Code.ALREADY_EXISTS;
                case PERMISSION_DENIED -> Status.Code.PERMISSION_DENIED;
                case UNAUTHENTICATED -> Status.Code.UNAUTHENTICATED;
                case INVALID_ARGUMENT -> Status.Code.INVALID_ARGUMENT;
                case DEADLINE_EXCEEDED -> Status.Code.DEADLINE_EXCEEDED;
                case RESOURCE_EXHAUSTED -> Status.Code.RESOURCE_EXHAUSTED;
                case UNAVAILABLE -> Status.Code.UNAVAILABLE;
                case FAILED_PRECONDITION -> Status.Code.FAILED_PRECONDITION;
                default -> Status.Code.UNKNOWN;
            };
        } else if (err instanceof StatusRuntimeException sre) {
            grpcCode = sre.getStatus().getCode();
        } else if (err.getCause() != null && err.getCause() != err) {
            RuntimeException inner = mapPubSubException(err.getCause());
            if (inner instanceof ServiceBusBridgeException) {
                return inner;
            }
        }
        if (grpcCode != null) {
            String msg = err.getMessage() == null ? grpcCode.name() : err.getMessage();
            return switch (grpcCode) {
                case NOT_FOUND -> new MessagingEntityNotFoundException(msg, err);
                case ALREADY_EXISTS -> new MessagingEntityAlreadyExistsException(msg, err);
                case PERMISSION_DENIED, UNAUTHENTICATED -> new UnauthorizedAccessException(msg, err);
                case INVALID_ARGUMENT -> new InvalidArgumentException(msg, err);
                case DEADLINE_EXCEEDED -> new ServiceTimeoutException(msg, err);
                case RESOURCE_EXHAUSTED, UNAVAILABLE -> new ServiceBusyException(msg, err);
                case FAILED_PRECONDITION -> new MessageLockLostException(msg, err);
                default -> err instanceof RuntimeException re ? re : new ServiceBusyException(msg, err);
            };
        }
        return err instanceof RuntimeException re ? re : new ServiceBusyException(String.valueOf(err), err);
    }
}
