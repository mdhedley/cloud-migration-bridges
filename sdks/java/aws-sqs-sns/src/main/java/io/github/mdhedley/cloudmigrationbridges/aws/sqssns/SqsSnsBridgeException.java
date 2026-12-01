package io.github.mdhedley.cloudmigrationbridges.aws.sqssns;

import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.StatusCode;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.concurrent.ExecutionException;

/** Domain exception hierarchy for Stage 2 AWS SQS &amp; SNS Pub/Sub bridge clients. */
public class SqsSnsBridgeException extends RuntimeException {
    private static final long serialVersionUID = 1L;
    private final String code;
    private final int statusCode;

    public SqsSnsBridgeException(String code, String message, int statusCode) {
        super(code + ": " + message);
        this.code = code;
        this.statusCode = statusCode;
    }

    public SqsSnsBridgeException(String code, String message, int statusCode, Throwable cause) {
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

    public static final class InvalidParameterValueException extends SqsSnsBridgeException {
        private static final long serialVersionUID = 1L;
        public InvalidParameterValueException(String message) {
            super("InvalidParameterValue", message, 400);
        }
    }

    public static final class BatchEntryIdsNotDistinctException extends SqsSnsBridgeException {
        private static final long serialVersionUID = 1L;
        public BatchEntryIdsNotDistinctException(String message) {
            super("BatchEntryIdsNotDistinct", message, 400);
        }
    }

    public static final class BatchRequestTooLongException extends SqsSnsBridgeException {
        private static final long serialVersionUID = 1L;
        public BatchRequestTooLongException(String message) {
            super("BatchRequestTooLong", message, 400);
        }
    }

    public static final class EmptyBatchRequestException extends SqsSnsBridgeException {
        private static final long serialVersionUID = 1L;
        public EmptyBatchRequestException() {
            super("EmptyBatchRequest", "Batch request must contain at least one entry.", 400);
        }
    }

    public static final class TooManyEntriesInBatchRequestException extends SqsSnsBridgeException {
        private static final long serialVersionUID = 1L;
        public TooManyEntriesInBatchRequestException() {
            super("TooManyEntriesInBatchRequest", "Batch request must not exceed 10 entries.", 400);
        }
    }

    public static final class QueueDoesNotExistException extends SqsSnsBridgeException {
        private static final long serialVersionUID = 1L;
        public QueueDoesNotExistException(String message) {
            super("AWS.SimpleQueueService.NonExistentQueue", message, 400);
        }
    }

    public static final class TopicNotFoundException extends SqsSnsBridgeException {
        private static final long serialVersionUID = 1L;
        public TopicNotFoundException(String message) {
            super("NotFound", message, 404);
        }
    }

    public static final class ReceiptHandleIsInvalidException extends SqsSnsBridgeException {
        private static final long serialVersionUID = 1L;
        public ReceiptHandleIsInvalidException(String message) {
            super("ReceiptHandleIsInvalid", message, 400);
        }
    }

    public static final class PurgeQueueInProgressException extends SqsSnsBridgeException {
        private static final long serialVersionUID = 1L;
        public PurgeQueueInProgressException() {
            super(
                    "AWS.SimpleQueueService.PurgeQueueInProgress",
                    "Only one PurgeQueue operation is allowed every 60 seconds.",
                    403);
        }
    }

    public static final class AccessDeniedException extends SqsSnsBridgeException {
        private static final long serialVersionUID = 1L;
        public AccessDeniedException(String message) {
            super("AccessDenied", message, 403);
        }
    }

    public static final class TransientServiceException extends SqsSnsBridgeException {
        private static final long serialVersionUID = 1L;
        public TransientServiceException(String code, String message, Throwable cause) {
            super(code, message, 503, cause);
        }
    }

    /** Maps gRPC/GAX exceptions without swallowing transient errors as NotFound. */
    public static RuntimeException mapPubSubException(Throwable t, boolean isSns) {
        Throwable cur = (t instanceof ExecutionException && t.getCause() != null) ? t.getCause() : t;
        if (cur instanceof SqsSnsBridgeException sbe) {
            return sbe;
        }
        if (cur instanceof ApiException api) {
            StatusCode.Code code = api.getStatusCode().getCode();
            return switch (code) {
                case NOT_FOUND -> isSns
                        ? new TopicNotFoundException(api.getMessage())
                        : new QueueDoesNotExistException(api.getMessage());
                case PERMISSION_DENIED, UNAUTHENTICATED -> new AccessDeniedException(api.getMessage());
                case INVALID_ARGUMENT, FAILED_PRECONDITION ->
                        new InvalidParameterValueException(api.getMessage());
                case UNAVAILABLE, DEADLINE_EXCEEDED, INTERNAL, RESOURCE_EXHAUSTED, ABORTED ->
                        new TransientServiceException("ServiceUnavailable", api.getMessage(), api);
                default -> new TransientServiceException("InternalError", api.getMessage(), api);
            };
        }
        if (cur instanceof StatusRuntimeException sre) {
            Status.Code code = sre.getStatus().getCode();
            String msg = sre.getMessage() == null ? code.name() : sre.getMessage();
            return switch (code) {
                case NOT_FOUND -> isSns
                        ? new TopicNotFoundException(msg)
                        : new QueueDoesNotExistException(msg);
                case PERMISSION_DENIED, UNAUTHENTICATED -> new AccessDeniedException(msg);
                case INVALID_ARGUMENT, FAILED_PRECONDITION -> new InvalidParameterValueException(msg);
                default -> new TransientServiceException("ServiceUnavailable", msg, sre);
            };
        }
        if (cur instanceof RuntimeException re) {
            return re;
        }
        return new TransientServiceException("InternalError", String.valueOf(cur.getMessage()), cur);
    }
}
