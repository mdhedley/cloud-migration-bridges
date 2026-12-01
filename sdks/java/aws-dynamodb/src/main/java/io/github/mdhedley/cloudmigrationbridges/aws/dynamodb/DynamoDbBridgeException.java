package io.github.mdhedley.cloudmigrationbridges.aws.dynamodb;

import java.util.List;
import java.util.Map;

public class DynamoDbBridgeException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public record CancellationReason(String code, String message, Map<String, DynamoAttributeValue> item) {}

    private final String errorCode;
    private final int httpStatus;
    private final transient Map<String, DynamoAttributeValue> item;
    private final transient List<CancellationReason> cancellationReasons;

    public DynamoDbBridgeException(String errorCode, String message, int httpStatus) {
        this(errorCode, message, httpStatus, null, List.of());
    }

    public DynamoDbBridgeException(
            String errorCode,
            String message,
            int httpStatus,
            Map<String, DynamoAttributeValue> item,
            List<CancellationReason> cancellationReasons) {
        super(errorCode + ": " + message);
        this.errorCode = errorCode;
        this.httpStatus = httpStatus;
        this.item = item;
        this.cancellationReasons = cancellationReasons == null ? List.of() : List.copyOf(cancellationReasons);
    }

    public String errorCode() {
        return errorCode;
    }

    public int httpStatus() {
        return httpStatus;
    }

    public Map<String, DynamoAttributeValue> item() {
        return item;
    }

    public List<CancellationReason> cancellationReasons() {
        return cancellationReasons;
    }

    public static final class ValidationException extends DynamoDbBridgeException {
        private static final long serialVersionUID = 1L;

        public ValidationException(String message) {
            super("ValidationException", message, 400);
        }
    }

    public static final class ConditionalCheckFailedException extends DynamoDbBridgeException {
        private static final long serialVersionUID = 1L;

        public ConditionalCheckFailedException(String message, Map<String, DynamoAttributeValue> item) {
            super("ConditionalCheckFailedException", message, 400, item, List.of());
        }
    }

    public static final class TransactionCanceledException extends DynamoDbBridgeException {
        private static final long serialVersionUID = 1L;

        public TransactionCanceledException(String message, List<CancellationReason> reasons) {
            super("TransactionCanceledException", message, 400, null, reasons);
        }
    }

    public static final class IdempotentParameterMismatchException extends DynamoDbBridgeException {
        private static final long serialVersionUID = 1L;

        public IdempotentParameterMismatchException(String message) {
            super("IdempotentParameterMismatchException", message, 400);
        }
    }
}
