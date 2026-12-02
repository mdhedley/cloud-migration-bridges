package io.github.mdhedley.cloudmigrationbridges.azure.cosmos;

import java.util.List;

/**
 * Runtime exceptions matching Azure Cosmos DB NoSQL and Azure Table API status/substatus codes.
 */
public class CosmosBridgeException extends RuntimeException {
    private static final long serialVersionUID = 1L;
    private final int statusCode;
    private final String code;
    private final int subStatus;
    private final String errorOrigin;

    public CosmosBridgeException(int statusCode, String code, int subStatus, String message) {
        this(statusCode, code, subStatus, "", message);
    }

    public CosmosBridgeException(int statusCode, String code, int subStatus, String errorOrigin, String message) {
        super(message);
        this.statusCode = statusCode;
        this.code = code;
        this.subStatus = subStatus;
        this.errorOrigin = errorOrigin == null ? "" : errorOrigin;
    }

    public int statusCode() {
        return statusCode;
    }

    public String code() {
        return code;
    }

    public int subStatus() {
        return subStatus;
    }

    public String errorOrigin() {
        return errorOrigin;
    }

    public static final class NotFoundException extends CosmosBridgeException {
        private static final long serialVersionUID = 1L;

        public NotFoundException(String message, int subStatus) {
            super(404, "NotFound", subStatus, message);
        }
    }

    public static final class ConflictException extends CosmosBridgeException {
        private static final long serialVersionUID = 1L;

        public ConflictException(String message) {
            super(409, "Conflict", 0, message);
        }
    }

    public static final class PreconditionFailedException extends CosmosBridgeException {
        private static final long serialVersionUID = 1L;

        public PreconditionFailedException(String message) {
            super(412, "PreconditionFailed", 0, message);
        }
    }

    public static final class BadRequestException extends CosmosBridgeException {
        private static final long serialVersionUID = 1L;

        public BadRequestException(String message) {
            super(400, "BadRequest", 0, "", message);
        }

        public BadRequestException(String message, int subStatus, String errorOrigin) {
            super(400, "BadRequest", subStatus, errorOrigin, message);
        }
    }

    public static final class PayloadTooLargeException extends CosmosBridgeException {
        private static final long serialVersionUID = 1L;

        public PayloadTooLargeException(String message) {
            super(413, "RequestEntityTooLarge", 0, message);
        }
    }

    public record BatchResultEntry(int statusCode, String eTag) {}

    public static final class BatchFailedException extends CosmosBridgeException {
        private static final long serialVersionUID = 1L;
        private final transient List<BatchResultEntry> results;

        public BatchFailedException(int failedStatus, String message, List<BatchResultEntry> results) {
            super(failedStatus, "TransactionalBatchFailed", 0, message);
            this.results = List.copyOf(results);
        }

        public List<BatchResultEntry> results() {
            return results;
        }
    }
}
