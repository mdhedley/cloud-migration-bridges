package dev.gcpbridges.workflows.stepfunctions;

public class WorkflowsBridgeException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    private final String code;
    private final int statusCode;
    private final String errorOrigin;

    public WorkflowsBridgeException(String code, String message, int statusCode, String errorOrigin) {
        super(code + ": " + message);
        this.code = code;
        this.statusCode = statusCode;
        this.errorOrigin = errorOrigin;
    }

    public String code() {
        return code;
    }

    public int statusCode() {
        return statusCode;
    }

    public String errorOrigin() {
        return errorOrigin;
    }

    public static InvalidExecutionInput invalidExecutionInput(String message) {
        return new InvalidExecutionInput(message);
    }

    public static ExecutionAlreadyExists executionAlreadyExists(String message) {
        return new ExecutionAlreadyExists(message);
    }

    public static ExecutionDoesNotExist executionDoesNotExist(String message) {
        return new ExecutionDoesNotExist(message);
    }

    public static StateMachineDoesNotExist stateMachineDoesNotExist(String message) {
        return new StateMachineDoesNotExist(message);
    }

    public static InvalidOutput invalidOutput(String message) {
        return new InvalidOutput(message);
    }

    public static InvalidToken invalidToken(String message) {
        return new InvalidToken(message);
    }

    public static TaskTimedOut taskTimedOut(String message) {
        return new TaskTimedOut(message);
    }

    public static AccessDeniedException accessDenied(String message) {
        return new AccessDeniedException(message);
    }

    public static ValidationException validation(String message) {
        return new ValidationException(message);
    }

    public static final class InvalidExecutionInput extends WorkflowsBridgeException {
        private static final long serialVersionUID = 1L;

        public InvalidExecutionInput(String message) {
            super("InvalidExecutionInput", message, 400, "bridge-validation");
        }
    }

    public static final class ExecutionAlreadyExists extends WorkflowsBridgeException {
        private static final long serialVersionUID = 1L;

        public ExecutionAlreadyExists(String message) {
            super("ExecutionAlreadyExists", message, 400, "bridge-idempotency");
        }
    }

    public static final class ExecutionDoesNotExist extends WorkflowsBridgeException {
        private static final long serialVersionUID = 1L;

        public ExecutionDoesNotExist(String message) {
            super("ExecutionDoesNotExist", message, 400, "gcp-workflows");
        }
    }

    public static final class StateMachineDoesNotExist extends WorkflowsBridgeException {
        private static final long serialVersionUID = 1L;

        public StateMachineDoesNotExist(String message) {
            super("StateMachineDoesNotExist", message, 400, "gcp-workflows");
        }
    }

    public static final class InvalidOutput extends WorkflowsBridgeException {
        private static final long serialVersionUID = 1L;

        public InvalidOutput(String message) {
            super("InvalidOutput", message, 400, "bridge-validation");
        }
    }

    public static final class InvalidToken extends WorkflowsBridgeException {
        private static final long serialVersionUID = 1L;

        public InvalidToken(String message) {
            super("InvalidToken", message, 400, "bridge-validation");
        }
    }

    public static final class TaskTimedOut extends WorkflowsBridgeException {
        private static final long serialVersionUID = 1L;

        public TaskTimedOut(String message) {
            super("TaskTimedOut", message, 400, "gcp-workflows");
        }
    }

    public static final class AccessDeniedException extends WorkflowsBridgeException {
        private static final long serialVersionUID = 1L;

        public AccessDeniedException(String message) {
            super("AccessDeniedException", message, 400, "bridge-cpguard");
        }
    }

    public static final class ValidationException extends WorkflowsBridgeException {
        private static final long serialVersionUID = 1L;

        public ValidationException(String message) {
            super("ValidationException", message, 400, "bridge-validation");
        }
    }
}
