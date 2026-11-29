package dev.gcpbridges.identity.cognitoentra;

public class IdentityBridgeException extends RuntimeException {
    private static final long serialVersionUID = 1L;
    private final String code;
    private final int statusCode;
    private final String errorOrigin;

    public IdentityBridgeException(String code, String message, int statusCode, String errorOrigin) {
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

    public static final class NotAuthorizedException extends IdentityBridgeException {
        private static final long serialVersionUID = 1L;

        public NotAuthorizedException(String message) {
            super("NotAuthorizedException", message, 400, "gcp-identityplatform");
        }
    }

    public static final class UserNotFoundException extends IdentityBridgeException {
        private static final long serialVersionUID = 1L;

        public UserNotFoundException(String message) {
            super("UserNotFoundException", message, 400, "gcp-identityplatform");
        }
    }

    public static final class UsernameExistsException extends IdentityBridgeException {
        private static final long serialVersionUID = 1L;

        public UsernameExistsException(String message) {
            super("UsernameExistsException", message, 400, "gcp-identityplatform");
        }
    }

    public static final class UserNotConfirmedException extends IdentityBridgeException {
        private static final long serialVersionUID = 1L;

        public UserNotConfirmedException(String message) {
            super("UserNotConfirmedException", message, 400, "gcp-identityplatform");
        }
    }

    public static final class InvalidParameterException extends IdentityBridgeException {
        private static final long serialVersionUID = 1L;

        public InvalidParameterException(String message) {
            super("InvalidParameterException", message, 400, "bridge-validation");
        }
    }

    public static final class CodeMismatchException extends IdentityBridgeException {
        private static final long serialVersionUID = 1L;

        public CodeMismatchException(String message) {
            super("CodeMismatchException", message, 400, "gcp-identityplatform");
        }
    }

    public static final class ExpiredCodeException extends IdentityBridgeException {
        private static final long serialVersionUID = 1L;

        public ExpiredCodeException(String message) {
            super("ExpiredCodeException", message, 400, "gcp-identityplatform");
        }
    }

    public static final class ResourceNotFoundException extends IdentityBridgeException {
        private static final long serialVersionUID = 1L;

        public ResourceNotFoundException(String message) {
            super("ResourceNotFoundException", message, 400, "gcp-identityplatform");
        }
    }

    public static final class AccessDeniedException extends IdentityBridgeException {
        private static final long serialVersionUID = 1L;

        public AccessDeniedException(String message, String errorOrigin) {
            super("AccessDeniedException", message, 400, errorOrigin);
        }
    }

    public static final class UnauthorizedException extends IdentityBridgeException {
        private static final long serialVersionUID = 1L;

        public UnauthorizedException(String message) {
            super("UnauthorizedException", message, 401, "bridge-oauth2");
        }
    }

    public static final class ValidationException extends IdentityBridgeException {
        private static final long serialVersionUID = 1L;

        public ValidationException(String message) {
            super("ValidationException", message, 400, "bridge-validation");
        }
    }
}
