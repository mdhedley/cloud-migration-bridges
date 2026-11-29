namespace GcpMigrationBridges.Identity.Cognito.Entra;

public class IdentityBridgeException : Exception
{
    public string Code { get; }
    public int StatusCode { get; }
    public string ErrorOrigin { get; }

    public IdentityBridgeException(
        string code,
        string message,
        int statusCode = 400,
        string errorOrigin = "bridge-identity")
        : base($"{code}: {message}")
    {
        Code = code;
        StatusCode = statusCode;
        ErrorOrigin = errorOrigin;
    }
}

public sealed class NotAuthorizedException(string message = "Not authorized")
    : IdentityBridgeException("NotAuthorizedException", message, 400, "gcp-identityplatform");

public sealed class UserNotFoundException(string message = "User does not exist.")
    : IdentityBridgeException("UserNotFoundException", message, 400, "gcp-identityplatform");

public sealed class UsernameExistsException(string message = "An account with the given email already exists.")
    : IdentityBridgeException("UsernameExistsException", message, 400, "gcp-identityplatform");

public sealed class UserNotConfirmedException(string message = "User is not confirmed.")
    : IdentityBridgeException("UserNotConfirmedException", message, 400, "gcp-identityplatform");

public sealed class InvalidParameterException(string message = "Invalid parameter")
    : IdentityBridgeException("InvalidParameterException", message, 400, "bridge-validation");

public sealed class CodeMismatchException(string message = "Invalid verification code provided.")
    : IdentityBridgeException("CodeMismatchException", message, 400, "gcp-identityplatform");

public sealed class ExpiredCodeException(string message = "Verification code expired.")
    : IdentityBridgeException("ExpiredCodeException", message, 400, "gcp-identityplatform");

public sealed class ResourceNotFoundException(string message = "Resource not found.")
    : IdentityBridgeException("ResourceNotFoundException", message, 400, "gcp-identityplatform");

public sealed class AccessDeniedException(
    string message = "Control-plane DDL is disabled when AUTO_PROVISION_DEV=false; provision via //terraform/modules/identity-cognito-entra",
    string errorOrigin = "bridge-cpguard")
    : IdentityBridgeException("AccessDeniedException", message, 400, errorOrigin);

public sealed class UnauthorizedException(string message = "Invalid Bearer token")
    : IdentityBridgeException("UnauthorizedException", message, 401, "bridge-oauth2");

public sealed class ValidationException(string message)
    : IdentityBridgeException("ValidationException", message, 400, "bridge-validation");
