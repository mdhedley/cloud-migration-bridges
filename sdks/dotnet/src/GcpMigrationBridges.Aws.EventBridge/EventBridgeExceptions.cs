using Grpc.Core;

namespace GcpMigrationBridges.Aws.EventBridge;

public class EventBridgeBridgeException : Exception
{
    public string Code { get; }
    public int StatusCode { get; }

    public EventBridgeBridgeException(string code, string message, int statusCode = 400, Exception? innerException = null)
        : base($"{code}: {message}", innerException)
    {
        Code = code;
        StatusCode = statusCode;
    }
}

public sealed class ValidationException : EventBridgeBridgeException
{
    public ValidationException(string message) : base("ValidationException", message, 400) { }
}

public sealed class InvalidEventPatternException : EventBridgeBridgeException
{
    public InvalidEventPatternException(string message) : base("InvalidEventPatternException", message, 400) { }
}

public sealed class ResourceNotFoundException : EventBridgeBridgeException
{
    public ResourceNotFoundException(string message) : base("ResourceNotFoundException", message, 400) { }
}

public sealed class AccessDeniedException : EventBridgeBridgeException
{
    public AccessDeniedException(string message) : base("AccessDeniedException", message, 403) { }
}

public sealed class TransientServiceException : EventBridgeBridgeException
{
    public TransientServiceException(string code, string message, Exception? innerException = null)
        : base(code, message, 503, innerException) { }
}

public static class PubSubErrorMapper
{
    public static Exception Map(Exception ex)
    {
        if (ex is EventBridgeBridgeException)
        {
            return ex;
        }
        if (ex is RpcException rpc)
        {
            return rpc.StatusCode switch
            {
                StatusCode.NotFound => new ResourceNotFoundException(rpc.Status.Detail),
                StatusCode.PermissionDenied or StatusCode.Unauthenticated => new AccessDeniedException(rpc.Status.Detail),
                StatusCode.InvalidArgument or StatusCode.FailedPrecondition => new ValidationException(rpc.Status.Detail),
                StatusCode.Unavailable or StatusCode.DeadlineExceeded or StatusCode.Internal or StatusCode.ResourceExhausted or StatusCode.Aborted =>
                    new TransientServiceException("ServiceUnavailable", rpc.Status.Detail, rpc),
                _ => new TransientServiceException("InternalException", rpc.Status.Detail, rpc),
            };
        }
        return ex;
    }
}
