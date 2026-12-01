using Grpc.Core;

namespace CloudMigrationBridges.Azure.ServiceBus;

public class ServiceBusBridgeException : Exception
{
    public string Code { get; }
    public int StatusCode { get; }

    public ServiceBusBridgeException(string code, string message, int statusCode = 400, Exception? inner = null)
        : base($"{code}: {message}", inner)
    {
        Code = code;
        StatusCode = statusCode;
    }
}

public sealed class MessagingEntityNotFoundException(string message = "Messaging entity not found.", Exception? inner = null)
    : ServiceBusBridgeException("MessagingEntityNotFound", message, 404, inner);

public sealed class MessagingEntityAlreadyExistsException(string message = "Messaging entity already exists.", Exception? inner = null)
    : ServiceBusBridgeException("MessagingEntityAlreadyExists", message, 409, inner);

public sealed class MessageLockLostException(string message = "The lock supplied is invalid or expired.", Exception? inner = null)
    : ServiceBusBridgeException("MessageLockLost", message, 410, inner);

public sealed class MessageSizeExceededException(string message = "Message or batch size exceeded.", Exception? inner = null)
    : ServiceBusBridgeException("MessageSizeExceeded", message, 413, inner);

public sealed class PopReceiptMismatchException(string message = "The specified pop receipt did not match.", Exception? inner = null)
    : ServiceBusBridgeException("PopReceiptMismatch", message, 400, inner);

public sealed class UnauthorizedAccessException(string message = "Unauthorized access.", Exception? inner = null)
    : ServiceBusBridgeException("UnauthorizedAccess", message, 403, inner);

public sealed class ServiceBusyException(string message = "Service busy.", Exception? inner = null)
    : ServiceBusBridgeException("ServiceBusy", message, 503, inner);

public sealed class ServiceTimeoutException(string message = "Service operation timed out.", Exception? inner = null)
    : ServiceBusBridgeException("ServiceTimeout", message, 504, inner);

public sealed class InvalidArgumentException(string message = "Invalid argument.", Exception? inner = null)
    : ServiceBusBridgeException("InvalidArgument", message, 400, inner);

public static class PubSubErrorMapper
{
    public static bool IsAlreadyExists(Exception ex)
    {
        if (ex is MessagingEntityAlreadyExistsException) return true;
        if (ex is RpcException rpc && rpc.StatusCode == StatusCode.AlreadyExists) return true;
        return ex.InnerException is not null && IsAlreadyExists(ex.InnerException);
    }

    public static Exception Map(Exception ex)
    {
        if (ex is ServiceBusBridgeException) return ex;
        if (ex is RpcException rpc)
        {
            return rpc.StatusCode switch
            {
                StatusCode.NotFound => new MessagingEntityNotFoundException(rpc.Status.Detail, rpc),
                StatusCode.AlreadyExists => new MessagingEntityAlreadyExistsException(rpc.Status.Detail, rpc),
                StatusCode.PermissionDenied or StatusCode.Unauthenticated => new UnauthorizedAccessException(rpc.Status.Detail, rpc),
                StatusCode.InvalidArgument => new InvalidArgumentException(rpc.Status.Detail, rpc),
                StatusCode.DeadlineExceeded => new ServiceTimeoutException(rpc.Status.Detail, rpc),
                StatusCode.ResourceExhausted or StatusCode.Unavailable => new ServiceBusyException(rpc.Status.Detail, rpc),
                StatusCode.FailedPrecondition => new MessageLockLostException(rpc.Status.Detail, rpc),
                _ => rpc,
            };
        }
        return ex.InnerException is RpcException innerRpc ? Map(innerRpc) : ex;
    }
}
