using Grpc.Core;

namespace GcpMigrationBridges.Azure.EventHubs;

public class EventHubsBridgeException : Exception
{
    public string ErrorCode { get; }
    public int StatusCode { get; }

    public EventHubsBridgeException(string errorCode, string message, int statusCode, Exception? innerException = null)
        : base($"{errorCode}: {message}", innerException)
    {
        ErrorCode = errorCode;
        StatusCode = statusCode;
    }
}

public sealed class MessagingEntityNotFoundException(string message, Exception? inner = null)
    : EventHubsBridgeException("MessagingEntityNotFound", message, 404, inner);

public sealed class MessagingEntityAlreadyExistsException(string message, Exception? inner = null)
    : EventHubsBridgeException("MessagingEntityAlreadyExists", message, 409, inner);

public sealed class MessageSizeExceededException(string message)
    : EventHubsBridgeException("MessageSizeExceeded", message, 413);

public sealed class UnauthorizedAccessException(string message, Exception? inner = null)
    : EventHubsBridgeException("UnauthorizedAccess", message, 403, inner);

public sealed class ServiceBusyException(string message, Exception? inner = null)
    : EventHubsBridgeException("ServiceBusy", message, 503, inner);

public sealed class ServiceTimeoutException(string message, Exception? inner = null)
    : EventHubsBridgeException("ServiceTimeout", message, 504, inner);

public sealed class InvalidArgumentException(string message, Exception? inner = null)
    : EventHubsBridgeException("InvalidArgument", message, 400, inner);

public static class EventHubsErrorMapper
{
    public static EventHubsBridgeException Map(Exception ex)
    {
        if (ex is EventHubsBridgeException mapped)
        {
            return mapped;
        }
        if (ex is RpcException rpc)
        {
            return rpc.StatusCode switch
            {
                Grpc.Core.StatusCode.NotFound => new MessagingEntityNotFoundException(rpc.Status.Detail, rpc),
                Grpc.Core.StatusCode.AlreadyExists => new MessagingEntityAlreadyExistsException(rpc.Status.Detail, rpc),
                Grpc.Core.StatusCode.InvalidArgument or Grpc.Core.StatusCode.OutOfRange => new InvalidArgumentException(rpc.Status.Detail, rpc),
                Grpc.Core.StatusCode.PermissionDenied or Grpc.Core.StatusCode.Unauthenticated => new UnauthorizedAccessException(rpc.Status.Detail, rpc),
                Grpc.Core.StatusCode.ResourceExhausted or Grpc.Core.StatusCode.Unavailable or Grpc.Core.StatusCode.Aborted or Grpc.Core.StatusCode.Internal => new ServiceBusyException(rpc.Status.Detail, rpc),
                Grpc.Core.StatusCode.DeadlineExceeded => new ServiceTimeoutException(rpc.Status.Detail, rpc),
                _ => new EventHubsBridgeException(rpc.StatusCode.ToString(), rpc.Status.Detail, 500, rpc),
            };
        }
        return new EventHubsBridgeException("EventHubsError", ex.Message, 500, ex);
    }
}
