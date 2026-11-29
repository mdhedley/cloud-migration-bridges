using Grpc.Core;

namespace GcpMigrationBridges.Azure.EventGrid;

public class EventGridBridgeException : Exception
{
    public string ErrorCode { get; }
    public int StatusCode { get; }

    public EventGridBridgeException(string message, string errorCode = "InternalServerError", int statusCode = 500, Exception? innerException = null)
        : base(message, innerException)
    {
        ErrorCode = errorCode;
        StatusCode = statusCode;
    }

    internal static EventGridBridgeException MapRpcException(RpcException ex) =>
        ex.StatusCode switch
        {
            Grpc.Core.StatusCode.InvalidArgument => new EventGridValidationException(ex.Message, ex),
            Grpc.Core.StatusCode.NotFound => new EventGridResourceNotFoundException(ex.Message, ex),
            Grpc.Core.StatusCode.Unauthenticated => new EventGridUnauthorizedException(ex.Message, ex),
            Grpc.Core.StatusCode.PermissionDenied => new EventGridForbiddenException(ex.Message, ex),
            Grpc.Core.StatusCode.ResourceExhausted => new EventGridTransientException(ex.Message, "TooManyRequests", 429, ex),
            Grpc.Core.StatusCode.Unavailable or Grpc.Core.StatusCode.DeadlineExceeded or Grpc.Core.StatusCode.Aborted =>
                new EventGridTransientException(ex.Message, "ServiceUnavailable", 503, ex),
            _ => new EventGridBridgeException(ex.Message, "InternalServerError", 500, ex),
        };
}

public sealed class EventGridValidationException(string message, Exception? inner = null)
    : EventGridBridgeException(message, "BadRequest", 400, inner);

public sealed class EventGridPayloadTooLargeException(string message, Exception? inner = null)
    : EventGridBridgeException(message, "PayloadTooLarge", 413, inner);

public sealed class EventGridResourceNotFoundException(string message, Exception? inner = null)
    : EventGridBridgeException(message, "ResourceNotFound", 404, inner);

public sealed class EventGridUnauthorizedException(string message, Exception? inner = null)
    : EventGridBridgeException(message, "Unauthorized", 401, inner);

public sealed class EventGridForbiddenException(string message, Exception? inner = null)
    : EventGridBridgeException(message, "Forbidden", 403, inner);

public sealed class EventGridTokenLostException(string message = "Lock token has expired or is invalid.")
    : EventGridBridgeException(message, "TokenLost", 404);

public sealed class EventGridTransientException(string message, string code = "ServiceUnavailable", int statusCode = 503, Exception? inner = null)
    : EventGridBridgeException(message, code, statusCode, inner);
