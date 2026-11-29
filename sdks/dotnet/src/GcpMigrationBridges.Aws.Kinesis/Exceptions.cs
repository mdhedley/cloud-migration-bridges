using Grpc.Core;

namespace GcpMigrationBridges.Aws.Kinesis;

public class KinesisBridgeException : Exception
{
    public string Code { get; }
    public int StatusCode { get; }

    public KinesisBridgeException(string code, string message, int statusCode = 400, Exception? innerException = null)
        : base($"{code}: {message}", innerException)
    {
        Code = code;
        StatusCode = statusCode;
    }

    internal static KinesisBridgeException MapGcpException(Exception ex)
    {
        if (ex is KinesisBridgeException kbe)
        {
            return kbe;
        }
        if (ex is RpcException rpc)
        {
            return rpc.StatusCode switch
            {
                Grpc.Core.StatusCode.NotFound => new KinesisResourceNotFoundException(rpc.Status.Detail, rpc),
                Grpc.Core.StatusCode.AlreadyExists => new KinesisResourceInUseException(rpc.Status.Detail, rpc),
                Grpc.Core.StatusCode.PermissionDenied or Grpc.Core.StatusCode.Unauthenticated => new KinesisAccessDeniedException(rpc.Status.Detail, rpc),
                Grpc.Core.StatusCode.InvalidArgument or Grpc.Core.StatusCode.FailedPrecondition => new KinesisInvalidArgumentException(rpc.Status.Detail, rpc),
                Grpc.Core.StatusCode.ResourceExhausted => new KinesisProvisionedThroughputExceededException(rpc.Status.Detail, rpc),
                Grpc.Core.StatusCode.Unavailable or Grpc.Core.StatusCode.DeadlineExceeded or Grpc.Core.StatusCode.Aborted or Grpc.Core.StatusCode.Internal =>
                    new KinesisTransientServiceException("ServiceUnavailable", rpc.Status.Detail, rpc),
                _ => new KinesisTransientServiceException("InternalFailure", rpc.Status.Detail, rpc),
            };
        }
        return new KinesisTransientServiceException("InternalFailure", ex.Message, ex);
    }
}

public sealed class KinesisValidationException : KinesisBridgeException
{
    public KinesisValidationException(string message)
        : base("ValidationException", message, 400)
    {
    }
}

public sealed class KinesisInvalidArgumentException : KinesisBridgeException
{
    public KinesisInvalidArgumentException(string message, Exception? innerException = null)
        : base("InvalidArgumentException", message, 400, innerException)
    {
    }
}

public sealed class KinesisResourceNotFoundException : KinesisBridgeException
{
    public KinesisResourceNotFoundException(string message = "Stream or consumer was not found.", Exception? innerException = null)
        : base("ResourceNotFoundException", message, 400, innerException)
    {
    }
}

public sealed class KinesisResourceInUseException : KinesisBridgeException
{
    public KinesisResourceInUseException(string message = "Resource is already in use.", Exception? innerException = null)
        : base("ResourceInUseException", message, 400, innerException)
    {
    }
}

public sealed class KinesisExpiredIteratorException : KinesisBridgeException
{
    public KinesisExpiredIteratorException(string message = "ShardIterator has expired.")
        : base("ExpiredIteratorException", message, 400)
    {
    }
}

public sealed class KinesisProvisionedThroughputExceededException : KinesisBridgeException
{
    public KinesisProvisionedThroughputExceededException(string message = "Rate exceeded.", Exception? innerException = null)
        : base("ProvisionedThroughputExceededException", message, 400, innerException)
    {
    }
}

public sealed class KinesisAccessDeniedException : KinesisBridgeException
{
    public KinesisAccessDeniedException(string message = "Access denied.", Exception? innerException = null)
        : base("AccessDeniedException", message, 400, innerException)
    {
    }
}

public sealed class KinesisTransientServiceException : KinesisBridgeException
{
    public KinesisTransientServiceException(string code, string message, Exception? innerException = null)
        : base(code, message, 503, innerException)
    {
    }
}
