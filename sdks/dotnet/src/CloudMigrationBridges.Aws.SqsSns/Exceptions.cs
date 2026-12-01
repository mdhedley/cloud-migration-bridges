using Grpc.Core;

namespace CloudMigrationBridges.Aws.SqsSns;

public class SqsSnsBridgeException : Exception
{
    public string Code { get; }
    public int StatusCode { get; }

    public SqsSnsBridgeException(string code, string message, int statusCode = 400, Exception? inner = null)
        : base($"{code}: {message}", inner)
    {
        Code = code;
        StatusCode = statusCode;
    }
}

public sealed class InvalidParameterValueException(string message)
    : SqsSnsBridgeException("InvalidParameterValue", message, 400);

public sealed class BatchEntryIdsNotDistinctException(string message = "Batch entry Ids must be distinct.")
    : SqsSnsBridgeException("BatchEntryIdsNotDistinct", message, 400);

public sealed class BatchRequestTooLongException(string message = "Batch request exceeds 262144 bytes.")
    : SqsSnsBridgeException("BatchRequestTooLong", message, 400);

public sealed class EmptyBatchRequestException()
    : SqsSnsBridgeException("EmptyBatchRequest", "Batch request must contain at least one entry.", 400);

public sealed class TooManyEntriesInBatchRequestException()
    : SqsSnsBridgeException("TooManyEntriesInBatchRequest", "Batch request must not exceed 10 entries.", 400);

public sealed class QueueDoesNotExistException(string message = "The specified queue does not exist.")
    : SqsSnsBridgeException("AWS.SimpleQueueService.NonExistentQueue", message, 400);

public sealed class TopicNotFoundException(string message = "Topic does not exist.")
    : SqsSnsBridgeException("NotFound", message, 404);

public sealed class ReceiptHandleIsInvalidException(string message = "The input receipt handle is invalid.")
    : SqsSnsBridgeException("ReceiptHandleIsInvalid", message, 400);

public sealed class PurgeQueueInProgressException()
    : SqsSnsBridgeException(
        "AWS.SimpleQueueService.PurgeQueueInProgress",
        "Only one PurgeQueue operation is allowed every 60 seconds.",
        403);

public sealed class AccessDeniedException(string message = "Access denied.")
    : SqsSnsBridgeException("AccessDenied", message, 403);

public sealed class TransientServiceException(string code, string message, Exception? inner = null)
    : SqsSnsBridgeException(code, message, 503, inner);

public static class PubSubErrorMapper
{
    public static Exception Map(Exception ex, bool isSns = false)
    {
        if (ex is SqsSnsBridgeException)
        {
            return ex;
        }
        if (ex is RpcException rpc)
        {
            return rpc.StatusCode switch
            {
                StatusCode.NotFound => isSns
                    ? new TopicNotFoundException(rpc.Message)
                    : new QueueDoesNotExistException(rpc.Message),
                StatusCode.PermissionDenied or StatusCode.Unauthenticated => new AccessDeniedException(rpc.Message),
                StatusCode.InvalidArgument or StatusCode.FailedPrecondition =>
                    new InvalidParameterValueException(rpc.Message),
                StatusCode.Unavailable or StatusCode.DeadlineExceeded or StatusCode.Internal
                    or StatusCode.ResourceExhausted or StatusCode.Aborted =>
                    new TransientServiceException("ServiceUnavailable", rpc.Message, rpc),
                _ => new TransientServiceException("InternalError", rpc.Message, rpc),
            };
        }
        return ex;
    }
}
