namespace CloudMigrationBridges.Aws.DynamoDb;

public sealed record CancellationReason(
    string Code,
    string Message = "",
    IReadOnlyDictionary<string, DynamoAttributeValue>? Item = null);

public class DynamoDbBridgeException(
    string errorCode,
    string message,
    int httpStatus = 400,
    IReadOnlyDictionary<string, DynamoAttributeValue>? item = null,
    IReadOnlyList<CancellationReason>? cancellationReasons = null,
    string errorOrigin = "")
    : Exception($"{errorCode}: {message}")
{
    public string ErrorCode { get; } = errorCode;
    public int HttpStatus { get; } = httpStatus;
    public IReadOnlyDictionary<string, DynamoAttributeValue>? Item { get; } = item;
    public IReadOnlyList<CancellationReason> CancellationReasons { get; } = cancellationReasons ?? [];
    public string ErrorOrigin { get; } = errorOrigin ?? string.Empty;
}

public sealed class ValidationException(string message, string errorOrigin = "")
    : DynamoDbBridgeException("ValidationException", message, 400, errorOrigin: errorOrigin);

public sealed class ConditionalCheckFailedException(
    string message = "The conditional request failed",
    IReadOnlyDictionary<string, DynamoAttributeValue>? item = null,
    string errorOrigin = "")
    : DynamoDbBridgeException("ConditionalCheckFailedException", message, 400, item, errorOrigin: errorOrigin);

public sealed class TransactionCanceledException(
    string message = "Transaction cancelled",
    IReadOnlyList<CancellationReason>? reasons = null)
    : DynamoDbBridgeException("TransactionCanceledException", message, 400, null, reasons);

public sealed class IdempotentParameterMismatchException(
    string message = "ClientRequestToken reused with different parameters")
    : DynamoDbBridgeException("IdempotentParameterMismatchException", message, 400);
