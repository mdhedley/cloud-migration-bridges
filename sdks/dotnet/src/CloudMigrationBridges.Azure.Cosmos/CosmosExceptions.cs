using System.Net;
using Microsoft.Azure.Cosmos;

namespace CloudMigrationBridges.Azure.Cosmos;

public class CosmosBridgeException : CosmosException
{
    public int SubstatusCode => base.SubStatusCode;
    public string ErrorOrigin { get; }

    public CosmosBridgeException(HttpStatusCode statusCode, string message, int substatusCode = 0, string errorOrigin = "")
        : base(message, statusCode, substatusCode, Guid.NewGuid().ToString("D"), 1.0)
    {
        ErrorOrigin = errorOrigin ?? string.Empty;
    }
}

public sealed class CosmosBadRequestException(string message, int substatusCode = 0, string errorOrigin = "")
    : CosmosBridgeException(HttpStatusCode.BadRequest, message, substatusCode, errorOrigin);

public sealed class CosmosNotFoundException(string message, int substatusCode = 0, string errorOrigin = "")
    : CosmosBridgeException(HttpStatusCode.NotFound, message, substatusCode, errorOrigin);

public sealed class CosmosConflictException(string message)
    : CosmosBridgeException(HttpStatusCode.Conflict, message);

public sealed class CosmosPreconditionFailedException(string message, string errorOrigin = "")
    : CosmosBridgeException(HttpStatusCode.PreconditionFailed, message, 0, errorOrigin);

public sealed class CosmosPayloadTooLargeException(string message)
    : CosmosBridgeException(HttpStatusCode.RequestEntityTooLarge, message);

public sealed record CosmosBatchResultEntry(int StatusCode, string? ETag);

public sealed class CosmosBatchFailedException : CosmosBridgeException
{
    public IReadOnlyList<CosmosBatchResultEntry> Results { get; }

    public CosmosBatchFailedException(HttpStatusCode statusCode, string message, IReadOnlyList<CosmosBatchResultEntry> results)
        : base(statusCode, message)
    {
        Results = results;
    }
}
