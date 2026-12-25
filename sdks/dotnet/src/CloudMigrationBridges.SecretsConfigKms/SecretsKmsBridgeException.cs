namespace CloudMigrationBridges.SecretsConfigKms;

public sealed class SecretsKmsBridgeException : Exception
{
    public string Code { get; }
    public int StatusCode { get; }

    public SecretsKmsBridgeException(string code, string message, int statusCode = 400, Exception? inner = null)
        : base($"{code}: {message}", inner)
    {
        Code = code;
        StatusCode = statusCode;
    }
}
