namespace GcpMigrationBridges.Genai.Bedrock.Aoai;

public class GenAiBridgeException : Exception
{
    public string Code { get; }
    public int StatusCode { get; }
    public string ErrorOrigin { get; }
    public int? RetryAfter { get; }

    public GenAiBridgeException(
        string code,
        string message,
        int statusCode = 400,
        string errorOrigin = "bridge-validation",
        int? retryAfter = null)
        : base($"{code}: {message}")
    {
        Code = code;
        StatusCode = statusCode;
        ErrorOrigin = errorOrigin;
        RetryAfter = retryAfter;
    }
}

public sealed class ValidationException : GenAiBridgeException
{
    public ValidationException(string message = "Invalid request parameters")
        : base("ValidationException", message, 400, "bridge-validation")
    {
    }
}

public sealed class ThrottlingException : GenAiBridgeException
{
    public ThrottlingException(
        string message = "Rate limit exceeded by Vertex AI Dynamic Shared Quota",
        int retryAfter = 1)
        : base("ThrottlingException", message, 429, "gcp-quota", retryAfter)
    {
    }
}

public sealed class ContentFilterException : GenAiBridgeException
{
    public string Category { get; }

    public ContentFilterException(
        string message = "The response was filtered due to the prompt triggering Google Cloud Model Armor safety policy (ResponsibleAIPolicyViolation: jailbreak detected).",
        string category = "jailbreak")
        : base("content_filter", message, 400, "gcp-model-armor")
    {
        Category = category;
    }

    public Dictionary<string, object> ToAoaiErrorPayload() => new()
    {
        ["error"] = new Dictionary<string, object>
        {
            ["message"] = Message,
            ["type"] = "invalid_request_error",
            ["param"] = "prompt",
            ["code"] = "content_filter",
            ["status"] = 400,
            ["innererror"] = new Dictionary<string, object>
            {
                ["code"] = "ResponsibleAIPolicyViolation",
                ["content_filter_result"] = new Dictionary<string, object>
                {
                    [Category] = new Dictionary<string, object> { ["filtered"] = true, ["detected"] = true },
                },
            },
        },
    };
}

public sealed class RateLimitException : GenAiBridgeException
{
    public RateLimitException(
        string message = "Requests to the Vertex AI backend exceeded quota.",
        int retryAfter = 1)
        : base("rate_limit_exceeded", message, 429, "gcp-quota", retryAfter)
    {
    }
}
