using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace GcpMigrationBridges.Genai.Bedrock.Aoai;

public sealed record ModelTarget(
    string SourceModel,
    string Publisher,
    string ModelId,
    string EndpointMode,
    string ResourcePath);

public static partial class GenAiRouting
{
    private static readonly HashSet<string> StrippedSchemaKeys = new(StringComparer.Ordinal)
    {
        "$schema",
        "$id",
        "$defs",
        "$comment",
        "additionalProperties",
        "strict",
    };

    [GeneratedRegex(@"^(?:(?:us|eu|apac)\.)?anthropic\.claude-.*$")]
    private static partial Regex ClaudeRegex();

    [GeneratedRegex(@"^(?:(?:us|eu|apac)\.)?(?:anthropic\.)?")]
    private static partial Regex ClaudePrefixRegex();

    [GeneratedRegex(@"^(?:amazon\.titan-embed-|cohere\.embed-|text-embedding-).*$")]
    private static partial Regex EmbedRegex();

    [GeneratedRegex(@"^(?:gpt-4o-mini|gpt-4\.1-mini|amazon\.nova-lite|amazon\.nova-micro).*$")]
    private static partial Regex FlashRegex();

    public static IReadOnlyDictionary<string, string> ParseModelRoutingMap(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            return new Dictionary<string, string>();
        }
        try
        {
            var parsed = JsonSerializer.Deserialize<Dictionary<string, string>>(raw);
            return parsed ?? new Dictionary<string, string>();
        }
        catch (Exception ex)
        {
            throw new ValidationException($"Invalid MODEL_ROUTING_MAP JSON: {ex.Message}");
        }
    }

    public static ModelTarget ResolveModelTarget(
        string rawModelId,
        string projectId = "e2e-project",
        string region = "us-central1",
        IReadOnlyDictionary<string, string>? routingMap = null,
        bool forceGeminiTranslation = false)
    {
        var model = Uri.UnescapeDataString(rawModelId ?? string.Empty).Trim();
        if (string.IsNullOrEmpty(model))
        {
            throw new ValidationException("modelId / deployment must not be empty");
        }
        var proj = string.IsNullOrWhiteSpace(projectId) ? "e2e-project" : projectId;
        var loc = string.IsNullOrWhiteSpace(region) ? "us-central1" : region;

        if (routingMap is not null && routingMap.TryGetValue(model, out var mapped) && !string.IsNullOrWhiteSpace(mapped))
        {
            mapped = mapped.Trim();
            if (mapped.StartsWith("projects/", StringComparison.Ordinal))
            {
                var colon = mapped.LastIndexOf(':');
                var mode = colon >= 0 ? mapped[(colon + 1)..] : "generateContent";
                var pub = mapped.Contains("/publishers/anthropic/", StringComparison.Ordinal) ? "anthropic" : "google";
                var modelsIdx = mapped.LastIndexOf("/models/", StringComparison.Ordinal);
                var tail = modelsIdx >= 0 ? mapped[(modelsIdx + 8)..] : mapped;
                var mId = tail.Contains(':', StringComparison.Ordinal) ? tail[..tail.IndexOf(':')] : tail;
                return new ModelTarget(model, pub, mId, mode, mapped);
            }
            return new ModelTarget(
                model,
                "google",
                mapped,
                "generateContent",
                $"projects/{proj}/locations/{loc}/publishers/google/models/{mapped}:generateContent");
        }

        if (ClaudeRegex().IsMatch(model))
        {
            if (forceGeminiTranslation)
            {
                return new ModelTarget(
                    model,
                    "google",
                    "gemini-2.5-pro",
                    "generateContent",
                    $"projects/{proj}/locations/{loc}/publishers/google/models/gemini-2.5-pro:generateContent");
            }
            var bare = ClaudePrefixRegex().Replace(model, string.Empty, 1);
            return new ModelTarget(
                model,
                "anthropic",
                bare,
                "rawPredict",
                $"projects/{proj}/locations/{loc}/publishers/anthropic/models/{bare}:rawPredict");
        }

        if (EmbedRegex().IsMatch(model))
        {
            return new ModelTarget(
                model,
                "google",
                "gemini-embedding-001",
                "predict",
                $"projects/{proj}/locations/{loc}/publishers/google/models/gemini-embedding-001:predict");
        }

        var targetModel = FlashRegex().IsMatch(model) ? "gemini-2.5-flash" : "gemini-2.5-pro";
        return new ModelTarget(
            model,
            "google",
            targetModel,
            "generateContent",
            $"projects/{proj}/locations/{loc}/publishers/google/models/{targetModel}:generateContent");
    }

    public static object? NormalizeToolSchema(object? schema)
    {
        if (schema is IEnumerable<object?> list && schema is not string && schema is not IDictionary<string, object?>)
        {
            return list.Select(NormalizeToolSchema).ToList();
        }
        if (schema is not IDictionary<string, object?> map)
        {
            return schema;
        }
        var output = new Dictionary<string, object?>(StringComparer.Ordinal);
        foreach (var (key, val) in map)
        {
            if (StrippedSchemaKeys.Contains(key))
            {
                continue;
            }
            if (key == "type" && val is IEnumerable<object?> types && val is not string)
            {
                var typeList = types.Select(t => t?.ToString() ?? string.Empty).ToList();
                if (typeList.Contains("null"))
                {
                    output["nullable"] = true;
                }
                var nonNull = typeList.FirstOrDefault(t => t != "null" && !string.IsNullOrEmpty(t));
                if (nonNull is not null)
                {
                    output["type"] = nonNull;
                }
                continue;
            }
            output[key] = NormalizeToolSchema(val);
        }
        return output;
    }

    public static string DeterministicToolUseId(int turn, int index, string fnName, string existingId = "")
    {
        if (!string.IsNullOrWhiteSpace(existingId))
        {
            return existingId.Trim();
        }
        var bytes = SHA256.HashData(Encoding.UTF8.GetBytes($"{turn}:{index}:{fnName}"));
        return "call_" + Convert.ToHexString(bytes).ToLowerInvariant()[..12];
    }

    public static int ResolveEmbeddingDimensions(string modelOrDeployment, int? dimensions = null)
    {
        if (dimensions.HasValue)
        {
            if (dimensions.Value <= 0 || dimensions.Value > 4096)
            {
                throw new ValidationException("dimensions must be between 1 and 4096");
            }
            return dimensions.Value;
        }
        var lower = Uri.UnescapeDataString(modelOrDeployment ?? string.Empty).Trim().ToLowerInvariant();
        if (lower.Contains("text-embedding-3-large", StringComparison.Ordinal))
        {
            return 3072;
        }
        if (lower.Contains("text-embedding-3-small", StringComparison.Ordinal) ||
            lower.Contains("text-embedding-ada-002", StringComparison.Ordinal))
        {
            return 1536;
        }
        return 768;
    }

    public static Dictionary<string, object?> RewriteAnthropicVersion(IDictionary<string, object?> payload)
    {
        var cloned = new Dictionary<string, object?>(payload, StringComparer.Ordinal);
        if (cloned.ContainsKey("anthropic_version") || cloned.ContainsKey("messages"))
        {
            cloned["anthropic_version"] = "vertex-2023-10-16";
        }
        return cloned;
    }
}
