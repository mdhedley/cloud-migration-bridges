namespace CloudMigrationBridges.Core;

public enum SchemaMode
{
    BilingualNative,
    StrictEnvelope,
}

public static class SchemaModeExtensions
{
    public const string EnvSchemaMode = "SCHEMA_MODE";
    public const string EnvDataMode = "DATA_MODE";
    public const string EnvMessageMode = "MESSAGE_MODE";

    public const string MetaBridgeMeta = "_bridge_meta";
    public const string MetaBridgeTypes = "_bridge_types";
    public const string MetaHeaderPrefix = "x-bridge-";
    public const string MetaHeaderSchemaMode = "x-bridge-schema-mode";
    public const string MetaHeaderActorToken = "X-Bridge-Actor-Token";
    public const string MetaHeaderAuditActor = "x-bridge-audit-actor";
    public const string MetaHeaderSourceOp = "x-bridge-source-op";
    public const string MetaHeaderEncoding = "x-bridge-encoding";
    public const string MetaHeaderVersion = "x-bridge-version";

    public static string ToWireValue(this SchemaMode mode) => mode switch
    {
        SchemaMode.BilingualNative => "BILINGUAL_NATIVE",
        SchemaMode.StrictEnvelope => "STRICT_ENVELOPE",
        _ => throw new ArgumentOutOfRangeException(nameof(mode), mode, "Unknown SchemaMode"),
    };

    public static SchemaMode ParseSchemaMode(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            return SchemaMode.BilingualNative;
        }
        return raw.Trim().ToUpperInvariant() switch
        {
            "BILINGUAL_NATIVE" => SchemaMode.BilingualNative,
            "STRICT_ENVELOPE" => SchemaMode.StrictEnvelope,
            _ => throw new ArgumentException(
                $"invalid schema mode \"{raw}\" (expected BILINGUAL_NATIVE or STRICT_ENVELOPE)",
                nameof(raw)),
        };
    }

    public static SchemaMode FromEnvironment(Func<string, string?>? lookup = null)
    {
        var getter = lookup ?? Environment.GetEnvironmentVariable;
        foreach (var key in new[] { EnvSchemaMode, EnvDataMode, EnvMessageMode })
        {
            var raw = getter(key);
            if (!string.IsNullOrWhiteSpace(raw))
            {
                try
                {
                    return ParseSchemaMode(raw);
                }
                catch (ArgumentException ex)
                {
                    throw new ArgumentException($"{key}: {ex.Message}", ex);
                }
            }
        }
        return SchemaMode.BilingualNative;
    }

    public static bool IsBridgeMetadataKey(string? key)
    {
        if (key is null)
        {
            return false;
        }
        if (key == MetaBridgeMeta || key == MetaBridgeTypes)
        {
            return true;
        }
        return key.StartsWith(MetaHeaderPrefix, StringComparison.OrdinalIgnoreCase);
    }

    public static string FormatBridgeHeader(string? name)
    {
        var lower = (name ?? string.Empty).Trim().ToLowerInvariant();
        if (lower.StartsWith(MetaHeaderPrefix, StringComparison.Ordinal))
        {
            lower = lower[MetaHeaderPrefix.Length..];
        }
        return MetaHeaderPrefix + lower;
    }

    public static Dictionary<string, TValue> StripBridgeMetadata<TValue>(
        IReadOnlyDictionary<string, TValue> input)
    {
        ArgumentNullException.ThrowIfNull(input);
        var output = new Dictionary<string, TValue>(input.Count, StringComparer.Ordinal);
        foreach (var (k, v) in input)
        {
            if (!IsBridgeMetadataKey(k))
            {
                output[k] = v;
            }
        }
        return output;
    }
}
