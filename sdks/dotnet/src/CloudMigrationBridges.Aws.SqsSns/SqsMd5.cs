using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;

namespace CloudMigrationBridges.Aws.SqsSns;

public sealed record SqsMessageAttributeValue(string DataType, string? StringValue = null, byte[]? BinaryValue = null)
{
    public static SqsMessageAttributeValue FromString(string value) => new("String", value, null);
    public static SqsMessageAttributeValue FromNumber(string value) => new("Number", value, null);
    public static SqsMessageAttributeValue FromBinary(byte[] value) => new("Binary", null, value);
}

public static class SqsMd5
{
    public static readonly IReadOnlyList<string> InternalPrefixes =
    [
        "_bridge_",
        "googclient_",
        "x-bridge-",
        "_t.",
        "_sqs_",
        "_dedup_id",
        "_dlq_",
    ];

    public const string InternalExactCeActorSubject = "ce-actorsubject";

    public static bool IsInternalSqsAttribute(string? name)
    {
        if (string.IsNullOrEmpty(name))
        {
            return false;
        }
        var lower = name.ToLowerInvariant();
        if (lower == InternalExactCeActorSubject)
        {
            return true;
        }
        foreach (var prefix in InternalPrefixes)
        {
            if (lower.StartsWith(prefix, StringComparison.Ordinal))
            {
                return true;
            }
        }
        return false;
    }

    public static Dictionary<string, T> StripInternalAttributes<T>(IReadOnlyDictionary<string, T>? attrs)
    {
        var output = new Dictionary<string, T>(StringComparer.Ordinal);
        if (attrs is null)
        {
            return output;
        }
        foreach (var (k, v) in attrs)
        {
            if (!IsInternalSqsAttribute(k))
            {
                output[k] = v;
            }
        }
        return output;
    }

    public static string Md5OfMessageBody(string? body)
    {
        var bytes = Encoding.UTF8.GetBytes(body ?? "");
        return Convert.ToHexString(MD5.HashData(bytes)).ToLowerInvariant();
    }

    public static string Md5OfMessageAttributes(IReadOnlyDictionary<string, SqsMessageAttributeValue>? attrs)
    {
        if (attrs is null || attrs.Count == 0)
        {
            return "";
        }
        var keys = attrs.Keys.Where(k => !IsInternalSqsAttribute(k)).OrderBy(k => k, StringComparer.Ordinal).ToList();
        if (keys.Count == 0)
        {
            return "";
        }
        using var ms = new MemoryStream();
        foreach (var key in keys)
        {
            var val = attrs[key];
            var dt = string.IsNullOrEmpty(val.DataType) ? "String" : val.DataType;
            WriteLenPrefixed(ms, Encoding.UTF8.GetBytes(key));
            WriteLenPrefixed(ms, Encoding.UTF8.GetBytes(dt));
            if (dt.StartsWith("Binary", StringComparison.Ordinal))
            {
                ms.WriteByte(2);
                WriteLenPrefixed(ms, val.BinaryValue ?? []);
            }
            else
            {
                ms.WriteByte(1);
                WriteLenPrefixed(ms, Encoding.UTF8.GetBytes(val.StringValue ?? ""));
            }
        }
        return Convert.ToHexString(MD5.HashData(ms.ToArray())).ToLowerInvariant();
    }

    private static void WriteLenPrefixed(MemoryStream ms, byte[] data)
    {
        Span<byte> len = stackalloc byte[4];
        BinaryPrimitives.WriteUInt32BigEndian(len, (uint)data.Length);
        ms.Write(len);
        ms.Write(data);
    }
}
