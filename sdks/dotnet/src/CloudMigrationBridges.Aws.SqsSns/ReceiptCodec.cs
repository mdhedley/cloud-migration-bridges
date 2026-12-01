using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace CloudMigrationBridges.Aws.SqsSns;

public sealed record ReceiptPayload(string SubShortId, string LeaseUuid, long ExpiresEpochMs, string AckId);

public sealed class ReceiptCodec
{
    public const string Prefix = "AQEBv1.";
    private readonly byte[] _secret;

    private sealed class WirePayload
    {
        [JsonPropertyName("a")] public string A { get; set; } = "";
        [JsonPropertyName("e")] public long E { get; set; }
        [JsonPropertyName("l")] public string L { get; set; } = "";
        [JsonPropertyName("s")] public string S { get; set; } = "";
    }

    public ReceiptCodec(byte[] secret)
    {
        ArgumentNullException.ThrowIfNull(secret);
        if (secret.Length == 0)
        {
            throw new ArgumentException("Receipt HMAC secret must be non-empty.", nameof(secret));
        }
        _secret = (byte[])secret.Clone();
    }

    public ReceiptCodec(string secret) : this(Encoding.UTF8.GetBytes(secret))
    {
    }

    public string Encode(ReceiptPayload payload)
    {
        var raw = JsonSerializer.SerializeToUtf8Bytes(new WirePayload
        {
            A = payload.AckId,
            E = payload.ExpiresEpochMs,
            L = payload.LeaseUuid,
            S = payload.SubShortId,
        });
        var b64 = ToBase64Url(raw);
        var sig = Sign16Hex(b64);
        return $"{Prefix}{b64}.{sig}";
    }

    public ReceiptPayload Decode(string? handle, string expectedSubShortId = "")
    {
        if (string.IsNullOrEmpty(handle) || !handle.StartsWith(Prefix, StringComparison.Ordinal))
        {
            throw new ReceiptHandleIsInvalidException("ReceiptHandle must begin with AQEBv1.");
        }
        var rest = handle[Prefix.Length..];
        var dot = rest.IndexOf('.');
        if (dot <= 0)
        {
            throw new ReceiptHandleIsInvalidException("Malformed ReceiptHandle.");
        }
        var b64 = rest[..dot];
        var sig = rest[(dot + 1)..];
        if (sig.Length != 16)
        {
            throw new ReceiptHandleIsInvalidException("Invalid ReceiptHandle signature length.");
        }
        var expected = Sign16Hex(b64);
        if (!CryptographicOperations.FixedTimeEquals(Encoding.UTF8.GetBytes(sig), Encoding.UTF8.GetBytes(expected)))
        {
            throw new ReceiptHandleIsInvalidException("ReceiptHandle signature mismatch.");
        }
        WirePayload? doc;
        try
        {
            doc = JsonSerializer.Deserialize<WirePayload>(FromBase64Url(b64));
        }
        catch (Exception)
        {
            throw new ReceiptHandleIsInvalidException("Corrupt ReceiptHandle payload.");
        }
        if (doc is null || string.IsNullOrEmpty(doc.S) || string.IsNullOrEmpty(doc.A))
        {
            throw new ReceiptHandleIsInvalidException("Incomplete ReceiptHandle payload.");
        }
        if (!string.IsNullOrEmpty(expectedSubShortId) && !string.Equals(doc.S, expectedSubShortId, StringComparison.Ordinal))
        {
            throw new ReceiptHandleIsInvalidException("ReceiptHandle does not belong to this queue.");
        }
        return new ReceiptPayload(doc.S, doc.L, doc.E, doc.A);
    }

    private string Sign16Hex(string b64)
    {
        var mac = HMACSHA256.HashData(_secret, Encoding.ASCII.GetBytes(b64));
        return Convert.ToHexString(mac.AsSpan(0, 8)).ToLowerInvariant();
    }

    private static string ToBase64Url(byte[] data) =>
        Convert.ToBase64String(data).TrimEnd('=').Replace('+', '-').Replace('/', '_');

    private static byte[] FromBase64Url(string s)
    {
        var padded = s.Replace('-', '+').Replace('_', '/');
        padded += (padded.Length % 4) switch
        {
            2 => "==",
            3 => "=",
            _ => "",
        };
        return Convert.FromBase64String(padded);
    }
}
