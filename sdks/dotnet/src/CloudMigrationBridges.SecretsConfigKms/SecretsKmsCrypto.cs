using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace CloudMigrationBridges.SecretsConfigKms;

public static partial class SecretsKmsCrypto
{
    private static readonly byte[] GkmsMagic = Encoding.Latin1.GetBytes("GKMS\u0001");

    public const int MinRecoveryWindowDays = 7;
    public const int MaxRecoveryWindowDays = 30;
    public const int DefaultRecoveryWindowDays = 30;

    [GeneratedRegex("-[A-Za-z0-9]{6}$")]
    private static partial Regex ArnSuffixRegex();

    public static int ValidateDeleteSecretWindow(bool forceDelete, int? recoveryWindowInDays = null)
    {
        if (forceDelete)
        {
            if (recoveryWindowInDays.HasValue)
            {
                throw new ArgumentException("Cannot specify both ForceDeleteWithoutRecovery and RecoveryWindowInDays");
            }
            return 0;
        }
        if (!recoveryWindowInDays.HasValue)
        {
            return DefaultRecoveryWindowDays;
        }
        int days = recoveryWindowInDays.Value;
        if (days < MinRecoveryWindowDays || days > MaxRecoveryWindowDays)
        {
            throw new ArgumentException($"RecoveryWindowInDays must be between {MinRecoveryWindowDays} and {MaxRecoveryWindowDays}");
        }
        return days;
    }

    public static string ResolveSecretVersionRef(
        string? versionId,
        string? versionStage,
        IReadOnlyList<string>? enabledVersions = null)
    {
        string vid = (versionId ?? string.Empty).Trim();
        if (vid.Length > 0) return vid;

        string stage = (versionStage ?? string.Empty).Trim();
        if (stage.Length == 0 || string.Equals(stage, "AWSCURRENT", StringComparison.Ordinal))
        {
            return "latest";
        }
        if (string.Equals(stage, "AWSPREVIOUS", StringComparison.Ordinal))
        {
            var unique = new HashSet<int>();
            if (enabledVersions is not null)
            {
                foreach (string raw in enabledVersions)
                {
                    if (string.IsNullOrWhiteSpace(raw)) continue;
                    string trimmed = raw.Trim();
                    int slash = trimmed.LastIndexOf('/');
                    string seg = slash >= 0 ? trimmed[(slash + 1)..] : trimmed;
                    if (int.TryParse(seg, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out int n) && n > 0)
                    {
                        unique.Add(n);
                    }
                }
            }
            if (unique.Count < 2)
            {
                throw new InvalidOperationException("ResourceNotFoundException: no AWSPREVIOUS version exists");
            }
            var sorted = unique.OrderByDescending(x => x).ToList();
            return sorted[1].ToString(System.Globalization.CultureInfo.InvariantCulture);
        }
        var sb = new StringBuilder("stage-");
        foreach (char c in stage.ToLowerInvariant())
        {
            sb.Append((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c is '-' or '_' ? c : '-');
        }
        return sb.ToString();
    }

    public static (string AwsName, string GcpId) NormalizeSecretName(string raw)
    {
        string s = (raw ?? string.Empty).Trim();
        const string marker = ":secret:";
        if (s.StartsWith("arn:aws:secretsmanager:", StringComparison.Ordinal))
        {
            int idx = s.IndexOf(marker, StringComparison.Ordinal);
            if (idx >= 0)
            {
                s = ArnSuffixRegex().Replace(s[(idx + marker.Length)..], "");
            }
        }
        string gcpId = s.TrimStart('/').Replace("/", "_--_");
        return (s, gcpId);
    }

    public static string AppConfigSecretId(string key, string? label = null)
    {
        ArgumentNullException.ThrowIfNull(key);

        static string Encode(string raw)
        {
            var sb = new StringBuilder(raw.Length);
            foreach (Rune rune in raw.EnumerateRunes())
            {
                int cp = rune.Value;
                if ((cp >= '0' && cp <= '9') ||
                    (cp >= 'A' && cp <= 'Z') ||
                    (cp >= 'a' && cp <= 'z') ||
                    cp == '-' ||
                    cp == '_')
                {
                    sb.Append((char)cp);
                }
                else
                {
                    sb.Append('_');
                    sb.Append(cp.ToString("x2", System.Globalization.CultureInfo.InvariantCulture));
                    sb.Append('_');
                }
            }
            return sb.ToString();
        }

        string lblPart = !string.IsNullOrEmpty(label) ? $"__lbl__{Encode(label)}" : "__nolbl__";
        string sid = $"appconfig_--_{Encode(key)}{lblPart}";
        if (sid.Length <= 255)
        {
            return sid;
        }

        byte[] hash = SHA256.HashData(Encoding.UTF8.GetBytes($"{key}\0{label ?? string.Empty}"));
        string digest = Convert.ToHexString(hash).ToLowerInvariant()[..16];
        return $"{sid[..230]}__{digest}";
    }

    private static readonly JsonSerializerOptions JcsOptions = new()
    {
        Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
    };

    private static void AppendJcsString(StringBuilder sb, string s)
    {
        sb.Append('"');
        int start = 0;
        for (int i = 0; i < s.Length; i++)
        {
            if (char.IsHighSurrogate(s[i]) && i + 1 < s.Length && char.IsLowSurrogate(s[i + 1]))
            {
                if (i > start)
                {
                    string chunk = JsonSerializer.Serialize(s[start..i], JcsOptions);
                    sb.Append(chunk, 1, chunk.Length - 2);
                }
                sb.Append(s[i]).Append(s[i + 1]);
                i++;
                start = i + 1;
            }
        }
        if (start < s.Length)
        {
            string chunk = JsonSerializer.Serialize(s[start..], JcsOptions);
            sb.Append(chunk, 1, chunk.Length - 2);
        }
        sb.Append('"');
    }

    public static byte[] CanonicalAad(IDictionary<string, string>? ctx)
    {
        if (ctx is null || ctx.Count == 0) return Array.Empty<byte>();
        var ordered = ctx.OrderBy(kv => kv.Key, StringComparer.Ordinal).ToList();
        var sb = new StringBuilder("{");
        for (int i = 0; i < ordered.Count; i++)
        {
            if (i > 0) sb.Append(',');
            AppendJcsString(sb, ordered[i].Key);
            sb.Append(':');
            AppendJcsString(sb, ordered[i].Value);
        }
        sb.Append('}');
        return Encoding.UTF8.GetBytes(sb.ToString());
    }

    public static byte[] WrapGkms(string keyName, ReadOnlySpan<byte> ciphertext)
    {
        byte[] hdr = Encoding.UTF8.GetBytes(keyName + "|");
        byte[] outBuf = new byte[GkmsMagic.Length + hdr.Length + ciphertext.Length];
        GkmsMagic.CopyTo(outBuf, 0);
        hdr.CopyTo(outBuf, GkmsMagic.Length);
        ciphertext.CopyTo(outBuf.AsSpan(GkmsMagic.Length + hdr.Length));
        return outBuf;
    }

    public static (string KeyName, byte[] Ciphertext) UnwrapGkms(ReadOnlySpan<byte> blob)
    {
        if (blob.Length <= GkmsMagic.Length || !blob[..GkmsMagic.Length].SequenceEqual(GkmsMagic))
            throw new FormatException("InvalidCiphertextException: missing GKMS magic");
        var rest = blob[GkmsMagic.Length..];
        int sep = rest.IndexOf((byte)'|');
        if (sep <= 0 || sep >= rest.Length - 1)
            throw new FormatException("InvalidCiphertextException: malformed GKMS envelope");
        string key = Encoding.UTF8.GetString(rest[..sep]);
        byte[] ct = rest[(sep + 1)..].ToArray();
        return (key, ct);
    }

    public static JsonDocument ParseJsonObjectPayload(string? raw)
    {
        string trimmed = (raw ?? string.Empty).Trim();
        if (trimmed.Length == 0)
        {
            return JsonDocument.Parse("{}");
        }
        JsonDocument doc;
        try
        {
            doc = JsonDocument.Parse(trimmed);
        }
        catch (JsonException ex)
        {
            throw new FormatException("Malformed JSON payload", ex);
        }
        if (doc.RootElement.ValueKind != JsonValueKind.Object)
        {
            doc.Dispose();
            throw new FormatException("JSON payload must be an object");
        }
        return doc;
    }
}

public sealed class PrincipalCache<T>
{
    private readonly byte[] _bootKey;
    private readonly TimeSpan _ttl;
    private readonly object _lock = new();
    private readonly Dictionary<string, (DateTimeOffset ExpiresAt, T Value)> _entries = new(StringComparer.Ordinal);
    private readonly Dictionary<string, HashSet<string>> _byResource = new(StringComparer.Ordinal);
    private readonly Dictionary<string, long> _resourceGen = new(StringComparer.Ordinal);

    public PrincipalCache(byte[]? bootKey = null, TimeSpan? ttl = null)
    {
        _bootKey = bootKey is { Length: >= 16 } ? (byte[])bootKey.Clone() : RandomNumberGenerator.GetBytes(32);
        _ttl = ttl is { TotalMilliseconds: > 0 } ? ttl.Value : TimeSpan.FromSeconds(60);
    }

    private string DeriveKey(string principal, string ns, string resource, string variant)
    {
        byte[] msg = Encoding.UTF8.GetBytes($"{principal}\0{ns}\0{resource}\0{variant}");
        return Convert.ToHexString(HMACSHA256.HashData(_bootKey, msg));
    }

    public long Generation(string ns, string resource)
    {
        lock (_lock)
        {
            return _resourceGen.TryGetValue($"{ns}|{resource}", out long gen) ? gen : 0L;
        }
    }

    public int TrackedKeyCount(string ns, string resource)
    {
        lock (_lock)
        {
            return _byResource.TryGetValue($"{ns}|{resource}", out var keys) ? keys.Count : 0;
        }
    }

    public bool TryGet(string principal, string ns, string resource, out T? value, string variant = "")
    {
        string dk = DeriveKey(principal, ns, resource, variant);
        string rk = $"{ns}|{resource}";
        lock (_lock)
        {
            if (_entries.TryGetValue(dk, out var item))
            {
                if (DateTimeOffset.UtcNow < item.ExpiresAt)
                {
                    value = item.Value;
                    return true;
                }
                _entries.Remove(dk);
                if (_byResource.TryGetValue(rk, out var keys))
                {
                    keys.Remove(dk);
                    if (keys.Count == 0)
                    {
                        _byResource.Remove(rk);
                    }
                }
            }
        }
        value = default;
        return false;
    }

    public void Set(string principal, string ns, string resource, T value, string variant = "")
    {
        string dk = DeriveKey(principal, ns, resource, variant);
        string rk = $"{ns}|{resource}";
        lock (_lock)
        {
            _entries[dk] = (DateTimeOffset.UtcNow.Add(_ttl), value);
            if (!_byResource.TryGetValue(rk, out var set))
            {
                set = new HashSet<string>(StringComparer.Ordinal);
                _byResource[rk] = set;
            }
            set.Add(dk);
        }
    }

    public bool SetIfGeneration(
        string principal,
        string ns,
        string resource,
        T value,
        long expectedGeneration,
        string variant = "")
    {
        string dk = DeriveKey(principal, ns, resource, variant);
        string rk = $"{ns}|{resource}";
        lock (_lock)
        {
            long currentGen = _resourceGen.TryGetValue(rk, out long gen) ? gen : 0L;
            if (currentGen != expectedGeneration)
            {
                return false;
            }
            _entries[dk] = (DateTimeOffset.UtcNow.Add(_ttl), value);
            if (!_byResource.TryGetValue(rk, out var set))
            {
                set = new HashSet<string>(StringComparer.Ordinal);
                _byResource[rk] = set;
            }
            set.Add(dk);
            return true;
        }
    }

    public void InvalidateResource(string ns, string resource)
    {
        string rk = $"{ns}|{resource}";
        lock (_lock)
        {
            _resourceGen[rk] = (_resourceGen.TryGetValue(rk, out long gen) ? gen : 0L) + 1L;
            if (_byResource.Remove(rk, out var keys))
            {
                foreach (string dk in keys)
                {
                    _entries.Remove(dk);
                }
            }
        }
    }
}
