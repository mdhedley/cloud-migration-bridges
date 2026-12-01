namespace CloudMigrationBridges.Aws.DynamoDb;

public enum DynamoAttributeType
{
    S, N, B, Bool, Null, L, M, Ss, Ns, Bs
}

public sealed class DynamoAttributeValue
{
    public DynamoAttributeType Type { get; }
    public string? S { get; }
    public string? N { get; }
    public byte[]? B { get; }
    public bool? Bool { get; }
    public bool? Null { get; }
    public IReadOnlyList<DynamoAttributeValue>? L { get; }
    public IReadOnlyDictionary<string, DynamoAttributeValue>? M { get; }
    public IReadOnlyList<string>? Ss { get; }
    public IReadOnlyList<string>? Ns { get; }
    public IReadOnlyList<byte[]>? Bs { get; }

    private DynamoAttributeValue(
        DynamoAttributeType type,
        string? s = null,
        string? n = null,
        byte[]? b = null,
        bool? boolVal = null,
        bool? nullVal = null,
        IReadOnlyList<DynamoAttributeValue>? l = null,
        IReadOnlyDictionary<string, DynamoAttributeValue>? m = null,
        IReadOnlyList<string>? ss = null,
        IReadOnlyList<string>? ns = null,
        IReadOnlyList<byte[]>? bs = null)
    {
        Type = type;
        S = s;
        N = n;
        B = b;
        Bool = boolVal;
        Null = nullVal;
        L = l;
        M = m;
        Ss = ss;
        Ns = ns;
        Bs = bs;
    }

    public static DynamoAttributeValue FromS(string value) => new(DynamoAttributeType.S, s: value ?? throw new ArgumentNullException(nameof(value)));
    public static DynamoAttributeValue FromN(string value) => new(DynamoAttributeType.N, n: value ?? throw new ArgumentNullException(nameof(value)));
    public static DynamoAttributeValue FromB(byte[] value) => new(DynamoAttributeType.B, b: [.. value]);
    public static DynamoAttributeValue FromBool(bool value) => new(DynamoAttributeType.Bool, boolVal: value);

    public static DynamoAttributeValue FromNull(bool value = true)
    {
        if (!value) throw new ValidationException("NULL attribute value cannot be false");
        return new(DynamoAttributeType.Null, nullVal: true);
    }

    public static DynamoAttributeValue FromL(IEnumerable<DynamoAttributeValue> list) => new(DynamoAttributeType.L, l: [.. list]);
    public static DynamoAttributeValue FromM(IDictionary<string, DynamoAttributeValue> map) => new(DynamoAttributeType.M, m: new Dictionary<string, DynamoAttributeValue>(map));

    public static DynamoAttributeValue FromSs(IEnumerable<string> ss)
    {
        var list = ss.Distinct(StringComparer.Ordinal).OrderBy(x => x, StringComparer.Ordinal).ToList();
        if (list.Count == 0) throw new ValidationException("An AttributeValue of type SS cannot be empty");
        return new(DynamoAttributeType.Ss, ss: list);
    }

    public static DynamoAttributeValue FromNs(IEnumerable<string> ns)
    {
        var list = ns.Distinct(StringComparer.Ordinal).ToList();
        if (list.Count == 0) throw new ValidationException("An AttributeValue of type NS cannot be empty");
        return new(DynamoAttributeType.Ns, ns: list);
    }

    public static DynamoAttributeValue FromBs(IEnumerable<byte[]> bs)
    {
        var list = bs.Select(x => (byte[])x.Clone()).ToList();
        if (list.Count == 0) throw new ValidationException("An AttributeValue of type BS cannot be empty");
        return new(DynamoAttributeType.Bs, bs: list);
    }

    public Dictionary<string, object?> ToWireMap() => Type switch
    {
        DynamoAttributeType.S => new() { ["S"] = S },
        DynamoAttributeType.N => new() { ["N"] = N },
        DynamoAttributeType.B => new() { ["B"] = Convert.ToBase64String(B ?? []) },
        DynamoAttributeType.Bool => new() { ["BOOL"] = Bool },
        DynamoAttributeType.Null => new() { ["NULL"] = true },
        DynamoAttributeType.L => new() { ["L"] = L!.Select(e => e.ToWireMap()).ToList() },
        DynamoAttributeType.M => new() { ["M"] = M!.OrderBy(kv => kv.Key, StringComparer.Ordinal).ToDictionary(kv => kv.Key, kv => kv.Value.ToWireMap()) },
        DynamoAttributeType.Ss => new() { ["SS"] = Ss },
        DynamoAttributeType.Ns => new() { ["NS"] = Ns },
        DynamoAttributeType.Bs => new() { ["BS"] = Bs!.Select(Convert.ToBase64String).ToList() },
        _ => throw new ValidationException($"Unsupported type {Type}"),
    };
}
